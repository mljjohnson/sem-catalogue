#!/usr/bin/env python3
"""
Validate product IDs and names in existing products Excel against a reference file
(Forbes Advisor compliance report CSV or another Excel).

Compares item_id / Product ID and product_name / Product Title. Reports:
- Matches: same product_id, same name
- Mismatches: same product_id, different name (existing may be wrong)
- Only in existing: product_ids not in reference
- Only in reference: product_ids not in existing

Usage:
  cd backend
  python scripts/validate_products_excel.py \
    --existing data/exports/products_with_ids_XXX.xlsx \
    --reference "C:/Users/SiddharthanSembiyan/Downloads/forbes-advisor-compliance-report.csv"
  python scripts/validate_products_excel.py --existing existing.xlsx --reference reference.csv --output report.xlsx
  python scripts/validate_products_excel.py --from-db --reference compliance.csv   # Use DB as existing source
"""
import argparse
import re
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import pandas as pd


def _sanitize_for_excel(s: str) -> str:
    """Remove control characters that Excel/openpyxl rejects."""
    if s is None or not isinstance(s, str):
        return ""
    return "".join(c for c in s if ord(c) >= 32 or c in "\n\r\t")


def _normalize(s: str) -> str:
    """Normalize for comparison: lowercase, collapse whitespace."""
    if s is None or not isinstance(s, str):
        return ""
    return re.sub(r"\s+", " ", str(s).strip().lower())


def _get_col(df, *names):
    """Find column by name (case-insensitive, spaces→underscores)."""
    col_map = {c.lower().replace(" ", "_").strip(): c for c in df.columns}
    for n in names:
        k = n.lower().replace(" ", "_")
        if k in col_map:
            return col_map[k]
        for c in df.columns:
            if c.lower().replace(" ", "_") == k:
                return c
    return None


def _load_existing(path: Path, compare_by: str) -> dict[str, tuple[str, str]]:
    """Load existing Excel. Returns item_id -> (compare_value, page_url). compare_value is product_name or brand_name."""
    df = pd.read_excel(path, engine="openpyxl")
    item_col = _get_col(df, "item_id", "itemid", "product_id")
    prod_col = _get_col(df, "product_name", "product")
    brand_col = _get_col(df, "brand_name", "brand")
    url_col = _get_col(df, "page_url", "url")

    if not item_col:
        raise ValueError(f"Existing file must have item_id column. Found: {list(df.columns)}")

    out = {}
    for _, r in df.iterrows():
        item_id = str(r.get(item_col, "") or "").strip()
        if not item_id:
            continue
        if compare_by == "partner":
            val = str(r.get(brand_col, "") or "").strip() if brand_col else ""
        else:
            val = str(r.get(prod_col, "") or "").strip() if prod_col else ""
        url = str(r.get(url_col, "") or "").strip() if url_col else ""
        if item_id not in out:
            out[item_id] = (val, url)
    return out


def _load_existing_from_db(compare_by: str) -> dict[str, tuple[str, str]]:
    """Load existing from database. Returns item_id -> (compare_value, page_url). compare_value is product_name or brand_name."""
    import json
    from app.models.db import get_session
    from sqlalchemy import text

    out = {}

    # 1. Try products table first
    with get_session() as session:
        try:
            if compare_by == "partner":
                prod_rows = session.execute(text(
                    "SELECT item_id, product_name, brand_name FROM products WHERE item_id IS NOT NULL AND item_id != ''"
                )).fetchall()
                for r in prod_rows:
                    item_id = str(r[0] or "").strip()
                    if item_id:
                        out[item_id] = (str(r[2] or "").strip(), "")
            else:
                prod_rows = session.execute(text(
                    "SELECT item_id, product_name FROM products WHERE item_id IS NOT NULL AND item_id != ''"
                )).fetchall()
                for r in prod_rows:
                    item_id = str(r[0] or "").strip()
                    if item_id:
                        out[item_id] = (str(r[1] or "").strip(), "")
        except Exception:
            try:
                prod_rows = session.execute(text(
                    "SELECT item_id, product_name FROM products WHERE item_id IS NOT NULL AND item_id != ''"
                )).fetchall()
                for r in prod_rows:
                    item_id = str(r[0] or "").strip()
                    if item_id:
                        out[item_id] = (str(r[1] or "").strip(), "")
            except Exception:
                pass

    # 2. Get from page_ai_extracts
    with get_session() as session:
        rows = session.execute(text("""
            SELECT e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (SELECT page_id, MAX(id) as max_id FROM page_ai_extracts GROUP BY page_id) t
                ON e.page_id = t.page_id AND e.id = t.max_id
        """)).fetchall()

    for r in rows:
        url = str(r[0] or "").strip()
        data = r[1]
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except Exception:
                data = {}
        if not isinstance(data, dict):
            continue
        for li in (data.get("listings") or []) + (data.get("other_promotions") or []):
            item_id = (li.get("item_id") or "").strip()
            if not item_id:
                continue
            if compare_by == "partner":
                val = (li.get("brand_name") or "").strip()
            else:
                val = (li.get("product_name") or li.get("product_offer_name") or "").strip()
            if item_id not in out:
                out[item_id] = (val, url)
            elif out[item_id][1] == "" and url:
                out[item_id] = (out[item_id][0], url)
    return out


def _load_reference(path: Path, compare_by: str) -> dict[str, tuple[str, str]]:
    """Load reference CSV or Excel. Returns product_id -> (compare_value, page_url). compare_value is Product Title or Product Partner."""
    if path.suffix.lower() == ".csv":
        df = pd.read_csv(path)
    else:
        df = pd.read_excel(path, engine="openpyxl")

    item_col = _get_col(df, "product_id", "item_id", "itemid")
    if compare_by == "partner":
        val_col = _get_col(df, "product_partner", "partner")
    else:
        val_col = _get_col(df, "product_title", "product_name", "product")
    url_col = _get_col(df, "page_url", "url")

    if not item_col:
        raise ValueError(f"Reference file must have Product ID or item_id column. Found: {list(df.columns)}")

    out = {}
    for _, r in df.iterrows():
        item_id = str(r.get(item_col, "") or "").strip()
        if not item_id:
            continue
        val = str(r.get(val_col, "") or "").strip() if val_col else ""
        url = str(r.get(url_col, "") or "").strip() if url_col else ""
        if item_id not in out:
            out[item_id] = (val, url)
    return out


def main() -> None:
    p = argparse.ArgumentParser(
        description="Validate product IDs and names: existing Excel vs reference (compliance CSV/Excel)"
    )
    p.add_argument(
        "--existing",
        type=str,
        default=None,
        help="Path to existing products Excel (item_id, product_name, page_url). Omit if using --from-db.",
    )
    p.add_argument(
        "--from-db",
        action="store_true",
        help="Use database (page_ai_extracts + products) as existing source instead of Excel",
    )
    p.add_argument(
        "--reference",
        type=str,
        required=True,
        help="Path to reference file (compliance CSV or Excel with Product ID, Product Title)",
    )
    p.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output report path (Excel). Default: data/exports/validate_products_report_<timestamp>.xlsx",
    )
    p.add_argument(
        "--compare-by",
        choices=["title", "partner"],
        default="partner",
        help="Compare by Product Title or Product Partner (default: partner). Existing: product_name vs brand_name.",
    )
    args = p.parse_args()

    if not args.from_db and not args.existing:
        print("Error: Provide --existing <path> or --from-db")
        sys.exit(1)
    if args.from_db and args.existing:
        print("Error: Use either --existing or --from-db, not both")
        sys.exit(1)

    if args.from_db:
        existing_source = "database (page_ai_extracts + products)"
    else:
        existing_path = Path(args.existing)
        if not existing_path.is_absolute():
            existing_path = backend_dir / existing_path
        if not existing_path.exists():
            print(f"Error: Existing file not found: {existing_path}")
            sys.exit(1)
        existing_source = str(existing_path)

    reference_path = Path(args.reference)
    if not reference_path.is_absolute():
        reference_path = Path(args.reference)
    if not reference_path.exists():
        print(f"Error: Reference file not found: {reference_path}")
        sys.exit(1)

    print("=" * 80)
    print(" VALIDATE PRODUCTS EXCEL")
    print("=" * 80)
    print(f"  Existing:  {existing_source}")
    print(f"  Reference: {reference_path}")
    print(f"  Compare by: {args.compare_by}")
    print("=" * 80)

    compare_by = args.compare_by
    reference = _load_reference(reference_path, compare_by)
    if args.from_db:
        existing = _load_existing_from_db(compare_by)
    else:
        existing = _load_existing(existing_path, compare_by)

    existing_ids = set(existing.keys())
    reference_ids = set(reference.keys())

    matches = []
    mismatches = []
    only_existing = []
    only_reference = []

    ex_label = "brand_name_existing" if compare_by == "partner" else "product_name_existing"
    ref_label = "product_partner_reference" if compare_by == "partner" else "product_name_reference"

    for item_id in existing_ids & reference_ids:
        ex_val, ex_url = existing[item_id]
        ref_val, ref_url = reference[item_id]
        if _normalize(ex_val) == _normalize(ref_val):
            matches.append({
                "item_id": item_id,
                ex_label: ex_val,
                ref_label: ref_val,
                "page_url_existing": ex_url,
                "status": "MATCH",
            })
        else:
            mismatches.append({
                "item_id": item_id,
                ex_label: ex_val,
                ref_label: ref_val,
                "page_url_existing": ex_url,
                "status": "MISMATCH",
            })

    for item_id in existing_ids - reference_ids:
        ex_val, ex_url = existing[item_id]
        only_existing.append({
            "item_id": item_id,
            ex_label: ex_val,
            "page_url_existing": ex_url,
            "status": "ONLY_IN_EXISTING",
        })

    for item_id in reference_ids - existing_ids:
        ref_val, ref_url = reference[item_id]
        only_reference.append({
            "item_id": item_id,
            ref_label: ref_val,
            "page_url_reference": ref_url,
            "status": "ONLY_IN_REFERENCE",
        })

    # Summary
    print(f"\n  Summary:")
    print(f"    Unique item_ids in existing:  {len(existing_ids)}")
    print(f"    Unique item_ids in reference: {len(reference_ids)}")
    print(f"    Matches (same name):          {len(matches)}")
    print(f"    Mismatches (different name):  {len(mismatches)}")
    print(f"    Only in existing:             {len(only_existing)}")
    print(f"    Only in reference:            {len(only_reference)}")

    if mismatches:
        print(f"\n  ⚠️  MISMATCHES (existing may be wrong):")
        for m in mismatches[:20]:
            ex = m.get(ex_label, "") or ""
            ref = m.get(ref_label, "") or ""
            print(f"    {m['item_id']}: existing='{ex[:50]}' vs ref='{ref[:50]}'")
        if len(mismatches) > 20:
            print(f"    ... and {len(mismatches) - 20} more")

    # Write report
    from datetime import datetime
    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    if args.output:
        out_path = Path(args.output)
        if not out_path.is_absolute():
            out_path = out_dir / out_path
    else:
        out_path = out_dir / f"validate_products_report_{ts}.xlsx"

    def _sanitize_df(df_data: list) -> list:
        return [
            {k: _sanitize_for_excel(v) if isinstance(v, str) else v for k, v in row.items()}
            for row in df_data
        ]

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        if mismatches:
            pd.DataFrame(_sanitize_df(mismatches)).to_excel(writer, sheet_name="Mismatches", index=False)
        if matches:
            pd.DataFrame(_sanitize_df(matches)).to_excel(writer, sheet_name="Matches", index=False)
        if only_existing:
            pd.DataFrame(_sanitize_df(only_existing)).to_excel(writer, sheet_name="Only in existing", index=False)
        if only_reference:
            pd.DataFrame(_sanitize_df(only_reference)).to_excel(writer, sheet_name="Only in reference", index=False)
        # Summary sheet
        summary = pd.DataFrame([
            {"Metric": "Unique item_ids in existing", "Count": len(existing_ids)},
            {"Metric": "Unique item_ids in reference", "Count": len(reference_ids)},
            {"Metric": "Matches", "Count": len(matches)},
            {"Metric": "Mismatches", "Count": len(mismatches)},
            {"Metric": "Only in existing", "Count": len(only_existing)},
            {"Metric": "Only in reference", "Count": len(only_reference)},
        ])
        summary.to_excel(writer, sheet_name="Summary", index=False)

    # Also write matches-only Excel
    matches_path = out_dir / f"validate_products_matches_{ts}.xlsx"
    if matches:
        pd.DataFrame(_sanitize_df(matches)).to_excel(matches_path, index=False, engine="openpyxl")
        print(f"\n  Matches Excel: {matches_path}")

    print(f"\n  Full report: {out_path}")
    print("=" * 80)


if __name__ == "__main__":
    main()
