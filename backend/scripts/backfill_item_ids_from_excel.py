#!/usr/bin/env python3
"""
Backfill item_id into page_ai_extracts from an Excel file.

Excel expected columns: item_id, product_name, brand_name, affiliate_url, page_url
(Column names are matched case-insensitively, with underscores/spaces normalized)

Usage:
  cd backend
  python scripts/backfill_item_ids_from_excel.py data/exports/products_with_ids_XXX.xlsx
  python scripts/backfill_item_ids_from_excel.py path/to/your.xlsx --fix
"""
import argparse
import json
import re
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

import pandas as pd

from app.models.db import get_session
from app.utils.canonical import normalize_url


def _normalize(s: str) -> str:
    if s is None or not isinstance(s, str):
        return ""
    return re.sub(r"\s+", " ", str(s).strip().lower())


def _match_listing(excel_row: dict, listing: dict) -> float:
    """Return match score 0-1. Higher = better match."""
    score = 0.0
    ex_brand = _normalize(excel_row.get("brand_name", ""))
    ex_prod = _normalize(excel_row.get("product_name", ""))
    ex_aff = (excel_row.get("affiliate_url") or "").strip()
    li_brand = _normalize(listing.get("brand_name", ""))
    li_prod = _normalize(listing.get("product_name", "") or listing.get("product_offer_name", ""))
    li_aff = (listing.get("affiliate_link", "") or "").strip()
    if ex_aff and li_aff and ex_aff in li_aff or li_aff in ex_aff:
        score += 0.5
    if ex_brand and li_brand and ex_brand in li_brand or li_brand in ex_brand:
        score += 0.25
    if ex_prod and li_prod and (ex_prod in li_prod or li_prod in ex_prod):
        score += 0.25
    return score


def main() -> None:
    p = argparse.ArgumentParser(description="Backfill item_id from Excel into page_ai_extracts")
    p.add_argument("excel", type=str, help="Path to Excel file (item_id, product_name, brand_name, affiliate_url, page_url)")
    p.add_argument("--fix", action="store_true", help="Actually update DB (default: dry run)")
    args = p.parse_args()

    excel_path = Path(args.excel)
    if not excel_path.is_absolute():
        excel_path = backend_dir / excel_path
    if not excel_path.exists():
        print(f"Error: File not found: {excel_path}")
        sys.exit(1)

    df = pd.read_excel(excel_path, engine="openpyxl")
    # Normalize column names
    col_map = {c.lower().replace(" ", "_").strip(): c for c in df.columns}
    def get_col(*names):
        for n in names:
            k = n.lower().replace(" ", "_")
            if k in col_map:
                return col_map[k]
            for c in df.columns:
                if c.lower().replace(" ", "_") == k:
                    return c
        return None

    item_col = get_col("item_id", "itemid")
    prod_col = get_col("product_name", "product")
    brand_col = get_col("brand_name", "brand")
    aff_col = get_col("affiliate_url", "affiliate_link", "affiliate")
    url_col = get_col("page_url", "url", "page_url")

    if not item_col or not url_col:
        print("Error: Excel must have 'item_id' and 'page_url' (or 'url') columns.")
        print(f"Found columns: {list(df.columns)}")
        sys.exit(1)

    rows = []
    for _, r in df.iterrows():
        item_id = str(r.get(item_col, "") or "").strip()
        if not item_id:
            continue
        rows.append({
            "item_id": item_id,
            "product_name": str(r.get(prod_col, "") or "").strip() if prod_col else "",
            "brand_name": str(r.get(brand_col, "") or "").strip() if brand_col else "",
            "affiliate_url": str(r.get(aff_col, "") or "").strip() if aff_col else "",
            "page_url": str(r.get(url_col, "") or "").strip(),
        })

    # Group by normalized page_url (so URLs that normalize to same are merged)
    from collections import defaultdict
    by_url = defaultdict(list)
    for r in rows:
        url = r["page_url"]
        if url:
            key = normalize_url(url) or url
            by_url[key].append(r)

    print("=" * 80)
    print(" BACKFILL ITEM_ID FROM EXCEL")
    print("=" * 80)
    print(f"  Excel: {excel_path}")
    print(f"  Rows with item_id: {len(rows)}")
    print(f"  Unique URLs: {len(by_url)}")
    print(f"  Mode: {'FIX (will update DB)' if args.fix else 'DRY RUN'}")
    print("=" * 80)

    def _parse_data(raw):
        if raw is None:
            return {}
        if isinstance(raw, dict):
            return raw
        if isinstance(raw, str):
            try:
                return json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                return {}
        return {}

    with get_session() as session:
        from sqlalchemy import text
        stmt = text("""
            SELECT e.id, e.page_id, e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM page_ai_extracts
                GROUP BY page_id
            ) t ON e.page_id = t.page_id AND e.id = t.max_id
        """)
        rows_db = session.execute(stmt).fetchall()
    extracts = {}
    for r in rows_db:
        if not r or not r[2]:
            continue
        ext_id, page_id, url, data = r[0], r[1], r[2], _parse_data(r[3])
        norm = normalize_url(url)
        extracts[norm] = (ext_id, page_id, url, data)
        if url != norm:
            extracts[url] = (ext_id, page_id, url, data)

    updated_count = 0
    matched_count = 0
    no_extract = 0
    print(f"  Loaded {len(extracts)} extracts. Processing {len(by_url)} URLs...")
    sys.stdout.flush()

    BATCH_SIZE = 50  # Commit every N updates to reduce DB round-trips
    pending_updates = []  # (ext_id, data) to batch-commit

    for i, (norm_url, excel_rows) in enumerate(by_url.items()):
        if (i + 1) % 500 == 0:
            print(f"  Progress: {i + 1}/{len(by_url)} URLs...")
            sys.stdout.flush()
        ext = extracts.get(norm_url)
        if not ext:
            no_extract += 1
            continue
        ext_id, page_id, ext_url, data = ext
        data = dict(data)  # copy so we don't mutate shared
        listings = data.get("listings", []) or []
        promos = data.get("other_promotions", []) or []
        items = [(li, "listing") for li in listings] + [(p, "promo") for p in promos]
        changed = False
        used = set()
        for ex in excel_rows:
            best_idx = -1
            best_score = 0.0
            for idx, (li, _) in enumerate(items):
                if idx in used:
                    continue
                sc = _match_listing(ex, li)
                if sc > best_score and sc >= 0.25:
                    best_score = sc
                    best_idx = idx
            if best_idx >= 0:
                items[best_idx][0]["item_id"] = ex["item_id"]
                used.add(best_idx)
                matched_count += 1
                changed = True
        if changed:
            data["listings"] = [x[0] for x in items if x[1] == "listing"]
            data["other_promotions"] = [x[0] for x in items if x[1] == "promo"]
            if args.fix:
                pending_updates.append((ext_id, data))
                if len(pending_updates) >= BATCH_SIZE:
                    with get_session() as session:
                        from sqlalchemy import update
                        from app.models.tables import PageAIExtract
                        for eid, d in pending_updates:
                            session.execute(update(PageAIExtract).where(PageAIExtract.id == eid).values(data=d))
                        session.commit()
                    updated_count += len(pending_updates)
                    pending_updates = []
            else:
                updated_count += 1

    # Flush remaining updates
    if args.fix and pending_updates:
        with get_session() as session:
            from sqlalchemy import update
            from app.models.tables import PageAIExtract
            for eid, d in pending_updates:
                session.execute(update(PageAIExtract).where(PageAIExtract.id == eid).values(data=d))
            session.commit()
        updated_count += len(pending_updates)

    print(f"\n  Matched item_ids to listings: {matched_count}")
    print(f"  Extracts to update: {updated_count}")
    print(f"  URLs with no matching extract: {no_extract}")
    if not args.fix and updated_count:
        print("\n  Run with --fix to apply changes.")


if __name__ == "__main__":
    main()
