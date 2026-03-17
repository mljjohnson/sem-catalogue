#!/usr/bin/env python3
"""
Backfill item_id into page_ai_extracts from a Product Catalog Excel file.

Matches by:
1. affiliate_url (preferred): progressively shortens URL from the back until a match
2. product_name / product_offer_name vs name/internalName (fallback)

Expects Excel with Products sheet (productIdentifier, name, internalName).
If exported with --full, affiliate_url enables URL-based matching.

Usage:
  cd backend
  python scripts/backfill_item_ids_from_prodcat_excel.py data/exports/prodcat_full_all_products.xlsx
  python scripts/backfill_item_ids_from_prodcat_excel.py path/to/prodcat.xlsx --fix
  python scripts/backfill_item_ids_from_prodcat_excel.py path/to/prodcat.xlsx --fix --recheck   # also correct existing item_ids via affiliate match
"""
import argparse
import json
import re
from pathlib import Path
from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

import pandas as pd

from app.models.db import get_session
from app.models.tables import PageAIExtract
from sqlalchemy import text, update


def _normalize(s: str) -> str:
    if s is None or not isinstance(s, str):
        return ""
    return re.sub(r"\s+", " ", str(s).strip().lower())


def _url_variants(url: str) -> list[str]:
    """
    Generate URL variants by progressively shortening from the back.
    Order: full URL, then remove query params one by one (from end), then no query, then path segments.
    """
    if not url or not isinstance(url, str):
        return []
    url = url.strip()
    if not url.startswith("http"):
        return []
    variants = [url]
    try:
        parsed = urlparse(url)
        base = f"{parsed.scheme}://{parsed.netloc}{parsed.path}".rstrip("/") or "/"
        if parsed.query:
            qsl = parse_qsl(parsed.query, keep_blank_values=True)
            for i in range(len(qsl), 0, -1):
                qs = urlencode(qsl[:i], doseq=True)
                v = f"{base}?{qs}" if qs else base
                if v not in variants:
                    variants.append(v)
        if base not in variants:
            variants.append(base)
        path_parts = [p for p in parsed.path.split("/") if p]
        for i in range(len(path_parts), 0, -1):
            shorter_path = "/" + "/".join(path_parts[:i])
            v = f"{parsed.scheme}://{parsed.netloc}{shorter_path}"
            if v not in variants:
                variants.append(v)
    except Exception:
        pass
    return variants


def _load_prodcat_lookup(excel_path: Path) -> tuple[dict[str, str], dict[str, str]]:
    """
    Load Products sheet and build two lookups:
    - name_lookup: normalized(name/internalName) -> productIdentifier
    - affiliate_lookup: url variant -> productIdentifier (from affiliate_url, progressively shortened)
    """
    xl = pd.ExcelFile(excel_path)
    df = None
    sheet_name = None
    for s in xl.sheet_names:
        d = pd.read_excel(excel_path, sheet_name=s)
        col_lower = [str(c).lower().replace(" ", "_") for c in d.columns]
        if "productidentifier" in col_lower:
            df = d
            sheet_name = s
            break
    if df is None:
        raise ValueError(f"No sheet with productIdentifier found. Sheets: {xl.sheet_names}")

    def get_col(*names):
        for n in names:
            k = n.lower().replace(" ", "_")
            for c in df.columns:
                if str(c).lower().replace(" ", "_") == k:
                    return c
        return None

    pid_col = get_col("productIdentifier", "product_identifier")
    name_col = get_col("name")
    internal_col = get_col("internalName", "internal_name")
    aff_col = get_col("affiliate_url", "affiliate_link", "affiliate")
    if not pid_col:
        raise ValueError(f"Sheet '{sheet_name}' must have productIdentifier. Columns: {list(df.columns)}")

    name_lookup = {}
    affiliate_lookup = {}
    for _, r in df.iterrows():
        pid = str(r.get(pid_col, "") or "").strip()
        if not pid:
            continue
        name = str(r.get(name_col, "") or "").strip() if name_col else ""
        internal = str(r.get(internal_col, "") or "").strip() if internal_col else ""
        for val in (name, internal):
            if val:
                key = _normalize(val)
                if key and key not in name_lookup:
                    name_lookup[key] = pid
        if name and internal and name != internal:
            nk, ik = _normalize(name), _normalize(internal)
            if nk and nk not in name_lookup:
                name_lookup[nk] = pid
            if ik and ik not in name_lookup:
                name_lookup[ik] = pid

        affiliate_url = str(r.get(aff_col, "") or "").strip() if aff_col else ""
        if affiliate_url and pid:
            for variant in _url_variants(affiliate_url):
                if variant and variant not in affiliate_lookup:
                    affiliate_lookup[variant] = pid

    return name_lookup, affiliate_lookup


def _match_product(
    listing: dict,
    name_lookup: dict[str, str],
    affiliate_lookup: dict[str, str],
) -> str | None:
    """
    Try to find productIdentifier for a listing.
    1. Try affiliate_link: progressively shorten URL from the back until match.
    2. Fallback: product_name/product_offer_name vs name/internalName.
    """
    aff = (listing.get("affiliate_link") or "").strip()
    if aff and affiliate_lookup:
        for variant in _url_variants(aff):
            if variant in affiliate_lookup:
                return affiliate_lookup[variant]

    prod = (listing.get("product_name") or listing.get("product_offer_name") or "").strip()
    if not prod or not name_lookup:
        return None
    key = _normalize(prod)
    if key in name_lookup:
        return name_lookup[key]
    for k, pid in name_lookup.items():
        if k and (key in k or k in key):
            return pid
    return None


def main() -> None:
    p = argparse.ArgumentParser(
        description="Backfill item_id from Product Catalog Excel (productIdentifier, name, internalName) into page_ai_extracts"
    )
    p.add_argument(
        "excel",
        type=str,
        help="Path to prodcat Excel (Products sheet with productIdentifier, name, internalName)",
    )
    p.add_argument("--fix", action="store_true", help="Actually update DB (default: dry run)")
    p.add_argument("--recheck", action="store_true", help="Also recheck listings that already have item_id; update when affiliate match differs (more accurate)")
    p.add_argument("--sheet", type=str, default=None, help="Sheet name (default: auto-detect Products)")
    args = p.parse_args()

    excel_path = Path(args.excel)
    if not excel_path.is_absolute():
        excel_path = backend_dir / excel_path
    if not excel_path.exists():
        print(f"Error: File not found: {excel_path}")
        sys.exit(1)

    print("Loading prodcat lookup...")
    name_lookup, affiliate_lookup = _load_prodcat_lookup(excel_path)
    print(f"  Name lookup entries: {len(name_lookup)}")
    print(f"  Affiliate URL lookup entries: {len(affiliate_lookup)}")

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
        stmt = text("""
            SELECT e.id, e.page_id, e.url, e.data
            FROM page_ai_extracts e
            WHERE e.data IS NOT NULL
        """)
        rows_db = session.execute(stmt).fetchall()

    extracts = []
    for r in rows_db:
        if not r or not r[2]:
            continue
        ext_id, page_id, url, data = r[0], r[1], r[2], _parse_data(r[3])
        extracts.append((ext_id, page_id, url, data))

    print("=" * 80)
    print(" BACKFILL ITEM_ID FROM PRODCAT EXCEL")
    print("=" * 80)
    print(f"  Excel: {excel_path}")
    print(f"  Extracts: {len(extracts)}")
    print(f"  Mode: {'FIX (will update DB)' if args.fix else 'DRY RUN'}")
    print(f"  Recheck: {'Yes (will cross-check and update existing item_ids via affiliate match)' if args.recheck else 'No (only fill missing)'}")
    print("=" * 80)

    matched_count = 0
    matched_by_affiliate = 0
    matched_by_name = 0
    corrected_count = 0  # existing item_id updated via affiliate match
    updated_count = 0
    pending = []
    BATCH = 50

    for ext_id, page_id, url, data in extracts:
        data = dict(data)
        listings = data.get("listings", []) or []
        promos = data.get("other_promotions", []) or []
        items = [(li, "listing") for li in listings] + [(p, "promo") for p in promos]
        changed = False
        for li, _ in items:
            current = (li.get("item_id") or "").strip()
            has_current = bool(current)
            if has_current and not args.recheck:
                continue
            aff = (li.get("affiliate_link") or "").strip()
            pid = _match_product(li, name_lookup, affiliate_lookup)
            if not pid:
                continue
            by_aff = bool(aff and any(v in affiliate_lookup and affiliate_lookup[v] == pid for v in _url_variants(aff)))
            # When recheck: only update existing via affiliate match (canonical); name match would overwrite riskily
            if has_current and args.recheck:
                if not by_aff:
                    continue  # Don't overwrite with name match
                if pid == current:
                    continue  # Same, no change
                corrected_count += 1
            if by_aff:
                matched_by_affiliate += 1
            else:
                matched_by_name += 1
            li["item_id"] = pid
            matched_count += 1
            changed = True
        if changed:
            data["listings"] = [x[0] for x in items if x[1] == "listing"]
            data["other_promotions"] = [x[0] for x in items if x[1] == "promo"]
            pending.append((ext_id, data))
            updated_count += 1
            if args.fix and len(pending) >= BATCH:
                with get_session() as session:
                    for eid, d in pending:
                        session.execute(update(PageAIExtract).where(PageAIExtract.id == eid).values(data=d))
                    session.commit()
                pending = []

    if args.fix and pending:
        with get_session() as session:
            for eid, d in pending:
                session.execute(update(PageAIExtract).where(PageAIExtract.id == eid).values(data=d))
            session.commit()

    print(f"\n  Matched item_ids: {matched_count}")
    print(f"    By affiliate_url: {matched_by_affiliate}")
    print(f"    By product name:  {matched_by_name}")
    if args.recheck and corrected_count:
        print(f"  Corrected (recheck): {corrected_count} existing item_ids updated via affiliate match")
    print(f"  Extracts to update: {updated_count}")
    if not args.fix and updated_count:
        print("\n  Run with --fix to apply changes.")


if __name__ == "__main__":
    main()
