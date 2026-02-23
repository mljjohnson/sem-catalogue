#!/usr/bin/env python3
"""
Reconcile URLs across DB and Excel exports.

Compares:
- Total URLs in page_ai_extracts (latest per page_id)
- URLs in products_with_ids Excel (pages that contributed products with item_id)
- URLs in urls_missing_item_ids Excel (pages with at least 1 listing missing item_id)

Usage:
  cd backend
  python scripts/reconcile_urls_summary.py
  python scripts/reconcile_urls_summary.py --products-excel path/to/products.xlsx --missing-excel path/to/missing.xlsx
"""
import argparse
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session

try:
    import pandas as pd
    HAS_PANDAS = True
except ImportError:
    HAS_PANDAS = False


def main() -> None:
    p = argparse.ArgumentParser(description="Reconcile URLs across DB and Excel exports")
    p.add_argument("--products-excel", type=str, default=None, help="Path to products_with_ids Excel")
    p.add_argument("--missing-excel", type=str, default=None, help="Path to urls_missing_item_ids Excel")
    args = p.parse_args()

    exports_dir = backend_dir / "data" / "exports"

    # 1. DB: total unique URLs (latest extract per page_id)
    with get_session() as session:
        from sqlalchemy import text
        stmt = text("""
            SELECT COUNT(DISTINCT e.url) as cnt
            FROM page_ai_extracts e
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM page_ai_extracts
                GROUP BY page_id
            ) t ON e.page_id = t.page_id AND e.id = t.max_id
        """)
        db_url_count = session.execute(stmt).scalar() or 0

        stmt2 = text("""
            SELECT COUNT(*)
            FROM (SELECT 1 FROM page_ai_extracts GROUP BY page_id) t
        """)
        db_page_count = session.execute(stmt2).scalar() or 0

    # 2. Products Excel
    products_path = None
    if args.products_excel:
        products_path = Path(args.products_excel)
    elif exports_dir.exists():
        products_files = sorted(exports_dir.glob("products_with_ids_*.xlsx"), key=lambda p: p.stat().st_mtime, reverse=True)
        if products_files:
            products_path = products_files[0]

    products_url_count = None
    products_row_count = None
    products_unique_item_ids = None
    if products_path and products_path.exists() and HAS_PANDAS:
        try:
            df = pd.read_excel(products_path, engine="openpyxl")
            products_row_count = len(df)
            if "page_url" in df.columns:
                products_url_count = df["page_url"].nunique()
            if "item_id" in df.columns:
                products_unique_item_ids = df["item_id"].nunique()
        except Exception as e:
            products_url_count = f"(error: {e})"

    # 3. Missing Excel
    missing_path = None
    if args.missing_excel:
        missing_path = Path(args.missing_excel)
    elif exports_dir.exists():
        missing_files = sorted(exports_dir.glob("urls_missing_item_ids_*.xlsx"), key=lambda p: p.stat().st_mtime, reverse=True)
        if missing_files:
            missing_path = missing_files[0]

    missing_url_count = None
    missing_row_count = None
    total_missing_listings = None
    if missing_path and missing_path.exists() and HAS_PANDAS:
        try:
            df = pd.read_excel(missing_path, engine="openpyxl")
            missing_row_count = len(df)
            if "url" in df.columns:
                missing_url_count = df["url"].nunique()
            if "without_item_id" in df.columns:
                total_missing_listings = df["without_item_id"].sum()
        except Exception as e:
            missing_url_count = f"(error: {e})"

    # Print summary
    print("=" * 80)
    print(" URL RECONCILIATION SUMMARY")
    print("=" * 80)
    print("")
    print("  DATABASE (page_ai_extracts)")
    print(f"    Total unique URLs (latest extract per page):  {db_url_count}")
    print(f"    Total unique page_ids:                       {db_page_count}")
    print("")
    print("  PRODUCTS EXCEL (products_with_ids_*.xlsx)")
    if products_path:
        print(f"    File: {products_path.name}")
        print(f"    Rows (product x page pairs):               {products_row_count or 'N/A'}")
        print(f"    Unique page_urls in file:                  {products_url_count or 'N/A'}")
        print(f"    Unique item_ids:                           {products_unique_item_ids or 'N/A'}")
    else:
        print("    No file found (run export_products_to_excel.py first)")
    print("")
    print("  MISSING ITEM_IDs EXCEL (urls_missing_item_ids_*.xlsx)")
    if missing_path:
        print(f"    File: {missing_path.name}")
        print(f"    Rows:                                       {missing_row_count or 'N/A'}")
        print(f"    Unique URLs (with 1+ missing):               {missing_url_count if missing_url_count is not None and isinstance(missing_url_count, int) else 'N/A'}")
        print(f"    Total listings/promos missing item_id:      {total_missing_listings or 'N/A'}")
    else:
        print("    No file found (run report_urls_missing_item_ids.py --excel first)")
    print("")
    print("  INTERPRETATION")
    if db_url_count and missing_url_count is not None and isinstance(missing_url_count, int):
        urls_all_have_ids = db_url_count - missing_url_count
        print(f"    URLs where ALL listings have item_id:       {urls_all_have_ids} ({100*urls_all_have_ids/db_url_count:.1f}%)")
        print(f"    URLs with 1+ listing missing item_id:        {missing_url_count} ({100*missing_url_count/db_url_count:.1f}%)")
    if products_url_count is not None and isinstance(products_url_count, int) and db_url_count:
        print(f"    URLs that contributed to products Excel:    {products_url_count} (pages with 1+ product having item_id)")
    print("=" * 80)


if __name__ == "__main__":
    main()
