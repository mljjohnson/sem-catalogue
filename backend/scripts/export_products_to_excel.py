#!/usr/bin/env python3
"""
Export all products with item_ids from all pages to Excel.

Usage:
  cd backend
  python scripts/export_products_to_excel.py                    # all pages, local HTML
  python scripts/export_products_to_excel.py --limit 100        # first 100 pages
  python scripts/export_products_to_excel.py --output my_products.xlsx

Output: data/exports/products_with_ids_YYYYMMDD_HHMMSS.xlsx
Columns: item_id, product_name, brand_name, affiliate_url, page_url
"""
import argparse
import json
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

import pandas as pd

from app.models.db import get_session
from app.utils.s3_utils import fetch_html_from_s3
from app.utils.item_id_extract import extract_all_products_from_html, enrich_extract_data


def make_safe_filename(url: str) -> str:
    parsed = urlparse(url)
    domain = parsed.netloc.replace(".", "_")
    path = parsed.path.strip("/").replace("/", "_") or "root"
    query = parsed.query
    if query:
        safe_query = query.replace("=", "_").replace("&", "_").replace(":", "_")
        filename = f"{domain}_{path}_{safe_query}.html"
    else:
        filename = f"{domain}_{path}.html"
    return filename[:200] + ".html" if len(filename) > 200 else filename


def main() -> None:
    p = argparse.ArgumentParser(description="Export products with item_ids to Excel")
    p.add_argument("--source", choices=["local", "s3", "auto"], default="auto")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--output", type=str, default=None, help="Output file path (default: data/exports/products_with_ids_<timestamp>.xlsx)")
    args = p.parse_args()

    html_dir = backend_dir / "data" / "html_downloads"
    url_to_file = {}
    if (html_dir / "url_to_filename.json").exists():
        with open(html_dir / "url_to_filename.json", encoding="utf-8") as f:
            url_to_file = json.load(f)

    with get_session() as session:
        from sqlalchemy import text
        stmt = text("""
            SELECT e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM page_ai_extracts
                GROUP BY page_id
            ) t ON e.page_id = t.page_id AND e.id = t.max_id
            ORDER BY e.url
        """)
        rows = session.execute(stmt).fetchall()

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

    urls_data = [(r[0], _parse_data(r[1])) for r in rows if r[0]]
    if args.limit:
        urls_data = urls_data[: args.limit]

    use_local = args.source in ("local", "auto") and url_to_file
    rows_out = []
    total = len(urls_data)

    print("=" * 80)
    print(" EXPORT PRODUCTS TO EXCEL")
    print("=" * 80)
    print(f"Pages to process: {total}\n")

    for idx, (url, data) in enumerate(urls_data, 1):
        html = None
        if use_local:
            fname = url_to_file.get(url) or make_safe_filename(url)
            fp = html_dir / fname
            if fp.exists():
                html = fp.read_text(encoding="utf-8", errors="replace")
        if not html and args.source != "local":
            html, _ = fetch_html_from_s3(url)

        if not html:
            if idx % 100 == 0 or idx == total:
                print(f"  Progress: {idx}/{total} | Products collected: {len(rows_out)}")
            continue

        # 1. Products from HTML catalog (wui-product-list, data-ecom-product, etc.)
        catalog = extract_all_products_from_html(html)
        for p in catalog:
            item_id = (p.get("item_id") or "").strip()
            if item_id:
                rows_out.append({
                    "item_id": item_id,
                    "product_name": (p.get("item_name") or "").strip(),
                    "brand_name": (p.get("item_brand") or "").strip(),
                    "affiliate_url": (p.get("affiliate_link") or "").strip(),
                    "page_url": url,
                })

        # 2. Products from enriched listings/promos (AI-extracted with item_id matched)
        enriched = enrich_extract_data(html, data)
        seen = {(r["item_id"], r["page_url"]) for r in rows_out}
        for li in (enriched.get("listings") or []) + (enriched.get("other_promotions") or []):
            item_id = (li.get("item_id") or "").strip()
            if not item_id:
                continue
            key = (item_id, url)
            if key in seen:
                continue
            seen.add(key)
            rows_out.append({
                "item_id": item_id,
                "product_name": (li.get("product_name") or li.get("product_offer_name") or "").strip(),
                "brand_name": (li.get("brand_name") or "").strip(),
                "affiliate_url": (li.get("affiliate_link") or "").strip(),
                "page_url": url,
            })

        if idx % 100 == 0 or idx == total:
            print(f"  Progress: {idx}/{total} | Products collected: {len(rows_out)}")

    # Write Excel
    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    if args.output:
        out_path = Path(args.output)
        if not out_path.is_absolute():
            out_path = out_dir / out_path
    else:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        out_path = out_dir / f"products_with_ids_{ts}.xlsx"

    df = pd.DataFrame(rows_out)
    if df.empty:
        df = pd.DataFrame(columns=["item_id", "product_name", "brand_name", "affiliate_url", "page_url"])
    df.to_excel(out_path, index=False, engine="openpyxl")

    print("\n" + "=" * 80)
    print(" DONE")
    print("=" * 80)
    print(f"  Total rows: {len(rows_out)}")
    print(f"  Unique item_ids: {df['item_id'].nunique() if not df.empty else 0}")
    print(f"  Output: {out_path}")
    print("=" * 80)


if __name__ == "__main__":
    main()
