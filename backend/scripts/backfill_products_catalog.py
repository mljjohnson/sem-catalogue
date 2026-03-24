#!/usr/bin/env python3
"""
Backfill products and page_products from page_ai_extracts (with item_id).

Usage:
  cd backend
  python scripts/backfill_products_catalog.py              # dry run, 50 pages
  python scripts/backfill_products_catalog.py --limit 200 --fix  # apply

Flow:
1. Get latest extract per page_id (with listings that have item_id)
2. For each listing with item_id: upsert products, insert page_products row
3. For listings without item_id: try to enrich from local HTML, then upsert
"""
import argparse
import json
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

from sqlalchemy import text
from loguru import logger

from app.models.db import get_session
from app.models.tables import Product, PageProduct
from app.utils.s3_utils import fetch_html_from_s3
from app.utils.item_id_extract import enrich_extract_data


def make_safe_filename(url: str) -> str:
    parsed = urlparse(url)
    domain = parsed.netloc.replace(".", "_")
    path = parsed.path.strip("/").replace("/", "_") or "root"
    q = parsed.query
    fn = f"{domain}_{path}_{q.replace('=', '_').replace('&', '_')}.html" if q else f"{domain}_{path}.html"
    return fn[:200] + ".html" if len(fn) > 200 else fn


def main() -> None:
    p = argparse.ArgumentParser(description="Backfill products and page_products from extracts")
    p.add_argument("--limit", type=int, default=50, help="Max pages to process")
    p.add_argument("--fix", action="store_true", help="Actually write to DB")
    args = p.parse_args()

    html_dir = backend_dir / "data" / "html_downloads"
    url_to_file = {}
    if (html_dir / "url_to_filename.json").exists():
        with open(html_dir / "url_to_filename.json", encoding="utf-8") as f:
            url_to_file = json.load(f)

    with get_session() as session:
        stmt = text("""
            SELECT e.page_id, e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (SELECT page_id, MAX(id) as max_id FROM page_ai_extracts GROUP BY page_id) t
                ON e.page_id = t.page_id AND e.id = t.max_id
            ORDER BY e.page_id
            LIMIT :limit
        """)
        rows = session.execute(stmt, {"limit": args.limit * 2}).fetchall()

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

    # Dedupe by page_id
    by_page = {}
    for r in rows:
        if r[0] not in by_page:
            by_page[r[0]] = (r[1], _parse_data(r[2]))
        if len(by_page) >= args.limit:
            break

    print("=" * 80)
    print(" BACKFILL PRODUCTS CATALOG")
    print("=" * 80)
    print(f"Mode: {'FIX (write DB)' if args.fix else 'DRY RUN'}")
    print(f"Pages: {len(by_page)}\n")

    products_added = 0
    page_products_added = 0
    seen_item_ids = set()

    for page_id, (url, data) in by_page.items():
        listings = data.get("listings", []) or []
        promos = data.get("other_promotions", []) or []
        items = [(li, "listing") for li in listings] + [(p, "promo") for p in promos]

        # Optionally enrich from HTML if we have local file
        html = None
        fname = url_to_file.get(url) or make_safe_filename(url)
        if (html_dir / fname).exists():
            html = (html_dir / fname).read_text(encoding="utf-8", errors="replace")
        if not html:
            html, _ = fetch_html_from_s3(url)
        if html:
            data = enrich_extract_data(html, data)
            listings = data.get("listings", []) or []
            promos = data.get("other_promotions", []) or []
            items = [(li, "listing") for li in listings] + [(p, "promo") for p in promos]

        if args.fix:
            with get_session() as session:
                for obj, typ in items:
                    item_id = (obj.get("item_id") or "").strip()
                    if not item_id:
                        continue
                    pname = (obj.get("product_name") or obj.get("product_offer_name") or "").strip()
                    bname = (obj.get("brand_name") or "").strip()
                    aff = (obj.get("affiliate_link") or "").strip()
                    pos = (obj.get("position") or "").strip()
                    if not pname:
                        pname = bname or item_id

                    existing = session.query(Product).filter(Product.item_id == item_id).first()
                    if not existing:
                        session.add(Product(
                            item_id=item_id,
                            product_name=pname,
                            brand_name=bname or None,
                            affiliate_url=aff or None,
                        ))
                        products_added += 1
                    else:
                        existing.product_name = pname
                        existing.brand_name = bname or existing.brand_name
                        if aff:
                            existing.affiliate_url = aff

                    pp_exists = session.query(PageProduct).filter(
                        PageProduct.page_id == page_id,
                        PageProduct.item_id == item_id,
                    ).first()
                    if not pp_exists:
                        session.add(PageProduct(
                            page_id=page_id,
                            product_name=pname,
                            item_id=item_id,
                            affiliate_url=aff or None,
                            position=pos or None,
                        ))
                        page_products_added += 1
                session.commit()
        else:
            for obj, typ in items:
                iid = (obj.get("item_id") or "").strip()
                if iid:
                    page_products_added += 1
                    if iid not in seen_item_ids:
                        seen_item_ids.add(iid)
                        products_added += 1

    print("=" * 80)
    print(" RESULTS")
    print("=" * 80)
    print(f"  Products upserted: {products_added}")
    print(f"  PageProduct rows added: {page_products_added}")
    if not args.fix:
        print("\n  Run with --fix to apply.")


if __name__ == "__main__":
    main()
