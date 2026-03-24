#!/usr/bin/env python3
"""
Check item_id extraction coverage across all URLs (local HTML or S3).

Usage:
  cd backend
  python scripts/check_item_id_coverage.py                    # use local html_downloads if available, else S3
  python scripts/check_item_id_coverage.py --source local    # only local HTML
  python scripts/check_item_id_coverage.py --source s3      # only S3 (slower)

Outputs:
- URLs with item_ids / total URLs
- Listings with item_id / total listings
- Per-URL breakdown (optional --verbose)
"""
import argparse
import json
from pathlib import Path
from urllib.parse import urlparse

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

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
    return filename[:200] + ".html" if len(filename) > 200 else filename  # truncate preserves .html


def main() -> None:
    p = argparse.ArgumentParser(description="Check item_id extraction coverage")
    p.add_argument("--source", choices=["local", "s3", "auto"], default="auto",
                    help="HTML source: local (html_downloads), s3, or auto (local first)")
    p.add_argument("--limit", type=int, default=None, help="Max URLs to check (default: all; use e.g. 100 for quick test)")
    p.add_argument("--verbose", action="store_true", help="Print per-URL details")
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

    print("=" * 80)
    print(" ITEM_ID EXTRACTION COVERAGE")
    print("=" * 80)
    print(f"URLs to check: {len(urls_data)}\n")

    use_local = args.source in ("local", "auto") and url_to_file
    if args.source == "auto" and url_to_file:
        print(f"Using local HTML ({len(url_to_file)} files in html_downloads)\n")
    elif args.source == "s3":
        print("Using S3 (fetch on demand)\n")

    urls_with_ids = 0
    total_listings = 0
    listings_with_id = 0
    total_products_in_html = 0
    details = []
    total = len(urls_data)

    for idx, (url, data) in enumerate(urls_data, 1):
        listings = data.get("listings", []) or []
        other_promos = data.get("other_promotions", []) or []
        total_listings += len(listings) + len(other_promos)
        orig_with_id = sum(1 for li in listings if li.get("item_id")) + sum(1 for p in other_promos if p.get("item_id"))

        html = None
        if use_local:
            fname = url_to_file.get(url) or make_safe_filename(url)
            fp = html_dir / fname
            if fp.exists():
                html = fp.read_text(encoding="utf-8", errors="replace")
        if not html and args.source != "local":
            html, _ = fetch_html_from_s3(url)

        if not html:
            details.append((url, 0, len(listings) + len(other_promos), orig_with_id, "no_html"))
            if idx % 50 == 0 or idx == total:
                print(f"  Progress: {idx}/{total} | URLs w/ ids: {urls_with_ids} | Listings w/ id: {listings_with_id}")
            continue

        catalog = extract_all_products_from_html(html)
        total_products_in_html += len(catalog)
        enriched = enrich_extract_data(html, data)
        enr_list = enriched.get("listings", []) or []
        enr_promos = enriched.get("other_promotions", []) or []
        after_with_id = sum(1 for li in enr_list if li.get("item_id")) + sum(1 for p in enr_promos if p.get("item_id"))
        listings_with_id += after_with_id

        has_any = after_with_id > 0 or len(catalog) > 0
        if has_any:
            urls_with_ids += 1
        n_list = len(listings) + len(other_promos)
        details.append((url, len(catalog), n_list, after_with_id, "ok" if has_any else "no_ids"))

        if idx % 50 == 0 or idx == total:
            print(f"  Progress: {idx}/{total} | URLs w/ ids: {urls_with_ids} | Listings w/ id: {listings_with_id}")

    # Breakdown by outcome
    no_html = sum(1 for d in details if d[4] == "no_html")
    with_ids = sum(1 for d in details if d[4] == "ok")
    no_ids = sum(1 for d in details if d[4] == "no_ids")
    urls_with_all_ids = sum(1 for d in details if d[4] == "ok" and d[2] > 0 and d[3] == d[2])
    urls_partial = sum(1 for d in details if d[4] == "ok" and d[2] > 0 and d[3] < d[2])

    # Summary
    print("=" * 80)
    print(" SUMMARY")
    print("=" * 80)
    print(f"  Pages checked: {len(urls_data)}")
    print("")
    print("  By page outcome:")
    print(f"    • {with_ids} pages had at least 1 product with item_id")
    print(f"    • {no_ids} pages had HTML but 0 products with item_id (extraction found nothing)")
    print(f"    • {no_html} pages had no HTML file (skipped)")
    print("")
    print("  Of pages WITH item_ids:")
    print(f"    • {urls_with_all_ids} pages: all listings got item_id")
    print(f"    • {urls_partial} pages: partial (some listings matched, some did not)")
    print("")
    print("  Listings/promos:")
    print(f"    • {listings_with_id} / {total_listings} listings had item_id after enrichment")
    print(f"    • {total_products_in_html} total products found in HTML (data-ecom-product, wui-product-list, etc.)")
    print("=" * 80)

    if args.verbose:
        print("\nPer-URL details:")
        for url, catalog_size, n_listings, n_with_id, status in details[:80]:
            pct = f"{100*n_with_id//n_listings}%" if n_listings else "n/a"
            print(f"  [{status:8}] catalog={catalog_size:3} list={n_with_id:3}/{n_listings:3} ({pct}) | {url[:55]}...")
        if len(details) > 80:
            print(f"  ... and {len(details) - 80} more")
    else:
        # Show sample of pages with no ids (helpful for debugging)
        no_id_samples = [d for d in details if d[4] == "no_ids" and d[2] > 0][:5]
        if no_id_samples:
            print("\n  Sample pages with listings but 0 item_ids (use --verbose for full list):")
            for url, cat, n_list, n_id, _ in no_id_samples:
                print(f"    • {url[:70]}...  (catalog={cat}, listings={n_list})")


if __name__ == "__main__":
    main()
