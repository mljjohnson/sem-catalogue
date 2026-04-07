#!/usr/bin/env python3
"""
Manual test runner for Content Catalogue pipeline (DB-writing).

This script mirrors the "manual daily task" style inputs while using the
CONTENT extraction pipeline only:
  - app.ai.process_content.process_content_url
  - Writes to content_pages / content_page_extracts / content_listings
  - Does NOT write to SEM tables

Usage:
  python scripts/test_daily_tasks_content_manual.py "https://url1.com" "https://url2.com"
  python scripts/test_daily_tasks_content_manual.py --urls "https://url1.com,https://url2.com"
  python scripts/test_daily_tasks_content_manual.py --urls "https://url.com" --skip-if-exists
"""

import sys
import asyncio
from pathlib import Path
from typing import List

# Add backend to path
backend_dir = Path(__file__).parent.parent
sys.path.insert(0, str(backend_dir))

from app.ai.process_content import process_content_url
from app.models.db import get_session
from app.models.tables import ContentPage, ContentPageExtract, ContentListing
from sqlalchemy import select, func


def print_section(title: str, char: str = "="):
    print("\n" + char * 80)
    print(f" {title}")
    print(char * 80)


def _collect_urls(urls_positional: List[str], urls_csv: str | None) -> List[str]:
    urls: List[str] = []
    if urls_csv:
        urls.extend([u.strip() for u in urls_csv.split(",") if u.strip()])
    if urls_positional:
        urls.extend([u.strip() for u in urls_positional if u and u.strip()])

    # dedupe preserving order
    seen = set()
    deduped: List[str] = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            deduped.append(u)
    return deduped


async def _run_one(url: str, index: int, skip_if_exists: bool) -> dict:
    print_section(f"PROCESSING URL {index}: {url}")
    result = await process_content_url(url, skip_if_exists=skip_if_exists)

    status = result.get("status")
    page_id = result.get("page_id")
    skipped = bool(result.get("skipped"))
    cards = int(result.get("cards") or 0)
    fpo_count = int(result.get("fpo_count") or 0)
    product_count = int(result.get("product_card_count") or 0)
    has_promotions = bool(result.get("has_promotions"))

    print(f"\n  Status: {status}")
    print(f"  Page ID: {page_id}")
    print(f"  Skipped: {skipped}")
    print(f"  Cards: {cards} (FPO={fpo_count}, Product={product_count})")
    print(f"  Has Promotions: {has_promotions}")

    if page_id:
        with get_session() as session:
            page = session.execute(
                select(ContentPage)
                .where(ContentPage.page_id == page_id)
                .order_by(ContentPage.id.desc())
                .limit(1)
            ).scalars().first()

            latest_extract = session.execute(
                select(ContentPageExtract)
                .where(ContentPageExtract.page_id == page_id)
                .order_by(ContentPageExtract.id.desc())
                .limit(1)
            ).scalars().first()

            listing_count = 0
            if latest_extract:
                listing_count = session.execute(
                    select(func.count(ContentListing.id))
                    .where(ContentListing.extract_id == latest_extract.id)
                ).scalar_one() or 0

        print(f"\n  DB CHECK (content_* tables):")
        if page:
            print(f"    content_pages: found (catalogued={page.catalogued}, status_code={page.status_code})")
        else:
            print(f"    content_pages: not found")

        if latest_extract:
            print(f"    content_page_extracts: latest id={latest_extract.id}")
            print(f"    content_listings: {listing_count} row(s) for latest extract")
        else:
            print(f"    content_page_extracts: not found")

    return result


async def main():
    import argparse

    parser = argparse.ArgumentParser(
        description="Manual test for Content daily-task-like extraction (writes to content DB).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("urls_positional", nargs="*", help="URLs to process (space-separated)")
    parser.add_argument("--urls", type=str, help="Comma-separated list of URLs")
    parser.add_argument(
        "--skip-if-exists",
        action="store_true",
        help="Skip URLs already catalogued in content_pages (default recatalogues/writes).",
    )
    args = parser.parse_args()

    urls = _collect_urls(args.urls_positional, args.urls)
    if not urls:
        parser.print_help()
        print("\nError: No URLs provided")
        sys.exit(1)

    print_section("CONTENT DAILY TASKS MANUAL TEST")
    print("  Pipeline: app.ai.process_content.process_content_url")
    print("  Writes: content_pages, content_page_extracts, content_listings")
    print("  SEM tables are not used by this script.")
    print(f"  Mode: {'skip existing' if args.skip_if_exists else 'force process/write'}")
    print(f"\n  URLs to process ({len(urls)}):")
    for i, u in enumerate(urls, 1):
        print(f"    {i}. {u}")

    results: List[dict] = []
    for i, url in enumerate(urls, 1):
        try:
            res = await _run_one(url, i, skip_if_exists=args.skip_if_exists)
            results.append({"url": url, "ok": True, "result": res})
        except Exception as e:
            print(f"\n  ERROR: {e}")
            results.append({"url": url, "ok": False, "error": str(e)})

    print_section("SUMMARY")
    success = sum(1 for r in results if r["ok"])
    failed = len(results) - success
    print(f"  Total: {len(results)}")
    print(f"  Success: {success}")
    print(f"  Failed: {failed}")
    for r in results:
        if r["ok"]:
            pid = r["result"].get("page_id")
            print(f"    OK   {r['url']} (page_id={pid})")
        else:
            print(f"    FAIL {r['url']} ({r['error']})")

    if failed > 0:
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
