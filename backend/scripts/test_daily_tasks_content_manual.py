#!/usr/bin/env python3
"""
Manual test runner for Content Catalogue pipeline (DB-writing).

This script mirrors the "manual daily task" style inputs while using the
CONTENT extraction pipeline only:
  - app.ai.process_content.process_content_url
  - Writes to content_pages / content_page_extracts / content_listings
  - Does NOT write to SEM tables

Shared batch logic: scripts/daily_tasks/content_catalogue_batch.py

Usage:
    python scripts/test_daily_tasks_content_manual.py "https://url1.com" "https://url2.com"
    python scripts/test_daily_tasks_content_manual.py --urls "https://url1.com,https://url2.com"
    python scripts/test_daily_tasks_content_manual.py --force --concurrency 3 --urls "https://a.com,https://b.com,https://c.com"
    python scripts/test_daily_tasks_content_manual.py --urls "https://url.com" --skip-if-exists
    python scripts/test_daily_tasks_content_manual.py --file "C:/path/urls.xlsx" \\
      --next-uncatalogued 100 --skip-if-exists --concurrency 10
    python scripts/test_daily_tasks_content_manual.py --file "C:/path/urls.xlsx" \\
      --html-cache-dir "data/html_cache" --skip-if-exists
"""

import argparse
import asyncio
import sys
from pathlib import Path
from typing import List

from sqlalchemy import text

# Add backend to path
backend_dir = Path(__file__).parent.parent
sys.path.insert(0, str(backend_dir))

from scripts.daily_tasks.content_catalogue_batch import (
    apply_max_urls,
    collect_urls_from_file,
    filter_not_fully_catalogued,
    run_content_catalogue_batch,
)


def _print_db_identity() -> None:
    """Configured target + actual session (proves cataloguing writes hit this DB)."""
    from app.core.config import settings
    from app.models.db import get_session

    print_section("DATABASE IDENTITY (before catalogue run)")
    print(f"  From settings: MYSQL_HOST={settings.mysql_host!r}")
    print(f"  From settings: MYSQL_DATABASE={settings.mysql_database!r}")
    print(f"  From settings: MYSQL_USER={settings.mysql_user!r}")
    if settings.database_url:
        masked = settings.database_url
        if settings.mysql_password and settings.mysql_password in masked:
            masked = masked.replace(settings.mysql_password, "***")
        print(f"  Effective DATABASE_URL={masked}")

    print("\n  Live session (same pool as catalogue writes):")
    try:
        with get_session() as s:
            row = s.execute(
                text(
                    "select database() as db, @@hostname as srv_host, "
                    "@@port as port, current_user() as current_user_name"
                )
            ).mappings().first()
            if row:
                print(f"    {dict(row)}")
    except Exception as e:
        print(f"    ❌ Cannot connect (VPN / security group / wrong host?): {e}")


def print_section(title: str, char: str = "="):
    print("\n" + char * 80)
    print(f" {title}")
    print(char * 80)


async def main():
    parser = argparse.ArgumentParser(
        description="Manual test for Content daily-task-like extraction (writes to content DB).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("urls_positional", nargs="*", help="URLs to process (space-separated)")
    parser.add_argument("--urls", type=str, help="Comma-separated list of URLs")
    parser.add_argument(
        "--file",
        type=str,
        help="Path to CSV, TXT (one URL per line), XLS(X), or JSON ({\"urls\": [...]} / list)",
    )
    parser.add_argument(
        "--skip-if-exists",
        action="store_true",
        help="Skip URLs already catalogued in content_pages (default: re-extract and write).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-extract and write even if the page is already catalogued (same as default; use to override a saved --skip-if-exists in a shell alias).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=10,
        help="Concurrent workers (default: 10)",
    )
    parser.add_argument("--primary-model", type=str, default=None, help="Primary model for extraction")
    parser.add_argument("--fallback-model", type=str, default=None, help="Fallback model")
    parser.add_argument(
        "--fallback-on-context-error",
        action="store_true",
        help="Enable fallback when primary fails with context/token/timeout errors",
    )
    parser.add_argument("--timeout-seconds", type=int, default=None, help="Per-URL extraction timeout")
    parser.add_argument(
        "--next-uncatalogued",
        type=int,
        metavar="N",
        default=None,
        help=(
            "After loading --file, keep only URLs not yet catalogued (content_pages.catalogued=1), "
            "then take the first N in file order."
        ),
    )
    parser.add_argument(
        "--html-cache-dir",
        type=str,
        default=None,
        help="Folder with {page_id}.html from download_content_html_cache.py; uses local HTML when present.",
    )
    parser.add_argument(
        "--print-db-identity",
        action="store_true",
        help=(
            "Print MYSQL_* settings and run SELECT database(), @@hostname via the "
            "same DB pool used for writes (run this once to prove which DB catalogue hits)."
        ),
    )
    args = parser.parse_args()

    urls: List[str] = collect_urls_from_file(
        args.file,
        urls_csv=args.urls,
        urls_positional=list(args.urls_positional),
    )
    if not urls:
        parser.print_help()
        print("\nError: No URLs provided")
        sys.exit(1)

    batch_note = ""
    if args.next_uncatalogued is not None:
        urls = filter_not_fully_catalogued(urls)
        urls = apply_max_urls(urls, args.next_uncatalogued)
        batch_note = (
            f"  Next uncatalogued: first {args.next_uncatalogued} not in DB (catalogued=1), "
            f"selected {len(urls)} URL(s).\n"
        )

    print_section("CONTENT DAILY TASKS MANUAL TEST")
    print("  Pipeline: app.ai.process_content.process_content_url")
    print("  Writes: content_pages, content_page_extracts, content_listings")
    print("  SEM tables are not used by this script.")
    if batch_note:
        print(batch_note, end="")
    if args.print_db_identity:
        _print_db_identity()
        print()

    skip_if_exists = bool(args.skip_if_exists) and not bool(args.force)
    print(f"  Mode: {'skip if already catalogued' if skip_if_exists else 're-extract and write to DB'}")
    print(f"  Concurrency: {args.concurrency}")
    if args.primary_model:
        print(f"  Primary model: {args.primary_model}")
    if args.fallback_model:
        print(f"  Fallback model: {args.fallback_model}")
    if args.timeout_seconds:
        print(f"  Timeout per extraction: {args.timeout_seconds}s")
    if args.html_cache_dir:
        print(f"  HTML cache dir: {args.html_cache_dir}")
    print(f"\n  URLs to process ({len(urls)}):")
    for i, u in enumerate(urls, 1):
        print(f"    {i}. {u}")

    fallback_flag = bool(args.fallback_on_context_error or args.fallback_model)
    batch = await run_content_catalogue_batch(
        urls,
        concurrency=args.concurrency,
        skip_if_exists=skip_if_exists,
        verbose=True,
        primary_model=args.primary_model,
        fallback_model=args.fallback_model,
        fallback_on_context_error=fallback_flag,
        extraction_timeout_seconds=args.timeout_seconds,
        html_cache_dir=args.html_cache_dir,
    )

    print_section("SUMMARY")
    print(f"  Total: {batch['total']}")
    print(f"  Success: {batch['ok']}")
    print(f"  Failed: {batch['failed']}")
    for r in batch["results"]:
        if r["ok"]:
            pid = r["result"].get("page_id")
            print(f"    OK   {r['url']} (page_id={pid})")
        else:
            print(f"    FAIL {r['url']} ({r['error']})")

    if batch["failed"] > 0:
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
