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
  # Re-catalogue in parallel (default is to re-extract; omit --skip-if-exists)
  python scripts/test_daily_tasks_content_manual.py --force --concurrency 3 --urls "https://a.com,https://b.com,https://c.com"
  python scripts/test_daily_tasks_content_manual.py --urls "https://url.com" --skip-if-exists
  # Same Excel each time — first 100 not yet in DB (catalogued=1), then run again for the next 100:
  python scripts/test_daily_tasks_content_manual.py --file "C:/path/urls-content-cat-sample-2000-excl-uk-au-ca.xlsx" \\
    --next-uncatalogued 100 --skip-if-exists --concurrency 10
  # Use pre-downloaded HTML (see scripts/download_content_html_cache.py):
  python scripts/test_daily_tasks_content_manual.py --file "C:/path/urls.xlsx" \\
    --html-cache-dir "data/html_cache" --skip-if-exists
"""

import sys
import asyncio
import csv
from pathlib import Path
from typing import List, Set

# Add backend to path
backend_dir = Path(__file__).parent.parent
sys.path.insert(0, str(backend_dir))

from app.ai.process_content import process_content_url
from app.models.db import get_session
from app.models.tables import ContentPage, ContentPageExtract, ContentListing
from app.utils.canonical import normalize_url
from sqlalchemy import select, func


def print_section(title: str, char: str = "="):
    print("\n" + char * 80)
    print(f" {title}")
    print(char * 80)


def _load_urls_from_excel(fp: Path) -> List[str]:
    import pandas as pd

    xl = pd.ExcelFile(fp)
    sheet = "urls" if "urls" in xl.sheet_names else xl.sheet_names[0]
    df = pd.read_excel(fp, sheet_name=sheet)
    col = "Visit" if "Visit" in df.columns else df.columns[0]
    out: List[str] = []
    for v in df[col].dropna():
        u = str(v).strip()
        if u:
            out.append(u)
    return out


def _catalogued_normalized_urls() -> Set[str]:
    """Normalized URLs that already have content_pages.catalogued == 1."""
    with get_session() as session:
        rows = session.execute(select(ContentPage.url).where(ContentPage.catalogued == 1)).scalars().all()
    return {normalize_url(u) for u in rows if u}


def _collect_urls(urls_positional: List[str], urls_csv: str | None, file_path: str | None) -> List[str]:
    urls: List[str] = []
    if file_path:
        fp = Path(file_path)
        if not fp.exists():
            raise FileNotFoundError(f"URL file not found: {file_path}")
        if fp.suffix.lower() == ".csv":
            with fp.open("r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if not row:
                        continue
                    raw = (
                        row.get("URL")
                        or row.get("url")
                        or row.get("Url")
                        or next(iter(row.values()), "")
                    )
                    u = (raw or "").strip()
                    if u:
                        urls.append(u)
        elif fp.suffix.lower() in (".xlsx", ".xls"):
            urls.extend(_load_urls_from_excel(fp))
        else:
            with fp.open("r", encoding="utf-8") as f:
                for line in f:
                    u = line.strip()
                    if u:
                        urls.append(u)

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


async def _run_one(
    url: str,
    index: int,
    skip_if_exists: bool,
    primary_model: str | None,
    fallback_model: str | None,
    fallback_on_context_error: bool,
    timeout_seconds: int | None,
    html_cache_dir: str | None,
) -> dict:
    print_section(f"PROCESSING URL {index}: {url}")
    result = await process_content_url(
        url,
        skip_if_exists=skip_if_exists,
        primary_model=primary_model,
        fallback_model=fallback_model,
        fallback_on_context_error=fallback_on_context_error,
        extraction_timeout_seconds=timeout_seconds,
        html_cache_dir=html_cache_dir,
    )

    status = result.get("status")
    page_id = result.get("page_id")
    skipped = bool(result.get("skipped"))
    cards = int(result.get("cards") or 0)
    fpo_count = int(result.get("fpo_count") or 0)
    product_count = int(result.get("product_card_count") or 0)
    has_promotions = bool(result.get("has_promotions"))
    model_used = result.get("model_used")
    extraction_source = result.get("extraction_source")

    print(f"\n  Status: {status}")
    print(f"  Page ID: {page_id}")
    print(f"  Skipped: {skipped}")
    print(f"  Cards: {cards} (FPO={fpo_count}, Product={product_count})")
    print(f"  Has Promotions: {has_promotions}")
    if model_used:
        print(f"  Model Used: {model_used} ({extraction_source})")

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
    parser.add_argument("--file", type=str, help="Path to CSV/TXT containing URLs")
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
    parser.add_argument(
        "--primary-model",
        type=str,
        default=None,
        help="Primary model for extraction (e.g. gpt-5-nano)",
    )
    parser.add_argument(
        "--fallback-model",
        type=str,
        default=None,
        help="Fallback model used on context/token/timeout errors (e.g. gpt-4.1)",
    )
    parser.add_argument(
        "--fallback-on-context-error",
        action="store_true",
        help="Enable fallback when primary fails with context/token/timeout errors",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=None,
        help="Per-URL extraction timeout in seconds",
    )
    parser.add_argument(
        "--next-uncatalogued",
        type=int,
        metavar="N",
        default=None,
        help=(
            "After loading --file (Excel order), keep only URLs not yet catalogued (content_pages.catalogued=1), "
            "then take the first N. Re-run the same command after each batch to process the next N."
        ),
    )
    parser.add_argument(
        "--html-cache-dir",
        type=str,
        default=None,
        help="Folder with {page_id}.html from download_content_html_cache.py; uses local HTML when present.",
    )
    args = parser.parse_args()

    urls = _collect_urls(args.urls_positional, args.urls, args.file)
    if not urls:
        parser.print_help()
        print("\nError: No URLs provided")
        sys.exit(1)

    batch_note = ""
    if args.next_uncatalogued is not None:
        catalogued = _catalogued_normalized_urls()
        filtered: List[str] = []
        for u in urls:
            if normalize_url(u) not in catalogued:
                filtered.append(u)
                if len(filtered) >= args.next_uncatalogued:
                    break
        urls = filtered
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
    skip_if_exists = bool(args.skip_if_exists) and not bool(args.force)
    print(
        f"  Mode: {'skip if already catalogued' if skip_if_exists else 're-extract and write to DB'}"
    )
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

    results: List[dict] = []
    fallback_flag = bool(args.fallback_on_context_error or args.fallback_model)
    concurrency = max(1, int(args.concurrency))

    if concurrency == 1:
        for i, url in enumerate(urls, 1):
            try:
                res = await _run_one(
                    url,
                    i,
                    skip_if_exists=skip_if_exists,
                    primary_model=args.primary_model,
                    fallback_model=args.fallback_model,
                    fallback_on_context_error=fallback_flag,
                    timeout_seconds=args.timeout_seconds,
                    html_cache_dir=args.html_cache_dir,
                )
                results.append({"url": url, "ok": True, "result": res})
            except Exception as e:
                print(f"\n  ERROR: {e}")
                results.append({"url": url, "ok": False, "error": str(e)})
    else:
        semaphore = asyncio.Semaphore(concurrency)
        result_slots: list[dict | None] = [None] * len(urls)

        async def run_indexed(i: int, url: str) -> None:
            async with semaphore:
                try:
                    res = await _run_one(
                        url,
                        i + 1,
                        skip_if_exists=skip_if_exists,
                        primary_model=args.primary_model,
                        fallback_model=args.fallback_model,
                        fallback_on_context_error=fallback_flag,
                        timeout_seconds=args.timeout_seconds,
                        html_cache_dir=args.html_cache_dir,
                    )
                    result_slots[i] = {"url": url, "ok": True, "result": res}
                except Exception as e:
                    print(f"\n  ERROR: {e}")
                    result_slots[i] = {"url": url, "ok": False, "error": str(e)}

        await asyncio.gather(*(run_indexed(i, u) for i, u in enumerate(urls)))
        results = [r for r in result_slots if r is not None]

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
