#!/usr/bin/env python3
"""
Download HTML from S3 for all unique URLs in page_ai_extracts.

Usage:
  cd backend
  python scripts/download_html_page_extracts.py              # download all
  python scripts/download_html_page_extracts.py --limit 50   # first 50 only
  python scripts/download_html_page_extracts.py --resume      # skip already-downloaded (resume after token expiry)

Saves to data/html_downloads/ with safe filenames and url_to_filename.json mapping.
--resume: skip URLs that already have a local file (continue from where you left off).
"""
import argparse
import json
from pathlib import Path
from urllib.parse import urlparse

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

from loguru import logger

from app.models.db import get_session
from app.utils.s3_utils import fetch_html_from_s3


def make_safe_filename(url: str) -> str:
    """Create a safe filename from a URL."""
    parsed = urlparse(url)
    domain = parsed.netloc.replace(".", "_")
    path = parsed.path.strip("/").replace("/", "_") or "root"
    query = parsed.query
    if query:
        safe_query = query.replace("=", "_").replace("&", "_").replace(":", "_")
        filename = f"{domain}_{path}_{safe_query}.html"
    else:
        filename = f"{domain}_{path}.html"
    if len(filename) > 200:
        filename = filename[:200] + ".html"
    return filename


def main() -> None:
    p = argparse.ArgumentParser(description="Download HTML from S3 for unique URLs in page_ai_extracts")
    p.add_argument("--limit", type=int, default=None, help="Max URLs to process (default: all)")
    p.add_argument("--resume", action="store_true", help="Skip URLs that already have a local file (resume after token expiry)")
    args = p.parse_args()

    with get_session() as session:
        # Get unique URLs from page_ai_extracts
        from sqlalchemy import text
        stmt = text("SELECT DISTINCT url FROM page_ai_extracts ORDER BY url")
        rows = session.execute(stmt).fetchall()
        urls = [r[0] for r in rows if r[0]]

    total = len(urls)
    if args.limit:
        urls = urls[: args.limit]
        print(f"Limiting to first {len(urls)} of {total} unique URLs\n")
    else:
        print(f"Found {total} unique URLs in page_ai_extracts\n")

    output_dir = backend_dir / "data" / "html_downloads"
    output_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 80)
    print(" DOWNLOAD HTML FROM S3 (page_ai_extracts URLs)")
    print("=" * 80)
    print(f"Output: {output_dir}\n")

    downloaded = 0
    skipped = 0  # already on disk (resume)
    not_found = 0
    errors = 0
    url_to_filename = {}

    for idx, url in enumerate(urls, 1):
        filename = make_safe_filename(url)
        filepath = output_dir / filename

        if args.resume and filepath.exists():
            skipped += 1
            url_to_filename[url] = filename
            if idx % 20 == 0 or idx == len(urls):
                print(f"  Progress: {idx}/{len(urls)} | ✓ {downloaded} | ⏭ {skipped} skip | ✗ {not_found} S3 | ⚠ {errors} err")
            continue

        html, _ = fetch_html_from_s3(url)

        if not html:
            not_found += 1
            if idx <= 5 or idx % 50 == 0 or idx == len(urls):
                logger.debug(f"No S3 HTML: {url[:70]}...")
            continue

        try:
            filepath.write_text(html, encoding="utf-8")
            downloaded += 1
            url_to_filename[url] = filename
        except Exception as e:
            errors += 1
            logger.warning(f"Write error {url[:50]}: {e}")

        if idx % 20 == 0 or idx == len(urls):
            skip_str = f" | ⏭ {skipped} skip" if skipped else ""
            print(f"  Progress: {idx}/{len(urls)} | ✓ {downloaded}{skip_str} | ✗ {not_found} S3 | ⚠ {errors} err")

    # Ensure mapping includes any files on disk (from this run or previous partial runs)
    for url in urls:
        fp = output_dir / make_safe_filename(url)
        if fp.exists() and url not in url_to_filename:
            url_to_filename[url] = fp.name

    # Save mapping
    mapping_file = output_dir / "url_to_filename.json"
    mapping_file.write_text(json.dumps(url_to_filename, indent=2), encoding="utf-8")

    print("\n" + "=" * 80)
    print(" SUMMARY")
    print("=" * 80)
    print(f"  Downloaded: {downloaded}")
    if args.resume:
        print(f"  Skipped (already on disk): {skipped}")
    print(f"  Not found in S3: {not_found}")
    print(f"  Errors: {errors}")
    print(f"  Output: {output_dir}")
    print(f"  Mapping: {mapping_file}")
    print("=" * 80)


if __name__ == "__main__":
    main()
