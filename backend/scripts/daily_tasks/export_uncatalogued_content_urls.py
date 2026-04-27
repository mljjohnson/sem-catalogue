#!/usr/bin/env python3
"""
Build a CSV of content URLs that are not yet content_pages.catalogued=1, using the same
Finserve source as task 7.

  python scripts/daily_tasks/export_uncatalogued_content_urls.py
  python scripts/daily_tasks/export_uncatalogued_content_urls.py --input /path/to/Sheet2.csv
  python scripts/daily_tasks/export_uncatalogued_content_urls.py --output /tmp/queue.csv

Set ``CONTENT_CATALOGUE_FILE`` or use the default under ``scripts/daily_tasks/data/``.
"""
import argparse
import os
import sys

backend_dir = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.abspath(backend_dir))

from pathlib import Path

from scripts.daily_tasks.content_catalogue_batch import (
    build_uncatalogued_queue_from_source,
    default_content_catalogue_input_path,
    write_content_uncatalogued_queue_csv,
    default_content_queue_csv_path,
)


def main() -> int:
    p = argparse.ArgumentParser(description="Export uncatalogued content URLs to a Visit-only CSV")
    p.add_argument(
        "--input",
        type=str,
        default=None,
        help="Finserve .xlsx / .csv. Default: CONTENT_CATALOGUE_FILE or data/Working Finserve…",
    )
    p.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output CSV path. Default: scripts/daily_tasks/data/content_queue_uncatalogued.csv",
    )
    args = p.parse_args()
    src = args.input or default_content_catalogue_input_path()
    if not src or not Path(src).is_file():
        print("ERROR: No input file. Set --input or CONTENT_CATALOGUE_FILE, or add data/Working Finserve…", file=sys.stderr)
        return 1
    out_path = Path(args.output) if args.output else default_content_queue_csv_path()
    urls = build_uncatalogued_queue_from_source(src)
    write_content_uncatalogued_queue_csv(urls, out_path)
    print(f"Wrote {len(urls)} URL(s) to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
