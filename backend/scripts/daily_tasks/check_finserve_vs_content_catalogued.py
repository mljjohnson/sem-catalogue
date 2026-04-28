#!/usr/bin/env python3
"""
Compare Finserve source URLs to content_pages rows with catalogued=1,
using the same load + normalization logic as the content batch
(see content_catalogue_batch.collect_urls_from_file, catalogued_normalized_urls, normalize_url).

Usage (from repo backend/):
  python scripts/daily_tasks/check_finserve_vs_content_catalogued.py
  python scripts/daily_tasks/check_finserve_vs_content_catalogued.py --file "path/to/Working Finserve URLs - Sheet2.xlsx"

Exit 1 if the Finserve file is missing; otherwise 0. Prints summary to stdout.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

# backend on path
_backend = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_backend))

from app.utils.canonical import normalize_url

from scripts.daily_tasks.content_catalogue_batch import (
    catalogued_normalized_urls,
    collect_urls_from_file,
    default_content_catalogue_input_path,
)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--file",
        "-f",
        help="Finserve .xlsx / .xls / .csv (default: CONTENT_CATALOGUE_FILE or data/Working Finserve…)",
    )
    p.add_argument(
        "--max-missing-print",
        type=int,
        default=30,
        help="Print at most this many Finserve URLs not yet catalogued (0 = none). Default: 30",
    )
    args = p.parse_args()

    src = (args.file or "").strip() or os.environ.get("CONTENT_CATALOGUE_FILE", "").strip()
    if not src:
        src = default_content_catalogue_input_path()

    if not src or not Path(src).is_file():
        print("ERROR: No Finserve input file found.")
        print("  Set --file, or CONTENT_CATALOGUE_FILE, or add scripts/daily_tasks/data/Working Finserve URLs - Sheet2.xlsx|.csv")
        print(f"  Resolved path: {src!r}")
        sys.exit(1)

    finserve_raw = collect_urls_from_file(file_path=src)
    # Normalized Finserve set (dedupe by normalized form; batch dedupes raw then filters by norm)
    finserve_by_norm: dict[str, str] = {}
    for u in finserve_raw:
        n = normalize_url(u)
        if n not in finserve_by_norm:
            finserve_by_norm[n] = u

    finserve_norm_set = set(finserve_by_norm.keys())
    db_catalogued = catalogued_normalized_urls()

    in_both = finserve_norm_set & db_catalogued
    missing = finserve_norm_set - db_catalogued
    in_db_not_in_file = db_catalogued - finserve_norm_set

    print("=" * 72)
    print("Finserve vs content_pages (catalogued=1)")
    print("=" * 72)
    print(f"Source file: {src}")
    print(f"Finserve rows (after collect_urls_from_file dedupe): {len(finserve_raw)}")
    print(f"Finserve unique normalized URLs:                {len(finserve_norm_set)}")
    print(f"DB distinct normalized URLs (catalogued=1):   {len(db_catalogued)}")
    print()
    print(f"Finserve URLs also catalogued in DB:          {len(in_both)}")
    print(f"Finserve URLs NOT catalogued (norm not in DB): {len(missing)}")
    print(f"DB catalogued URLs not in this Finserve file:  {len(in_db_not_in_file)}")
    print("=" * 72)

    lim = args.max_missing_print
    if lim > 0 and missing:
        print(f"\nSample Finserve URLs not catalogued (up to {lim}, file order):")
        listed_norms: set[str] = set()
        for u in finserve_raw:
            if len(listed_norms) >= lim:
                break
            n = normalize_url(u)
            if n in missing and n not in listed_norms:
                print(f"  {u}")
                listed_norms.add(n)
        if len(missing) > len(listed_norms):
            print(f"  ... and {len(missing) - len(listed_norms)} more unique normalized URL(s)")


if __name__ == "__main__":
    main()
