#!/usr/bin/env python3
"""
Check archived HTML from S3 for a given URL.

Usage:
  python scripts/check_s3_html_lookup.py --url "https://www.forbes.com/advisor/legal/auto-accident/best-truck-accident-lawyers-anaheim-ca" --needle "Chaikin, Sherman, Cammarata & Siegel, P.C."

Optional save:
  python scripts/check_s3_html_lookup.py --url "..." --save
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from app.utils.canonical import normalize_url, page_id_from_canonical
from app.utils.s3_utils import fetch_html_from_s3


def main() -> int:
    parser = argparse.ArgumentParser(description="Check S3 archived HTML for a URL.")
    parser.add_argument("--url", required=True, help="Full URL to check in S3 archive.")
    parser.add_argument(
        "--needle",
        default="",
        help="Optional exact text to search for in HTML.",
    )
    parser.add_argument(
        "--token",
        default="chaikin",
        help="Optional lowercase token search (default: chaikin).",
    )
    parser.add_argument(
        "--save",
        action="store_true",
        help="Save fetched HTML to backend/data/html_cache/{page_id}.html",
    )
    args = parser.parse_args()

    url = normalize_url(args.url)
    html, last_modified = fetch_html_from_s3(url)

    print(f"s3_hit: {bool(html)}")
    print(f"bytes: {len(html or '')}")
    print(f"last_modified: {last_modified}")

    if not html:
        print("No HTML returned from S3.")
        return 1

    if args.needle:
        print(f"contains_exact_needle: {args.needle in html}")

    token = (args.token or "").strip().lower()
    if token:
        lower_html = html.lower()
        print(f"contains_token_{token}: {token in lower_html}")
        idx = lower_html.find(token)
        print(f"token_index_{token}: {idx}")
        if idx != -1:
            start = max(0, idx - 220)
            end = min(len(html), idx + 340)
            print("\n--- snippet ---")
            print(html[start:end])
            print("--- end snippet ---\n")

    if args.save:
        pid = page_id_from_canonical(url)
        out = Path("data") / "html_cache" / f"{pid}.html"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(html, encoding="utf-8", errors="ignore")
        print(f"saved_to: {out.resolve()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
