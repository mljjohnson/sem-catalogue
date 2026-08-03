#!/usr/bin/env python3
"""Apply a live productLookup scan onto SEM extracts from the command line.

Same logic as ``POST /sem-api/admin/import-hidden-status`` — this just skips the
upload and the admin auth when you are running against a database you can reach
directly. Consumes the JSON written by ``scan_product_lookup_live.py``.

Dry run (default, read-only):

    $env:PYTHONPATH = "backend"
    backend\\venv\\Scripts\\python.exe backend\\scripts\\apply_hidden_status.py \\
        --file tmp/hidden_status_live.json

Write:

    ... --file tmp/hidden_status_live.json --apply

Whichever mode, the full report lands in --report and the URLs that drifted are
written one-per-line to --recatalogue-out so they can be fed straight back into
a re-catalogue run.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

# Make `app...` importable when run from anywhere.
BACKEND_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BACKEND_DIR.parent
sys.path.insert(0, str(BACKEND_DIR))

# Ensure Settings / secrets bootstrap see backend/.env even if cwd != backend.
os.chdir(BACKEND_DIR)

from app.services.hidden_status_import import apply_hidden_status_file  # noqa: E402

DEFAULT_FILE = "tmp/hidden_status_live.json"
DEFAULT_REPORT = "tmp/hidden_status_report.json"
DEFAULT_RECATALOGUE = "tmp/hidden_status_recatalogue.txt"


def _resolve(p: str) -> Path:
    path = Path(p)
    return path if path.is_absolute() else (REPO_ROOT / p)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", default=DEFAULT_FILE, help=f"Scan JSON (default {DEFAULT_FILE}).")
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write listings[].hidden for clean URLs. Omit for a read-only dry run.",
    )
    parser.add_argument("--report", default=DEFAULT_REPORT)
    parser.add_argument("--recatalogue-out", default=DEFAULT_RECATALOGUE)
    args = parser.parse_args()

    scan_path = _resolve(args.file)
    if not scan_path.exists():
        raise SystemExit(f"Scan file not found: {scan_path}")

    mode = "APPLY (writes to the database)" if args.apply else "DRY RUN (read-only)"
    print(f"Mode: {mode}")
    print(f"Scan file: {scan_path}")

    result = apply_hidden_status_file(scan_path, dry_run=not args.apply)

    verdicts = result.get("verdicts") or {}
    print("")
    print(f"Pages in file: {result.get('pages_in_file')}")
    for verdict in sorted(verdicts, key=lambda k: -verdicts[k]):
        print(f"  {verdict:<17} {verdicts[verdict]}")
    print("")
    if args.apply:
        print(f"Extracts updated:      {result.get('extracts_updated')}")
    else:
        print(f"Extracts to update:    {result.get('extracts_to_update')}")
    print(f"Listing flag changes:  {result.get('listings_flag_changes')}")
    print(f"Needs re-catalogue:    {result.get('needs_recatalogue_count')}")
    print(f"Variant redirects:     {len(result.get('variant_redirect_urls') or [])}")
    print(f"Fetch errors:          {len(result.get('fetch_error_urls') or [])}")

    report_path = _resolve(args.report)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("")
    print(f"Full report: {report_path}")

    urls = result.get("needs_recatalogue_urls") or []
    if urls:
        out_path = _resolve(args.recatalogue_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text("\n".join(urls) + "\n", encoding="utf-8")
        print(f"Re-catalogue list: {out_path} ({len(urls)} URLs)")

    if not args.apply and result.get("extracts_to_update"):
        print("")
        print("Nothing was written. Re-run with --apply to persist.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
