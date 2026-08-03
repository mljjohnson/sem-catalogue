#!/usr/bin/env python3
"""CLI for queueing a batch of Airtable SEM URLs for re-cataloguing.

Thin wrapper over app.services.sem_recatalogue_batch, which the
POST /sem-api/admin/mark-sem-recatalogue-batch endpoint also uses — read that
module for how a batch is selected and why. Use this when you want the batch
written to a file, or when the API isn't running.

All path arguments resolve against the repo root, not the cwd.

Dry run (default, read-only):

    $env:PYTHONPATH = "backend"
    backend\\venv\\Scripts\\python.exe backend\\scripts\\mark_sem_recatalogue_batch.py \\
        --limit 1000 \\
        --exclude-dead-from tmp/hidden_status_live.json,tmp/hidden_status_forbes.json \\
        --out tmp/sem_batch_01.txt

Apply:

    ... --limit 1000 --exclude-dead-from ... --out tmp/sem_batch_01.txt --apply
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BACKEND_DIR.parent
sys.path.insert(0, str(BACKEND_DIR))

# Settings / secrets bootstrap expects backend/.env on the cwd.
os.chdir(BACKEND_DIR)

from app.services.sem_recatalogue_batch import (  # noqa: E402
    LIVE_STATUS,
    mark_recatalogue_batch,
)


def _resolve(p: str) -> Path:
    path = Path(p)
    return path if path.is_absolute() else (REPO_ROOT / p)


def load_dead_from_scans(paths: list[str]) -> list[str]:
    """URLs a live scan found dead (non-200), for the exclude list."""
    dead: list[str] = []
    for raw in paths:
        p = _resolve(raw)
        if not p.exists():
            print(f"  warning: scan file not found, ignoring: {p}")
            continue
        blob = json.loads(p.read_text(encoding="utf-8"))
        pages = blob.get("pages") if isinstance(blob, dict) else blob
        found = [
            page.get("url") or ""
            for page in pages or []
            if page.get("http_status") not in LIVE_STATUS
        ]
        dead.extend(u for u in found if u)
        print(f"  {p.name}: {len(found)} dead URLs")
    return dead


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=1000, help="Batch size (default 1000).")
    parser.add_argument(
        "--apply", action="store_true", help="Insert the rows. Omit for a read-only dry run."
    )
    parser.add_argument(
        "--exclude-dead-from",
        default="",
        help="Comma-separated scan JSON files; their non-200 URLs are skipped.",
    )
    parser.add_argument("--domain", default=None, help="Only consider URLs containing this string.")
    parser.add_argument("--out", default=None, help="Write this batch's URLs here.")
    parser.add_argument(
        "--order",
        choices=("stale", "airtable"),
        default="stale",
        help="stale = oldest extract first (default); airtable = Airtable order.",
    )
    args = parser.parse_args()

    print(f"Mode: {'APPLY (inserts rows)' if args.apply else 'DRY RUN (read-only)'}")

    scan_files = [s.strip() for s in args.exclude_dead_from.split(",") if s.strip()]
    exclude_urls: list[str] = []
    if scan_files:
        print("Loading known-dead URLs from scans:")
        exclude_urls = load_dead_from_scans(scan_files)

    print("Reading Airtable + inventory state...")
    result = mark_recatalogue_batch(
        limit=args.limit,
        apply=args.apply,
        domain=args.domain,
        order=args.order,
        exclude_urls=exclude_urls,
    )

    batch = result["urls"]
    print("")
    print(f"Airtable URLs: {result['airtable_urls']}")
    print(f"Eligible for re-catalogue: {result['eligible']}")
    for reason, n in result["skipped"].items():
        print(f"  skipped {reason:<18} {n}")
    print("")
    print(
        f"This batch: {result['batch_size']} URLs"
        + (" (oldest extracts first)" if args.order == "stale" else "")
    )
    for item in result["preview"]:
        stamp = item["last_extract"] or "no extract"
        print(f"   {stamp:<12} {item['url'].replace('https://www.', '')[:70]}")
    if result["batch_size"] > len(result["preview"]):
        print(f"   ... {result['batch_size'] - len(result['preview'])} more")
    print(f"Left for later batches: {result['remaining_after_batch']}")

    if args.out:
        out_path = _resolve(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text("\n".join(batch) + "\n", encoding="utf-8")
        print(f"\nBatch list: {out_path}")

    if not args.apply:
        print("\nNothing written. Re-run with --apply to queue this batch.")
        return 0

    print("")
    print(f"Queued {result['marked']} URLs with catalogued=0, status_code=0.")
    print("The next daily run (phase B1) will drain them at concurrency 10.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
