#!/usr/bin/env python3
"""POST a catch-up CSV to prod/staging so C1 picks URLs up on the next daily run.

Reads the CSV from crawler_stale_vs_content_catalogue.py and calls:

  POST {base}/content-api/admin/queue-crawler-recatalogue

Usage:
  cd backend
  python scripts/post_content_catchup_csv.py \\
    --csv data/exports/content_catchup_stale_2026-07-27.csv \\
    --base-url https://YOUR-PROD-HOST/sem-api \\
    --dry-run

  # apply (omit --dry-run):
  python scripts/post_content_catchup_csv.py \\
    --csv data/exports/content_catchup_stale_2026-07-27.csv \\
    --base-url https://YOUR-PROD-HOST/sem-api
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

import requests


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--csv", type=Path, required=True)
    p.add_argument(
        "--base-url",
        required=True,
        help="API base including /sem-api, e.g. https://host/sem-api",
    )
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--chunk", type=int, default=200, help="URLs per POST (default 200)")
    p.add_argument(
        "--cookie",
        default="",
        help="Optional Cookie header if the API requires login (id_token=...)",
    )
    args = p.parse_args()

    urls: list[str] = []
    with args.csv.open(encoding="utf-8") as f:
        for row in csv.DictReader(f):
            u = (row.get("url") or "").strip()
            if u:
                urls.append(u)
    urls = list(dict.fromkeys(urls))
    print(f"Loaded {len(urls)} URLs from {args.csv}", flush=True)

    endpoint = args.base_url.rstrip("/") + "/content-api/admin/queue-crawler-recatalogue"
    headers = {"Content-Type": "application/json"}
    if args.cookie:
        headers["Cookie"] = args.cookie

    total_queued = 0
    for i in range(0, len(urls), args.chunk):
        chunk = urls[i : i + args.chunk]
        body = {"urls": chunk, "dry_run": bool(args.dry_run)}
        print(f"POST {endpoint}  urls={len(chunk)} dry_run={args.dry_run}", flush=True)
        r = requests.post(endpoint, headers=headers, json=body, timeout=120)
        if r.status_code >= 400:
            print(f"ERROR {r.status_code}: {r.text[:500]}", file=sys.stderr)
            return 1
        data = r.json()
        print(json.dumps({k: data[k] for k in data if k != "runs"}, indent=2))
        total_queued += int(data.get("queued") or data.get("would_queue") or 0)

    print(f"Done. queued/would_queue total this session: {total_queued}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
