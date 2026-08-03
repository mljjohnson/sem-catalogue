#!/usr/bin/env python3
"""Scan Airtable SEM URLs live via ScrapingBee and dump their productLookup state.

Produces the HTML-truth JSON consumed by
``POST /sem-api/admin/import-hidden-status``. The output contains ONLY what the
page itself says (products + hideProduct flags) — no database identifiers — so
the same file can be applied to staging and production.

Extraction is fully deterministic (``parse_product_lookup``): the hideProduct
boolean is stated outright in the page's embedded JSON, so there is no LLM call
and no inference anywhere in this path.

Usage (from repo root, VPN up, SCRAPINGBEE_API_KEY + AIRTABLE_PAT set):

    $env:PYTHONPATH = "backend"
    backend\\venv\\Scripts\\python.exe backend\\scripts\\scan_product_lookup_live.py --limit 100

    # full run
    ... --out tmp/hidden_status_live.json

Re-running with the same --out resumes: URLs already present in the file are
skipped unless --no-resume is passed. Live fetches are slow (~25-35s each), so
a full ~2k-URL run takes roughly 1.5-2 hours at the default concurrency.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Make `app...` importable when run from anywhere.
BACKEND_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BACKEND_DIR.parent
sys.path.insert(0, str(BACKEND_DIR))

# Ensure Settings / secrets bootstrap see backend/.env even if cwd != backend.
os.chdir(BACKEND_DIR)

from app.crawler.scrape import _fetch_html_scrapingbee  # noqa: E402
from app.utils.canonical import normalize_url  # noqa: E402
from app.utils.item_id_extract import parse_product_lookup  # noqa: E402

# Matches the daily SEM cataloguer, which already runs ScrapingBee at this rate.
DEFAULT_CONCURRENCY = 10
DEFAULT_OUT = "tmp/hidden_status_live.json"


def collect_airtable_urls() -> list[str]:
    """Landing pages + CMS variant URLs from Airtable, deduped, order preserved."""
    from app.services.airtable import airtable_service  # noqa: PLC0415

    if airtable_service is None:
        raise SystemExit("AIRTABLE_PAT not configured — cannot read the URL list.")

    records = airtable_service.fetch_all_records()
    seen: set[str] = set()
    urls: list[str] = []
    for rec in records:
        candidates = [rec.get("landing_page")]
        if rec.get("new_cms_variant"):
            candidates.append(rec.get("new_cms_url"))
        for raw in candidates:
            url = (raw or "").strip()
            if not url:
                continue
            try:
                key = normalize_url(url)
            except Exception:  # noqa: BLE001
                key = url
            if key in seen:
                continue
            seen.add(key)
            urls.append(url)
    return urls


async def scan_one(url: str, sem: asyncio.Semaphore) -> dict[str, Any]:
    """Fetch one URL live and parse its productLookup payload."""
    row: dict[str, Any] = {
        "url": url,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "http_status": None,
        "resolved_url": None,
        "payload_found": False,
        "total_products": 0,
        "products": [],
        "error": None,
    }
    async with sem:
        try:
            status, html, resolved = await _fetch_html_scrapingbee(url, render_js=True)
        except Exception as e:  # noqa: BLE001
            row["error"] = f"{type(e).__name__}: {e}"
            return row

    row["http_status"] = status
    row["resolved_url"] = resolved
    if not html:
        row["error"] = row["error"] or f"empty body (HTTP {status})"
        return row

    products = parse_product_lookup(html)
    row["payload_found"] = bool(products)
    row["total_products"] = len(products)
    row["products"] = products
    return row


def load_existing(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        blob = json.loads(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return []
    pages = blob.get("pages")
    return pages if isinstance(pages, list) else []


def write_out(path: Path, pages: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": "scrapingbee",
        "page_count": len(pages),
        "pages": pages,
    }
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def _resolve(p: str) -> Path:
    """Resolve a CLI path against the repo root, not the backend/ cwd we chdir'd to."""
    path = Path(p)
    return path if path.is_absolute() else (REPO_ROOT / p)


async def main_async(args: argparse.Namespace) -> int:
    out_path = _resolve(args.out)

    existing = [] if args.no_resume else load_existing(out_path)
    done: set[str] = set()
    for row in existing:
        try:
            done.add(normalize_url(row.get("url") or ""))
        except Exception:  # noqa: BLE001
            done.add(row.get("url") or "")

    if args.urls_file:
        src = _resolve(args.urls_file)
        urls = [ln.strip() for ln in src.read_text(encoding="utf-8").splitlines() if ln.strip()]
        print(f"Loaded {len(urls)} URLs from {src}")
    else:
        print("Fetching URL list from Airtable...")
        urls = collect_airtable_urls()
        print(f"Airtable returned {len(urls)} unique URLs")

    pending: list[str] = []
    for url in urls:
        try:
            key = normalize_url(url)
        except Exception:  # noqa: BLE001
            key = url
        if key not in done:
            pending.append(url)

    if args.limit:
        pending = pending[: args.limit]

    print(
        f"To scan: {len(pending)} "
        f"(already in {out_path.name}: {len(existing)}, concurrency: {args.concurrency})"
    )
    if not pending:
        return 0

    sem = asyncio.Semaphore(max(1, args.concurrency))
    results = list(existing)
    started = time.perf_counter()
    completed = 0

    tasks = [asyncio.create_task(scan_one(u, sem)) for u in pending]
    for coro in asyncio.as_completed(tasks):
        row = await coro
        results.append(row)
        completed += 1
        if completed % 10 == 0 or completed == len(pending):
            elapsed = time.perf_counter() - started
            rate = completed / elapsed if elapsed else 0
            remaining = (len(pending) - completed) / rate if rate else 0
            print(
                f"  {completed}/{len(pending)} done "
                f"({elapsed / 60:.1f}m elapsed, ~{remaining / 60:.1f}m left)",
                flush=True,
            )
            # Checkpoint so a crash or Ctrl+C keeps the work already paid for.
            write_out(out_path, results)

    write_out(out_path, results)

    scanned = results[len(existing):]
    with_payload = sum(1 for r in scanned if r.get("payload_found"))
    exceptions = sum(1 for r in scanned if r.get("error"))
    # ScrapingBee hands back the origin's 404 BODY, so `error` stays unset on a
    # dead URL. Counting only `error` would report "0 errors" for a run where
    # every other page 404'd — count the status code instead.
    non_200 = [r for r in scanned if r.get("http_status") not in (200, None)]
    empty_payload = [
        r for r in scanned if r.get("http_status") == 200 and not r.get("payload_found")
    ]
    redirected = sum(
        1
        for r in scanned
        if r.get("resolved_url") and r.get("resolved_url") != r.get("url")
    )
    print("")
    print(f"Wrote {out_path} ({len(results)} pages total)")
    print(f"  this run: {len(scanned)} scanned")
    print(f"  productLookup payload found:       {with_payload}")
    print(f"  200 but no productLookup payload:  {len(empty_payload)}")
    print(f"  non-200 (dead URL / redirect gone): {len(non_200)}")
    print(f"  redirected (possible A/B variant): {redirected}")
    print(f"  fetch exceptions:                  {exceptions}")
    if non_200:
        by_status: dict[Any, int] = {}
        for r in non_200:
            by_status[r.get("http_status")] = by_status.get(r.get("http_status"), 0) + 1
        print(f"  non-200 breakdown: {by_status}")
        for r in non_200[:5]:
            print(f"    {r.get('http_status')} {r.get('url')}")
        if len(non_200) > 5:
            print(f"    ... {len(non_200) - 5} more (full list is in {out_path.name})")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=0, help="Scan at most N URLs (0 = all).")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    parser.add_argument("--out", default=DEFAULT_OUT, help=f"Output JSON (default {DEFAULT_OUT}).")
    parser.add_argument(
        "--urls-file",
        default=None,
        help="Newline-delimited URL file to scan instead of reading Airtable.",
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Ignore URLs already present in --out and rescan everything.",
    )
    args = parser.parse_args()
    return asyncio.run(main_async(args))


if __name__ == "__main__":
    raise SystemExit(main())
