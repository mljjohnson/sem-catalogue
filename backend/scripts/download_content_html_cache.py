#!/usr/bin/env python3
"""
Download raw HTML for content-catalogue URLs into a local folder for reuse.

Uses the same fetch path as cataloguing: S3 archive (if available) then ScrapingBee
(see app.crawler.scrape.fetch_html). Files are named {page_id}.html where page_id is
sha256(normalize_url) — same key as process_content_url(..., html_cache_dir=...).

Usage:
  python scripts/download_content_html_cache.py --file path/to/urls.xlsx --out-dir data/html_cache
  python scripts/download_content_html_cache.py --file urls.txt --concurrency 10 --skip-existing
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
from pathlib import Path
from typing import List

backend_dir = Path(__file__).parent.parent
sys.path.insert(0, str(backend_dir))

from app.crawler.scrape import fetch_html
from app.utils.canonical import normalize_url, page_id_from_canonical

MIN_BYTES = 1000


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


def collect_urls(file_path: str | None) -> List[str]:
    if not file_path:
        return []
    fp = Path(file_path)
    if not fp.exists():
        raise FileNotFoundError(file_path)
    urls: List[str] = []
    if fp.suffix.lower() == ".csv":
        with fp.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if not row:
                    continue
                raw = row.get("URL") or row.get("url") or row.get("Url") or next(iter(row.values()), "")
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
    seen = set()
    deduped: List[str] = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            deduped.append(u)
    return deduped


async def download_one(
    url: str,
    out_dir: Path,
    skip_existing: bool,
) -> dict:
    u = normalize_url(url.strip()) if url.startswith("http") else normalize_url("https://" + url.strip())
    pid = page_id_from_canonical(u)
    path = out_dir / f"{pid}.html"
    if skip_existing and path.is_file() and path.stat().st_size >= MIN_BYTES:
        return {"url": u, "page_id": pid, "path": str(path), "skipped": True, "bytes": path.stat().st_size}

    html_status, html, resolved_url = await fetch_html(u, render_js=True)
    if html_status == 599:
        return {"url": u, "page_id": pid, "error": "fetch 599", "skipped": False}
    if html_status >= 400 or len(html or "") < MIN_BYTES:
        html_status2, html2, resolved_url2 = await fetch_html(u, render_js=False)
        if html_status2 != 599 and html_status2 < 400 and len(html2 or "") > len(html or ""):
            html_status, html, resolved_url = html_status2, html2, resolved_url2

    if html_status >= 400 or len(html or "") < MIN_BYTES:
        return {
            "url": u,
            "page_id": pid,
            "error": f"http={html_status} bytes={len(html or '')}",
            "skipped": False,
        }

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(html or "", encoding="utf-8", errors="replace")
    return {
        "url": u,
        "page_id": pid,
        "path": str(path),
        "status": html_status,
        "bytes": len(html or ""),
        "resolved_url": resolved_url,
        "skipped": False,
    }


async def main_async(args: argparse.Namespace) -> int:
    urls = collect_urls(args.file)
    if not urls:
        print("No URLs (use --file)", file=sys.stderr)
        return 1

    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = out_dir / "manifest.jsonl"

    print(f"URLs: {len(urls)} | out: {out_dir} | concurrency={args.concurrency} | skip_existing={args.skip_existing}")

    sem = asyncio.Semaphore(max(1, int(args.concurrency)))
    lock = asyncio.Lock()
    results: List[dict] = []

    async def run(u: str) -> None:
        async with sem:
            r = await download_one(u, out_dir, args.skip_existing)
            async with lock:
                results.append(r)
            status = "SKIP" if r.get("skipped") else ("OK" if r.get("bytes") else "FAIL")
            disp = (r.get("url") or u)[:90]
            extra = r.get("bytes", r.get("error", ""))
            print(f"  [{status}] {disp} | {extra}")

    await asyncio.gather(*(run(u) for u in urls))

    with manifest_path.open("w", encoding="utf-8") as mf:
        for r in results:
            mf.write(json.dumps(r, ensure_ascii=False) + "\n")

    ok = sum(1 for r in results if r.get("bytes") and not r.get("skipped"))
    skipped = sum(1 for r in results if r.get("skipped"))
    failed = len(results) - ok - skipped
    print(f"\nDone. written={ok} skipped_existing={skipped} failed={failed}")
    print(f"Manifest: {manifest_path}")
    print(f"\nUse with cataloguing:\n  python scripts/test_daily_tasks_content_manual.py --file ... --html-cache-dir \"{out_dir}\" ...")
    return 0 if failed == 0 else 1


def main() -> None:
    p = argparse.ArgumentParser(description="Download HTML to local cache (S3 then ScrapingBee).")
    p.add_argument("--file", required=True, help="Excel (Visit column), CSV, or TXT of URLs")
    p.add_argument(
        "--out-dir",
        default=str(backend_dir / "data" / "html_cache"),
        help="Directory for {page_id}.html (default: backend/data/html_cache)",
    )
    p.add_argument("--concurrency", type=int, default=10)
    p.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip fetch if {page_id}.html exists and is large enough",
    )
    args = p.parse_args()
    raise SystemExit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
