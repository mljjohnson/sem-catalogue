#!/usr/bin/env python3
"""
Fetch HTML for a Forbes URL from S3 (archive) and ScrapingBee (live), then extract
the on-page "Audited & Verified" / publish date from:

  <div ... data-testid="publish-date-root" class="PublishDate-module__...">
    Audited & Verified: Mar 23, 2026, 9:22am
  </div>

Requires: .env with S3_ARCHIVE_BUCKET (+ AWS creds) and SCRAPINGBEE_API_KEY.

Usage (from backend/):
  python scripts/compare_s3_scrapingbee_publish_date.py
  python scripts/compare_s3_scrapingbee_publish_date.py --url "https://www.forbes.com/advisor/l/best-llc-loans/?check=b"
  python scripts/compare_s3_scrapingbee_publish_date.py -v          # DEBUG (element HTML snippets)
  python scripts/compare_s3_scrapingbee_publish_date.py -q          # WARNING only (quiet)

stderr: detailed Loguru logs (default INFO). stdout: human-readable report table.
"""
from __future__ import annotations

import argparse
import asyncio
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from bs4 import BeautifulSoup
from loguru import logger

from app.core.config import settings
from app.crawler.scrape import fetch_html
from app.utils.canonical import normalize_url
from app.utils.s3_utils import fetch_html_from_s3, possible_s3_keys_for_url

# e.g. "Mar 23, 2026, 9:22am" or "Dec 1, 2025, 3:05pm"
_FORBES_PUBLISH_RE = re.compile(
    r"\b([A-Za-z]{3})\s+(\d{1,2}),\s+(\d{4}),\s+(\d{1,2}):(\d{2})(am|pm)\b",
    re.IGNORECASE,
)


def extract_forbes_publish_date_from_html(
    html: Optional[str],
    *,
    source: str = "html",
) -> dict[str, Any]:
    """
    Find Forbes publish / audited date in HTML.
    Prefers [data-testid="publish-date-root"], then class containing PublishDate-module.
    """
    t0 = time.perf_counter()
    out: dict[str, Any] = {
        "found": False,
        "selector": None,
        "raw_text": None,
        "parsed_dt": None,
        "parse_error": None,
    }
    logger.info("[{}] DOM extract: start (html_len={})", source, len(html or ""))

    if not html or len(html) < 500:
        out["parse_error"] = "empty_or_short_html"
        logger.warning(
            "[{}] DOM extract: skip — {} (len={})",
            source,
            out["parse_error"],
            len(html or ""),
        )
        return out

    soup = BeautifulSoup(html, "lxml")
    el = soup.select_one('[data-testid="publish-date-root"]')
    if el:
        out["selector"] = '[data-testid="publish-date-root"]'
        logger.info("[{}] DOM extract: matched {}", source, out["selector"])
    else:
        logger.info("[{}] DOM extract: no [data-testid=publish-date-root], trying PublishDate-module class", source)
        el = soup.select_one('[class*="PublishDate-module"]')
        if el:
            out["selector"] = '[class*="PublishDate-module"]'
            logger.info("[{}] DOM extract: matched {}", source, out["selector"])

    if not el:
        out["parse_error"] = "element_not_found"
        logger.warning("[{}] DOM extract: no publish-date element in HTML", source)
        return out

    raw = el.get_text(" ", strip=True)
    out["raw_text"] = raw
    out["found"] = True
    logger.info("[{}] DOM extract: raw_text len={} text={!r}", source, len(raw), raw[:200] + ("..." if len(raw) > 200 else ""))

    try:
        outer_preview = str(el)[:400]
        logger.debug("[{}] DOM extract: element outer HTML (first 400 chars): {}", source, outer_preview)
    except Exception:
        pass

    m = _FORBES_PUBLISH_RE.search(raw)
    if not m:
        out["parse_error"] = "no_date_pattern_in_text"
        logger.warning(
            "[{}] DOM extract: regex did not match Forbes date pattern in raw_text",
            source,
        )
        return out

    frag = m.group(0)
    logger.info("[{}] DOM extract: regex matched fragment={!r}", source, frag)
    try:
        out["parsed_dt"] = datetime.strptime(frag, "%b %d, %Y, %I:%M%p")
        logger.info("[{}] DOM extract: strptime OK -> {}", source, out["parsed_dt"])
    except ValueError:
        try:
            out["parsed_dt"] = datetime.strptime(frag.title(), "%b %d, %Y, %I:%M%p")
            logger.info("[{}] DOM extract: strptime OK (title case) -> {}", source, out["parsed_dt"])
        except ValueError as e:
            out["parse_error"] = str(e)
            logger.error("[{}] DOM extract: strptime failed for {!r}: {}", source, frag, e)

    elapsed_ms = (time.perf_counter() - t0) * 1000
    logger.info("[{}] DOM extract: done in {:.1f}ms", source, elapsed_ms)
    return out


def _fmt_dt(dt: Optional[datetime]) -> str:
    if dt is None:
        return "(none)"
    return dt.isoformat(sep=" ", timespec="minutes")


async def run(url: str) -> int:
    logger.info("=== compare_s3_scrapingbee_publish_date: start ===")
    logger.info("Input URL: {}", url)

    norm = normalize_url(url)
    logger.info("Normalized URL: {}", norm)
    if norm != url.strip():
        logger.debug("Normalization changed the string (trailing slash / query cleanup).")

    bucket = settings.s3_archive_bucket
    logger.info(
        "Config: S3_ARCHIVE_BUCKET={} | SCRAPINGBEE_API_KEY={}",
        bucket or "(not set)",
        "set" if settings.scrapingbee_api_key else "(not set)",
    )

    keys = possible_s3_keys_for_url(norm)
    logger.info("S3 key candidates for normalized URL ({} total):", len(keys))
    for i, k in enumerate(keys, 1):
        logger.info("  {:2}. s3://{}/{}", i, bucket or "?", k)

    # --- S3 ---
    logger.info("--- Phase: S3 fetch_html_from_s3 ---")
    t_s3 = time.perf_counter()
    html_s3, s3_last_modified = fetch_html_from_s3(norm)
    s3_ms = (time.perf_counter() - t_s3) * 1000
    if html_s3:
        logger.info(
            "S3 fetch: OK | duration_ms={:.1f} | html_bytes={:,} | LastModified={}",
            s3_ms,
            len(html_s3),
            s3_last_modified.isoformat() if s3_last_modified else None,
        )
    else:
        logger.warning("S3 fetch: no HTML returned | duration_ms={:.1f}", s3_ms)

    s3_meta = extract_forbes_publish_date_from_html(html_s3, source="s3")

    # --- ScrapingBee ---
    logger.info("--- Phase: ScrapingBee fetch_html (render_js=True, timeout_s=25) ---")
    html_sb: Optional[str] = None
    sb_status: Optional[int] = None
    sb_resolved: Optional[str] = None
    sb_err: Optional[str] = None
    t_sb = time.perf_counter()
    try:
        sb_status, html_sb, sb_resolved = await fetch_html(norm, render_js=True, timeout_s=25)
        sb_ms = (time.perf_counter() - t_sb) * 1000
        logger.info(
            "ScrapingBee fetch: returned | duration_ms={:.1f} | status={} | resolved_url={} | html_bytes={:,}",
            sb_ms,
            sb_status,
            sb_resolved or norm,
            len(html_sb or ""),
        )
        if sb_status and sb_status >= 400 and html_sb and len(html_sb) > 5000:
            logger.info(
                "ScrapingBee: status is {} but body is large ({} bytes); will still try DOM extract.",
                sb_status,
                len(html_sb),
            )
    except Exception as e:
        sb_ms = (time.perf_counter() - t_sb) * 1000
        sb_err = str(e)
        logger.exception(
            "ScrapingBee fetch: exception after {:.1f}ms | {}",
            sb_ms,
            sb_err,
        )

    # ScrapingBee may report 3xx origin codes while still returning full HTML body
    sb_meta = extract_forbes_publish_date_from_html(html_sb if html_sb else None, source="scrapingbee")
    if sb_err is None and sb_status is not None and sb_status >= 400 and not sb_meta.get("raw_text"):
        sb_meta["parse_error"] = sb_meta.get("parse_error") or f"http_status_{sb_status}"
        logger.warning(
            "ScrapingBee: tagged parse_error={} (no usable body for DOM)",
            sb_meta["parse_error"],
        )

    # --- Report (stdout, stable for piping) ---
    print()
    print("=" * 72)
    print("S3 archive vs ScrapingBee - Forbes publish date in HTML")
    print("=" * 72)
    print(f"Request URL:     {url}")
    print(f"Normalized URL:  {norm}")
    print()

    print("--- S3 (prod-fa-crawler / possible keys) ---")
    if html_s3:
        print(f"  HTML bytes:           {len(html_s3):,}")
        print(f"  Object LastModified:  {_fmt_dt(s3_last_modified)}")
    else:
        print("  HTML:                 (not found in S3)")
        print(f"  Object LastModified:  (n/a)")
    print(f"  DOM selector used:    {s3_meta.get('selector') or '-'}")
    print(f"  Raw publish text:     {s3_meta.get('raw_text') or '-'}")
    print(f"  Parsed date (naive):  {_fmt_dt(s3_meta.get('parsed_dt'))}")
    if s3_meta.get("parse_error") and not s3_meta.get("parsed_dt"):
        print(f"  Note:                 {s3_meta['parse_error']}")

    print()
    print("--- ScrapingBee (live JS render) ---")
    if sb_err:
        print(f"  Error:                {sb_err}")
    else:
        print(f"  HTTP / origin status: {sb_status}")
        print(f"  Resolved URL:         {sb_resolved or norm}")
        print(f"  HTML bytes:           {len(html_sb or ''):,}")
    print(f"  DOM selector used:    {sb_meta.get('selector') or '-'}")
    print(f"  Raw publish text:     {sb_meta.get('raw_text') or '-'}")
    print(f"  Parsed date (naive):  {_fmt_dt(sb_meta.get('parsed_dt'))}")
    if sb_meta.get("parse_error") and not sb_meta.get("parsed_dt"):
        print(f"  Note:                 {sb_meta['parse_error']}")

    print()
    print("--- Comparison ---")
    d_s3 = s3_meta.get("parsed_dt")
    d_sb = sb_meta.get("parsed_dt")
    if d_s3 and d_sb:
        if d_s3 == d_sb:
            print("  In-page parsed dates match.")
        else:
            print(f"  In-page dates differ: S3 HTML={d_s3} vs live={d_sb}")
    elif d_s3 or d_sb:
        print("  Only one side had a parsable in-page date (see above).")
    else:
        print("  Could not parse in-page date on one or both sides.")

    if s3_last_modified and d_sb:
        print(f"  S3 object LastModified vs live HTML date: {s3_last_modified} vs {d_sb}")

    print("=" * 72)

    logger.info("--- Summary (same as stdout) ---")
    logger.info("S3: html={} | object_lm={} | parsed_in_page={}", bool(html_s3), s3_last_modified, d_s3)
    logger.info(
        "ScrapingBee: status={} | err={} | parsed_in_page={}",
        sb_status,
        sb_err,
        d_sb,
    )
    logger.info("=== compare_s3_scrapingbee_publish_date: end ===")
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description="Compare S3 vs ScrapingBee HTML and Forbes publish date")
    p.add_argument(
        "--url",
        default="https://www.forbes.com/advisor/l/best-llc-loans/?check=b",
        help="Forbes advisor URL (default: best-llc-loans ?check=b)",
    )
    p.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Loguru DEBUG (element HTML snippets, normalization hints)",
    )
    p.add_argument(
        "--quiet",
        "-q",
        action="store_true",
        help="Loguru WARNING only (suppress detailed INFO logs)",
    )
    args = p.parse_args()

    if args.quiet and args.verbose:
        print("Use only one of --quiet or --verbose", file=sys.stderr)
        return 2

    logger.remove()
    if args.quiet:
        log_level = "WARNING"
    elif args.verbose:
        log_level = "DEBUG"
    else:
        log_level = "INFO"
    logger.add(
        sys.stderr,
        level=log_level,
        format="<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
    )
    logger.info("Log level: {}", log_level)

    return asyncio.run(run(args.url))


if __name__ == "__main__":
    raise SystemExit(main())
