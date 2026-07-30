#!/usr/bin/env python3
"""One-off backfill: refresh stale content_pages.status_code and seed redirect
destinations, so the mentions/content inventory stops surfacing 301/404 URLs.

WHY THIS EXISTS
---------------
The catalogue inventory (content_pages) is only as fresh as the last Airtable
crawl. When Forbes moves a URL (e.g. /advisor/credit-cards/best-... ->
/financial-services/best-...-2/) the row keeps its old status_code (often 200 or
NULL), so the exclusion filter (services/exclusions.apply_not_excluded) lets it
through — and it then fails at fetch time as a 301/404, polluting the "to do"
set on every catalogue-remaining run. The mentions batch path now self-heals
each URL as it goes (routes_mentions.heal_url_status), but that only touches URLs
someone actually catalogues. This script proactively heals a whole scope in one
pass so the stale rows never enter a batch in the first place.

WHAT IT DOES (per candidate URL)
--------------------------------
Runs the FREE forbes_status_check (zero ScrapingBee credits) and, reusing the
exact resolver the live pipeline uses (routes_mentions._resolve_redirect_chain,
consent-gateway aware):
  * live 2xx        -> optionally refresh status to 200 (--include-live)
  * 3xx redirect    -> persist the source's real status + canonical (the
                       destination); if the destination is a live 2xx not yet in
                       content_pages, INSERT it (Airtable sync is upsert-only, so
                       this is safe)
  * 404/410 (4xx    -> persist the dead status so the exclusion filter drops it
    except 403)
  * 403 / 0 / 5xx   -> left untouched (anti-bot / transient)

CANDIDATE SET
-------------
By default: rows whose status_code IS NULL or < 300 (i.e. the ones the exclusion
filter currently lets through) within an optional --filter URL substring. These
are exactly the rows that can be silently stale.

NOT wired into daily tasks. Run manually, VPN up (writes go to staging RDS).

Usage (from backend/, venv active):

    # inspect only — no writes — the whole credit-cards folder
    python scripts/database/heal_content_page_status.py --dry-run

    # actually apply
    python scripts/database/heal_content_page_status.py

    # a different scope / trial slice / more workers
    python scripts/database/heal_content_page_status.py --filter /pet-insurance/ --limit 50 --concurrency 6

    # also refresh rows that are already live (rewrites their status_code to 200)
    python scripts/database/heal_content_page_status.py --include-live
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from sqlalchemy import or_, select  # noqa: E402

from app.api.routes_content_beta import _persist_page_http_status  # noqa: E402
from app.api.routes_mentions import (  # noqa: E402
    _REDIRECT_CODES,
    _insert_destination_if_missing,
    _resolve_redirect_chain,
)
from app.crawler.scrape import forbes_status_check  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentPage  # noqa: E402


def build_candidates(url_filter: str) -> list[str]:
    """Distinct content_pages URLs the exclusion filter currently lets through
    (status_code NULL or < 300), narrowed by an optional URL substring."""
    with get_session() as session:
        q = select(ContentPage.url).where(
            or_(ContentPage.status_code.is_(None), ContentPage.status_code < 300)
        )
        if url_filter:
            q = q.where(ContentPage.url.ilike(f"%{url_filter}%"))
        rows = session.execute(q).all()
    seen: set[str] = set()
    out: list[str] = []
    for (u,) in rows:
        key = (u or "").rstrip("/")
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(u)
    return out


async def classify(url: str) -> tuple[str, int, str | None, int | None]:
    """(action, first_status, final_url, final_status) — pure inspection, no
    writes. Mirrors routes_mentions.heal_url_status' decision tree."""
    status, location = await forbes_status_check(url)
    if 200 <= status < 300:
        return "live", status, None, None
    if status in _REDIRECT_CODES and location:
        final_url, final_status = await _resolve_redirect_chain(url, location)
        return "redirected", status, final_url, final_status
    if 400 <= status < 500 and status != 403:
        return "dead", status, None, None
    return "other", status, None, None  # 403 / 0 / 5xx — leave alone


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--filter", default="forbes.com/advisor/credit-cards/",
                    help="URL substring selecting the scope "
                         "(default: forbes.com/advisor/credit-cards/ = US credit-cards)")
    ap.add_argument("--concurrency", type=int, default=6,
                    help="parallel status checks (default: 6)")
    ap.add_argument("--limit", type=int, default=None,
                    help="only process the first N candidate URLs (trial slice)")
    ap.add_argument("--dry-run", action="store_true",
                    help="inspect + report only; make no DB writes")
    ap.add_argument("--include-live", action="store_true",
                    help="also rewrite status_code=200 for rows that are already live")
    args = ap.parse_args()

    candidates = build_candidates(args.filter)
    if args.limit is not None:
        candidates = candidates[: max(0, args.limit)]
    total = len(candidates)
    mode = "DRY-RUN (no writes)" if args.dry_run else "APPLY"
    print(f"[{mode}] {total} candidate rows matching '{args.filter}' "
          f"(status NULL or <300)", flush=True)
    if not total:
        print("Nothing to do.", flush=True)
        return 0

    sem = asyncio.Semaphore(max(1, args.concurrency))
    counts = {"live": 0, "redirected": 0, "dead": 0, "other": 0,
              "persisted": 0, "inserted": 0, "done": 0}
    t_start = time.monotonic()

    async def one(url: str) -> None:
        async with sem:
            action, status, final_url, final_status = await classify(url)
            counts[action] += 1
            note = f"{status}"
            if action == "redirected":
                note = f"{status} -> {final_url} ({final_status})"
                if not args.dry_run:
                    _persist_page_http_status(url, status, canonical_url=final_url)
                    counts["persisted"] += 1
                    if final_status is not None and 200 <= final_status < 300 and final_url:
                        if _insert_destination_if_missing(final_url, final_status):
                            counts["inserted"] += 1
                            note += " [+inventory]"
                elif final_status is not None and 200 <= final_status < 300 and final_url:
                    note += " [would +inventory if new]"
            elif action == "dead":
                if not args.dry_run:
                    _persist_page_http_status(url, status)
                    counts["persisted"] += 1
            elif action == "live" and args.include_live and not args.dry_run:
                _persist_page_http_status(url, status)
                counts["persisted"] += 1

            counts["done"] += 1
            print(f"[{counts['done']:>5}/{total}] {action:<10} {note:<70} {url}",
                  flush=True)

    await asyncio.gather(*(one(u) for u in candidates))

    mins = (time.monotonic() - t_start) / 60
    print(
        f"\nDONE in {mins:.1f} min | live={counts['live']} "
        f"redirected={counts['redirected']} dead={counts['dead']} other={counts['other']} "
        f"| persisted={counts['persisted']} inserted={counts['inserted']}"
        + ("  (dry-run: nothing written)" if args.dry_run else ""),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
