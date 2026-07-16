"""Re-check the live HTTP status of catalogued content pages.

Why this exists (hurricane-erin bug, 2026-07-15):
    /d/hurricane-erin-emergency-hysa-2025/ 301s to the best-HYSA hub, yet it
    sat in the catalogue with status_code=200 and a run full of the TARGET
    page's cards. Nothing in the system ever re-checks a page's HTTP status
    after it's been catalogued — the daily tasks only re-queue content-changed
    URLs — so a page that starts redirecting AFTER cataloguing stays visible
    forever with another page's data.

This script sweeps content_pages rows that currently look alive
(status_code not in the auto-excluded set) and re-checks each one's first-hop
status via the free whitelisted-UA check (no ScrapingBee credits). Pages that
now 3xx/404 are reported and, with --apply, written back to
content_pages.status_code so the built-in auto-exclusion hides them.

Usage (from backend/):
    ../.venv/bin/python scripts/recheck_page_status.py            # dry run, full sweep
    ../.venv/bin/python scripts/recheck_page_status.py --limit 200
    ../.venv/bin/python scripts/recheck_page_status.py --apply    # persist changes

Notes:
- ?check=b CMS-variant URLs are skipped (pre-check unreliable for those).
- Status 0 (network failure / rate limit) is retried once, then left
  UNCHANGED — inconclusive evidence never overwrites a stored status.
- forbes_status_check has an internal semaphore of 3 to stay under Forbes'
  per-IP burst threshold; a full ~18k sweep takes roughly 30-45 min.
- Idempotent; safe to re-run.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import httpx  # noqa: E402
import sqlalchemy as sa  # noqa: E402
from loguru import logger as _loguru  # noqa: E402

# Progress lines only — without this, forbes_status_check logs one INFO line
# per URL and drowns the script's own output (20k+ lines of spam).
_loguru.remove()
_loguru.add(sys.stderr, level="WARNING")

from app.crawler.scrape import forbes_status_check  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentPage  # noqa: E402
from app.services.exclusions import AUTO_EXCLUDED_STATUS_CODES  # noqa: E402

# Recheck batches: gather this many coroutines at a time (the real cap is the
# semaphore of 3 inside forbes_status_check; this just bounds memory/progress).
BATCH = 30


def load_candidates(
    limit: int | None, ids: set[int] | None = None
) -> list[tuple[int, str, int]]:
    """(id, url, stored_status) for pages that currently look alive."""
    with get_session() as session:
        q = (
            sa.select(ContentPage.id, ContentPage.url, ContentPage.status_code)
            .where(
                ContentPage.status_code.not_in(tuple(AUTO_EXCLUDED_STATUS_CODES)),
                ContentPage.url.not_like("%check=b%"),
            )
            .order_by(ContentPage.id)
        )
        if ids:
            q = q.where(ContentPage.id.in_(tuple(ids)))
        if limit:
            q = q.limit(limit)
        return [(r[0], r[1], r[2]) for r in session.execute(q).all()]


# Fallback for URLs where the whitelisted-UA check gets bot-blocked (403) or
# fails: a plain browser UA often gets the real first-hop answer — e.g.
# /what-is-car-insurance-deductible/ 403'd the whitelisted UA during the
# 2026-07-16 sweep but 301s for a Chrome UA. Read-only, no redirect follow.
_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}


async def _browser_ua_check(url: str) -> tuple[int, str | None]:
    try:
        async with httpx.AsyncClient(
            follow_redirects=False,
            timeout=httpx.Timeout(connect=5.0, read=15.0, write=5.0, pool=None),
            headers=_BROWSER_HEADERS,
        ) as client:
            resp = await client.get(url)
            return resp.status_code, resp.headers.get("location") or None
    except Exception:
        return 0, None


async def check_one(url: str) -> tuple[int, str | None]:
    status, location = await forbes_status_check(url)
    if status == 0:
        await asyncio.sleep(2.0)  # brief backoff, then one retry
        status, location = await forbes_status_check(url)
    if status in (0, 403):
        # Bot-blocked or dead air — try once more looking like a browser.
        fb_status, fb_location = await _browser_ua_check(url)
        if fb_status != 0:
            return fb_status, fb_location
    return status, location


async def sweep(rows: list[tuple[int, str, int]]) -> list[dict]:
    results: list[dict] = []
    done = 0
    for i in range(0, len(rows), BATCH):
        chunk = rows[i : i + BATCH]
        checks = await asyncio.gather(*(check_one(u) for _, u, _ in chunk))
        for (pid, url, old_status), (new_status, location) in zip(chunk, checks):
            results.append(
                {
                    "id": pid,
                    "url": url,
                    "old_status": old_status,
                    "new_status": new_status,
                    "location": location or "",
                }
            )
        done += len(chunk)
        if done % 300 < BATCH or done == len(rows):
            bad = sum(
                1 for r in results if r["new_status"] in AUTO_EXCLUDED_STATUS_CODES
            )
            print(
                f"  ... {done}/{len(rows)} checked "
                f"({bad} now redirect/404, {sum(1 for r in results if r['new_status'] == 0)} inconclusive)",
                flush=True,
            )
    return results


def apply_changes(changes: list[dict]) -> int:
    """Write new statuses back to content_pages. Returns rows updated."""
    updated = 0
    with get_session() as session:
        for r in changes:
            params = {"sid": r["new_status"], "pid": r["id"]}
            set_canon = ""
            if r["location"] and 300 <= r["new_status"] < 400:
                set_canon = ", canonical_url = :canon"
                params["canon"] = r["location"]
            res = session.execute(
                sa.text(
                    f"UPDATE content_pages SET status_code = :sid{set_canon} "
                    "WHERE id = :pid"
                ),
                params,
            )
            updated += res.rowcount or 0
        session.commit()
    return updated


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--apply", action="store_true", help="persist status changes")
    ap.add_argument("--limit", type=int, default=None, help="check only first N pages")
    ap.add_argument(
        "--csv",
        default=None,
        help="write non-200 findings to this CSV (default scripts/data/recheck_<ts>.csv)",
    )
    ap.add_argument(
        "--ids-csv",
        default=None,
        help="only re-check page ids listed in this CSV (needs an 'id' column)",
    )
    ap.add_argument(
        "--apply-findings-csv",
        default=None,
        help=(
            "skip fetching entirely: apply confirmed redirect/404 statuses from a "
            "previous run's findings CSV (id,url,old_status,new_status,location). "
            "Use when a dry run already got definitive answers and re-fetching "
            "risks bot-blocks."
        ),
    )
    args = ap.parse_args()

    if args.apply_findings_csv:
        with open(args.apply_findings_csv, newline="") as f:
            prior = [r for r in csv.DictReader(f)]
        confirmed = [
            {
                "id": int(r["id"]),
                "url": r["url"],
                "new_status": int(r["new_status"]),
                "location": r["location"],
            }
            for r in prior
            if int(r["new_status"]) in AUTO_EXCLUDED_STATUS_CODES
        ]
        print(
            f"{len(prior)} rows in {args.apply_findings_csv}; "
            f"{len(confirmed)} confirmed redirect/404 to apply (no fetching)."
        )
        n = apply_changes(confirmed)
        print(f"Applied: {n} content_pages rows updated (now auto-excluded)")
        return

    ids: set[int] | None = None
    if args.ids_csv:
        with open(args.ids_csv, newline="") as f:
            ids = {int(r["id"]) for r in csv.DictReader(f)}
        print(f"Restricting to {len(ids)} ids from {args.ids_csv}", flush=True)

    rows = load_candidates(args.limit, ids)
    print(f"Re-checking {len(rows)} pages (stored status looks alive)...", flush=True)

    results = asyncio.run(sweep(rows))

    now_dead = [r for r in results if r["new_status"] in AUTO_EXCLUDED_STATUS_CODES]
    inconclusive = [r for r in results if r["new_status"] == 0]
    other = [
        r
        for r in results
        if r["new_status"] not in AUTO_EXCLUDED_STATUS_CODES
        and r["new_status"] != 0
        and not (200 <= r["new_status"] < 300)
    ]

    print("\n=== SUMMARY ===")
    print(f"checked:              {len(results)}")
    print(f"still 2xx:            {len(results) - len(now_dead) - len(inconclusive) - len(other)}")
    print(f"NOW REDIRECT/404/410: {len(now_dead)}")
    print(f"other status (4xx/5xx, left unchanged): {len(other)}")
    print(f"inconclusive (0, left unchanged):       {len(inconclusive)}")

    findings = now_dead + other
    if findings:
        csv_path = args.csv or (
            Path(__file__).parent
            / "data"
            / f"recheck_{datetime.utcnow():%Y%m%d_%H%M%S}.csv"
        )
        Path(csv_path).parent.mkdir(parents=True, exist_ok=True)
        with open(csv_path, "w", newline="") as f:
            w = csv.DictWriter(
                f, fieldnames=["id", "url", "old_status", "new_status", "location"]
            )
            w.writeheader()
            w.writerows(findings)
        print(f"\nFindings written to {csv_path}")
        for r in now_dead[:20]:
            print(f"  {r['new_status']} {r['url']} -> {r['location'] or '—'}")
        if len(now_dead) > 20:
            print(f"  ... and {len(now_dead) - 20} more")

    if args.apply and now_dead:
        n = apply_changes(now_dead)
        print(f"\nApplied: {n} content_pages rows updated (now auto-excluded)")
    elif now_dead:
        print("\nDry run — re-run with --apply to persist these statuses.")


if __name__ == "__main__":
    main()
