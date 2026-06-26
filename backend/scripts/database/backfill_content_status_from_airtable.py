#!/usr/bin/env python3
"""Backfill content_pages.status_code from Airtable's crawl status.

Why this exists
---------------
``content_pages.status_code`` is only ever populated at catalogue time, from
ScrapingBee's ``Spb-Initial-Status-Code`` (see STATUS_CODE_AND_URL_HANDLING.md).
So every URL we have NOT catalogued yet sits at the column default ``0`` — even
when Airtable already knows it's a 301 redirect or a RETIRED page. The inventory
pruning view auto-excludes dead/redirect statuses (see app/services/exclusions.py
``AUTO_EXCLUDED_STATUS_CODES``), but it can only act on statuses that actually
landed in the DB. Result: thousands of known redirects/retired pages sit in the
"0" bucket and slip through pruning.

This one-off backfill pulls the crawl status Airtable ALREADY has and writes it
onto the uncatalogued rows, so the exclusion machinery can skip them BEFORE we
spend a ScrapingBee credit cataloguing a dead page.

Source of truth: ``app.services.content_airtable.content_airtable_service`` — it
reads "Status Code (from Crawl)" (final hop) and falls back to 301 when a page is
marked Lifecycle = RETIRED. We deliberately reuse that parser instead of
re-implementing it so this stays in lockstep with the live cataloguing seed.

Safety
------
  * DRY-RUN BY DEFAULT. Pass ``--apply`` to actually write.
  * Only touches rows whose status_code is currently 0 (i.e. uncatalogued /
    unknown). A real catalogue-time status is never overwritten.
  * Prints a match-coverage report first so URL-set misalignment between Airtable
    and the DB is obvious before anything is committed.

This does NOT touch the daily sync. Run it manually when you want to refresh.

Usage:
    python scripts/database/backfill_content_status_from_airtable.py            # dry run
    python scripts/database/backfill_content_status_from_airtable.py --apply    # write
    python scripts/database/backfill_content_status_from_airtable.py --apply --include-catalogued
"""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentPage  # noqa: E402
from app.services.content_airtable import content_airtable_service  # noqa: E402
from app.utils.canonical import normalize_url  # noqa: E402

# Mirror app/services/exclusions.AUTO_EXCLUDED_STATUS_CODES so the report tells
# you how many backfilled rows will actually become excluded.
AUTO_EXCLUDED_STATUS_CODES = frozenset({301, 302, 303, 307, 308, 404, 410})


def _build_airtable_status_map() -> dict[str, int]:
    """normalized_url -> crawl status (final hop, retired->301), where known."""
    if content_airtable_service is None:
        raise SystemExit(
            "content_airtable_service is not configured. Set AIRTABLE_PAT, "
            "AIRTABLE_SEO_TABLE_ID and AIRTABLE_SEO_BASE_ID (or AIRTABLE_BASE_ID)."
        )
    records = content_airtable_service.fetch_all_records()
    status_by_url: dict[str, int] = {}
    no_status = 0
    for rec in records:
        url = rec.get("landing_page")
        sc = rec.get("status_code")
        if not url:
            continue
        if sc is None:
            no_status += 1
            continue
        nu = normalize_url(url)
        if nu:
            # Last write wins; Airtable URLs are effectively unique per page.
            status_by_url[nu] = int(sc)
    print(
        f"Airtable: {len(records)} records, {len(status_by_url)} with a usable "
        f"crawl status, {no_status} without one."
    )
    return status_by_url


def backfill(apply: bool, include_catalogued: bool) -> None:
    status_by_url = _build_airtable_status_map()

    with get_session() as session:
        q = sa.select(ContentPage)
        if not include_catalogued:
            # Only fill the unknown rows; never clobber a catalogue-time status.
            q = q.where(ContentPage.status_code == 0)
        # Only pull the columns we need (id, url, current status) — far cheaper
        # than hydrating full ORM objects for tens of thousands of rows.
        rows = session.execute(
            q.with_only_columns(ContentPage.id, ContentPage.url, ContentPage.status_code)
        ).all()
        print(f"DB: {len(rows)} candidate content_pages rows to consider.")

        matched = 0
        would_exclude = 0
        new_status_hist: Counter[int] = Counter()
        # new_status -> [row ids] so we can issue ONE bulk UPDATE per status
        # instead of 20k+ individual round-trips (which crawl over a VPN link).
        ids_by_status: dict[int, list[int]] = {}
        for row_id, url, cur_status in rows:
            nu = normalize_url(url or "")
            sc = status_by_url.get(nu)
            if sc is None:
                continue
            matched += 1
            if sc == cur_status:
                continue
            new_status_hist[sc] += 1
            if sc in AUTO_EXCLUDED_STATUS_CODES:
                would_exclude += 1
            ids_by_status.setdefault(sc, []).append(row_id)

        changed = sum(len(v) for v in ids_by_status.values())

        print("\n--- Backfill report ---")
        print(f"Rows matched to an Airtable crawl status: {matched}")
        print(f"Rows whose status_code would change:      {changed}")
        print(f"  ...of which become excluded (dead/redirect): {would_exclude}")
        if new_status_hist:
            print("New status breakdown:")
            for code, n in sorted(new_status_hist.items(), key=lambda kv: -kv[1]):
                tag = " (auto-excluded)" if code in AUTO_EXCLUDED_STATUS_CODES else ""
                print(f"  {code}: {n}{tag}")

        if apply:
            # Bulk UPDATE in chunks: one statement per (status, chunk) pair.
            # CHUNK keeps the IN(...) list small enough for any driver/packet limit.
            CHUNK = 1000
            done = 0
            for sc, ids in ids_by_status.items():
                for i in range(0, len(ids), CHUNK):
                    batch = ids[i:i + CHUNK]
                    session.execute(
                        sa.update(ContentPage)
                        .where(ContentPage.id.in_(batch))
                        .values(status_code=sc)
                    )
                    done += len(batch)
                    print(f"  ...updated {done}/{changed}", end="\r", flush=True)
            session.commit()
            print(f"\nAPPLIED: committed {changed} status_code updates.")
        else:
            print("\nDRY RUN: no changes written. Re-run with --apply to commit.")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--apply", action="store_true",
        help="Actually write the updates (default is a dry run).",
    )
    ap.add_argument(
        "--include-catalogued", action="store_true",
        help="Also overwrite rows that already have a non-zero status_code "
             "(default: only fill the 0 / uncatalogued rows).",
    )
    args = ap.parse_args()
    backfill(apply=args.apply, include_catalogued=args.include_catalogued)


if __name__ == "__main__":
    main()
