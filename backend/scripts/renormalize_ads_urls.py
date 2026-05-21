"""
Re-runs normalize_url() over every page_ads_traffic row's url_raw, updating
url_normalized in place. Then collapses any (now-duplicate) rows into single
ones by summing clicks/impressions per (url_normalized, customer_id, date),
and rebuilds page_publish_status.

Use after changing normalize_url() rules.

Usage:
    cd backend && ../.venv/bin/python -m scripts.renormalize_ads_urls
"""
from __future__ import annotations

import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.services.url_normalize import normalize_url  # noqa: E402
from app.services.google_ads_sync import recompute_publish_status  # noqa: E402


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    force=True,  # override Google Ads SDK's root handler
)
log = logging.getLogger("renormalize")


def _p(msg: str) -> None:
    """Belt-and-braces print alongside logging."""
    print(f"[renormalize] {msg}", flush=True)


def main() -> int:
    # Strategy: build a new table, populate from a SELECT (with re-normalization
    # done in Python via temp table approach won't work — we'll do batched
    # updates instead).
    #
    # Approach:
    #  1. SELECT all distinct (id, url_raw) pairs
    #  2. Compute new normalized URL for each
    #  3. Group by new_normalized → if multiple raw URLs collapse to same new
    #     normalized, we need to AGGREGATE clicks/impressions on conflict.
    #
    # Cleanest: stage into a temp table, then truncate+reinsert.

    _p("starting")
    with get_session() as session:
        _p("counting existing rows ...")
        total = session.execute(text("SELECT COUNT(*) FROM page_ads_traffic")).scalar()
        _p(f"page_ads_traffic has {total} rows")

        _p("creating staging table ...")
        session.execute(text("DROP TABLE IF EXISTS page_ads_traffic_renorm"))
        session.execute(text("""
            CREATE TABLE page_ads_traffic_renorm LIKE page_ads_traffic
        """))
        session.commit()
        _p("staging table created")

    # Stream rows in batches, re-normalize, insert with ON DUPLICATE KEY UPDATE
    # to coalesce rows that now share a normalized URL.
    BATCH = 5000
    offset = 0
    coalesced = 0
    processed = 0
    while True:
        with get_session() as session:
            rows = session.execute(text(f"""
                SELECT id, url_raw, customer_id, date, clicks, impressions
                FROM page_ads_traffic
                ORDER BY id
                LIMIT {BATCH} OFFSET {offset}
            """)).mappings().all()
        if not rows:
            break

        to_insert = []
        for r in rows:
            new_norm = normalize_url(r["url_raw"])
            if not new_norm:
                continue
            to_insert.append({
                "url_normalized": new_norm,
                "url_raw": r["url_raw"],
                "customer_id": r["customer_id"],
                "date": r["date"],
                "clicks": int(r["clicks"] or 0),
                "impressions": int(r["impressions"] or 0),
            })

        if to_insert:
            with get_session() as session:
                # ON DUPLICATE KEY UPDATE sums the metrics when two old rows
                # collapse into one (e.g. ?kh1=A and ?kh1=B both → no-param URL).
                session.execute(text("""
                    INSERT INTO page_ads_traffic_renorm
                        (url_normalized, url_raw, customer_id, date, clicks, impressions)
                    VALUES (:url_normalized, :url_raw, :customer_id, :date, :clicks, :impressions)
                    ON DUPLICATE KEY UPDATE
                        clicks = clicks + VALUES(clicks),
                        impressions = impressions + VALUES(impressions),
                        url_raw = VALUES(url_raw)
                """), to_insert)
                session.commit()

        processed += len(rows)
        offset += BATCH
        # Log every batch — cheap and gives constant progress feedback
        _p(f"  processed {processed} / {total}")

    with get_session() as session:
        new_total = session.execute(text("SELECT COUNT(*) FROM page_ads_traffic_renorm")).scalar()
        coalesced = total - new_total
        _p(f"re-normalize done. old_rows={total} new_rows={new_total} coalesced={coalesced}")

        _p("swapping tables ...")
        session.execute(text("RENAME TABLE page_ads_traffic TO page_ads_traffic_old, "
                             "page_ads_traffic_renorm TO page_ads_traffic"))
        session.execute(text("DROP TABLE page_ads_traffic_old"))
        session.commit()
        _p("swap complete")

    _p("recomputing page_publish_status ...")
    n = recompute_publish_status()
    _p(f"page_publish_status upserted rows: {n}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
