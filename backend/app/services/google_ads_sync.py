"""
Sync Google Ads landing_page_view performance into page_ads_traffic.

Designed to handle both:
  - daily incremental sync (small date range, called from cron)
  - one-off backfill (long date range, called from a CLI script)

Both use the same upsert path. The unique constraint
(url_normalized, customer_id, date) means re-running for an overlapping
date range is a no-op.

After traffic data is written, `recompute_publish_status` regenerates the
derived page_publish_status table from the raw rows.
"""
from __future__ import annotations

import logging
import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Iterable, List, Optional, Sequence

from google.ads.googleads.client import GoogleAdsClient
from google.ads.googleads.errors import GoogleAdsException
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from app.models.db import engine, get_session
from app.services.google_ads_accounts import AdsAccount, load_leaf_accounts
from app.services.url_normalize import normalize_url

log = logging.getLogger(__name__)

# ------- Tuning knobs -------
DEFAULT_BACKFILL_START = date(2025, 9, 1)

# Page through dates in chunks so a single query doesn't hold the connection
# open for minutes. landing_page_view rows are date-segmented so this is just
# a wallclock guard rather than a quota guard.
DATE_CHUNK_DAYS = 30
PARALLEL_WORKERS = 8  # CIDs queried concurrently

YAML_PATH = Path(__file__).resolve().parents[2] / "google-ads.yaml"


@dataclass
class SyncStats:
    customer_id: str
    name: str
    rows_fetched: int = 0
    rows_written: int = 0
    error: Optional[str] = None


# ---------- GAQL ----------

def _gaql(start: date, end: date) -> str:
    # GAQL WHERE only supports AND — no OR, no parenthesised conditions.
    # impressions > 0 is sufficient since clicks <= impressions by definition.
    return f"""
    SELECT
      landing_page_view.unexpanded_final_url,
      metrics.clicks,
      metrics.impressions,
      segments.date
    FROM landing_page_view
    WHERE segments.date BETWEEN '{start.isoformat()}' AND '{end.isoformat()}'
      AND metrics.impressions > 0
    """


# ---------- Sync one CID ----------

def sync_customer(
    client: GoogleAdsClient,
    account: AdsAccount,
    start: date,
    end: date,
) -> SyncStats:
    """Run landing_page_view query for one CID, chunked by date, upserting rows."""
    stats = SyncStats(customer_id=account.customer_id, name=account.name)
    ga_service = client.get_service("GoogleAdsService")

    # Collect all rows from this CID before writing — keeps the DB transaction small.
    buffer: List[dict] = []
    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + timedelta(days=DATE_CHUNK_DAYS - 1), end)
        query = _gaql(chunk_start, chunk_end)
        try:
            stream = ga_service.search_stream(customer_id=account.customer_id, query=query)
            for batch in stream:
                for row in batch.results:
                    raw_url = row.landing_page_view.unexpanded_final_url
                    norm = normalize_url(raw_url)
                    if not norm:
                        continue
                    buffer.append({
                        "url_normalized": norm,
                        "url_raw": raw_url[:2048],
                        "customer_id": account.customer_id,
                        "date": row.segments.date,  # 'YYYY-MM-DD' string
                        "clicks": int(row.metrics.clicks or 0),
                        "impressions": int(row.metrics.impressions or 0),
                    })
                    stats.rows_fetched += 1
        except GoogleAdsException as ex:
            errs = "; ".join(f"{e.error_code}: {e.message}" for e in ex.failure.errors)
            stats.error = f"GoogleAdsException request_id={ex.request_id}: {errs}"
            return stats
        except Exception as ex:  # noqa: BLE001
            stats.error = f"{type(ex).__name__}: {ex}"
            return stats
        chunk_start = chunk_end + timedelta(days=1)

    if buffer:
        # Sort by (date, url) before writing — gives every thread the same
        # lock-acquisition order, which sharply reduces deadlock risk on the
        # unique index.
        buffer.sort(key=lambda r: (r["date"], r["url_normalized"]))
        try:
            stats.rows_written = _upsert_traffic(buffer)
        except Exception as ex:  # noqa: BLE001
            stats.error = f"DB write failed: {type(ex).__name__}: {ex}"
            return stats
    return stats


def _upsert_traffic(rows: Sequence[dict]) -> int:
    """Insert rows; on duplicate (url_normalized, customer_id, date) replace metrics.

    MySQL-only. We don't run this against the SQLite dev DB.
    """
    if not rows:
        return 0
    dialect = engine.dialect.name
    if dialect == "sqlite":
        # Dev fallback — keeps test runs working but mirrors prod semantics.
        sql = text("""
            INSERT INTO page_ads_traffic
                (url_normalized, url_raw, customer_id, date, clicks, impressions)
            VALUES (:url_normalized, :url_raw, :customer_id, :date, :clicks, :impressions)
            ON CONFLICT(url_normalized, customer_id, date) DO UPDATE SET
                clicks = excluded.clicks,
                impressions = excluded.impressions,
                url_raw = excluded.url_raw
        """)
    else:
        sql = text("""
            INSERT INTO page_ads_traffic
                (url_normalized, url_raw, customer_id, date, clicks, impressions)
            VALUES (:url_normalized, :url_raw, :customer_id, :date, :clicks, :impressions)
            ON DUPLICATE KEY UPDATE
                clicks = VALUES(clicks),
                impressions = VALUES(impressions),
                url_raw = VALUES(url_raw)
        """)

    # Smaller batches reduce the size of each lock range and shorten the
    # window in which two workers can collide. 250 is a sweet spot for
    # this kind of upsert.
    BATCH = 250
    # MySQL deadlock = errno 1213, lock wait timeout = errno 1205. Both are
    # transient — just retry with backoff. Anything else propagates.
    RETRY_ERRNOS = {1213, 1205}
    MAX_RETRIES = 5

    written = 0
    for i in range(0, len(rows), BATCH):
        chunk = list(rows[i : i + BATCH])
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                with get_session() as session:
                    session.execute(sql, chunk)
                    session.commit()
                written += len(chunk)
                break
            except OperationalError as ex:
                errno = ex.orig.args[0] if ex.orig and ex.orig.args else None
                if errno in RETRY_ERRNOS and attempt < MAX_RETRIES:
                    sleep_for = 0.2 * (2 ** (attempt - 1)) + random.random() * 0.1
                    log.warning(
                        "DB upsert hit errno %s (attempt %d/%d), retrying in %.2fs",
                        errno, attempt, MAX_RETRIES, sleep_for,
                    )
                    time.sleep(sleep_for)
                    continue
                raise
    return written


# ---------- Top-level sync ----------

def sync_all(
    start: date,
    end: date,
    *,
    customer_ids: Optional[Iterable[str]] = None,
    only_with_campaigns: bool = True,
    max_workers: int = PARALLEL_WORKERS,
) -> List[SyncStats]:
    """Sync every leaf account in accounts_map.json over [start, end]."""
    client = GoogleAdsClient.load_from_storage(str(YAML_PATH))

    accounts = load_leaf_accounts(only_with_campaigns=only_with_campaigns)
    if customer_ids:
        wanted = {c.replace("-", "") for c in customer_ids}
        accounts = [a for a in accounts if a.customer_id in wanted]
    log.info("Syncing %d accounts from %s to %s", len(accounts), start, end)

    results: List[SyncStats] = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(sync_customer, client, acc, start, end): acc for acc in accounts}
        for i, fut in enumerate(as_completed(futures), start=1):
            stats = fut.result()
            results.append(stats)
            if stats.error:
                log.warning(
                    "[%d/%d] %s (%s) — ERROR: %s",
                    i, len(accounts), stats.name, stats.customer_id, stats.error,
                )
            else:
                log.info(
                    "[%d/%d] %s (%s) — fetched=%d written=%d",
                    i, len(accounts), stats.name, stats.customer_id,
                    stats.rows_fetched, stats.rows_written,
                )
    return results


# ---------- Derived ads summary ----------

def recompute_publish_status() -> int:
    """Regenerate page_publish_status from page_ads_traffic.

    SEM-purist model: for each URL, store the first and last day we have
    any ads traffic, plus total clicks. The brand-coverage report uses
    these directly — no derived "unpublished_at" or "confidence" needed.

    Returns number of URLs upserted.
    """
    dialect = engine.dialect.name
    if dialect == "sqlite":
        upsert = text("""
            INSERT INTO page_publish_status
                (url_normalized, first_traffic_date, last_traffic_date,
                 total_clicks, updated_at)
            VALUES
                (:url_normalized, :first_traffic_date, :last_traffic_date,
                 :total_clicks, :updated_at)
            ON CONFLICT(url_normalized) DO UPDATE SET
                first_traffic_date = excluded.first_traffic_date,
                last_traffic_date = excluded.last_traffic_date,
                total_clicks = excluded.total_clicks,
                updated_at = excluded.updated_at
        """)
    else:
        upsert = text("""
            INSERT INTO page_publish_status
                (url_normalized, first_traffic_date, last_traffic_date,
                 total_clicks, updated_at)
            VALUES
                (:url_normalized, :first_traffic_date, :last_traffic_date,
                 :total_clicks, :updated_at)
            ON DUPLICATE KEY UPDATE
                first_traffic_date = VALUES(first_traffic_date),
                last_traffic_date = VALUES(last_traffic_date),
                total_clicks = VALUES(total_clicks),
                updated_at = VALUES(updated_at)
        """)

    agg_sql = text("""
        SELECT
            url_normalized,
            MIN(date) AS first_traffic_date,
            MAX(date) AS last_traffic_date,
            SUM(clicks) AS total_clicks
        FROM page_ads_traffic
        GROUP BY url_normalized
    """)

    now = datetime.utcnow()
    upserted = 0
    with get_session() as session:
        # Delete orphans first — URLs that exist in page_publish_status but
        # no longer in page_ads_traffic (e.g. after the URL normalizer changes
        # and old dirty URLs collapse into clean ones).
        delete_orphans_sql = text("""
            DELETE FROM page_publish_status
            WHERE url_normalized NOT IN (
                SELECT DISTINCT url_normalized FROM page_ads_traffic
            )
        """)
        deleted = session.execute(delete_orphans_sql).rowcount
        if deleted:
            log.info("recompute_publish_status: deleted %d orphan rows", deleted)
        session.commit()

        rows = session.execute(agg_sql).mappings().all()
        batch = []
        for r in rows:
            last_dt = r["last_traffic_date"]
            if isinstance(last_dt, str):
                last_dt = date.fromisoformat(last_dt)
            first_dt = r["first_traffic_date"]
            if isinstance(first_dt, str):
                first_dt = date.fromisoformat(first_dt)
            batch.append({
                "url_normalized": r["url_normalized"],
                "first_traffic_date": first_dt,
                "last_traffic_date": last_dt,
                "total_clicks": int(r["total_clicks"] or 0),
                "updated_at": now,
            })

        BATCH = 1000
        for i in range(0, len(batch), BATCH):
            session.execute(upsert, batch[i : i + BATCH])
            upserted += min(BATCH, len(batch) - i)
        session.commit()
    return upserted
