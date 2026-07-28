#!/usr/bin/env python3
"""Sync sessions data from BigQuery onto content_pages.

The SEM sessions sync (sync_sessions_from_bigquery.py) targets pages_sem_inventory
and, by default, restricts the BigQuery aggregate to listicle (/l/) paths. Content
catalogue pages are NOT all listicles, so this variant forces the path filter OFF
(BQ_SESSIONS_LISTICLE_PATH_ONLY=false) to cover every Forbes path, then matches the
result against content_pages.url by path.

Sessions column semantics (same as the SEM sync):
  - Integer >= 0: path was found in the BigQuery aggregate for the window (0 = matched, zero sessions).
  - NULL: path was not present in the BigQuery result set (unknown / not matched), not the same as 0.

All content_pages are www.forbes.com, so we match purely on the normalised path and
keep the max sessions across the Forbes property labels (advisor/home/health/betting/casino)
that share the forbes.com domain.

Run from backend/ with the venv python (loads .env / DB config):

    ../.venv/bin/python scripts/database/sync_content_sessions_from_bigquery.py
    ../.venv/bin/python scripts/database/sync_content_sessions_from_bigquery.py --cache
    ../.venv/bin/python scripts/database/sync_content_sessions_from_bigquery.py --listicle-only
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))


def _normalize_path(url_or_path: str) -> str:
    """Reduce a URL or path to a comparable path key: lowercase, no domain, no
    query/fragment, no trailing slash."""
    if not url_or_path:
        return ""
    s = str(url_or_path).strip().lower()
    if s.startswith("http://") or s.startswith("https://"):
        # strip scheme + host
        s = s.split("://", 1)[1]
        slash = s.find("/")
        s = s[slash:] if slash != -1 else "/"
    # strip query/fragment
    for sep in ("?", "#"):
        if sep in s:
            s = s.split(sep, 1)[0]
    s = s.rstrip("/")
    return s or "/"


def _apply_changes(session, changes, chunk_size: int = 500, max_retries: int = 4) -> int:
    """Flush (id -> sessions) changes to content_pages in batched UPDATEs.

    Each chunk is a single `UPDATE ... SET sessions = CASE id WHEN ... END
    WHERE id IN (...)` statement, committed on its own. Versus the old
    one-UPDATE-per-row approach this means:
      * network round trips drop from ~one-per-row to one-per-chunk -- the big
        win over the VPN, where per-statement latency dominated;
      * the lock window per statement is tiny and progress is durable, so a
        transient `Lock wait timeout` (MySQL 1205) retries just that chunk with
        backoff instead of failing the entire run and committing nothing.

    Passing None as a value clears the column to NULL (CASE returns NULL).
    """
    import time
    import sqlalchemy as sa
    from loguru import logger
    from sqlalchemy.exc import OperationalError

    total = len(changes)
    if total == 0:
        logger.info("No changes to write.")
        return 0

    applied = 0
    n_chunks = (total + chunk_size - 1) // chunk_size
    for ci in range(n_chunks):
        chunk = changes[ci * chunk_size:(ci + 1) * chunk_size]
        when_sql = " ".join(f"WHEN :id{i} THEN :s{i}" for i in range(len(chunk)))
        in_sql = ", ".join(f":id{i}" for i in range(len(chunk)))
        params: dict = {}
        for i, (row_id, val) in enumerate(chunk):
            params[f"id{i}"] = row_id
            params[f"s{i}"] = val
        # ELSE sessions keeps any unexpected id untouched (defensive; every id in
        # this batch is in the IN list, so ELSE should never actually fire).
        stmt = sa.text(
            f"UPDATE content_pages SET sessions = CASE id {when_sql} ELSE sessions END "
            f"WHERE id IN ({in_sql})"
        )

        backoff = 2.0
        for attempt in range(max_retries):
            try:
                session.execute(stmt, params)
                session.commit()
                applied += len(chunk)
                break
            except OperationalError as e:
                session.rollback()
                code = e.orig.args[0] if getattr(e, "orig", None) and e.orig.args else None
                if code == 1205 and attempt < max_retries - 1:
                    logger.warning(
                        f"Lock wait timeout on chunk {ci + 1}/{n_chunks}; "
                        f"retry {attempt + 1}/{max_retries - 1} in {backoff:.0f}s"
                    )
                    time.sleep(backoff)
                    backoff *= 2
                    continue
                raise
        if (ci + 1) % 10 == 0 or ci + 1 == n_chunks:
            logger.info(f"  wrote {applied}/{total} changes ({ci + 1}/{n_chunks} batches)")
    return applied


def sync_content_sessions(use_cache: bool = False, listicle_only: bool = False, df=None) -> dict:
    # Force the BigQuery aggregate to cover ALL paths (content pages aren't only
    # /l/ listicles) unless the caller explicitly asks for listicle-only or
    # already supplied a pre-fetched dataframe.
    if df is None and not listicle_only:
        os.environ["BQ_SESSIONS_LISTICLE_PATH_ONLY"] = "false"

    from app.services.bigquery_integration import BigQueryIntegrationService
    from app.models.db import get_session
    import sqlalchemy as sa
    from loguru import logger

    logger.info("Starting content sessions sync from BigQuery...")

    if df is None:
        bq = BigQueryIntegrationService()
        df = bq.get_page_sessions_data(force_refresh=not use_cache, use_disk_cache=use_cache)
    logger.info(f"Fetched {len(df)} records from BigQuery")

    # Build path -> max(sessions) lookup. content_pages are all forbes.com, so a
    # bare path is a sufficient key; collapse the per-property rows by max.
    path_sessions: dict[str, int] = {}
    for _, row in df.iterrows():
        page_path = row.get("visit_page") or row.get("page_path")
        if not page_path:
            continue
        key = _normalize_path(str(page_path))
        if not key:
            continue
        val = int(row.get("sessions", 0) or 0)
        if key not in path_sessions or val > path_sessions[key]:
            path_sessions[key] = val

    logger.info(f"Built session lookup for {len(path_sessions)} unique paths")

    from app.services.exclusions import dead_status_sql_tuple

    dead_csv = ",".join(str(c) for c in dead_status_sql_tuple())
    matched = 0
    with_gt0 = 0
    cleared_to_null = 0
    changes: list = []

    with get_session() as session:
        db_rows = session.execute(sa.text(
            f"""
            SELECT id, url, sessions FROM content_pages
            WHERE status_code IS NULL OR status_code NOT IN ({dead_csv})
            """
        )).fetchall()
        logger.info(f"Found {len(db_rows)} content_pages rows (excluding dead/redirect status)")

        # Decide the target sessions value for every row in Python FIRST and
        # collect only the rows whose value actually changes; _apply_changes then
        # flushes them in batched UPDATEs. The old code issued one UPDATE per row
        # (~26k round trips over the VPN) inside a single long transaction, which
        # both held locks the entire time and was all-or-nothing.
        for row_id, url, cur in db_rows:
            key = _normalize_path(url)
            if key in path_sessions:
                matched += 1
                new_val = path_sessions[key]
                if new_val > 0:
                    with_gt0 += 1
            else:
                # Not in the BigQuery aggregate: unknown -> NULL (distinct from 0).
                new_val = None

            # NULL-safe change detection: NULL (unknown) and 0 are distinct states.
            already_correct = (cur is None and new_val is None) or (
                cur is not None and new_val is not None and cur == new_val
            )
            if not already_correct:
                changes.append((row_id, new_val))
                if new_val is None:
                    cleared_to_null += 1

        changed = len(changes)
        unchanged = len(db_rows) - changed
        logger.info(
            f"Computed {changed} changes ({cleared_to_null} -> NULL), "
            f"{unchanged} already correct; writing in batches..."
        )
        _apply_changes(session, changes)

    stats = {
        "bigquery_records": len(df),
        "unique_paths": len(path_sessions),
        "content_pages": len(db_rows),
        "matched_in_bigquery": matched,
        "not_in_bigquery": len(db_rows) - matched,
        "with_sessions_gt0": with_gt0,
        "cleared_to_null": cleared_to_null,
        "changed": changed,
        "unchanged": unchanged,
    }
    logger.info(
        f"Content sessions sync complete: matched={matched} "
        f"not_in_bq={stats['not_in_bigquery']} changed={changed} cleared_to_null={cleared_to_null}"
    )
    return stats


if __name__ == "__main__":
    import argparse

    p = argparse.ArgumentParser(description="Sync sessions onto content_pages from BigQuery")
    p.add_argument("--cache", action="store_true", help="Use cached BigQuery data (disk cache <1h)")
    p.add_argument("--listicle-only", action="store_true",
                   help="Keep the /l/ listicle path filter (default: all paths)")
    args = p.parse_args()

    stats = sync_content_sessions(use_cache=args.cache, listicle_only=args.listicle_only)
    print(f"\nComplete: {stats}")
