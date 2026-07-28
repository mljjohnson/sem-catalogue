#!/usr/bin/env python3
"""
DB-only low sessions checker.

Reads sessions from pages_sem_inventory and updates page_status in the DB:
 - Active and sessions < threshold -> set to Paused
 - Paused and sessions >= threshold -> set to Active
 - sessions IS NULL (NA: not matched in last BQ sync):
   - If LOW_SESSIONS_NA_USE_AIRTABLE_STATUS=true (default): set page_status from Airtable "Page Status"
     (read-only; no Airtable writes). Unknown / missing Airtable row falls back to pause-on-null when enabled.
   - Else if LOW_SESSIONS_PAUSE_ON_NULL=true: Active -> Paused (legacy).

Override: LOW_SESSIONS_PAUSE_ON_NULL=false skips pausing Active on NULL when Airtable path did not apply.
Override: LOW_SESSIONS_NA_USE_AIRTABLE_STATUS=false disables Airtable lookup for NA rows.

No BigQuery reads and no Airtable writes (Airtable is read for NA reconciliation only).
"""
import sys
import os
from collections import defaultdict
from datetime import datetime
from typing import Any, Optional

# Add backend to path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.models.db import get_session
from app.services.task_logger import log_task_execution
import sqlalchemy as sa
from loguru import logger


def _normalize_airtable_page_status(raw: Any) -> Optional[str]:
    """Map Airtable Page Status to DB Active/Paused; return None if unknown."""
    if raw is None:
        return None
    if isinstance(raw, list) and raw:
        raw = raw[0]
    s = str(raw).strip()
    sl = s.lower()
    if sl == "active":
        return "Active"
    if sl in ("paused", "inactive"):
        return "Paused"
    return None


def _fetch_airtable_status_by_record_id() -> dict[str, str]:
    """airtable_record_id -> Active|Paused from the configured Airtable view."""
    try:
        from app.core.config import settings

        if not settings.airtable_pat:
            logger.warning("NA Airtable sync skipped: AIRTABLE_PAT not set")
            return {}
        from app.services.airtable import AirtableService

        svc = AirtableService()
        records = svc.fetch_all_records()
        out: dict[str, str] = {}
        for r in records:
            rid = r.get("airtable_record_id")
            ps = _normalize_airtable_page_status(r.get("page_status"))
            if rid and ps:
                out[rid] = ps
        logger.info(f"NA Airtable: loaded Page Status for {len(out)} records")
        return out
    except Exception as e:
        logger.error(f"NA Airtable: failed to load statuses: {e}")
        return {}


def check_and_update_low_sessions_db(threshold: int = 60):
    """Update page_status in DB based on sessions column only.

    Args:
        threshold: Session threshold over last 30 days (default 60)
    Returns:
        dict stats summarizing the updates
    """
    pause_on_null = os.getenv("LOW_SESSIONS_PAUSE_ON_NULL", "true").lower() in ("1", "true", "yes")
    na_use_airtable = os.getenv("LOW_SESSIONS_NA_USE_AIRTABLE_STATUS", "true").lower() in (
        "1",
        "true",
        "yes",
    )
    at_status_by_id = _fetch_airtable_status_by_record_id() if na_use_airtable else {}

    logger.info(
        f"🔍 Checking low sessions from DB (threshold={threshold}, pause_on_null={pause_on_null}, "
        f"na_use_airtable={na_use_airtable}, airtable_map_size={len(at_status_by_id)})..."
    )

    to_pause = []
    to_pause_from_na = []
    to_activate = []
    # NA rows: url -> target status from Airtable (Active or Paused)
    na_from_airtable: list[tuple[str, str]] = []
    na_airtable_missing_fallback = 0

    from app.services.exclusions import dead_status_sql_tuple

    dead_csv = ",".join(str(c) for c in dead_status_sql_tuple())

    with get_session() as session:
        rows = session.execute(
            sa.text(
                f"""
                SELECT url, page_status, sessions, airtable_id
                FROM pages_sem_inventory
                WHERE airtable_id IS NOT NULL
                  AND (page_status = 'Active' OR page_status = 'Paused')
                  AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                """
            )
        ).fetchall()

        for url, page_status, sessions, airtable_id in rows:
            if sessions is None:
                if na_use_airtable and at_status_by_id and airtable_id:
                    at_s = at_status_by_id.get(airtable_id)
                    if at_s:
                        if at_s != page_status:
                            na_from_airtable.append((url, at_s))
                        continue
                    na_airtable_missing_fallback += 1
                    if pause_on_null and page_status == "Active":
                        to_pause.append(url)
                        to_pause_from_na.append(url)
                elif na_use_airtable and not at_status_by_id:
                    if pause_on_null and page_status == "Active":
                        to_pause.append(url)
                        to_pause_from_na.append(url)
                elif pause_on_null and page_status == "Active":
                    to_pause.append(url)
                    to_pause_from_na.append(url)
                continue
            s = sessions
            if page_status == 'Active' and s < threshold:
                to_pause.append(url)
            elif page_status == 'Paused' and s >= threshold:
                to_activate.append(url)

        updated = 0
        failed = 0

        # Apply updates in batches
        def _batch_update(urls, new_status: str) -> int:
            if not urls:
                return 0
            batch_size = 100
            total = 0
            for i in range(0, len(urls), batch_size):
                batch = urls[i:i + batch_size]
                try:
                    result = session.execute(
                        sa.text(
                            """
                            UPDATE pages_sem_inventory
                            SET page_status = :status
                            WHERE url IN :urls
                            """
                        ),
                        {"status": new_status, "urls": tuple(batch)},
                    )
                    total += result.rowcount
                except Exception as e:
                    logger.error(f"Failed updating {new_status} batch: {e}")
            session.commit()
            return total

        by_target: dict[str, list] = defaultdict(list)
        for url, st in na_from_airtable:
            by_target[st].append(url)
        synced_from_at = 0
        for st, urls in by_target.items():
            synced_from_at += _batch_update(urls, st)

        paused = _batch_update(to_pause, 'Paused')
        activated = _batch_update(to_activate, 'Active')
        updated = synced_from_at + paused + activated

    stats = {
        "total_checked": len(rows),
        "urls_to_pause": len(to_pause),
        "urls_to_pause_from_na": len(to_pause_from_na),
        "urls_to_activate": len(to_activate),
        "na_sync_from_airtable": len(na_from_airtable),
        "na_airtable_missing_fallback": na_airtable_missing_fallback,
        "paused": paused,
        "activated": activated,
        "updated": updated,
        "threshold": threshold,
        "pause_on_null": pause_on_null,
        "na_use_airtable": na_use_airtable,
    }
    logger.info(f"✅ DB-only low sessions check complete: {stats}")
    return stats


def main(threshold: int = 60):
    with log_task_execution("check_low_sessions") as task_log:
        stats = check_and_update_low_sessions_db(threshold=threshold)
        task_log.update_stats(stats)
        return stats


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="DB-only low sessions checker")
    p.add_argument("--threshold", type=int, default=60)
    args = p.parse_args()
    main(threshold=args.threshold)


