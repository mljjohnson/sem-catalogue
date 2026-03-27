#!/usr/bin/env python3
"""
DB-only low sessions checker.

Reads sessions from pages_sem_inventory and updates page_status in the DB:
 - Active and sessions < threshold -> set to Paused
 - Paused and sessions >= threshold -> set to Active
 - sessions IS NULL (NA: not matched in last BQ sync): Active -> Paused (unknown traffic treated as not eligible to stay Active).
   Paused + NULL stays Paused (never activate on NA — "paused only" for unknowns).

Override: LOW_SESSIONS_PAUSE_ON_NULL=false restores skipping NULL rows (no status change).

No BigQuery reads and no Airtable writes.
"""
import sys
import os
from datetime import datetime

# Add backend to path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.models.db import get_session
from app.services.task_logger import log_task_execution
import sqlalchemy as sa
from loguru import logger


def check_and_update_low_sessions_db(threshold: int = 60):
    """Update page_status in DB based on sessions column only.

    Args:
        threshold: Session threshold over last 30 days (default 60)
    Returns:
        dict stats summarizing the updates
    """
    pause_on_null = os.getenv("LOW_SESSIONS_PAUSE_ON_NULL", "true").lower() in ("1", "true", "yes")
    logger.info(
        f"🔍 Checking low sessions from DB (threshold={threshold}, pause_on_null={pause_on_null})..."
    )

    to_pause = []
    to_pause_from_na = []
    to_activate = []

    with get_session() as session:
        rows = session.execute(
            sa.text(
                """
                SELECT url, page_status, sessions
                FROM pages_sem_inventory
                WHERE airtable_id IS NOT NULL
                  AND (page_status = 'Active' OR page_status = 'Paused')
                """
            )
        ).fetchall()

        for url, page_status, sessions in rows:
            if sessions is None:
                if pause_on_null and page_status == "Active":
                    to_pause.append(url)
                    to_pause_from_na.append(url)
                # Paused + NULL: leave as Paused (do not activate without a session count)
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

        paused = _batch_update(to_pause, 'Paused')
        activated = _batch_update(to_activate, 'Active')
        updated = paused + activated

    stats = {
        "total_checked": len(rows),
        "urls_to_pause": len(to_pause),
        "urls_to_pause_from_na": len(to_pause_from_na),
        "urls_to_activate": len(to_activate),
        "paused": paused,
        "activated": activated,
        "updated": updated,
        "threshold": threshold,
        "pause_on_null": pause_on_null,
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


