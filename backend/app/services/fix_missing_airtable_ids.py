"""
Backfill airtable_id, vertical, primary_category for catalogued pages that are missing them.

Used by:
- API POST /admin/fix-all-missing-airtable-ids (calls run_fix_missing_airtable_ids)
- CLI: scripts/database/fix_all_missing_airtable_ids.py
"""
import os

import sqlalchemy as sa

from app.models.db import get_session
from app.services.airtable import airtable_service


def _normalize_url(url: str) -> str:
    """Normalize URL for comparison (matches script/API logic)."""
    if not url:
        return ""
    url = url.lower().strip()
    url = url.replace("https://", "http://")
    url = url.rstrip("/")
    if url.startswith("http://forbes.com"):
        url = url.replace("http://forbes.com", "http://www.forbes.com")
    return url


def run_fix_missing_airtable_ids(
    dry_run: bool = True,
    batch_size: int | None = None,
) -> dict:
    """
    Fix catalogued pages that are missing airtable_id, in one batch.

    - Only updates existing rows (no inserts).
    - Updates: airtable_id, vertical, primary_category.
    - Processes at most `batch_size` rows per run (default from env FIX_AIRTABLE_BATCH_SIZE or 200).

    Returns a dict with: fixed, not_in_airtable, remaining, batch_size, batch_processed, total_missing_before.
    """
    if batch_size is None:
        batch_size = int(os.getenv("FIX_AIRTABLE_BATCH_SIZE", "200"))

    with get_session() as session:
        total_missing = (
            session.execute(
                sa.text(
                    """
                    SELECT COUNT(*)
                    FROM pages_sem_inventory
                    WHERE catalogued = 1
                      AND airtable_id IS NULL
                    """
                )
            ).scalar()
            or 0
        )

        db_records = session.execute(
            sa.text(
                """
                SELECT url, page_id
                FROM pages_sem_inventory
                WHERE catalogued = 1
                  AND airtable_id IS NULL
                ORDER BY last_seen DESC
                LIMIT :limit
                """
            ),
            {"limit": batch_size},
        ).fetchall()

    if not db_records:
        return {
            "fixed": 0,
            "not_in_airtable": 0,
            "remaining": int(total_missing),
            "batch_size": int(batch_size),
            "batch_processed": 0,
            "total_missing_before": int(total_missing),
            "dry_run": dry_run,
        }

    airtable_records = airtable_service.fetch_all_records()
    airtable_by_url: dict[str, dict] = {}
    for record in airtable_records:
        url = record.get("landing_page")
        if url:
            normalized = _normalize_url(url)
            airtable_by_url[normalized] = {
                "original_url": url,
                "airtable_id": record.get("airtable_record_id"),
                "vertical": record.get("vertical"),
                "category": record.get("primary_category"),
            }

    fixed = 0
    not_in_airtable = 0

    with get_session() as session:
        for url, page_id in db_records:
            normalized = _normalize_url(url)
            if normalized in airtable_by_url:
                at_data = airtable_by_url[normalized]
                if not dry_run:
                    url_clean = url.rstrip("/")
                    result = session.execute(
                        sa.text(
                            """
                            UPDATE pages_sem_inventory
                            SET airtable_id      = :airtable_id,
                                vertical         = :vertical,
                                primary_category = :category
                            WHERE url = :url OR url = :url_with_slash
                            """
                        ),
                        {
                            "airtable_id": at_data["airtable_id"],
                            "vertical": at_data["vertical"],
                            "category": at_data["category"],
                            "url": url_clean,
                            "url_with_slash": url_clean + "/",
                        },
                    )
                    if result.rowcount > 0:
                        fixed += result.rowcount
                        if fixed % 100 == 0:
                            session.commit()
                else:
                    fixed += 1
            else:
                not_in_airtable += 1
        if not dry_run:
            session.commit()

    remaining_after = max(int(total_missing) - len(db_records), 0)
    return {
        "fixed": int(fixed),
        "not_in_airtable": int(not_in_airtable),
        "remaining": int(remaining_after),
        "batch_size": int(batch_size),
        "batch_processed": len(db_records),
        "total_missing_before": int(total_missing),
        "dry_run": dry_run,
    }
