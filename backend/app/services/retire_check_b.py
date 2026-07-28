"""Retire existing ``?check=b`` CMS variant rows as dead (status 410).

New ``check=b`` inserts keep the normal catalogue / sync path. This only
backfills rows already in the DB so they:

  * are auto-excluded from Content Catalogue / workspace (``AUTO_EXCLUDED``)
  * drop out of SEM dashboard + CSV export (``query_pages`` skips dead status)
  * are skipped by BQ session sync, check=b session copy, and low-sessions
    page_status flips

Used by ``POST /content-api/admin/retire-check-b``.
"""
from __future__ import annotations

from typing import Any

from sqlalchemy import text

from app.models.db import get_session
from app.services.exclusions import (
    AUTO_EXCLUDED_STATUS_CODES,
    RETIRED_CHECK_B_STATUS,
    dead_status_sql_tuple,
)


def run_retire_check_b(*, apply: bool = False, sample_limit: int = 20) -> dict[str, Any]:
    """Dry-run or set ``status_code=410`` on existing check=b inventory rows."""
    sample_limit = max(0, min(int(sample_limit), 100))
    dead = dead_status_sql_tuple()
    dead_csv = ",".join(str(c) for c in dead)
    target = int(RETIRED_CHECK_B_STATUS)

    with get_session() as session:
        sem_rows = session.execute(
            text(
                f"""
                SELECT id, url, status_code, catalogued
                FROM pages_sem_inventory
                WHERE LOWER(url) LIKE '%check=b%'
                  AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                """
            )
        ).mappings().all()

        content_rows = session.execute(
            text(
                f"""
                SELECT id, url, status_code, catalogued
                FROM content_pages
                WHERE LOWER(url) LIKE '%check=b%'
                  AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                """
            )
        ).mappings().all()

        preview = {
            "apply": bool(apply),
            "retired_status_code": target,
            "auto_excluded_status_codes": sorted(AUTO_EXCLUDED_STATUS_CODES),
            "counts": {
                "sem_would_retire": len(sem_rows),
                "content_would_retire": len(content_rows),
            },
            "sample_sem": [
                {"id": r["id"], "url": r["url"], "status_code": r["status_code"]}
                for r in sem_rows[:sample_limit]
            ],
            "sample_content": [
                {"id": r["id"], "url": r["url"], "status_code": r["status_code"]}
                for r in content_rows[:sample_limit]
            ],
            "note": (
                "Sets status_code=410 on existing ?check=b rows only. "
                "New check=b inserts are unchanged. Dead statuses are hidden "
                "from SEM list/export and skipped by session / page_status syncs."
            ),
        }

        if not apply:
            return {
                **preview,
                "sem_retired": 0,
                "content_retired": 0,
                "message": "Dry-run only. Pass apply=true to set status_code=410.",
            }

        sem_retired = 0
        if sem_rows:
            ids = [int(r["id"]) for r in sem_rows]
            for i in range(0, len(ids), 400):
                batch = ids[i : i + 400]
                id_list = ",".join(str(x) for x in batch)
                r = session.execute(
                    text(
                        f"UPDATE pages_sem_inventory SET status_code = :st "
                        f"WHERE id IN ({id_list})"
                    ),
                    {"st": target},
                )
                sem_retired += int(r.rowcount or 0)

        content_retired = 0
        if content_rows:
            ids = [int(r["id"]) for r in content_rows]
            for i in range(0, len(ids), 400):
                batch = ids[i : i + 400]
                id_list = ",".join(str(x) for x in batch)
                r = session.execute(
                    text(
                        f"UPDATE content_pages SET status_code = :st "
                        f"WHERE id IN ({id_list})"
                    ),
                    {"st": target},
                )
                content_retired += int(r.rowcount or 0)

        session.commit()

    return {
        **preview,
        "sem_retired": sem_retired,
        "content_retired": content_retired,
        "message": (
            f"Retired {sem_retired} SEM + {content_retired} content check=b "
            f"row(s) to status_code={target}."
        ),
    }
