"""Align ``content_pages.catalogued`` with finished deterministic content_beta_runs.

Used by the CLI script and ``POST /content-api/admin/backfill-catalogued-from-runs``.

  complete / no_data / redirected / unreachable → catalogued=1
  failed → catalogued=2
  pending / running / queued / cancelled → left unchanged
  no finished run → left unchanged (stays 0 for C1 backlog)
"""
from __future__ import annotations

from typing import Any

import sqlalchemy as sa

from app.models.db import get_session

_ENGINE = "deterministic"
_ACTIVE = ("pending", "running", "queued", "cancelled")


def _status_path(dialect: str, *, alias: str = "r") -> str:
    col = f"{alias}.debug" if alias else "debug"
    if dialect == "mysql":
        return f"JSON_UNQUOTE(JSON_EXTRACT({col}, '$.status'))"
    return f"json_extract({col}, '$.status')"


def run_backfill_catalogued_from_runs(*, apply: bool = False) -> dict[str, Any]:
    """Return counts; when ``apply=True`` write updates and return after-counts."""
    with get_session() as session:
        dialect = session.bind.dialect.name
        inner_st = _status_path(dialect, alias="")
        outer_st = _status_path(dialect, alias="r")
        active_list = ", ".join(f"'{s}'" for s in _ACTIVE)

        summary_sql = f"""
            SELECT
                SUM(CASE WHEN target = 1 THEN 1 ELSE 0 END) AS to_done,
                SUM(CASE WHEN target = 2 THEN 1 ELSE 0 END) AS to_error,
                COUNT(*) AS total
            FROM (
                SELECT p.id,
                       CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END AS target
                FROM content_pages p
                INNER JOIN content_beta_runs r ON r.url = p.url
                INNER JOIN (
                    SELECT url, MAX(id) AS max_id
                    FROM content_beta_runs
                    WHERE engine = :engine
                      AND {inner_st} NOT IN ({active_list})
                    GROUP BY url
                ) fin ON r.id = fin.max_id
                WHERE r.engine = :engine
                  AND p.catalogued != CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END
            ) x
        """
        row = session.execute(
            sa.text(summary_sql),
            {"engine": _ENGINE},
        ).mappings().first()
        to_done = int(row["to_done"] or 0) if row else 0
        to_error = int(row["to_error"] or 0) if row else 0
        total = int(row["total"] or 0) if row else 0

        def _counts() -> dict[str, int]:
            return {
                "catalogued_0": int(
                    session.execute(
                        sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 0")
                    ).scalar()
                    or 0
                ),
                "catalogued_1": int(
                    session.execute(
                        sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 1")
                    ).scalar()
                    or 0
                ),
                "catalogued_2": int(
                    session.execute(
                        sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 2")
                    ).scalar()
                    or 0
                ),
            }

        before = _counts()
        result: dict[str, Any] = {
            "apply": bool(apply),
            "engine": _ENGINE,
            "would_set_catalogued_1": to_done,
            "would_set_catalogued_2": to_error,
            "would_update_total": total,
            "before": before,
            "note": (
                "Sets catalogued=1 (or 2 if latest finished run failed) only when a "
                "finished deterministic content_beta_runs exists. Leaves true "
                "never-run pages at catalogued=0 for C1."
            ),
        }

        if total == 0:
            result["updated"] = 0
            result["after"] = before
            result["message"] = "Nothing to update."
            return result

        if not apply:
            result["updated"] = 0
            result["after"] = before
            result["message"] = "Dry-run only. Pass apply=true to write."
            return result

        update_sql = f"""
            UPDATE content_pages p
            INNER JOIN content_beta_runs r ON r.url = p.url
            INNER JOIN (
                SELECT url, MAX(id) AS max_id
                FROM content_beta_runs
                WHERE engine = :engine
                  AND {inner_st} NOT IN ({active_list})
                GROUP BY url
            ) fin ON r.id = fin.max_id
            SET p.catalogued = CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END,
                p.last_seen = CURDATE()
            WHERE r.engine = :engine
              AND p.catalogued != CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END
        """
        exec_result = session.execute(sa.text(update_sql), {"engine": _ENGINE})
        session.commit()
        after = _counts()
        result["updated"] = int(exec_result.rowcount or 0)
        result["after"] = after
        result["message"] = f"Updated {result['updated']} row(s)."
        return result
