"""Align ``content_pages.catalogued`` with finished deterministic content_beta_runs.

Used by the CLI script and ``POST /content-api/admin/backfill-catalogued-from-runs``.

  complete / no_data / redirected / unreachable → catalogued=1
  failed → catalogued=2
  pending / running / queued / cancelled → left unchanged
  no finished run → left unchanged (stays 0 for C1 backlog)

Dry-run / response also includes ``remaining_zero_breakdown``: how many
``catalogued=0`` rows actually have associated runs/extracts (so we do not
guess “LLM-only” vs “never catalogued”).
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


def _remaining_zero_breakdown(session, *, dialect: str) -> dict[str, Any]:
    """Classify ``catalogued=0`` pages by real linked data (mutually exclusive)."""
    st = _status_path(dialect, alias="")
    active_list = ", ".join(f"'{s}'" for s in _ACTIVE)

    breakdown_sql = f"""
        SELECT
            COUNT(*) AS catalogued_0,
            SUM(CASE WHEN fin_det.url IS NOT NULL THEN 1 ELSE 0 END)
                AS finished_deterministic,
            SUM(CASE
                WHEN fin_det.url IS NULL AND act_det.url IS NOT NULL THEN 1
                ELSE 0 END) AS active_deterministic_only,
            SUM(CASE
                WHEN fin_det.url IS NULL
                 AND fin_other.url IS NOT NULL THEN 1
                ELSE 0 END) AS finished_other_engine,
            SUM(CASE
                WHEN fin_det.url IS NULL
                 AND fin_other.url IS NULL
                 AND any_beta.url IS NOT NULL THEN 1
                ELSE 0 END) AS other_beta_run_only,
            SUM(CASE
                WHEN fin_det.url IS NULL
                 AND any_beta.url IS NULL
                 AND (leg_url.url IS NOT NULL OR leg_pid.page_id IS NOT NULL)
                THEN 1 ELSE 0 END) AS legacy_extract_only,
            SUM(CASE
                WHEN fin_det.url IS NULL
                 AND any_beta.url IS NULL
                 AND leg_url.url IS NULL
                 AND leg_pid.page_id IS NULL
                THEN 1 ELSE 0 END) AS no_associated_run_or_extract,
            SUM(CASE WHEN with_cards.url IS NOT NULL THEN 1 ELSE 0 END)
                AS any_beta_run_with_cards
        FROM content_pages p
        LEFT JOIN (
            SELECT DISTINCT url
            FROM content_beta_runs
            WHERE engine = :engine
              AND {st} NOT IN ({active_list})
        ) fin_det ON fin_det.url = p.url
        LEFT JOIN (
            SELECT DISTINCT url
            FROM content_beta_runs
            WHERE engine = :engine
              AND {st} IN ({active_list})
        ) act_det ON act_det.url = p.url
        LEFT JOIN (
            SELECT DISTINCT url
            FROM content_beta_runs
            WHERE engine != :engine
              AND {st} NOT IN ({active_list})
        ) fin_other ON fin_other.url = p.url
        LEFT JOIN (
            SELECT DISTINCT url FROM content_beta_runs
        ) any_beta ON any_beta.url = p.url
        LEFT JOIN (
            SELECT DISTINCT url FROM content_page_extracts
        ) leg_url ON leg_url.url = p.url
        LEFT JOIN (
            SELECT DISTINCT page_id FROM content_page_extracts
        ) leg_pid ON leg_pid.page_id = p.page_id
        LEFT JOIN (
            SELECT DISTINCT url
            FROM content_beta_runs
            WHERE cards_returned > 0
        ) with_cards ON with_cards.url = p.url
        WHERE p.catalogued = 0
    """
    row = session.execute(
        sa.text(breakdown_sql),
        {"engine": _ENGINE},
    ).mappings().first() or {}

    engines_sql = """
        SELECT COALESCE(r.engine, '(null)') AS engine,
               COUNT(DISTINCT p.url) AS urls
        FROM content_pages p
        INNER JOIN content_beta_runs r ON r.url = p.url
        WHERE p.catalogued = 0
        GROUP BY r.engine
        ORDER BY urls DESC
    """
    engines = [
        {"engine": r["engine"], "urls": int(r["urls"] or 0)}
        for r in session.execute(sa.text(engines_sql)).mappings().all()
    ]

    def _i(key: str) -> int:
        return int(row.get(key) or 0)

    return {
        "catalogued_0": _i("catalogued_0"),
        "finished_deterministic": _i("finished_deterministic"),
        "active_deterministic_only": _i("active_deterministic_only"),
        "finished_other_engine": _i("finished_other_engine"),
        "other_beta_run_only": _i("other_beta_run_only"),
        "legacy_extract_only": _i("legacy_extract_only"),
        "no_associated_run_or_extract": _i("no_associated_run_or_extract"),
        "any_beta_run_with_cards": _i("any_beta_run_with_cards"),
        "engines_on_catalogued_0": engines,
        "note": (
            "Mutually exclusive buckets for catalogued=0. "
            "finished_deterministic = backfill candidates. "
            "no_associated_run_or_extract = no content_beta_runs and no "
            "content_page_extracts (by url or page_id)."
        ),
    }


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
        remaining = _remaining_zero_breakdown(session, dialect=dialect)
        result: dict[str, Any] = {
            "apply": bool(apply),
            "engine": _ENGINE,
            "would_set_catalogued_1": to_done,
            "would_set_catalogued_2": to_error,
            "would_update_total": total,
            "before": before,
            "remaining_zero_breakdown": remaining,
            "note": (
                "Sets catalogued=1 (or 2 if latest finished run failed) only when a "
                "finished deterministic content_beta_runs exists. See "
                "remaining_zero_breakdown for what the leftover catalogued=0 "
                "rows actually have linked."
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
        result["remaining_zero_breakdown"] = _remaining_zero_breakdown(
            session, dialect=dialect
        )
        result["message"] = f"Updated {result['updated']} row(s)."
        return result

