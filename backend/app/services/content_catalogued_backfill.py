"""Align ``content_pages.catalogued`` for C1 backlog hygiene.

Same intent as the staging one-off ``mark_content_pages_catalogued_done.py``,
but selective:

  * **Ignore** pending / running / queued / cancelled as “has data”
    (wrongly queued work).
  * **Has finished data** (any engine finished run, or legacy
    ``content_page_extracts``) → ``catalogued=1`` (or ``2`` if latest
    finished run failed).
  * **Excluded** (manual flag, auto dead/redirect status, or exclusion rule)
    → ``catalogued=1`` (done — out of C1).
  * **True no-data** (not excluded, no finished run, no legacy extract)
    → leave ``catalogued=0`` for C1.

On ``apply=true`` (default ``cancel_active=true``), also cancel
pending/running/queued deterministic runs so the wrong queue does not drain.

Used by ``POST /content-api/admin/backfill-catalogued-from-runs``.
"""
from __future__ import annotations

from datetime import date
from typing import Any

import sqlalchemy as sa
from sqlalchemy import update

from app.models.db import get_session
from app.models.tables import ContentBetaRun, ContentPage
from app.services.exclusions import excluded_clause, load_rules

_ACTIVE = ("pending", "running", "queued", "cancelled")


def _status_path(dialect: str, *, alias: str = "") -> str:
    col = f"{alias}.debug" if alias else "debug"
    if dialect == "mysql":
        return f"JSON_UNQUOTE(JSON_EXTRACT({col}, '$.status'))"
    return f"json_extract({col}, '$.status')"


def _counts(session) -> dict[str, int]:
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


def _plan_counts(session, *, dialect: str) -> dict[str, Any]:
    """Dry-run plan: finished data (ignore active) + exclusions + legacy."""
    st = _status_path(dialect, alias="")
    outer_st = _status_path(dialect, alias="r")
    active_list = ", ".join(f"'{s}'" for s in _ACTIVE)

    rules = load_rules(session)
    excl_ids = {
        int(i)
        for i in session.execute(
            sa.select(ContentPage.id).where(excluded_clause(session, rules))
        ).scalars().all()
    }

    finished_map_sql = f"""
        SELECT r.url AS url,
               CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END AS target
        FROM content_beta_runs r
        INNER JOIN (
            SELECT url, MAX(id) AS max_id
            FROM content_beta_runs
            WHERE {st} NOT IN ({active_list})
            GROUP BY url
        ) x ON r.id = x.max_id
    """
    finished = {
        row["url"]: int(row["target"])
        for row in session.execute(sa.text(finished_map_sql)).mappings().all()
    }

    legacy_urls = {
        u
        for u in session.execute(
            sa.text(
                """
                SELECT DISTINCT url FROM content_page_extracts
                WHERE url IS NOT NULL AND url != ''
                UNION
                SELECT DISTINCT p.url
                FROM content_pages p
                INNER JOIN content_page_extracts e ON e.page_id = p.page_id
                """
            )
        ).scalars().all()
        if u
    }

    active_only_urls = {
        u
        for u in session.execute(
            sa.text(
                f"""
                SELECT DISTINCT url FROM content_beta_runs
                WHERE {st} IN ('pending', 'running', 'queued')
                  AND url NOT IN (
                    SELECT DISTINCT url FROM content_beta_runs
                    WHERE {st} NOT IN ({active_list})
                  )
                """
            )
        ).scalars().all()
        if u
    }

    zero_pages = session.execute(
        sa.select(ContentPage.id, ContentPage.url).where(ContentPage.catalogued == 0)
    ).all()

    would_1_finished = 0
    would_2_finished = 0
    would_1_excluded = 0
    would_remain_0 = 0
    active_only_ignored = 0

    for pid, url in zero_pages:
        is_excl = pid in excl_ids
        target = finished.get(url)
        has_legacy = url in legacy_urls
        if url in active_only_urls:
            active_only_ignored += 1

        if is_excl:
            would_1_excluded += 1
            continue
        if target == 2:
            would_2_finished += 1
            continue
        if target == 1 or has_legacy:
            would_1_finished += 1
            continue
        would_remain_0 += 1

    return {
        "catalogued_0": len(zero_pages),
        "would_set_catalogued_1_from_finished_or_legacy": would_1_finished,
        "would_set_catalogued_2_from_finished": would_2_finished,
        "would_set_catalogued_1_from_excluded": would_1_excluded,
        "would_remain_catalogued_0_true_no_data": would_remain_0,
        "active_only_ignored_as_data": active_only_ignored,
        "excluded_page_ids": excl_ids,
        "finished_by_url": finished,
        "legacy_urls": legacy_urls,
        "note": (
            "Pending/running/queued ignored as data. Excluded → catalogued=1. "
            "Finished run (any engine) or legacy extract → 1/2. "
            "Only true no-data stays at 0."
        ),
    }


def _cancel_active_det_runs(session, *, dialect: str) -> int:
    """Cancel all pending/running/queued deterministic runs (wrong queue cleanup)."""
    st = _status_path(dialect, alias="r")

    if dialect == "mysql":
        sql = f"""
            UPDATE content_beta_runs r
            SET r.debug = JSON_SET(
                COALESCE(r.debug, JSON_OBJECT()),
                '$.status', 'cancelled',
                '$.cancelled_by', 'catalogued_backfill',
                '$.cancelled_reason',
                'Wrongly queued / stale active run cleared by catalogued backfill'
            )
            WHERE r.engine = 'deterministic'
              AND {st} IN ('pending', 'running', 'queued')
        """
        result = session.execute(sa.text(sql))
        return int(result.rowcount or 0)

    st0 = _status_path(dialect, alias="")
    rows = session.execute(
        sa.text(
            f"""
            SELECT id FROM content_beta_runs
            WHERE engine = 'deterministic'
              AND {st0} IN ('pending', 'running', 'queued')
            """
        )
    ).scalars().all()
    n = 0
    for rid in rows:
        run = session.get(ContentBetaRun, rid)
        if not run:
            continue
        dbg = dict(run.debug or {})
        dbg["status"] = "cancelled"
        dbg["cancelled_by"] = "catalogued_backfill"
        dbg["cancelled_reason"] = (
            "Wrongly queued / stale active run cleared by catalogued backfill"
        )
        run.debug = dbg
        n += 1
    session.flush()
    return n


def run_backfill_catalogued_from_runs(
    *,
    apply: bool = False,
    cancel_active: bool = True,
) -> dict[str, Any]:
    """Plan or apply catalogued flag hygiene; optionally cancel wrong active runs."""
    with get_session() as session:
        dialect = session.bind.dialect.name
        before = _counts(session)
        plan = _plan_counts(session, dialect=dialect)

        would_1 = (
            plan["would_set_catalogued_1_from_finished_or_legacy"]
            + plan["would_set_catalogued_1_from_excluded"]
        )
        would_2 = plan["would_set_catalogued_2_from_finished"]
        would_total = would_1 + would_2

        result: dict[str, Any] = {
            "apply": bool(apply),
            "cancel_active": bool(cancel_active),
            "would_set_catalogued_1": would_1,
            "would_set_catalogued_2": would_2,
            "would_update_total": would_total,
            "would_remain_catalogued_0_true_no_data": plan[
                "would_remain_catalogued_0_true_no_data"
            ],
            "plan": {
                "from_finished_or_legacy_1": plan[
                    "would_set_catalogued_1_from_finished_or_legacy"
                ],
                "from_finished_2": plan["would_set_catalogued_2_from_finished"],
                "from_excluded_1": plan["would_set_catalogued_1_from_excluded"],
                "remain_0_true_no_data": plan[
                    "would_remain_catalogued_0_true_no_data"
                ],
                "active_only_ignored_as_data": plan["active_only_ignored_as_data"],
            },
            "before": before,
            "note": plan["note"],
        }

        if not apply:
            result["updated"] = 0
            result["cancelled_active_runs"] = 0
            result["after"] = before
            result["message"] = (
                "Dry-run only. Pass apply=true to write. "
                "Default cancel_active=true clears pending/running/queued det runs."
            )
            return result

        excl_ids = plan["excluded_page_ids"]
        finished = plan["finished_by_url"]
        legacy_urls = plan["legacy_urls"]
        today = date.today()

        ids_to_1: list[int] = []
        ids_to_2: list[int] = []

        zero_pages = session.execute(
            sa.select(ContentPage.id, ContentPage.url).where(ContentPage.catalogued == 0)
        ).all()
        for pid, url in zero_pages:
            if pid in excl_ids:
                ids_to_1.append(pid)
                continue
            target = finished.get(url)
            if target == 2:
                ids_to_2.append(pid)
            elif target == 1 or url in legacy_urls:
                ids_to_1.append(pid)

        updated = 0
        for chunk_start in range(0, len(ids_to_1), 1000):
            chunk = ids_to_1[chunk_start : chunk_start + 1000]
            session.execute(
                update(ContentPage)
                .where(ContentPage.id.in_(chunk))
                .values(catalogued=1, last_seen=today)
            )
            updated += len(chunk)
        for chunk_start in range(0, len(ids_to_2), 1000):
            chunk = ids_to_2[chunk_start : chunk_start + 1000]
            session.execute(
                update(ContentPage)
                .where(ContentPage.id.in_(chunk))
                .values(catalogued=2, last_seen=today)
            )
            updated += len(chunk)

        cancelled = 0
        if cancel_active:
            cancelled = _cancel_active_det_runs(session, dialect=dialect)

        session.commit()
        after = _counts(session)
        result["updated"] = updated
        result["cancelled_active_runs"] = cancelled
        result["after"] = after
        result["would_remain_catalogued_0_true_no_data"] = after["catalogued_0"]
        result["message"] = (
            f"Updated {updated} page flag(s); cancelled {cancelled} active run(s). "
            f"catalogued=0 remaining (true no-data / not excluded): "
            f"{after['catalogued_0']}."
        )
        return result
