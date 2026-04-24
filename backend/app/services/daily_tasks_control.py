"""
Kill switch for :mod:`scripts.daily_tasks.run_daily_tasks` (same MySQL as the app).

External: ``UPDATE daily_tasks_control SET stop_requested=1, updated_at=UTC_TIMESTAMP() WHERE id=1;``
The process polls and clears the flag when it stops. Ensure row ``id=1`` exists (created on first run).
"""

import logging
from datetime import datetime
from typing import Optional

from sqlalchemy import text

from app.models.daily_tasks_control import DailyTasksControl
from app.models.db import engine, get_session

logger = logging.getLogger(__name__)

SINGLETON_ID = 1


def ensure_daily_tasks_control_row() -> None:
    with get_session() as session:
        row = session.get(DailyTasksControl, SINGLETON_ID)
        if row is None:
            session.add(
                DailyTasksControl(
                    id=SINGLETON_ID,
                    stop_requested=False,
                    updated_at=datetime.utcnow(),
                )
            )
            session.commit()
            logger.info("[daily_tasks_control] Created daily_tasks_control id=1")


def peek_daily_tasks_stop() -> bool:
    """
    Return True if ``stop_requested`` is set, without changing the row.
    Use from SQLAlchemy hooks (avoids re-entry via ORM commit).
    """
    try:
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    "SELECT stop_requested FROM daily_tasks_control "
                    "WHERE id = :id"
                ),
                {"id": SINGLETON_ID},
            ).one_or_none()
    except Exception as e:  # noqa: BLE001 — table may not exist yet
        logger.debug("peek_daily_tasks_stop: %s", e)
        return False
    if not row:
        return False
    return bool(row[0])


def consume_daily_tasks_stop() -> bool:
    """
    If ``stop_requested`` is set, clear it and return True (one shot).
    Uses a separate connection so ORM :func:`before_commit` hooks do not re-enter.
    """
    try:
        now = datetime.utcnow()
        with engine.begin() as conn:
            r = conn.execute(
                text(
                    "UPDATE daily_tasks_control SET stop_requested=0, "
                    "updated_at=:ts WHERE id=:id AND stop_requested=1"
                ),
                {"id": SINGLETON_ID, "ts": now},
            )
            n = r.rowcount or 0
    except Exception as e:  # noqa: BLE001
        logger.debug("consume_daily_tasks_stop: %s", e)
        return False
    if n:
        logger.warning(
            "[daily_tasks_control] Stop consumed (kill switch cleared) — run will abort on this commit"
        )
    return bool(n)


def get_control_state() -> dict:
    """Read singleton row; ensure it exists. Used by API and UI."""
    ensure_daily_tasks_control_row()
    with get_session() as session:
        row = session.get(DailyTasksControl, SINGLETON_ID)
        if not row:
            return {
                "id": SINGLETON_ID,
                "stop_requested": False,
                "updated_at": None,
                "note": None,
            }
        return {
            "id": row.id,
            "stop_requested": bool(row.stop_requested),
            "updated_at": row.updated_at,
            "note": row.note,
        }


def set_stop_requested(
    value: bool,
    *,
    note: Optional[str] = None,
) -> dict:
    """
    Set ``stop_requested`` (e.g. True from the admin UI to stop the next commit in the
    running orchestrator). Commits the ORM row (not the same process as the batch unless co-hosted).
    """
    ensure_daily_tasks_control_row()
    now = datetime.utcnow()
    with get_session() as session:
        row = session.get(DailyTasksControl, SINGLETON_ID)
        if not row:
            row = DailyTasksControl(
                id=SINGLETON_ID, stop_requested=value, updated_at=now, note=note
            )
            session.add(row)
        else:
            row.stop_requested = value
            row.updated_at = now
            if note is not None:
                row.note = note
        session.commit()
    return get_control_state()
