"""
While :mod:`scripts.daily_tasks.run_daily_tasks` is active, check the kill switch
before **every** ORM :meth:`sqlalchemy.orm.Session.commit` via ``before_commit``.

External: ``UPDATE daily_tasks_control SET stop_requested=1 WHERE id=1``.

On stop: ``peek_daily_tasks_stop`` (no consumer race under concurrency); a process-local latch then
causes every following commit in the block to fail until the context exits, when
:func:`daily_tasks_control.consume_daily_tasks_stop` clears the row. ``all_stats`` may be updated, and
:exc:`DailyTasksKilled` is raised so the commit is aborted.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Optional

from sqlalchemy import event
from sqlalchemy.orm import Session

from app.services.daily_tasks_control import consume_daily_tasks_stop, peek_daily_tasks_stop

logger = logging.getLogger(__name__)


class DailyTasksKilled(Exception):
    """Raised when a commit is blocked because the DB kill switch was set."""


_ACTIVE: ContextVar[bool] = ContextVar("daily_tasks_kill_active", default=False)
_STATS: ContextVar[Optional[dict[str, Any]]] = ContextVar("daily_tasks_kill_stats", default=None)
_LATCH: ContextVar[bool] = ContextVar("daily_tasks_kill_latch", default=False)

_installed = False


def install_daily_tasks_kill_listener() -> None:
    """Idempotent: register ``before_commit`` on :class:`sqlalchemy.orm.Session`."""
    global _installed
    if _installed:
        return
    _installed = True

    @event.listens_for(Session, "before_commit", propagate=True)
    def _before_commit(ses: Session) -> None:  # noqa: ARG001
        if not _ACTIVE.get():
            return
        if not (_LATCH.get() or peek_daily_tasks_stop()):
            return
        _LATCH.set(True)
        ref = _STATS.get()
        if ref is not None:
            ref["stopped_by"] = "daily_tasks_control"
        logger.warning(
            "[daily_tasks_kill] stop_requested=1 on commit — aborting transaction (DailyTasksKilled)"
        )
        raise DailyTasksKilled(
            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
        )


@contextmanager
def daily_tasks_kill_context(all_stats: dict[str, Any]):
    """
    Activate the kill switch for all :class:`~sqlalchemy.orm.Session` commits in this block.
    """
    t1 = _ACTIVE.set(True)
    t2 = _STATS.set(all_stats)
    t3 = _LATCH.set(False)
    try:
        yield
    finally:
        _ACTIVE.reset(t1)
        _STATS.reset(t2)
        _LATCH.reset(t3)
        consume_daily_tasks_stop()
