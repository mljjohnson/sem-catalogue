"""
While :mod:`scripts.daily_tasks.run_daily_tasks` is active, stop is detected via:

1. ORM ``before_commit`` — every ``Session.commit`` peeks ``daily_tasks_control``
2. Background poller — every ``DAILY_TASKS_KILL_POLL_SECONDS`` (default 300)
3. Cooperative checks — ``raise_if_daily_tasks_killed`` / ``note_if_stop_requested``
   (phase boundaries and long-step wait loops)

External: ``UPDATE daily_tasks_control SET stop_requested=1 WHERE id=1``.

On stop: a process-local latch / event causes following commits and checks to raise
:exc:`DailyTasksKilled`. When the kill context exits,
:func:`daily_tasks_control.consume_daily_tasks_stop` clears the row.
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Optional

from sqlalchemy import event
from sqlalchemy.orm import Session

from app.services.daily_tasks_control import consume_daily_tasks_stop, peek_daily_tasks_stop

logger = logging.getLogger(__name__)

_DEFAULT_POLL_SECONDS = 300


class DailyTasksKilled(Exception):
    """Raised when the DB kill switch was set (commit, poll, or cooperative check)."""


_ACTIVE: ContextVar[bool] = ContextVar("daily_tasks_kill_active", default=False)
_STATS: ContextVar[Optional[dict[str, Any]]] = ContextVar("daily_tasks_kill_stats", default=None)
_LATCH: ContextVar[bool] = ContextVar("daily_tasks_kill_latch", default=False)

# Thread-safe: ContextVars are not visible across the poller thread.
_kill_event = threading.Event()
_poller_stop = threading.Event()
_stats_holder: Optional[dict[str, Any]] = None
_poller_thread: Optional[threading.Thread] = None

_installed = False


def kill_poll_interval_seconds() -> float:
    """How often long steps re-check the kill switch (default 5 minutes)."""
    raw = (os.getenv("DAILY_TASKS_KILL_POLL_SECONDS") or "").strip()
    if not raw:
        return float(_DEFAULT_POLL_SECONDS)
    try:
        return max(5.0, float(raw))
    except ValueError:
        return float(_DEFAULT_POLL_SECONDS)


def _arm_kill(stats: Optional[dict[str, Any]] = None) -> None:
    """Latch stop for this process (safe from poller or main)."""
    _kill_event.set()
    try:
        _LATCH.set(True)
    except LookupError:
        pass
    ref = stats if stats is not None else _STATS.get()
    if ref is None:
        ref = _stats_holder
    if ref is not None:
        ref["stopped_by"] = "daily_tasks_control"


def is_stop_latched() -> bool:
    return _kill_event.is_set() or bool(_LATCH.get())


def note_if_stop_requested(all_stats: dict[str, Any]) -> bool:
    """Stamp ``all_stats`` and return True if stop is latched or set in DB."""
    if all_stats.get("stopped_by") == "daily_tasks_control":
        return True
    if is_stop_latched():
        all_stats["stopped_by"] = "daily_tasks_control"
        return True
    if _ACTIVE.get() and peek_daily_tasks_stop():
        _arm_kill(all_stats)
        logger.warning(
            "[daily_tasks_kill] stop_requested=1 on cooperative check — arming kill latch"
        )
        return True
    return False


def raise_if_daily_tasks_killed() -> None:
    """Raise :exc:`DailyTasksKilled` if the stop flag is latched or set in DB."""
    if not _ACTIVE.get() and not _kill_event.is_set():
        return
    if is_stop_latched() or peek_daily_tasks_stop():
        _arm_kill()
        logger.warning(
            "[daily_tasks_kill] stop_requested — raising DailyTasksKilled"
        )
        raise DailyTasksKilled(
            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
        )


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
        if not (is_stop_latched() or peek_daily_tasks_stop()):
            return
        _arm_kill()
        logger.warning(
            "[daily_tasks_kill] stop_requested=1 on commit — aborting transaction (DailyTasksKilled)"
        )
        raise DailyTasksKilled(
            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
        )


def _poller_loop() -> None:
    interval = kill_poll_interval_seconds()
    logger.info(
        "[daily_tasks_kill] background poller started (every %.0fs)", interval
    )
    while not _poller_stop.wait(timeout=interval):
        if not _ACTIVE.get() and _stats_holder is None:
            continue
        if is_stop_latched():
            continue
        try:
            if peek_daily_tasks_stop():
                _arm_kill(_stats_holder)
                logger.warning(
                    "[daily_tasks_kill] stop_requested=1 on %.0fs poll — latch set "
                    "(in-flight work without commits will abort at next check)",
                    interval,
                )
        except Exception as e:  # noqa: BLE001
            logger.debug("[daily_tasks_kill] poller peek failed: %s", e)


@contextmanager
def daily_tasks_kill_context(all_stats: dict[str, Any]):
    """
    Activate the kill switch for ORM commits + background polling in this block.
    """
    global _stats_holder, _poller_thread

    t1 = _ACTIVE.set(True)
    t2 = _STATS.set(all_stats)
    t3 = _LATCH.set(False)
    _kill_event.clear()
    _poller_stop.clear()
    _stats_holder = all_stats

    _poller_thread = threading.Thread(
        target=_poller_loop,
        name="daily-tasks-kill-poller",
        daemon=True,
    )
    _poller_thread.start()
    try:
        yield
    finally:
        _poller_stop.set()
        if _poller_thread is not None:
            _poller_thread.join(timeout=2.0)
            _poller_thread = None
        _ACTIVE.reset(t1)
        _STATS.reset(t2)
        _LATCH.reset(t3)
        _stats_holder = None
        _kill_event.clear()
        consume_daily_tasks_stop()
