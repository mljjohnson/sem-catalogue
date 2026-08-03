"""Run the SEM cataloguer (daily phase B1) inside the API process, on demand.

Same work the daily job does — `process_uncatalogued()` over every
`pages_sem_inventory` row with `catalogued=0 AND status_code IN (0, 200)` — so
a batch queued by `sem_recatalogue_batch` can be drained without waiting for
the nightly run.

The run is detached (`asyncio.create_task`) because a 1,000-URL batch takes tens
of minutes; the caller gets an immediate acknowledgement and polls `status()`.
Progress comes from the pending count falling, since that is the queue itself,
plus the per-URL progress lines `run_batch` prints to the container log.

Two guards, because double-cataloguing the same rows means paying OpenAI twice:

* in-process — one run at a time per API process
* cross-process — refuses to start while a `llm_cataloguing` row in `task_logs`
  is still `running`, which is how the daily job in the other container
  announces itself. A row left `running` by a crashed process would block
  forever, so rows older than `_STALE_AFTER` are ignored, and `force=True`
  overrides.

Interruption uses `run_batch`'s existing `stop_check` hook: workers finish the
URL in flight, then drain the queue without processing. The
`daily_tasks_control` kill switch does NOT cover this path — that one is armed
by the orchestrator's commit hook, which isn't active here.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Any, Optional

from sqlalchemy import text

from app.models.db import get_session

logger = logging.getLogger(__name__)

TASK_NAME = "llm_cataloguing"
MAX_CONCURRENCY = 10
DEFAULT_CONCURRENCY = 5
# Longer than any plausible B1 run; past this a "running" row is a crash relic.
_STALE_AFTER = timedelta(hours=6)

_tasks: set["asyncio.Task[None]"] = set()

_run: dict[str, Any] = {
    "running": False,
    "started_at": None,
    "finished_at": None,
    "params": None,
    "queued_at_start": None,
    "stats": None,
    "error": None,
    "stop_requested": False,
}


class CatalogueRunConflict(RuntimeError):
    """A cataloguing run is already in flight (here or in the daily container)."""

    def __init__(self, message: str, detail: dict[str, Any]):
        super().__init__(message)
        self.detail = detail


def pending_count() -> int:
    """Rows the cataloguer would pick up right now — the same filter as B1."""
    with get_session() as session:
        return int(
            session.execute(
                text(
                    "SELECT COUNT(*) FROM pages_sem_inventory "
                    "WHERE catalogued = 0 AND status_code IN (0, 200)"
                )
            ).scalar()
            or 0
        )


def running_elsewhere() -> Optional[dict[str, Any]]:
    """A fresh `running` llm_cataloguing row, i.e. the daily job is mid-flight."""
    cutoff = datetime.utcnow() - _STALE_AFTER
    with get_session() as session:
        row = session.execute(
            text(
                "SELECT id, started_at FROM task_logs "
                "WHERE task_name = :name AND status = 'running' "
                "AND started_at >= :cutoff "
                "ORDER BY id DESC LIMIT 1"
            ),
            {"name": TASK_NAME, "cutoff": cutoff},
        ).mappings().first()
    if not row:
        return None
    started = row["started_at"]
    return {
        "task_log_id": row["id"],
        "started_at": started.isoformat() if started else None,
    }


def status() -> dict[str, Any]:
    """Current run state plus the live queue depth."""
    out = {k: v for k, v in _run.items()}
    out["pending"] = pending_count()
    if _run["running"] and _run["queued_at_start"]:
        done = max(0, int(_run["queued_at_start"]) - out["pending"])
        out["progress"] = {
            "queued_at_start": _run["queued_at_start"],
            "completed": done,
            "remaining": out["pending"],
        }
    return out


def request_stop() -> dict[str, Any]:
    """Ask a running batch to stop after the URLs currently in flight."""
    if not _run["running"]:
        return {"stopping": False, "reason": "no run in progress"}
    _run["stop_requested"] = True
    logger.warning("[catalogue-pending] stop requested")
    return {"stopping": True, "note": "URLs in flight finish; the rest are left pending."}


def _should_stop() -> bool:
    return bool(_run["stop_requested"])


def _hold_task(task: "asyncio.Task[None]") -> None:
    """Keep a strong reference for the life of the run.

    The event loop only holds a weak one, so a task nobody references can be
    garbage-collected mid-execution — a 40-minute batch could vanish silently.
    """
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)


async def _run_catalogue(count: Optional[int], concurrency: int, engine: Optional[str]) -> None:
    from app.tools.process_uncatalogued import process_uncatalogued  # noqa: PLC0415

    try:
        stats = await process_uncatalogued(
            count=count,
            concurrency=concurrency,
            enable_logging=True,
            engine=engine,
            stop_check=_should_stop,
        )
        _run["stats"] = stats
        logger.info("[catalogue-pending] finished: %s", stats)
    except Exception as e:  # noqa: BLE001
        _run["error"] = str(e)
        logger.exception("[catalogue-pending] failed")
    finally:
        _run["running"] = False
        _run["finished_at"] = datetime.utcnow().isoformat()
        _run["stop_requested"] = False


async def start(
    *,
    count: Optional[int] = None,
    concurrency: int = DEFAULT_CONCURRENCY,
    engine: Optional[str] = None,
    force: bool = False,
) -> dict[str, Any]:
    """Kick off a detached cataloguing run. Raises CatalogueRunConflict if busy.

    Returns as soon as the run is scheduled — the caller's request must not be
    held open for the batch, which takes tens of minutes.

    Claims the slot by setting `running` BEFORE the first await, so two
    overlapping requests can't both pass the guard; it's released again if the
    pre-flight checks then reject the run. Those checks hit the DB, so they go
    through a thread rather than stalling the event loop for every other request.
    """
    if _run["running"]:
        raise CatalogueRunConflict(
            "A cataloguing run is already in progress in this process.",
            {"where": "api", "running": True, "started_at": _run["started_at"]},
        )

    _run["running"] = True
    try:
        if not force:
            other = await asyncio.to_thread(running_elsewhere)
            if other:
                raise CatalogueRunConflict(
                    "The daily cataloguer is already running — starting a second "
                    "run would catalogue the same rows twice. Pass force=true to "
                    "override.",
                    {"where": "daily_tasks", **other},
                )
        queued = await asyncio.to_thread(pending_count)
    except BaseException:
        _run["running"] = False
        raise

    concurrency = max(1, min(int(concurrency), MAX_CONCURRENCY))
    _run.update(
        started_at=datetime.utcnow().isoformat(),
        finished_at=None,
        params={"count": count, "concurrency": concurrency, "engine": engine},
        queued_at_start=queued,
        stats=None,
        error=None,
        stop_requested=False,
    )

    _hold_task(asyncio.create_task(_run_catalogue(count, concurrency, engine)))
    logger.info(
        "[catalogue-pending] started | pending=%s count=%s concurrency=%s engine=%s",
        queued, count, concurrency, engine or "default",
    )

    return {
        "accepted": True,
        "pending_at_start": queued,
        "will_process": queued if count is None else min(queued, int(count)),
        "concurrency": concurrency,
        "engine": engine,
        "started_at": _run["started_at"],
        "task_name": TASK_NAME,
    }
