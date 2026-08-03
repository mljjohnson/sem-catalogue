"""Guards around the API-triggered SEM cataloguer (app.services.sem_catalogue_pending).

No database or network: the DB readers and the batch runner are stubbed, so this
covers only the concurrency/lifecycle logic. What it protects:

* the start call returns promptly and never stalls the event loop, because it
  answers an HTTP request that a proxy will time out
* the run keeps a strong reference, or it can be garbage-collected mid-batch
* the slot is claimed before the first await and released if pre-flight rejects,
  so two callers can't both catalogue the same rows (paying OpenAI twice)

Run: cd backend && python -m pytest tests/test_sem_catalogue_pending.py
"""
from __future__ import annotations

import asyncio
import gc
import os
import time

import pytest

# Importing the service pulls in app.core.config, which refuses to load without
# DB settings. Nothing here connects, so placeholders are enough.
os.environ.setdefault("MYSQL_HOST", "127.0.0.1")
os.environ.setdefault("MYSQL_USER", "test")
os.environ.setdefault("MYSQL_PASSWORD", "test")

import app.services.sem_catalogue_pending as svc  # noqa: E402
import app.tools.process_uncatalogued as puc  # noqa: E402


@pytest.fixture
def stub(monkeypatch):
    """Stub the DB reads and the batch runner; reset run state afterwards."""
    state = {"stopped": False, "kwargs": None}

    async def fake_batch(**kwargs):
        state["kwargs"] = kwargs
        check = kwargs["stop_check"]
        for _ in range(400):
            if check():
                state["stopped"] = True
                return {"total_urls": 3, "stopped": True}
            await asyncio.sleep(0.01)
        return {"total_urls": 3, "stopped": False}

    monkeypatch.setattr(svc, "pending_count", lambda: 3)
    monkeypatch.setattr(svc, "running_elsewhere", lambda: None)
    monkeypatch.setattr(puc, "process_uncatalogued", fake_batch)
    yield state
    svc._run.update(running=False, stop_requested=False)
    svc._tasks.clear()


async def _drain() -> None:
    """Stop the run and wait for it to finish AND for the task to be released.

    `running` flips in the coroutine's finally block, while the done callback
    that drops the task reference fires a tick later, so waiting on `running`
    alone would race the cleanup.
    """
    svc.request_stop()
    for _ in range(200):
        await asyncio.sleep(0.01)
        if not svc._run["running"] and not svc._tasks:
            return
    raise AssertionError("run did not stop")


def test_start_returns_without_blocking_the_event_loop(stub, monkeypatch):
    """Pre-flight hits the DB; it must go through a thread, not stall the loop."""

    def slow_count():
        time.sleep(0.4)
        return 3

    monkeypatch.setattr(svc, "pending_count", slow_count)
    ticks = {"n": 0}

    async def scenario():
        async def ticker():
            while True:
                ticks["n"] += 1
                await asyncio.sleep(0.02)

        t = asyncio.create_task(ticker())
        began = time.monotonic()
        started = await svc.start()
        elapsed = time.monotonic() - began
        t.cancel()
        await _drain()
        return started, elapsed

    started, elapsed = asyncio.run(scenario())
    assert started["accepted"] is True
    assert elapsed < 5, "start must answer the request quickly"
    assert ticks["n"] >= 5, "event loop was blocked during the DB pre-flight"


def test_run_survives_garbage_collection(stub):
    """asyncio only weakly references tasks; a dropped handle kills the batch."""

    async def scenario():
        await svc.start()
        await asyncio.sleep(0.05)
        assert len(svc._tasks) == 1
        gc.collect()
        await asyncio.sleep(0.05)
        assert svc._run["running"] is True
        await _drain()
        assert svc._tasks == set(), "reference should be released when done"

    asyncio.run(scenario())


def test_second_start_is_rejected_and_keeps_the_first_alive(stub):
    async def scenario():
        await svc.start()
        await asyncio.sleep(0.05)
        with pytest.raises(svc.CatalogueRunConflict) as excinfo:
            await svc.start()
        assert excinfo.value.detail["where"] == "api"
        assert svc._run["running"] is True, "rejection must not free the live slot"
        await _drain()

    asyncio.run(scenario())


def test_daily_run_blocks_start_unless_forced(stub, monkeypatch):
    monkeypatch.setattr(
        svc, "running_elsewhere", lambda: {"task_log_id": 42, "started_at": None}
    )

    async def scenario():
        with pytest.raises(svc.CatalogueRunConflict) as excinfo:
            await svc.start()
        assert excinfo.value.detail["where"] == "daily_tasks"
        assert svc._run["running"] is False, "slot must be freed when pre-flight rejects"

        started = await svc.start(force=True)
        assert started["accepted"] is True
        await _drain()

    asyncio.run(scenario())


def test_stop_reaches_the_batch_and_resets_state(stub):
    async def scenario():
        await svc.start()
        await asyncio.sleep(0.05)
        assert svc.request_stop()["stopping"] is True
        await _drain()
        assert stub["stopped"] is True, "stop_check never reached the worker"
        assert svc._run["stats"] == {"total_urls": 3, "stopped": True}
        assert svc._run["stop_requested"] is False, "flag must reset for the next run"

    asyncio.run(scenario())


def test_stop_with_no_run_is_a_no_op(stub):
    assert svc.request_stop()["stopping"] is False


def test_concurrency_is_clamped_to_the_cap(stub):
    async def scenario():
        started = await svc.start(concurrency=99)
        assert started["concurrency"] == svc.MAX_CONCURRENCY
        assert stub["kwargs"] is None or stub["kwargs"]["concurrency"] <= svc.MAX_CONCURRENCY
        await _drain()

    asyncio.run(scenario())
