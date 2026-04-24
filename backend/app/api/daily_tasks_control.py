"""API for ``daily_tasks_control`` kill switch (used by the Daily Tasks admin page)."""

from typing import Any, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.services.daily_tasks_control import get_control_state, set_stop_requested

router = APIRouter()


class DailyTasksControlResponse(BaseModel):
    stop_requested: bool
    updated_at: Optional[str] = None
    note: Optional[str] = None


class RequestStopBody(BaseModel):
    note: Optional[str] = Field(default=None, max_length=2000, description="Optional: who / why")


def _to_response(state: dict) -> DailyTasksControlResponse:
    u = state.get("updated_at")
    return DailyTasksControlResponse(
        stop_requested=bool(state.get("stop_requested")),
        updated_at=u.isoformat() if u is not None and hasattr(u, "isoformat") else None,
        note=state.get("note"),
    )


@router.get("/metrics/daily-tasks-control", response_model=DailyTasksControlResponse)
def get_kill_switch() -> Any:
    try:
        state = get_control_state()
    except Exception as e:  # noqa: BLE001
        raise HTTPException(
            status_code=503,
            detail=f"daily_tasks_control unavailable (table or DB): {e!s}",
        ) from e
    return _to_response(state)


@router.post("/metrics/daily-tasks-control/request-stop", response_model=DailyTasksControlResponse)
def post_request_stop(body: RequestStopBody = RequestStopBody()) -> Any:
    try:
        state = set_stop_requested(True, note=body.note)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(
            status_code=503,
            detail=f"Could not set stop: {e!s}",
        ) from e
    return _to_response(state)


@router.post("/metrics/daily-tasks-control/clear", response_model=DailyTasksControlResponse)
def post_clear_stop(body: RequestStopBody = RequestStopBody()) -> Any:
    """
    Clear ``stop_requested`` without waiting for the batch runner. Use if you changed your mind
    before the job observes the flag, or to reset after a failed run.
    """
    try:
        state = set_stop_requested(False, note=body.note)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(
            status_code=503,
            detail=f"Could not clear stop: {e!s}",
        ) from e
    return _to_response(state)
