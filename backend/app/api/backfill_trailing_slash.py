"""Admin API: backfill content_pages / extracts / listings to current normalize_url (trailing slash)."""
import json
import logging
import queue
import threading
from typing import Any

from fastapi import APIRouter, Depends, Header, Query
from fastapi.responses import JSONResponse, StreamingResponse

from app.core.config import settings
from app.services.backfill_trailing_slash import run_trailing_slash_backfill
from app.utils.user_auth import extract_user_info

logger = logging.getLogger(__name__)
router = APIRouter()

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",
}

_LOG_EVERY = 25


def _admin_allowed(
    user_info: dict,
    x_admin_token: str | None,
) -> bool:
    if (
        settings.admin_api_token
        and x_admin_token
        and x_admin_token == settings.admin_api_token
    ):
        return True
    return bool(user_info.get("authorized"))


def _log_job_result(catalogued_only: bool, result: dict[str, Any]) -> None:
    logger.info(
        "[backfill_trailing_slash] job finished catalogued_only=%s result=%s",
        catalogued_only,
        result,
    )


def _console_progress(d: dict[str, Any]) -> None:
    ev = d.get("event")
    if ev == "row":
        idx, tot = d.get("index", 0), d.get("total", 0)
        if not tot:
            return
        if idx == 1 or idx == tot or idx % _LOG_EVERY == 0:
            pct = 100.0 * idx / tot
            logger.info(
                "[backfill_trailing_slash] progress %s / %s (%.1f%%)",
                idx,
                tot,
                pct,
            )
    elif ev in ("scanning", "planned", "applying"):
        logger.info("[backfill_trailing_slash] %s", d)
    elif ev in ("empty", "complete"):
        r = d.get("result", d) if ev == "complete" else d
        if isinstance(r, dict) and "message" in r:
            logger.info(
                "[backfill_trailing_slash] %s: %s",
                ev,
                r.get("message", r),
            )


def _sse_run(
    *,
    apply: bool,
    catalogued_only: bool,
) -> Any:
    def gen() -> Any:
        q: queue.Queue[dict[str, Any] | None] = queue.Queue()

        def put(ev: dict[str, Any]) -> None:
            q.put(ev)

        def work() -> None:
            try:
                run_trailing_slash_backfill(
                    apply=apply,
                    catalogued_only=catalogued_only,
                    progress=put,
                )
            except Exception as e:
                logger.exception("[backfill_trailing_slash] stream job failed")
                q.put(
                    {
                        "event": "error",
                        "message": str(e),
                    }
                )
            finally:
                q.put(None)

        t = threading.Thread(target=work, name="backfill_trailing_slash_stream", daemon=True)
        t.start()
        while True:
            item = q.get()
            if item is None:
                break
            yield f"data: {json.dumps(item, ensure_ascii=False)}\n\n"
        t.join(timeout=2.0)

    return gen()


@router.post("/admin/backfill-content-pages-trailing-slash")
def post_backfill_content_pages_trailing_slash(
    apply: bool = Query(
        False,
        description="If true, run migration in the request and return the result JSON (or use stream=true for SSE).",
    ),
    all_statuses: bool = Query(
        False,
        description="Include pages with catalogued != 1. Default: only catalogued=1.",
    ),
    stream: bool = Query(
        False,
        description="If true, Server-Sent Events (text/event-stream) with per-row progress for apply, or one-shot dry-run.",
    ),
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """
    Align `content_pages.page_id` and URL columns with `normalize_url()` / `page_id_from_canonical()`.

    **Dry run** (`apply=false`): returns JSON with `planned` and `preview` (or use `stream=true` for SSE).

    **Apply** (`apply=true`):
    - `stream=false` (default): runs in the request until finished; same JSON as result; server logs every 25 rows.
    - `stream=true`: long-lived SSE response with `row` events (index / total) and final `complete`.

    Set `ADMIN_API_TOKEN` and send `X-Admin-Token` for headless use.
    """
    if not _admin_allowed(user_info, x_admin_token):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access or X-Admin-Token required."},
        )

    catalogued_only = not all_statuses

    if stream:
        return StreamingResponse(
            _sse_run(apply=apply, catalogued_only=catalogued_only),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    if apply:
        r = run_trailing_slash_backfill(
            apply=True,
            catalogued_only=catalogued_only,
            progress=_console_progress,
        )
        _log_job_result(catalogued_only, r)
        return r

    return run_trailing_slash_backfill(apply=False, catalogued_only=catalogued_only)
