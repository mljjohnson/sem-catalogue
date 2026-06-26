"""Self-improvement API — drives the Claude Agent SDK fix loop.

Backs the `/content/workspace/improve` UI. A *campaign* takes one or more
flagged target pages and, per target, runs a multi-round diagnose -> edit ->
re-run -> drift-gate loop (see app/ai/improve/supervisor.py). Nothing is
committed; accepted edits are left in the working tree for the human to review.

Endpoints (mounted bare and under /sem-api):
  * POST /improve-api/campaign            -> {job_id}
  * GET  /improve-api/campaign/{job_id}   -> full job state (UI polls this)
  * POST /improve-api/campaign/{job_id}/stop
  * GET  /improve-api/sample-candidates   -> URLs usable as a drift sample

The drift sample is a set of *other* pages we re-run after each edit to detect
collateral damage. If the caller doesn't supply one we auto-pick recent
beta-run URLs (excluding the targets).
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from sqlalchemy import select

from app.ai.improve import supervisor
from app.api.routes_content_beta import _lookup_path_for_url
from app.models.db import get_session
from app.models.tables import ContentBetaRun
from app.utils.s3_utils import fetch_html_from_s3

router = APIRouter(prefix="/improve-api")

# How many drift-sample pages to auto-pick when the caller supplies none.
DEFAULT_SAMPLE_SIZE = 4


class CampaignRequest(BaseModel):
    target_urls: List[str]
    sample_urls: Optional[List[str]] = None
    model: Optional[str] = None
    max_rounds: int = 3
    sample_size: int = DEFAULT_SAMPLE_SIZE


class SectionCampaignRequest(BaseModel):
    vertical: Optional[str] = None
    page_type: Optional[str] = None
    region: str = "us"
    target_count: int = 10
    model: Optional[str] = None
    max_rounds: int = 3
    # When set (e.g. "needs_fix") only pages with this workspace status are
    # healed — used by the "heal validated-with-issues only" mode.
    only_status: Optional[str] = None


def _item(url: str) -> Dict[str, Any]:
    pt, vert = _lookup_path_for_url(url)
    return {"url": url, "page_type": pt, "vertical": vert}


def _auto_sample(exclude: set[str], n: int) -> List[str]:
    """Pick up to `n` recent beta-run URLs that have archived HTML.

    Excludes the target URLs so the drift sample never includes a page we're
    actively trying to change.
    """
    with get_session() as session:
        rows = session.execute(
            select(ContentBetaRun.url)
            .distinct()
            .order_by(ContentBetaRun.run_at.desc())
            .limit(max(n * 4, 20))
        ).all()
    picked: List[str] = []
    for (url,) in rows:
        if not url or url in exclude:
            continue
        try:
            html, _ = fetch_html_from_s3(url)
        except Exception:  # noqa: BLE001
            html = None
        if html:
            picked.append(url)
        if len(picked) >= n:
            break
    return picked


@router.post("/campaign")
async def start_campaign(req: CampaignRequest) -> Dict[str, Any]:
    if not req.target_urls:
        raise HTTPException(status_code=400, detail="target_urls is required")

    targets = [_item(u) for u in req.target_urls]

    exclude = set(req.target_urls)
    sample_urls = req.sample_urls
    if sample_urls is None:
        sample_urls = _auto_sample(exclude, req.sample_size)
    else:
        sample_urls = [u for u in sample_urls if u not in exclude]
    sample_items = [_item(u) for u in sample_urls]

    job_id = supervisor.start_campaign(
        targets=targets,
        sample_items=sample_items,
        model=req.model,
        max_rounds=req.max_rounds,
    )
    return {
        "job_id": job_id,
        "n_targets": len(targets),
        "sample_urls": sample_urls,
    }


@router.get("/section-preview")
async def section_preview(
    vertical: Optional[str] = None,
    page_type: Optional[str] = None,
    region: str = "us",
    target_count: int = 10,
    only_status: Optional[str] = None,
) -> Dict[str, Any]:
    """Show which pages a section campaign would pick, without starting one."""
    if not vertical and not page_type:
        raise HTTPException(
            status_code=400,
            detail="at least one of vertical / page_type is required",
        )
    pages = supervisor.preview_section(
        region=region, vertical=vertical, page_type=page_type,
        target_count=target_count, only_status=only_status,
    )
    return {
        "section": f"{vertical or '—'} / {page_type or '—'}",
        "n": len(pages),
        "pages": pages,
    }


@router.post("/section-campaign")
async def start_section_campaign(req: SectionCampaignRequest) -> Dict[str, Any]:
    if not req.vertical and not req.page_type:
        raise HTTPException(
            status_code=400,
            detail="at least one of vertical / page_type is required",
        )
    job_id = supervisor.start_section_campaign(
        region=req.region,
        vertical=req.vertical,
        page_type=req.page_type,
        target_count=req.target_count,
        model=req.model,
        max_rounds=req.max_rounds,
        only_status=req.only_status,
    )
    return {
        "job_id": job_id,
        "section": f"{req.vertical or '—'} / {req.page_type or '—'}",
        "target_count": req.target_count,
        "only_status": req.only_status,
    }


def _job_view(job: Dict[str, Any]) -> Dict[str, Any]:
    """Trim the registry record into a JSON-serialisable response."""
    return {
        "job_id": job["job_id"],
        "status": job["status"],
        "created_at": job["created_at"],
        "params": job["params"],
        "targets": job["targets"],
        "result": job.get("result"),
        "error": job.get("error"),
        "stop_requested": job.get("stop_requested", False),
        "phase": job.get("phase"),
        "persist": job.get("persist", []),
        "events": job["events"],
    }


@router.get("/campaign/{job_id}")
async def get_campaign(job_id: str) -> Dict[str, Any]:
    job = supervisor.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return _job_view(job)


@router.post("/campaign/{job_id}/stop")
async def stop_campaign(job_id: str) -> Dict[str, Any]:
    ok = supervisor.request_stop(job_id)
    if not ok:
        raise HTTPException(status_code=404, detail="job not found")
    return {"job_id": job_id, "stop_requested": True}


@router.get("/sample-candidates")
async def sample_candidates(exclude: Optional[str] = None, n: int = DEFAULT_SAMPLE_SIZE) -> Dict[str, Any]:
    excl = set((exclude or "").split(",")) if exclude else set()
    return {"sample_urls": _auto_sample(excl, n)}
