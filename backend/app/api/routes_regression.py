"""HTTP surface for the extraction regression harness.

Backs the "Regression" area of the content review hub. Three jobs:

  * Fixtures  — freeze an approved run as a golden, browse/delete goldens.
  * Runs      — replay fixtures through extract_beta and score them. Each run
                makes one OpenAI call per fixture, so it's slow; we kick it off
                as a background job and let the UI poll for the rollup.
  * Compare   — diff two finished runs (baseline prompt vs candidate prompt)
                and surface the `safe_to_apply` verdict the auto-fix loop gates
                on.

The unit of isolation is the fine forbes.com section (banking, taxes, …); the
coarse Airtable vertical rides along as a kinship hint. See
`app.ai.regression.sections`.

Run results live in an in-memory registry (`_JOBS`). This is a single-process
dev/internal tool; jobs don't survive a backend restart, which is fine — a run
is cheap to re-trigger and goldens (the durable artefact) are on disk.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, BackgroundTasks, HTTPException, Query
from loguru import logger
from pydantic import BaseModel

from app.ai.regression import (
    capture_from_run,
    compare_runs,
    list_fixtures,
    run_all_async,
    run_section_async,
)
from app.ai.regression.fixtures import delete_fixture

router = APIRouter(prefix="/regression-api")


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------
def _fixture_summary(fx: Dict[str, Any]) -> Dict[str, Any]:
    """Trim a fixture to the fields the browser needs (drop the heavy HTML/cards)."""
    return {
        "case_id": fx.get("case_id"),
        "section": fx.get("section"),
        "vertical_slug": fx.get("vertical_slug"),
        "url": fx.get("url"),
        "page_type": fx.get("page_type"),
        "vertical": fx.get("vertical"),
        "region": fx.get("region"),
        "n_cards": len(fx.get("expected_cards", []) or []),
        "source_run_id": fx.get("source_run_id"),
        "approved_by": fx.get("approved_by"),
        "captured_at": fx.get("captured_at"),
        "notes": fx.get("notes"),
    }


@router.get("/fixtures")
def get_fixtures(section: Optional[str] = Query(None)) -> Dict[str, Any]:
    """List golden fixtures, grouped by section (and rolled up by vertical)."""
    fixtures = [_fixture_summary(fx) for fx in list_fixtures(section)]
    sections: Dict[str, Dict[str, Any]] = {}
    for fx in fixtures:
        sec = fx["section"] or "unknown"
        row = sections.setdefault(sec, {
            "section": sec,
            "vertical_slug": fx.get("vertical_slug"),
            "n_cases": 0,
            "fixtures": [],
        })
        row["n_cases"] += 1
        row["fixtures"].append(fx)
    return {
        "n_fixtures": len(fixtures),
        "n_sections": len(sections),
        "sections": sorted(sections.values(), key=lambda r: r["section"]),
    }


class CaptureRequest(BaseModel):
    run_id: int
    section: Optional[str] = None
    approved_by: Optional[str] = None
    notes: Optional[str] = None
    allow_unapproved: bool = False


@router.post("/fixtures/capture")
def post_capture(req: CaptureRequest) -> Dict[str, Any]:
    """Freeze an approved beta run as a golden fixture."""
    try:
        meta = capture_from_run(
            req.run_id,
            section=req.section,
            approved_by=req.approved_by,
            notes=req.notes,
            require_approved=not req.allow_unapproved,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception(f"[regression] capture failed for run {req.run_id}")
        raise HTTPException(status_code=500, detail=str(e))
    return {"ok": True, "fixture": _fixture_summary(meta)}


@router.delete("/fixtures/{section}/{case_id}")
def remove_fixture(section: str, case_id: str) -> Dict[str, Any]:
    removed = delete_fixture(section, case_id)
    if not removed:
        raise HTTPException(status_code=404, detail="fixture not found")
    return {"ok": True}


# ---------------------------------------------------------------------------
# Runs (background jobs)
# ---------------------------------------------------------------------------
# job_id -> {status, section, model, label, started_at, finished_at, rollup, error}
_JOBS: Dict[str, Dict[str, Any]] = {}
# Keep the registry from growing unbounded across a long-lived process.
_MAX_JOBS = 50


def _prune_jobs() -> None:
    if len(_JOBS) <= _MAX_JOBS:
        return
    # Drop the oldest finished jobs first.
    finished = sorted(
        (j for j in _JOBS.values() if j["status"] in ("complete", "error")),
        key=lambda j: j.get("finished_at") or "",
    )
    for j in finished[: len(_JOBS) - _MAX_JOBS]:
        _JOBS.pop(j["job_id"], None)


async def _run_job(job_id: str, section: Optional[str], model: Optional[str]) -> None:
    job = _JOBS[job_id]
    job["status"] = "running"
    try:
        if section:
            rollup = await run_section_async(section, model=model)
        else:
            rollup = await run_all_async(model=model)
        job["rollup"] = rollup
        job["status"] = "complete"
    except Exception as e:  # noqa: BLE001
        logger.exception(f"[regression] run job {job_id} failed")
        job["status"] = "error"
        job["error"] = str(e)
    finally:
        job["finished_at"] = datetime.utcnow().isoformat()
        _prune_jobs()


def _job_view(job: Dict[str, Any], *, full: bool = False) -> Dict[str, Any]:
    out = {
        "job_id": job["job_id"],
        "status": job["status"],
        "section": job.get("section"),
        "model": job.get("model"),
        "label": job.get("label"),
        "started_at": job.get("started_at"),
        "finished_at": job.get("finished_at"),
        "error": job.get("error"),
    }
    rollup = job.get("rollup")
    if rollup:
        out["overall_mean_score"] = rollup.get("overall_mean_score")
        out["n_cases"] = rollup.get("n_cases")
        if full:
            out["rollup"] = rollup
        else:
            # Slim per-section scoreboard without the heavy per-case detail.
            out["sections"] = [
                {
                    "section": s["section"],
                    "vertical_slug": s.get("vertical_slug"),
                    "n_cases": s["n_cases"],
                    "mean_score": s["mean_score"],
                    "min_score": s["min_score"],
                }
                for s in rollup.get("sections", {}).values()
            ]
    return out


class RunRequest(BaseModel):
    section: Optional[str] = None
    model: Optional[str] = None
    label: Optional[str] = None


@router.post("/runs")
async def start_run(req: RunRequest, background_tasks: BackgroundTasks) -> Dict[str, Any]:
    if not list_fixtures(req.section):
        raise HTTPException(
            status_code=400,
            detail=f"no fixtures to run{' for section ' + req.section if req.section else ''}",
        )
    job_id = uuid.uuid4().hex[:12]
    _JOBS[job_id] = {
        "job_id": job_id,
        "status": "pending",
        "section": req.section,
        "model": req.model,
        "label": req.label or (req.section or "all"),
        "started_at": datetime.utcnow().isoformat(),
        "finished_at": None,
        "rollup": None,
        "error": None,
    }
    background_tasks.add_task(lambda: asyncio.run(_run_job(job_id, req.section, req.model)))
    return {"ok": True, "job_id": job_id, "status": "pending"}


@router.get("/runs")
def list_runs() -> Dict[str, Any]:
    jobs = sorted(_JOBS.values(), key=lambda j: j.get("started_at") or "", reverse=True)
    return {"jobs": [_job_view(j) for j in jobs]}


@router.get("/runs/{job_id}")
def get_run(job_id: str, full: bool = Query(False)) -> Dict[str, Any]:
    job = _JOBS.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="run not found")
    return _job_view(job, full=full)


# ---------------------------------------------------------------------------
# Compare (baseline vs candidate)
# ---------------------------------------------------------------------------
class CompareRequest(BaseModel):
    baseline_job_id: str
    candidate_job_id: str
    tolerance: float = 0.02


@router.post("/compare")
def post_compare(req: CompareRequest) -> Dict[str, Any]:
    base = _JOBS.get(req.baseline_job_id)
    cand = _JOBS.get(req.candidate_job_id)
    if base is None or cand is None:
        raise HTTPException(status_code=404, detail="baseline or candidate run not found")
    if base.get("status") != "complete" or cand.get("status") != "complete":
        raise HTTPException(status_code=400, detail="both runs must be complete to compare")
    result = compare_runs(base["rollup"], cand["rollup"], tolerance=req.tolerance)
    return {
        "baseline": {"job_id": base["job_id"], "label": base.get("label")},
        "candidate": {"job_id": cand["job_id"], "label": cand.get("label")},
        **result,
    }
