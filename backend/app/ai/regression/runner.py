"""Replay regression fixtures through extract_beta and score them.

This is the safety net: before/after any prompt change, run the affected
section (or everything) and compare scores. A section whose score drops has
regressed. Phase 3's auto-fix loop calls `run_all` twice (baseline vs candidate
prompt) and keeps a change only if the target section improves and no other
section regresses beyond a tolerance.

The replay is offline w.r.t. fetching (HTML is read from the gzipped fixture),
but extract_beta still makes its one OpenAI call, so scores carry a little LLM
noise. The scorer is tolerant by design and we compare *section means*, which
average that noise out.
"""
from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

from loguru import logger

from .fixtures import list_fixtures, load_html
from .scoring import score_cards

# Bound concurrent OpenAI calls so a full run doesn't fan out unboundedly.
_DEFAULT_CONCURRENCY = 5


async def run_case(fixture: Dict[str, Any], model: Optional[str] = None) -> Dict[str, Any]:
    """Replay one fixture and score it against its golden cards."""
    from app.ai.extract_beta import extract_beta  # noqa: PLC0415

    url = fixture["url"]
    case_id = fixture["case_id"]
    try:
        html = load_html(fixture)
        result = await extract_beta(
            url, html,
            model_override=model,
            page_type=fixture.get("page_type"),
            vertical=fixture.get("vertical"),
        )
        actual = result.get("cards", []) or []
        scored = score_cards(fixture.get("expected_cards", []), actual)
        return {
            "case_id": case_id,
            "section": fixture["section"],
            "vertical_slug": fixture.get("vertical_slug"),
            "url": url,
            "page_type": fixture.get("page_type"),
            "vertical": fixture.get("vertical"),
            "ok": True,
            **scored,
            "model": (result.get("debug", {}) or {}).get("model", model),
        }
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[regression] case {case_id} failed: {e}")
        return {
            "case_id": case_id,
            "section": fixture["section"],
            "vertical_slug": fixture.get("vertical_slug"),
            "url": url,
            "ok": False,
            "error": str(e),
            "score": 0.0,
        }


async def run_cases(
    fixtures: List[Dict[str, Any]],
    model: Optional[str] = None,
    concurrency: int = _DEFAULT_CONCURRENCY,
) -> List[Dict[str, Any]]:
    sem = asyncio.Semaphore(max(1, concurrency))

    async def _guarded(fx: Dict[str, Any]) -> Dict[str, Any]:
        async with sem:
            return await run_case(fx, model=model)

    return await asyncio.gather(*[_guarded(fx) for fx in fixtures])


def _rollup(cases: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Group case results by section and compute mean scores."""
    sections: Dict[str, List[Dict[str, Any]]] = {}
    for c in cases:
        sections.setdefault(c["section"], []).append(c)

    section_rows: Dict[str, Any] = {}
    for sec, rows in sections.items():
        scores = [r.get("score", 0.0) for r in rows]
        mean = sum(scores) / len(scores) if scores else 0.0
        # All cases in a section share a vertical; take the first non-empty.
        vert = next((r.get("vertical_slug") for r in rows if r.get("vertical_slug")), None)
        section_rows[sec] = {
            "section": sec,
            "vertical_slug": vert,
            "n_cases": len(rows),
            "mean_score": round(mean, 4),
            "min_score": round(min(scores), 4) if scores else 0.0,
            "cases": rows,
        }
    all_scores = [c.get("score", 0.0) for c in cases]
    overall = sum(all_scores) / len(all_scores) if all_scores else 0.0
    return {
        "overall_mean_score": round(overall, 4),
        "n_cases": len(cases),
        "sections": section_rows,
    }


async def run_section_async(section: str, model: Optional[str] = None, concurrency: int = _DEFAULT_CONCURRENCY) -> Dict[str, Any]:
    fixtures = list_fixtures(section)
    cases = await run_cases(fixtures, model=model, concurrency=concurrency)
    return _rollup(cases)


async def run_all_async(model: Optional[str] = None, concurrency: int = _DEFAULT_CONCURRENCY) -> Dict[str, Any]:
    fixtures = list_fixtures()
    cases = await run_cases(fixtures, model=model, concurrency=concurrency)
    return _rollup(cases)


# Sync wrappers for CLI / non-async callers.
def run_section(section: str, model: Optional[str] = None, concurrency: int = _DEFAULT_CONCURRENCY) -> Dict[str, Any]:
    return asyncio.run(run_section_async(section, model=model, concurrency=concurrency))


def run_all(model: Optional[str] = None, concurrency: int = _DEFAULT_CONCURRENCY) -> Dict[str, Any]:
    return asyncio.run(run_all_async(model=model, concurrency=concurrency))


def compare_runs(baseline: Dict[str, Any], candidate: Dict[str, Any], tolerance: float = 0.02) -> Dict[str, Any]:
    """Diff two rollups (e.g. baseline prompt vs candidate prompt).

    Returns per-section deltas and a verdict the auto-fix loop can gate on:
      - `improved`: sections whose mean rose by > tolerance
      - `regressed`: sections whose mean fell by > tolerance
      - `safe_to_apply`: True iff nothing regressed beyond tolerance
    """
    b_secs = baseline.get("sections", {})
    c_secs = candidate.get("sections", {})
    deltas: Dict[str, Any] = {}
    improved, regressed = [], []
    for sec in sorted(set(b_secs) | set(c_secs)):
        b = b_secs.get(sec, {}).get("mean_score", 0.0)
        c = c_secs.get(sec, {}).get("mean_score", 0.0)
        d = round(c - b, 4)
        deltas[sec] = {"baseline": b, "candidate": c, "delta": d}
        if d > tolerance:
            improved.append(sec)
        elif d < -tolerance:
            regressed.append(sec)
    return {
        "deltas": deltas,
        "improved": improved,
        "regressed": regressed,
        "safe_to_apply": len(regressed) == 0,
        "overall_delta": round(
            candidate.get("overall_mean_score", 0.0) - baseline.get("overall_mean_score", 0.0), 4
        ),
        "tolerance": tolerance,
    }
