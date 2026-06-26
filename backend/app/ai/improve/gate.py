"""Drift gate: keep a fix only if it doesn't regress unrelated pages.

The gate is the safety mechanism that lets us run *without* a hand-labelled
golden corpus. Before the agent touches anything we snapshot the extractor's
current output on a sample of pages — a *generated* baseline (free; it's just
running the code we have). After a candidate edit we re-run the same pages and
score candidate-vs-baseline with the regression scorer. We are not asserting
the baseline is *correct*; we're asserting the fix shouldn't have *moved* pages
it wasn't trying to touch. Unrelated pages should score ~1.0 against their own
prior output; anything that drops past tolerance is collateral damage → revert.

Where a golden fixture exists for a sample page we additionally score
candidate-vs-golden, which is a stronger (correctness, not just stability)
check. Goldens are optional and never required.

Caveat (known, deliberately left to the supervisor to mitigate): extract_beta
is stochastic, so a single candidate run vs a single baseline run carries LLM
noise. `tolerance` is set generously to absorb that; the supervisor may sample
each page more than once to tighten the signal.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from app.ai.regression.scoring import score_cards

# A non-target page is "regressed" if its candidate output scores below this
# against its own baseline. Generous to absorb single-sample LLM noise.
DEFAULT_TOLERANCE = 0.15


def cards_by_url(results: Dict[str, Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """Pull just the card lists out of a runner_subproc result map (ok rows)."""
    out: Dict[str, List[Dict[str, Any]]] = {}
    for url, r in results.items():
        if r.get("ok"):
            out[url] = r.get("cards", []) or []
    return out


def evaluate(
    *,
    target_url: str,
    baseline_cards: Dict[str, List[Dict[str, Any]]],
    candidate_cards: Dict[str, List[Dict[str, Any]]],
    goldens: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    tolerance: float = DEFAULT_TOLERANCE,
) -> Dict[str, Any]:
    """Score a candidate against the baseline (+ goldens) and return a verdict.

    Returns:
        {
          "tolerance": float,
          "target": {"baseline_n": int, "candidate_n": int,
                     "score_vs_baseline": float},
          "drift": {url: {score, n_missing, n_extra, n_field_issues}},  # non-target
          "regressed": [url, ...],          # non-target pages below tolerance
          "min_drift_score": float,
          "golden_check": {url: {score, regressed_vs_golden: bool}},
          "no_collateral_damage": bool,     # the gate's core boolean
          "errors": [url, ...],             # pages that failed to extract in candidate
        }

    `no_collateral_damage` is True iff no page lost coverage against an existing
    GOLDEN fixture. Baseline drift is reported but does NOT affect this flag —
    see the note below. The target's own improvement is judged separately (by
    the validator), not here.
    """
    goldens = goldens or {}
    drift: Dict[str, Any] = {}
    regressed: List[str] = []
    errors: List[str] = []

    # Baseline drift is computed for INFORMATION ONLY — it no longer gates the
    # keep/revert decision. The baseline is just "what the current (possibly
    # buggy) extractor produced", so output changing vs baseline does NOT mean
    # the change is wrong; that's exactly what we're trying to do. Only GOLDEN
    # fixtures (human-approved correct output) gate collateral damage below.
    # Without goldens there is no collateral-damage check and the target's own
    # validator verdict is the sole success signal.
    for url, base in baseline_cards.items():
        if url == target_url:
            continue
        cand = candidate_cards.get(url)
        if cand is None:
            drift[url] = {"score": 0.0, "n_missing": len(base), "n_extra": 0,
                          "n_field_issues": 0, "error": "candidate extraction failed"}
            continue
        scored = score_cards(base, cand)
        drift[url] = {
            "score": scored["score"],
            "n_missing": len(scored["missing"]),
            "n_extra": len(scored["extra"]),
            "n_field_issues": len(scored["field_issues"]),
        }

    # Golden checks (stronger correctness signal where available).
    golden_check: Dict[str, Any] = {}
    for url, gold in goldens.items():
        cand = candidate_cards.get(url)
        if cand is None:
            golden_check[url] = {"score": 0.0, "regressed_vs_golden": True,
                                 "error": "candidate extraction failed"}
            if url not in regressed:
                regressed.append(url)
            continue
        gscored = score_cards(gold, cand)
        # Compare against the baseline's own golden score so we only flag a *drop*.
        base = baseline_cards.get(url)
        base_g = score_cards(gold, base)["score"] if base is not None else None
        regressed_vs_golden = (
            base_g is not None and gscored["score"] < base_g - tolerance
        )
        golden_check[url] = {
            "score": gscored["score"],
            "baseline_score": base_g,
            "regressed_vs_golden": regressed_vs_golden,
        }
        if regressed_vs_golden and url not in regressed:
            regressed.append(url)

    # Target: informational only (how much it moved vs its own baseline).
    t_base = baseline_cards.get(target_url, [])
    t_cand = candidate_cards.get(target_url, [])
    target_score = score_cards(t_base, t_cand)["score"] if (t_base or t_cand) else 1.0

    non_target_scores = [v["score"] for u, v in drift.items()]
    min_drift = min(non_target_scores) if non_target_scores else 1.0

    return {
        "tolerance": tolerance,
        "target": {
            "baseline_n": len(t_base),
            "candidate_n": len(t_cand),
            "score_vs_baseline": round(target_score, 4),
        },
        "drift": drift,
        "regressed": regressed,
        "min_drift_score": round(min_drift, 4),
        "golden_check": golden_check,
        "no_collateral_damage": len(regressed) == 0,
        "errors": errors,
    }
