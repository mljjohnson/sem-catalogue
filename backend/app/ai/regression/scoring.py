"""Deterministic scorer for beta extraction output.

Compares a fresh extraction's cards against an approved "golden" snapshot and
returns a similarity score in [0, 1] plus structured diffs. This is the heart
of the regression harness:

  - The harness uses it to detect when a prompt change regressed a section.
  - Phase 3's auto-fix loop uses the SAME function to decide whether a proposed
    prompt edit improved a section without regressing others (keep iff the
    target section's score rises AND no other section's score drops).

Design notes:
  - Pure function, no DB / network — fully deterministic given two card lists.
  - LLM output is noisy, so the comparison is deliberately tolerant: strings are
    normalised, product names compared by token overlap, and card_type collapsed
    to a "family" (mobile/desktop table renders and fpo variants unify).
  - We never require golden to be exactly reproducible by the model. The score
    is a *relative* accuracy metric against fixed inputs, so comparisons across
    prompt versions are stable even though raw LLM text wobbles.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Normalisation helpers
# ---------------------------------------------------------------------------

def _norm_str(v: Any) -> str:
    return (str(v) if v is not None else "").strip().lower()


def _fam(card_type: Any) -> str:
    """Collapse card_type into a comparison family.

    table_widget_mob / table_widget_desk / table_widget all describe the same
    logical table product (dedup collapses them at count time), and fpo /
    credit_card_fpo are both featured-partner offers. Comparing at the family
    level avoids penalising a mobile-vs-desktop render difference as a real miss.
    """
    ct = _norm_str(card_type)
    if ct.startswith("table_widget"):
        return "table_widget"
    if ct in ("fpo", "credit_card_fpo"):
        return "fpo"
    return ct or "product_card"


def _token_overlap(a: str, b: str) -> float:
    """Jaccard-ish token overlap of two normalised strings, in [0, 1]."""
    ta = set(a.split())
    tb = set(b.split())
    if not ta and not tb:
        return 1.0
    if not ta or not tb:
        return 0.0
    inter = len(ta & tb)
    union = len(ta | tb)
    return inter / union if union else 0.0


# ---------------------------------------------------------------------------
# Field comparison config
# ---------------------------------------------------------------------------
# (field, weight, comparator). Comparator returns a score in [0, 1].
# Weights reflect business importance: card_type and is_monetised are the
# fields the team cares most about getting right; promo/star are softer.

def _eq(a: Any, b: Any) -> float:
    return 1.0 if _norm_str(a) == _norm_str(b) else 0.0


def _bool_eq(a: Any, b: Any) -> float:
    return 1.0 if bool(a) == bool(b) else 0.0


def _fuzzy(a: Any, b: Any) -> float:
    na, nb = _norm_str(a), _norm_str(b)
    if na == nb:
        return 1.0
    return _token_overlap(na, nb)


_FIELD_SPEC: List[Tuple[str, float, Any]] = [
    ("card_type", 3.0, lambda a, b: 1.0 if _fam(a) == _fam(b) else 0.0),
    ("is_monetised", 3.0, _bool_eq),
    ("brand_name", 2.0, _fuzzy),
    ("product_name", 2.0, _fuzzy),
    ("has_cta", 1.0, _bool_eq),
    ("cta_text", 1.0, _fuzzy),
    ("superlative", 1.0, _fuzzy),
    ("star_rating", 1.0, _eq),
    ("is_most_popular", 1.0, _bool_eq),
    ("network", 1.0, _eq),
    ("has_promotion", 0.5, _bool_eq),
]
_TOTAL_WEIGHT = sum(w for _, w, _ in _FIELD_SPEC)


def _card_field_score(exp: Dict[str, Any], act: Dict[str, Any]) -> Tuple[float, List[Dict[str, Any]]]:
    """Weighted field similarity of two matched cards + list of mismatches."""
    earned = 0.0
    mismatches: List[Dict[str, Any]] = []
    for field, weight, cmp in _FIELD_SPEC:
        s = cmp(exp.get(field), act.get(field))
        earned += weight * s
        if s < 1.0:
            mismatches.append({
                "field": field,
                "expected": exp.get(field),
                "actual": act.get(field),
                "partial": round(s, 3) if s > 0 else 0,
            })
    return earned / _TOTAL_WEIGHT, mismatches


# ---------------------------------------------------------------------------
# Card matching
# ---------------------------------------------------------------------------

def _identity(card: Dict[str, Any]) -> str:
    """A stable identity for greedy matching: prefer item_id, else brand|product."""
    iid = _norm_str(card.get("item_id"))
    if iid and not iid.startswith("synthetic"):
        return f"id:{iid}"
    return f"np:{_norm_str(card.get('brand_name'))}|{_norm_str(card.get('product_name'))}"


def _match_cards(
    expected: List[Dict[str, Any]],
    actual: List[Dict[str, Any]],
) -> Tuple[List[Tuple[int, int, float, List[Dict[str, Any]]]], List[int], List[int]]:
    """Greedy best-match between expected and actual cards.

    Returns (pairs, missing_idx, extra_idx) where pairs is a list of
    (exp_idx, act_idx, field_score, mismatches). A pair is only formed within
    the same card_type family; the highest field-score available actual is
    chosen for each expected card.
    """
    used_act: set[int] = set()
    pairs: List[Tuple[int, int, float, List[Dict[str, Any]]]] = []

    # Sort expected so exact-id matches get first pick of their actual card.
    order = sorted(range(len(expected)), key=lambda i: 0 if _identity(expected[i]).startswith("id:") else 1)

    for ei in order:
        exp = expected[ei]
        best: Optional[Tuple[int, float, List[Dict[str, Any]]]] = None
        for ai, act in enumerate(actual):
            if ai in used_act:
                continue
            if _fam(exp.get("card_type")) != _fam(act.get("card_type")):
                continue
            # Strong bonus when identities match, so the right product wins even
            # if another card has slightly higher field overlap by coincidence.
            id_bonus = 0.5 if _identity(exp) == _identity(act) else 0.0
            fscore, mism = _card_field_score(exp, act)
            rank = fscore + id_bonus
            if best is None or rank > best[1]:
                best = (ai, rank, mism, fscore)  # type: ignore[assignment]
        if best is not None:
            ai = best[0]
            used_act.add(ai)
            # best[3] is the true field score (without id bonus)
            pairs.append((ei, ai, best[3], best[2]))  # type: ignore[index]

    matched_exp = {p[0] for p in pairs}
    missing = [i for i in range(len(expected)) if i not in matched_exp]
    extra = [i for i in range(len(actual)) if i not in used_act]
    return pairs, missing, extra


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def score_cards(
    expected: List[Dict[str, Any]],
    actual: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Score `actual` extraction against `expected` golden cards.

    Returns a JSON-serialisable dict:
        {
          "score": float in [0,1],          # overall accuracy vs golden
          "n_expected": int,
          "n_actual": int,
          "n_matched": int,
          "missing": [ {identity, card_type, product_name}, ... ],
          "extra":   [ {identity, card_type, product_name}, ... ],
          "field_issues": [ {identity, mismatches:[...]}, ... ],
          "mean_field_score": float,        # avg field score over matched pairs
        }

    Overall score = sum(field_score over matched) / (n_expected + n_extra),
    so BOTH missing cards (lower numerator) and extra/hallucinated cards
    (larger denominator) drag the score down. Perfect extraction = 1.0.
    """
    expected = expected or []
    actual = actual or []
    if not expected and not actual:
        return {
            "score": 1.0, "n_expected": 0, "n_actual": 0, "n_matched": 0,
            "missing": [], "extra": [], "field_issues": [], "mean_field_score": 1.0,
        }

    pairs, missing_idx, extra_idx = _match_cards(expected, actual)

    matched_quality = sum(p[2] for p in pairs)
    denom = len(expected) + len(extra_idx)
    score = matched_quality / denom if denom else 1.0
    mean_field = (sum(p[2] for p in pairs) / len(pairs)) if pairs else (1.0 if not expected else 0.0)

    def _desc(card: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "identity": _identity(card),
            "card_type": card.get("card_type"),
            "product_name": card.get("product_name"),
            "brand_name": card.get("brand_name"),
        }

    field_issues = []
    for ei, ai, fscore, mism in pairs:
        if mism:
            field_issues.append({
                **_desc(expected[ei]),
                "field_score": round(fscore, 3),
                "mismatches": mism,
            })

    return {
        "score": round(score, 4),
        "n_expected": len(expected),
        "n_actual": len(actual),
        "n_matched": len(pairs),
        "missing": [_desc(expected[i]) for i in missing_idx],
        "extra": [_desc(actual[i]) for i in extra_idx],
        "field_issues": field_issues,
        "mean_field_score": round(mean_field, 4),
    }
