"""Deterministic reconciliation of the catalogue against an INDEPENDENT vision
extraction.

The old validator was a *grader*: it was handed our cards and asked "is this
right?", which anchors the model on the answer we gave it. The new flow instead
asks the vision model to *independently* extract what it sees on the page (see
validate_vision_extract.py) — it never sees our cards — and then THIS module
does a deterministic, like-for-like diff between the two.

We only cross-check the things that matter and that survive an honest comparison:

  * number of products / components            (counts, surfaced in summary)
  * which products are present                  (fuzzy name match -> missing / extra)
  * CTA text on matched products               (fuzzy -> minor field issue)

Everything is stdlib (difflib) - no extra LLM call, no new deps. The output is
the SAME raw-report shape the screenshot grader used to return
(`verdict / missing_widgets / extra_cards / field_issues`), so it drops straight
into dual_validate._norm_source and the severity/verdict machinery unchanged.

If the deterministic diff proves too noisy in practice, the reconcile step is the
single place to swap in an LLM reconciler - the extractor and the integration
seam stay the same.
"""
from __future__ import annotations

import re
from difflib import SequenceMatcher
from typing import Any, Dict, List, Optional

# Map a card_type / component_type onto a coarse family so component COUNTS line
# up even when the two sides name a widget slightly differently. Mirrors
# dual_validate._FAMILY (kept local to avoid an import cycle - dual_validate
# imports this module).
_FAMILY = {
    "table_widget": "table",
    "table_widget_mob": "table",
    "table_widget_desk": "table",
    "product_card": "product_card",
    "carousel_card": "carousel_card",
    "fpo": "fpo",
    "credit_card_fpo": "fpo",
    "cta_builder": "cta_builder",
    "header_cta": "header_cta",
    "sticky_header": "sticky_header",
}

# Generic words with no identity value - dropped from the token-overlap signal.
_STOP = {
    "the", "a", "an", "and", "or", "of", "for", "to", "in", "on", "is", "card",
    "cards", "account", "accounts", "plan", "plans", "best",
}

# Two products are "the same product" at/above this name similarity.
NAME_MATCH_THRESHOLD = 0.72
# Below this CTA similarity (on a matched pair, both CTAs present) we flag a
# cta_text field issue. CTAs are short and templated ("Learn More" vs "Apply
# Now"), so the bar to call them DIFFERENT is deliberately loose.
CTA_MATCH_THRESHOLD = 0.6

_TM_RE = re.compile(r"[®™℠]")  # (R) TM SM
_NONALNUM_RE = re.compile(r"[^a-z0-9]+")


def _norm(s: Optional[str]) -> str:
    """Lowercase, strip trademark glyphs + punctuation, collapse whitespace."""
    s = (s or "").lower()
    s = _TM_RE.sub(" ", s)
    s = _NONALNUM_RE.sub(" ", s)
    return " ".join(s.split())


def _tokens(s: str) -> set[str]:
    return {w for w in _norm(s).split() if w not in _STOP and len(w) > 1}


def _similarity(a: str, b: str) -> float:
    """Max of sequence ratio and token Jaccard - the former catches typos/edits,
    the latter catches word reordering / extra qualifier words."""
    na, nb = _norm(a), _norm(b)
    if not na or not nb:
        return 0.0
    ratio = SequenceMatcher(None, na, nb).ratio()
    ta, tb = _tokens(a), _tokens(b)
    jacc = (len(ta & tb) / len(ta | tb)) if (ta or tb) else 0.0
    return max(ratio, jacc)


def _fam(t: Optional[str]) -> str:
    t = (t or "").strip().lower()
    return _FAMILY.get(t, t)


def _card_name(card: Dict[str, Any]) -> str:
    """The best identity string for a card: product name, else brand."""
    return (card.get("product_name") or "").strip() or (card.get("brand_name") or "").strip()


def _flatten_vision(vision: Dict[str, Any]) -> List[Dict[str, Any]]:
    """One row per product the vision model saw, carrying its component type."""
    out: List[Dict[str, Any]] = []
    for comp in vision.get("components") or []:
        ctype = comp.get("component_type") or comp.get("type") or ""
        for p in comp.get("products") or []:
            name = (p.get("product_name") or "").strip() or (p.get("brand_name") or "").strip()
            out.append({
                "name": name,
                "brand_name": (p.get("brand_name") or "").strip(),
                "cta_text": (p.get("cta_text") or "").strip(),
                "component_type": ctype,
                "family": _fam(ctype),
            })
    return out


def _component_counts(items: List[Dict[str, Any]], type_key: str) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for it in items:
        fam = _fam(it.get(type_key))
        counts[fam] = counts.get(fam, 0) + 1
    return counts


def reconcile(
    cards: List[Dict[str, Any]],
    vision: Dict[str, Any],
) -> Dict[str, Any]:
    """Diff our catalogue against the independent vision extraction.

    Returns a raw-report dict shaped exactly like the old screenshot grader:
        {verdict, summary, missing_widgets, extra_cards, field_issues,
         confidence, component_counts, mode}
    """
    # Vision couldn't read the page (blank / blocked / captcha) -> fail, same as
    # the old grader's blank-screenshot path. Don't manufacture diff noise.
    if not vision or vision.get("readable") is False:
        return {
            "verdict": "fail",
            "summary": (vision or {}).get("detail") or "No vision extraction",
            "missing_widgets": [],
            "extra_cards": [],
            "field_issues": [],
            "confidence": 0.0,
            "mode": "vision_extract_reconcile",
            "unreadable": True,
        }

    all_vis = _flatten_vision(vision)
    all_cards = [
        {"idx": i, "name": _card_name(c), "cta_text": (c.get("cta_text") or "").strip(),
         "family": _fam(c.get("card_type"))}
        for i, c in enumerate(cards)
    ]

    # Carousels are handled PRESENCE-ONLY (see below). Forbes carousel rails are
    # a notorious false-flag source: the vision model keeps reporting the rail's
    # section heading ("Top Picks for X", "Editors' Picks") as a phantom product
    # card, which then shows up as a critical "missing carousel_card". Per-product
    # matching on carousels is pure noise, so we exclude the carousel family from
    # the name-matching / missing / extra / cta machinery entirely and only check
    # whether a carousel EXISTS on both sides.
    vis_products = [v for v in all_vis if v["family"] != "carousel_card"]
    card_products = [c for c in all_cards if c["family"] != "carousel_card"]

    # Greedy one-to-one matching by best name similarity. Highest-scoring pairs
    # are bound first so a strong match isn't stolen by a weaker near-collision.
    pairs: List[tuple[float, int, int]] = []  # (score, vis_index, card_index)
    for vi, vp in enumerate(vis_products):
        for ci, cp in enumerate(card_products):
            s = _similarity(vp["name"], cp["name"])
            if s >= NAME_MATCH_THRESHOLD:
                pairs.append((s, vi, ci))
    pairs.sort(reverse=True)

    matched_vis: Dict[int, int] = {}   # vis_index -> card_index
    used_cards: set[int] = set()
    used_vis: set[int] = set()
    for s, vi, ci in pairs:
        if vi in used_vis or ci in used_cards:
            continue
        matched_vis[vi] = ci
        used_vis.add(vi)
        used_cards.add(ci)

    missing_widgets: List[Dict[str, Any]] = []
    extra_cards: List[Dict[str, Any]] = []
    field_issues: List[Dict[str, Any]] = []

    # Vision saw a product we have no card for -> we MISSED it. Critical.
    for vi, vp in enumerate(vis_products):
        if vi in used_vis:
            continue
        label = vp["name"] or vp["brand_name"] or "(unnamed product)"
        ctype = vp["component_type"] or "product"
        missing_widgets.append({
            "type": ctype,
            "description": f"{label} ({ctype}) is visible on the page but not catalogued",
            "approximate_location": ctype,
        })

    # We catalogued a product vision can't see -> possible INVENTED card. Moderate.
    for ci, cp in enumerate(card_products):
        if ci in used_cards:
            continue
        label = cp["name"] or "(unnamed)"
        extra_cards.append({
            "card_index": cp["idx"],
            "issue": f"Catalogued '{label}' not found in the independent page read",
        })

    # Matched pairs: cross-check CTA text (fuzzy). Minor - surfaced, non-gating.
    for vi, ci in matched_vis.items():
        v_cta = vis_products[vi]["cta_text"]
        c_cta = card_products[ci]["cta_text"]
        if v_cta and c_cta and _similarity(v_cta, c_cta) < CTA_MATCH_THRESHOLD:
            field_issues.append({
                "card_index": card_products[ci]["idx"],
                "field": "cta_text",
                "expected": v_cta,
                "got": c_cta,
                "evidence": f"CTA on page reads '{v_cta}', catalogue has '{c_cta}'",
            })

    # Carousel: presence-only. If the page shows a carousel rail and we
    # catalogued none, flag exactly ONE missing widget — never per-product, never
    # an extra. (We deliberately do NOT flag the reverse: cataloguing a carousel
    # the blind read missed is far more likely a vision under-read than a defect.)
    vis_has_carousel = any(v["family"] == "carousel_card" for v in all_vis)
    cat_has_carousel = any(c["family"] == "carousel_card" for c in all_cards)
    if vis_has_carousel and not cat_has_carousel:
        missing_widgets.append({
            "type": "carousel_card",
            "description": "A product carousel (side-scrolling rail) is visible on the page but no carousel is catalogued",
            "approximate_location": "carousel_card",
        })

    # Counts are computed over the FULL item lists (carousels included) so the UI
    # still shows the true component tally on both sides.
    vis_comp_counts = _component_counts(all_vis, "component_type")
    card_comp_counts = _component_counts(all_cards, "family")

    has_issue = bool(missing_widgets or extra_cards or field_issues)
    summary = (
        f"Independent read: {len(all_vis)} products / {sum(vis_comp_counts.values())} components vs "
        f"catalogue {len(all_cards)} products. "
        f"missing={len(missing_widgets)} extra={len(extra_cards)} cta_diffs={len(field_issues)}"
    )

    return {
        "verdict": "issues_found" if has_issue else "pass",
        "summary": summary,
        "missing_widgets": missing_widgets,
        "extra_cards": extra_cards,
        "field_issues": field_issues,
        "confidence": 0.8,
        "mode": "vision_extract_reconcile",
        "component_counts": {
            "vision": vis_comp_counts,
            "catalogue": card_comp_counts,
        },
    }
