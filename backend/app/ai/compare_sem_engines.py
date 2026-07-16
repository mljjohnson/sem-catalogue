from __future__ import annotations

"""Deterministic-vs-LLM SEM extract comparison.

Given two ``page_ai_extracts.data``-shaped dicts (one from the deterministic
categoriser, one from the LLM categoriser), produce a structured diff plus an
automated 0..1 agreement score. Used by the /ai/trials endpoints and the
/sem/engine-trials review UI.

Interpretation caveats (surface these in the UI):
- The LLM extract may have been produced from OLDER HTML than the trial run
  (raw HTML isn't stored), so some diffs are page drift, not engine error.
- Agreement is measured against the LLM output, which is itself imperfect —
  a low score flags "different", not necessarily "deterministic wrong".
  That's what the human verdict is for.
"""

import re
from difflib import SequenceMatcher
from typing import Any, Dict, List, Tuple
from urllib.parse import urlparse

from app.ai.reconcile import reconcile_one

_NORM_RE = re.compile(r"[^a-z0-9]+")


def _norm(s: str | None) -> str:
    return _NORM_RE.sub(" ", (s or "").casefold()).strip()


def _names_match(a: str, b: str) -> bool:
    """Equality → containment → fuzzy. Containment handles marketing-suffix
    strings ("nordvpn limited time deal…" vs "nordvpn")."""
    if not a or not b:
        return False
    if a == b:
        return True
    if len(a) >= 4 and len(b) >= 4 and (a in b or b in a):
        return True
    return SequenceMatcher(None, a, b).ratio() >= 0.85


def _listing_match(det: Dict[str, Any], llm: Dict[str, Any]) -> str | None:
    """Return how the pair matches ("item_id"/"brand"/"product") or None."""
    d_id = (det.get("item_id") or "").strip()
    l_id = (llm.get("item_id") or "").strip()
    if d_id and l_id:
        return "item_id" if d_id == l_id else None
    if _names_match(_norm(det.get("brand_name")), _norm(llm.get("brand_name"))):
        return "brand"
    if _names_match(_norm(det.get("product_name")), _norm(llm.get("product_name"))):
        return "product"
    # cross-field: det often uses the full visible name for both brand+product
    if _names_match(_norm(det.get("product_name")), _norm(llm.get("brand_name"))):
        return "brand~product"
    return None


def _domain(url: str | None) -> str:
    if not url:
        return ""
    try:
        return (urlparse(url).netloc or "").casefold().removeprefix("www.")
    except Exception:
        return ""


def _listing_row(li: Dict[str, Any]) -> Dict[str, Any]:
    """Trimmed listing view stored in the comparison JSON (keep rows small)."""
    return {
        "position": li.get("position") or "",
        "location": li.get("location") or "",
        "brand_name": li.get("brand_name") or "",
        "product_name": li.get("product_name") or "",
        "affiliate_link": li.get("affiliate_link") or "",
        "has_promotion": bool(li.get("has_promotion")),
        "description": (li.get("description") or "")[:200],
        "code": li.get("code") or "",
        "item_id": li.get("item_id") or "",
        "card_type": li.get("card_type") or "",  # det-only field, "" on LLM rows
    }


def _pair_listings(
    det_listings: List[Dict[str, Any]], llm_listings: List[Dict[str, Any]]
) -> Tuple[List[Tuple[int, int, str]], List[int], List[int]]:
    """Greedy 1:1 matching, item_id pairs first, then name-based pairs."""
    matched: List[Tuple[int, int, str]] = []
    used_llm: set[int] = set()

    # Pass 1: exact item_id
    for di, d in enumerate(det_listings):
        d_id = (d.get("item_id") or "").strip()
        if not d_id:
            continue
        for li, l in enumerate(llm_listings):
            if li in used_llm:
                continue
            if (l.get("item_id") or "").strip() == d_id:
                matched.append((di, li, "item_id"))
                used_llm.add(li)
                break

    matched_det = {di for di, _, _ in matched}

    # Pass 2: name-based
    for di, d in enumerate(det_listings):
        if di in matched_det:
            continue
        for li, l in enumerate(llm_listings):
            if li in used_llm:
                continue
            how = _listing_match(d, l)
            if how:
                matched.append((di, li, how))
                used_llm.add(li)
                matched_det.add(di)
                break

    det_only = [di for di in range(len(det_listings)) if di not in matched_det]
    llm_only = [li for li in range(len(llm_listings)) if li not in used_llm]
    return matched, det_only, llm_only


def _f1(precision: float, recall: float) -> float:
    return (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0


def _set_compare(det: List[str], llm: List[str]) -> Dict[str, Any]:
    """Fuzzy set overlap for brand/product lists (order-insensitive)."""
    det_n = [(_norm(x), x) for x in det if _norm(x)]
    llm_n = [(_norm(x), x) for x in llm if _norm(x)]
    used: set[int] = set()
    common: List[Dict[str, str]] = []
    det_only: List[str] = []
    for dn, d_raw in det_n:
        hit = None
        for i, (ln, l_raw) in enumerate(llm_n):
            if i in used:
                continue
            if _names_match(dn, ln):
                hit = (i, l_raw)
                break
        if hit:
            used.add(hit[0])
            common.append({"det": d_raw, "llm": hit[1]})
        else:
            det_only.append(d_raw)
    llm_only = [l_raw for i, (_, l_raw) in enumerate(llm_n) if i not in used]
    precision = len(common) / len(det_n) if det_n else (1.0 if not llm_n else 0.0)
    recall = len(common) / len(llm_n) if llm_n else (1.0 if not det_n else 0.0)
    return {
        "common": common,
        "det_only": det_only,
        "llm_only": llm_only,
        "precision": round(precision, 3),
        "recall": round(recall, 3),
        "f1": round(_f1(precision, recall), 3),
    }


def compare_extracts(det: Dict[str, Any], llm: Dict[str, Any]) -> Dict[str, Any]:
    """Diff two SEM extract dicts. Returns the comparison JSON incl. `score`."""
    det_listings = [li for li in (det.get("listings") or []) if isinstance(li, dict)]
    llm_listings = [li for li in (llm.get("listings") or []) if isinstance(li, dict)]

    matched, det_only_idx, llm_only_idx = _pair_listings(det_listings, llm_listings)

    pairs: List[Dict[str, Any]] = []
    pos_hits = pos_total = 0
    aff_hits = aff_total = 0
    promo_hits = 0
    for di, li, how in sorted(matched, key=lambda m: m[0]):
        d, l = det_listings[di], llm_listings[li]
        fields: Dict[str, Any] = {
            "brand_match": _names_match(_norm(d.get("brand_name")), _norm(l.get("brand_name"))),
            "product_match": _names_match(_norm(d.get("product_name")), _norm(l.get("product_name"))),
            "promotion_match": bool(d.get("has_promotion")) == bool(l.get("has_promotion")),
        }
        if fields["promotion_match"]:
            promo_hits += 1
        # position: only meaningful when both sides call it main_list
        if (d.get("location") == "main_list") and (l.get("location") == "main_list"):
            pos_total += 1
            fields["position_match"] = (d.get("position") or "") == (l.get("position") or "")
            if fields["position_match"]:
                pos_hits += 1
        # affiliate domain: only when at least one side has a link
        d_dom, l_dom = _domain(d.get("affiliate_link")), _domain(l.get("affiliate_link"))
        if d_dom or l_dom:
            aff_total += 1
            fields["affiliate_match"] = d_dom == l_dom
            if fields["affiliate_match"]:
                aff_hits += 1
        pairs.append({"matched_by": how, "det": _listing_row(d), "llm": _listing_row(l), "fields": fields})

    n_matched = len(matched)
    listing_precision = n_matched / len(det_listings) if det_listings else (1.0 if not llm_listings else 0.0)
    listing_recall = n_matched / len(llm_listings) if llm_listings else (1.0 if not det_listings else 0.0)

    # Reconciled view — the fields that actually land in pages_sem_inventory
    det_rec = reconcile_one(det)
    llm_rec = reconcile_one(llm)
    brands = _set_compare(det_rec.get("brand_list") or [], llm_rec.get("brand_list") or [])
    products = _set_compare(det_rec.get("product_list") or [], llm_rec.get("product_list") or [])

    page_fields = {
        "page_type": {
            "det": det.get("page_type"), "llm": llm.get("page_type"),
            "match": det.get("page_type") == llm.get("page_type"),
        },
        "has_promotions": {
            "det": bool(det_rec.get("has_promotions")), "llm": bool(llm_rec.get("has_promotions")),
            "match": bool(det_rec.get("has_promotions")) == bool(llm_rec.get("has_promotions")),
        },
        "has_coupons": {
            "det": bool(det.get("has_coupons")), "llm": bool(llm.get("has_coupons")),
            "match": bool(det.get("has_coupons")) == bool(llm.get("has_coupons")),
        },
        "brand_positions": {
            "det": det_rec.get("brand_positions"), "llm": llm_rec.get("brand_positions"),
            "match": (det_rec.get("brand_positions") or "") == (llm_rec.get("brand_positions") or ""),
        },
    }

    metrics = {
        "listing_precision": round(listing_precision, 3),
        "listing_recall": round(listing_recall, 3),
        "listing_f1": round(_f1(listing_precision, listing_recall), 3),
        "brand_f1": brands["f1"],
        "product_f1": products["f1"],
        "position_agreement": round(pos_hits / pos_total, 3) if pos_total else None,
        "affiliate_agreement": round(aff_hits / aff_total, 3) if aff_total else None,
        "promotion_agreement": round(promo_hits / n_matched, 3) if n_matched else None,
        "page_type_match": page_fields["page_type"]["match"],
        "has_promotions_match": page_fields["has_promotions"]["match"],
    }

    # Weighted score. Listings + brands dominate: they drive the SEM inventory
    # (brand_list / brand_positions / product_list). None-valued components are
    # excluded (weight renormalised) rather than counted as failures.
    components: List[Tuple[float, float | None]] = [
        (0.35, metrics["listing_f1"]),
        (0.30, metrics["brand_f1"]),
        (0.10, metrics["position_agreement"]),
        (0.10, metrics["affiliate_agreement"]),
        (0.05, metrics["promotion_agreement"]),
        (0.05, 1.0 if metrics["page_type_match"] else 0.0),
        (0.05, 1.0 if metrics["has_promotions_match"] else 0.0),
    ]
    live = [(w, v) for w, v in components if v is not None]
    total_w = sum(w for w, _ in live) or 1.0
    score = sum(w * v for w, v in live) / total_w

    return {
        "det_listing_count": len(det_listings),
        "llm_listing_count": len(llm_listings),
        "matched_count": n_matched,
        "pairs": pairs,
        "det_only": [_listing_row(det_listings[i]) for i in det_only_idx],
        "llm_only": [_listing_row(llm_listings[i]) for i in llm_only_idx],
        "page_fields": page_fields,
        "reconciled": {"brands": brands, "products": products},
        "metrics": metrics,
        "score": round(score, 3),
    }
