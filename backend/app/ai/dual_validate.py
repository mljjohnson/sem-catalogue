"""
Dual-checker validation: run the screenshot (vision) and HTML (DOM) validators
together and merge their findings into one issue digest.

Why two checkers (see the design notes): each has uncorrelated blind spots, so
when they AGREE on an issue that issue is trustworthy enough to drive an
autonomous prompt fix; when only ONE flags it, it's routed to a human instead.
This agreement signal is what makes the goldenless auto-fix regime safe — there
is no ground truth to catch a bad change, so we lean on cross-checking instead.

The merged digest uses the same `{missing, extra, field_issues}` vocabulary the
golden scorer (regression/scoring.py) produces, so the downstream fixer consumes
one format regardless of where an issue came from. When goldens exist they are
the authoritative third voter, layered on top by the caller.

Both checkers MUST be given the SAME cards array so `card_index` aligns across
their reports — the caller is responsible for any pre-filtering (e.g. dropping
mobile-table duplicates) before calling in.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Dict, List, Optional

from loguru import logger

from app.ai import validation_severity as sev

# Widget-type families for cross-source "missing widget" matching. Mirrors the
# family rules in the validator prompts and regression/scoring.py.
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

# Words that carry no brand identity — dropped when token-matching missing
# widgets across the two checkers' free-text descriptions.
_STOP = {
    "the", "a", "an", "and", "or", "of", "for", "to", "in", "on", "is", "card",
    "cards", "widget", "missing", "table", "partner", "partners", "featured",
    "product", "offer", "offers", "block", "banner", "rail", "carousel", "cta",
    "button", "page", "top", "bottom", "near", "after", "before", "section",
    "header", "sticky", "fpo", "appears", "appear", "shown", "visible",
}

AGREED_CONFIDENCE = 0.9
SINGLE_CONFIDENCE = 0.5

# Temporarily disabled: the HTML (DOM) checker is being unreliable, so for now
# validation runs vision-only. When False, the HTML fetch + checker are skipped
# and a neutral "skipped" report is substituted so the merge/verdict logic and
# the UI both degrade gracefully (every issue becomes screenshot-only). Flip back
# to True to re-enable the cross-checker agreement signal.
HTML_CHECKER_ENABLED = False

# Which "vision" validator fills the screenshot slot:
#   "extract" — NEW default. Independent blind vision extraction
#       (validate_vision_extract.extract_vision) + deterministic diff against our
#       catalogue (validate_reconcile.reconcile). No anchoring on our answer; we
#       compare two peer extractions. Reconcile emits the same raw-report shape
#       the grader did, so everything downstream is untouched.
#   "grade"   — LEGACY grader (validate_beta.validate_run): shows the model our
#       cards and asks "is this right?". Kept for one-flag rollback.
VISION_VALIDATION_MODE = "extract"


def _disabled_html_report() -> Dict[str, Any]:
    """Neutral stand-in report used when the HTML checker is turned off."""
    return {
        "verdict": "skipped",
        "disabled": True,
        "summary": "HTML (DOM) checker is currently disabled — vision-only validation.",
        "missing_widgets": [],
        "extra_cards": [],
        "field_issues": [],
    }


def _fam(t: Optional[str]) -> str:
    return _FAMILY.get((t or "").strip().lower(), (t or "").strip().lower())


def _brand_tokens(text: str) -> set[str]:
    out: set[str] = set()
    cur = []
    for ch in (text or "").lower():
        if ch.isalnum():
            cur.append(ch)
        else:
            if cur:
                w = "".join(cur)
                if w not in _STOP and len(w) > 1:
                    out.add(w)
                cur = []
    if cur:
        w = "".join(cur)
        if w not in _STOP and len(w) > 1:
            out.add(w)
    return out


def _norm_source(report: Dict[str, Any], source: str) -> List[Dict[str, Any]]:
    """Flatten one checker's report into normalized issue dicts."""
    issues: List[Dict[str, Any]] = []
    for m in report.get("missing_widgets") or []:
        desc = m.get("description") or ""
        issues.append({
            "kind": "missing",
            "card_index": None,
            "widget_type": m.get("type"),
            "family": _fam(m.get("type")),
            "field": None,
            "expected": None,
            "got": None,
            "detail": desc,
            "evidence": m.get("dom_evidence") or m.get("approximate_location") or "",
            "_tokens": _brand_tokens(desc),
            "sources": [source],
        })
    for e in report.get("extra_cards") or []:
        issues.append({
            "kind": "extra",
            "card_index": e.get("card_index"),
            "widget_type": None,
            "family": None,
            "field": None,
            "expected": None,
            "got": None,
            "detail": e.get("issue") or "",
            "evidence": "",
            "_tokens": set(),
            "sources": [source],
        })
    for f in report.get("field_issues") or []:
        issues.append({
            "kind": "field",
            "card_index": f.get("card_index"),
            "widget_type": None,
            "family": None,
            "field": f.get("field"),
            "expected": str(f.get("expected")) if f.get("expected") is not None else None,
            "got": str(f.get("got")) if f.get("got") is not None else None,
            "detail": f.get("evidence") or "",
            "evidence": f.get("evidence") or "",
            "_tokens": set(),
            "sources": [source],
        })
    return issues


def _same_issue(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    """Do two normalized issues from different sources refer to the same thing?"""
    if a["kind"] != b["kind"]:
        return False
    if a["kind"] == "extra":
        return a["card_index"] is not None and a["card_index"] == b["card_index"]
    if a["kind"] == "field":
        return (
            a["card_index"] is not None
            and a["card_index"] == b["card_index"]
            and (a["field"] or "") == (b["field"] or "")
        )
    # missing: same family + at least one shared brand token.
    if a["family"] != b["family"]:
        return False
    return bool(a["_tokens"] & b["_tokens"])


def _merge(screenshot_issues: List[Dict[str, Any]], html_issues: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    merged: List[Dict[str, Any]] = []
    used_html: set[int] = set()
    for a in screenshot_issues:
        match_idx = None
        for j, b in enumerate(html_issues):
            if j in used_html:
                continue
            if _same_issue(a, b):
                match_idx = j
                break
        if match_idx is not None:
            b = html_issues[match_idx]
            used_html.add(match_idx)
            merged.append(_combine(a, b))
        else:
            merged.append(_finalize(a))
    for j, b in enumerate(html_issues):
        if j not in used_html:
            merged.append(_finalize(b))
    return merged


def _combine(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Any]:
    """Two sources agree — promote to high confidence, keep richest evidence."""
    out = _finalize(a)
    out["sources"] = sorted(set(a["sources"]) | set(b["sources"]))
    out["agreed"] = True
    out["confidence"] = AGREED_CONFIDENCE
    out["confidence_label"] = "high"
    # Prefer non-empty expected/got/evidence across the two.
    out["expected"] = a.get("expected") or b.get("expected")
    out["got"] = a.get("got") or b.get("got")
    out["evidence"] = a.get("evidence") or b.get("evidence")
    out["detail"] = a.get("detail") or b.get("detail")
    out["widget_type"] = a.get("widget_type") or b.get("widget_type")
    return out


def _finalize(issue: Dict[str, Any]) -> Dict[str, Any]:
    agreed = len(issue["sources"]) > 1
    severity = sev.issue_severity(issue["kind"], field=issue.get("field"))
    return {
        "kind": issue["kind"],
        "card_index": issue["card_index"],
        "widget_type": issue["widget_type"],
        "field": issue["field"],
        "expected": issue["expected"],
        "got": issue["got"],
        "detail": issue["detail"],
        "evidence": issue["evidence"],
        "severity": severity,
        "gating": sev.is_gating(severity),
        "sources": sorted(set(issue["sources"])),
        "agreed": agreed,
        "confidence": AGREED_CONFIDENCE if agreed else SINGLE_CONFIDENCE,
        "confidence_label": "high" if agreed else "low",
    }


def _combined_verdict(
    screenshot: Dict[str, Any], html: Dict[str, Any], issues: List[Dict[str, Any]]
) -> str:
    """Severity-aware combined verdict.

    A page passes if no GATING (critical/moderate) issue remains — minor issues
    (CTA/superlative/star-rating/promo text) are surfaced but do NOT fail the
    page. "fail" is reserved for the case where validation itself couldn't run.
    """
    s_failed = screenshot.get("verdict") == "fail"
    h_failed = html.get("verdict") == "fail"
    # When the HTML checker is off, it can't be a second "fail" vote, so a
    # screenshot failure (blank/blocked page) stands on its own.
    h_skipped = html.get("disabled") or html.get("verdict") == "skipped"
    if s_failed and (h_failed or h_skipped):
        return "fail"
    if any(i.get("gating") for i in issues):
        return "issues_found"
    return "pass"


async def dual_validate(
    url: str,
    cards: List[Dict[str, Any]],
    *,
    html: Optional[str] = None,
    model: Optional[str] = None,
    page_type: Optional[str] = None,
    vertical: Optional[str] = None,
    force_live: bool = False,
) -> Dict[str, Any]:
    """Run both checkers and return a merged report.

    Returns:
        {
          "verdict": "pass"|"issues_found"|"fail",   # combined
          "issues": [ {kind, card_index, field, expected, got, severity,
                       sources:[...], agreed, confidence, ...}, ... ],
          "counts": {agreed, screenshot_only, html_only, total},
          "sources": {"screenshot": <raw report>, "html": <raw report>},
          "model": <model>,
          "validated_at": <iso>,
        }
    """
    from app.ai.validate_html_beta import validate_run_html  # noqa: PLC0415

    started = time.time()

    async def _screenshot_report() -> Dict[str, Any]:
        """Fill the screenshot slot with either the new blind extract+reconcile
        flow or the legacy grader, depending on VISION_VALIDATION_MODE."""
        if VISION_VALIDATION_MODE == "extract":
            from app.ai.validate_vision_extract import extract_vision  # noqa: PLC0415
            from app.ai.validate_reconcile import reconcile  # noqa: PLC0415
            vision = await extract_vision(
                url, model=model, page_type=page_type, vertical=vertical,
                force_live=force_live,
            )
            return reconcile(cards, vision)
        from app.ai.validate_beta import validate_run  # noqa: PLC0415
        return await validate_run(
            url, cards, model=model, page_type=page_type, vertical=vertical,
            force_live=force_live,
        )

    screenshot_task = _screenshot_report()

    if not HTML_CHECKER_ENABLED:
        logger.info(f"[dual-validate] HTML checker disabled — vision-only | url={url}")
        screenshot_report = await screenshot_task
        html_report = _disabled_html_report()
    else:
        # Fetch HTML once if not supplied (archive-first, or live when force_live).
        if html is None:
            try:
                from app.crawler.scrape import fetch_html  # noqa: PLC0415
                _status, fetched, _resolved = await fetch_html(
                    url, render_js=True, force_live=force_live
                )
                html = fetched or ""
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[dual-validate] HTML fetch failed | url={url} error={e}")
                html = ""

        html_task = validate_run_html(
            url, cards, html, model=model, page_type=page_type, vertical=vertical
        )
        screenshot_report, html_report = await asyncio.gather(
            screenshot_task, html_task, return_exceptions=False
        )

    s_issues = _norm_source(screenshot_report, "screenshot")
    h_issues = _norm_source(html_report, "html")
    issues = _merge(s_issues, h_issues)

    # Sort: severity first (critical → moderate → minor), then structural before
    # field, then agreed ahead of single-source.
    _kind_rank = {"missing": 0, "extra": 1, "field": 2}
    issues.sort(key=lambda i: (
        sev.SEVERITY_RANK.get(i["severity"], 3),
        _kind_rank.get(i["kind"], 3),
        0 if i["agreed"] else 1,
    ))

    verdict = _combined_verdict(screenshot_report, html_report, issues)

    # Surface a human reason at the top level so the UI never shows a bare
    # "fail"/"issues_found" with no explanation. A "fail" means validation
    # COULDN'T RUN (blank/blocked screenshot, capture error) — carry the
    # screenshot checker's own summary so the user sees *why*, not a phantom
    # cataloguing problem.
    screenshot_unreadable = bool(screenshot_report.get("unreadable"))
    summary = screenshot_report.get("summary") or ""
    if verdict == "fail":
        summary = (
            screenshot_report.get("summary")
            or screenshot_report.get("detail")
            or "Validation could not run (screenshot unavailable)."
        )

    agreed = sum(1 for i in issues if i["agreed"])
    screenshot_only = sum(1 for i in issues if not i["agreed"] and i["sources"] == ["screenshot"])
    html_only = sum(1 for i in issues if not i["agreed"] and i["sources"] == ["html"])
    critical = sum(1 for i in issues if i["severity"] == sev.CRITICAL)
    moderate = sum(1 for i in issues if i["severity"] == sev.MODERATE)
    minor = sum(1 for i in issues if i["severity"] == sev.MINOR)
    gating = sum(1 for i in issues if i.get("gating"))

    return {
        "verdict": verdict,
        "summary": summary,
        "unreadable": screenshot_unreadable,
        "issues": issues,
        "counts": {
            "agreed": agreed,
            "screenshot_only": screenshot_only,
            "html_only": html_only,
            "total": len(issues),
            "critical": critical,
            "moderate": moderate,
            "minor": minor,
            "gating": gating,
        },
        "sources": {
            "screenshot": screenshot_report,
            "html": html_report,
        },
        "model": model or screenshot_report.get("model"),
        "duration_ms": int((time.time() - started) * 1000),
        "validated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": "dual",
    }
