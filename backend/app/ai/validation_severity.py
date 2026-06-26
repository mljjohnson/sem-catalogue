"""Central triage taxonomy for validator findings.

One place that answers "how much does this issue matter?" so every consumer —
the dual-checker digest (bulk validation UI / review workflow) and the auto-heal
loop — agrees on what's worth acting on.

Three tiers:

  * critical — a product or component is MISSING, or a present product's IDENTITY
    is wrong (brand_name / product_name). These are the things the catalogue
    exists to get right.
  * moderate — the safe default bucket for any field disagreement we haven't
    explicitly graded, so a new field never silently becomes "minor". Still
    gating-adjacent in spirit, just less damaging than a miss.
  * minor   — cosmetic / low-stakes text (CTA wording, superlative/badge text,
    star rating, promotion text) AND invented (extra) cards. A card we catalogued
    that the independent read didn't see is usually a near-miss name split or a
    vision under-read, not a real defect — worth surfacing, not worth failing a
    page or spending a heal round on.

Only CRITICAL gates pass/fail and needs_fix. A page whose issues are all moderate
and/or minor is treated as clean — those tiers are surfaced for review but never
fail a page or spend a heal round.
"""
from __future__ import annotations

from typing import Any, Dict

# Fields the user explicitly cares less about — cosmetic / low-stakes text.
MINOR_FIELDS = frozenset({
    "cta_text",
    "has_cta",
    "superlative",
    "has_promotion",
    "promotion_text",
    "star_rating",
})

# A present product whose identity is wrong is as bad as a missing one.
CRITICAL_FIELDS = frozenset({
    "brand_name",
    "product_name",
})

CRITICAL = "critical"
MODERATE = "moderate"
MINOR = "minor"

# Only these gate the verdict / needs_fix. Per the user's call, ONLY critical
# issues (missing products/components, wrong brand/product identity) fail a page
# and drive the heal loop. Moderate + minor are surfaced for review but treated
# as clean — they never produce a "Needs fix".
GATING = frozenset({CRITICAL})

# For sorting (lower = more important).
SEVERITY_RANK = {CRITICAL: 0, MODERATE: 1, MINOR: 2}


def field_severity(field: str | None) -> str:
    f = (field or "").strip().lower()
    if f in CRITICAL_FIELDS:
        return CRITICAL
    if f in MINOR_FIELDS:
        return MINOR
    return MODERATE


def issue_severity(kind: str, *, field: str | None = None) -> str:
    """Severity for a normalized issue.

    Missing products/components are critical (the catalogue's core job is to not
    drop things). Invented (extra) cards are minor — a card the independent read
    didn't see is usually a fuzzy near-miss or a vision under-read, not a real
    defect. Field disagreements are graded by which field they touch.
    """
    k = (kind or "").strip().lower()
    if k == "missing":
        return CRITICAL
    if k == "extra":
        return MINOR
    if k == "field":
        return field_severity(field)
    return MODERATE


def is_gating(severity: str | None) -> bool:
    return (severity or "") in GATING


def raw_report_gating_counts(report: Dict[str, Any]) -> Dict[str, int]:
    """Count issues by severity in a RAW validator report (validate_beta /
    validate_html_beta schema: missing_widgets / extra_cards / field_issues).
    """
    counts = {CRITICAL: 0, MODERATE: 0, MINOR: 0}
    for _ in report.get("missing_widgets") or []:
        counts[CRITICAL] += 1
    for _ in report.get("extra_cards") or []:
        counts[MINOR] += 1
    for fi in report.get("field_issues") or []:
        counts[field_severity(fi.get("field"))] += 1
    return counts


def raw_report_has_gating_issues(report: Dict[str, Any]) -> bool:
    counts = raw_report_gating_counts(report)
    return any(counts[s] > 0 for s in GATING)


def effective_verdict(report: Dict[str, Any]) -> str:
    """Severity-aware verdict for a RAW validator report.

    Preserves "fail" (the checker couldn't validate — blank screenshot, error,
    etc.) but otherwise returns "pass" when no GATING issue remains, even if minor
    issues are present. "issues_found" when at least one gating issue exists.
    """
    if (report.get("verdict") or "").strip().lower() == "fail":
        return "fail"
    return "issues_found" if raw_report_has_gating_issues(report) else "pass"
