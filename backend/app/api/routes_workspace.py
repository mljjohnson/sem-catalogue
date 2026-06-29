"""Section-centric workspace API.

Backs the `/content/workspace` UI — a single, purpose-built surface for
driving cataloguing **section by section** toward a target of N "perfect" pages
(perfect == frozen golden).

Two axes, deliberately decoupled (the design the user called out):

  * **Display section** = ``(vertical, page_type)`` — e.g. "Banking · Best".
    This is the unit the human manages and tracks progress against. Finer than
    the regression isolation key on purpose: Banking·Best and Banking·Reviews
    are separate buckets each with their own 10-golden target.

  * **Cataloguing process** = the **vertical** (``vertical_for`` → "finserv")
    plus the prompt route (``resolve_prompt`` matched_path). One process per
    vertical, kept coarse on purpose so it stays manageable: every "Finserv · X"
    display section shares the single "finserv" process. The page-type combos are
    the per-combo checks within it. Prompt tuning happens at the process level
    (optionally page-type-specific via the addendum key); progress tracking
    happens at the display-section level.

This module only does *aggregation* (dashboards + per-section page lists) and a
bulk dual-validate helper. The actual mutations reuse existing endpoints:
  * bulk catalogue   → POST /content-api/todo/catalogue
  * approve a run    → POST /content-api/review/runs/{id}/human-review
  * freeze a golden  → POST /regression-api/fixtures/capture
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from fastapi import APIRouter, BackgroundTasks, Query
from pydantic import BaseModel
from sqlalchemy import and_, case, func, select
from sqlalchemy.orm import aliased

from app.ai import validation_severity as sev
from app.ai.extract_beta_prompts import resolve_prompt
from app.ai.regression import list_fixtures
from app.ai.regression.sections import vertical_for
from app.api.routes_content_beta import (
    _apply_region_filter_pages,
    _enqueue_catalogue_runs,
    _latest_beta_run_by_url_subq,
    _lookup_path_for_url,
    _run_batch_validation,
)
from app.models.db import get_session
from app.models.tables import ContentBetaRun, ContentPage, ContentReviewIssue
from app.services.exclusions import apply_not_excluded

router = APIRouter(prefix="/workspace-api")

# Default "perfect pages" goal per display section.
DEFAULT_TARGET = 10

# Status precedence for display ordering / colour. Index 0 = most done.
STATUS_ORDER = [
    "perfect",
    "approved",
    "validated_clean",
    "needs_fix",
    "validating",
    "catalogued",
    # A legitimate outcome, NOT a to-do: the page fetched cleanly but had no
    # product/CTA cards to catalogue. Kept separate from "failed" (real errors:
    # unreachable, redirect, soft-404, timeout, system error).
    "no_products",
    "failed",
    "untried",
]


# ---------------------------------------------------------------------------
# Page-level status
# ---------------------------------------------------------------------------
def _compute_status(
    *,
    success_run_id: Optional[int],
    latest_any_id: Optional[int],
    validation: Optional[Dict[str, Any]],
    human_review_status: Optional[str],
    is_golden: bool,
    latest_any_debug: Optional[Dict[str, Any]] = None,
) -> str:
    """Collapse a page's run/validation/review/golden state into one status."""
    if is_golden:
        return "perfect"
    if success_run_id is None:
        # No run with cards. Three cases:
        #   * never tried              → untried
        #   * fetched OK, no cards     → no_products (a real outcome, not a to-do)
        #   * a real error (unreachable/redirect/soft-404/timeout/system) → failed
        if latest_any_id is None:
            return "untried"
        st = (latest_any_debug or {}).get("status")
        if (st or "").strip().lower() == "no_data":
            return "no_products"
        return "failed"

    hrs = (human_review_status or "").strip().lower()
    if hrs == "pass":
        return "approved"
    if hrs in ("needs_work", "fail"):
        return "needs_fix"

    val = validation or None
    if val:
        st = (val.get("status") or "").strip().lower()
        if st in ("queued", "running"):
            return "validating"
        if st == "failed":
            # The checker errored — the page itself is still just catalogued.
            return "catalogued"
        verdict = (val.get("verdict") or "").strip().lower()
        if verdict == "fail":
            # The checker declared a hard fail (e.g. couldn't validate) — gate it.
            return "needs_fix"
        # Severity-aware gating: ONLY critical issues mark a page needs_fix.
        # Recompute from the stored report with the CURRENT rules so a policy
        # change (only-critical gates) reflects on existing validations without a
        # re-validation. Handles both shapes: the dual digest (`issues[]`) and a
        # raw validator report (missing_widgets/extra_cards/field_issues).
        crit = _stored_critical_count(val)
        if crit is not None:
            return "needs_fix" if crit > 0 else "validated_clean"
        # No machine-readable issues to recompute from → trust the stored verdict.
        if verdict == "issues_found":
            return "needs_fix"
        return "validated_clean"
    return "catalogued"


def _stored_critical_count(val: Dict[str, Any]) -> Optional[int]:
    """Count CRITICAL issues in a stored validation, recomputed with current rules.

    Returns None when the report carries no machine-readable issue lists (so the
    caller can fall back to the stored verdict). Only critical issues gate, so a
    return of 0 means the page is effectively clean regardless of how many
    moderate/minor issues it has.
    """
    issues = val.get("issues")
    if isinstance(issues, list):
        return sum(
            1 for i in issues
            if sev.issue_severity(i.get("kind"), field=i.get("field")) == sev.CRITICAL
        )
    # Raw validator report shape.
    if any(k in val for k in ("missing_widgets", "extra_cards", "field_issues")):
        return sev.raw_report_gating_counts(val).get(sev.CRITICAL, 0)
    return None


def _failure_info(debug: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Explain WHY a page has no usable run, read from the failed run's debug.

    `debug.status` is set by _run_extraction_background to one of:
      unreachable | redirected | failed | no_data | pending | running | complete
    plus http_status / redirect_status / soft_404 / timeout / error. We collapse
    that into a small {kind, label, http_status, detail} the UI can render in the
    Status cell instead of an opaque "Failed".
    """
    if not debug:
        # A run row exists but carries no debug — genuinely unknown.
        return {"kind": "unknown", "label": "Unknown", "http_status": None,
                "detail": "Run exists but recorded no diagnostics."}
    st = (debug.get("status") or "").strip().lower()
    http = debug.get("http_status")
    redirect = debug.get("redirect_status")
    err = debug.get("error")

    if st == "redirected" or (redirect and 300 <= int(redirect) < 400):
        code = redirect or http
        loc = debug.get("redirect_location")
        return {"kind": "redirected", "label": f"Redirect {code or '3xx'}".strip(),
                "http_status": code,
                "detail": f"Page redirects (HTTP {code})" + (f" → {loc}" if loc else "")}
    if debug.get("soft_404"):
        return {"kind": "soft_404", "label": "404 (soft)", "http_status": http or 404,
                "detail": err or "Forbes served its not-found template (soft 404)."}
    if st == "unreachable" or (http and 400 <= int(http) < 600):
        code = http
        kind = "not_found" if code == 404 else "http_error"
        label = "404 Not found" if code == 404 else f"HTTP {code}"
        return {"kind": kind, "label": label, "http_status": code,
                "detail": err or f"Page unreachable (HTTP {code})"}
    if debug.get("timeout"):
        return {"kind": "timeout", "label": "Timeout", "http_status": None,
                "detail": err or "Extraction timed out (model/API was slow)."}
    if st == "no_data":
        return {"kind": "no_products", "label": "No Products", "http_status": http,
                "detail": err or "Page fetched OK but no product or CTA cards were found."}
    if st in ("pending", "running"):
        return {"kind": "in_progress", "label": "Running", "http_status": None,
                "detail": "Cataloguing is still in progress."}
    if st == "failed":
        return {"kind": "error", "label": "System error", "http_status": http,
                "detail": err or "Extraction failed (system/pipeline error)."}
    # status == "complete"/other but no cards reached the success join.
    return {"kind": "error", "label": "Error", "http_status": http,
            "detail": err or f"No usable run (status={st or 'unknown'})."}


def _validation_summary(validation: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """The slim validation facts a section table needs (no raw sub-reports)."""
    if not validation:
        return {"present": False}
    counts = validation.get("counts") or {}
    return {
        "present": True,
        "mode": validation.get("mode"),
        "status": validation.get("status"),
        "verdict": validation.get("verdict"),
        "agreed": counts.get("agreed"),
        "total": counts.get("total"),
    }


# ---------------------------------------------------------------------------
# Page collection
# ---------------------------------------------------------------------------
def _golden_urls() -> set[str]:
    return {f.get("url") for f in list_fixtures() if f.get("url")}


def _collect_pages(
    session,
    *,
    region: str,
    vertical: Optional[str] = None,
    page_type: Optional[str] = None,
    golden_urls: Optional[set[str]] = None,
    include_excluded: bool = False,
    engine: str = "llm",
) -> List[Dict[str, Any]]:
    """One row per ContentPage (region-filtered), enriched with its latest
    successful run's validation/review and a computed status.

    ``engine`` scopes every run join to one extraction pipeline ("llm" |
    "deterministic"), so the deterministic workspace sees deterministic runs
    only — a URL catalogued by the LLM but never deterministically shows as
    "untried" here, and vice-versa.

    Pruned (excluded) pages are dropped by default so the workspace only shows
    URLs the human actually wants to catalogue; pass ``include_excluded=True``
    to bypass that filter."""
    if golden_urls is None:
        # Goldens are the shared LLM regression ground truth. They don't apply to
        # the deterministic engine, so it never marks a page "perfect".
        golden_urls = _golden_urls() if engine == "llm" else set()

    latest_any_sq = (
        select(ContentBetaRun.url.label("url"), func.max(ContentBetaRun.id).label("max_id"))
        .where(ContentBetaRun.engine == engine)
        .group_by(ContentBetaRun.url)
        .subquery()
    )
    latest_success_sq = _latest_beta_run_by_url_subq(engine)
    SR = aliased(ContentBetaRun)  # the latest SUCCESS run for this url
    AR = aliased(ContentBetaRun)  # the latest run of ANY outcome (for failure detail)

    q = (
        select(
            ContentPage.page_id,
            ContentPage.url,
            ContentPage.vertical,
            ContentPage.page_type,
            ContentPage.primary_category,
            latest_any_sq.c.max_id.label("latest_any_id"),
            SR.id.label("run_id"),
            SR.run_at.label("run_at"),
            SR.cards_returned.label("cards_returned"),
            SR.validation.label("validation"),
            SR.human_review_status.label("human_review_status"),
            AR.debug.label("latest_any_debug"),
            AR.run_at.label("latest_any_run_at"),
        )
        .select_from(ContentPage)
        .join(latest_any_sq, latest_any_sq.c.url == ContentPage.url, isouter=True)
        .join(latest_success_sq, latest_success_sq.c.url == ContentPage.url, isouter=True)
        .join(SR, SR.id == latest_success_sq.c.max_id, isouter=True)
        .join(AR, AR.id == latest_any_sq.c.max_id, isouter=True)
    )
    q = _apply_region_filter_pages(q, region)
    if vertical is not None:
        q = q.where(ContentPage.vertical == vertical)
    if page_type is not None:
        q = q.where(ContentPage.page_type == page_type)
    if not include_excluded:
        q = apply_not_excluded(q, session)

    rows = session.execute(q).all()
    out: List[Dict[str, Any]] = []
    for r in rows:
        is_golden = r.url in golden_urls
        status = _compute_status(
            success_run_id=r.run_id,
            latest_any_id=r.latest_any_id,
            validation=r.validation,
            human_review_status=r.human_review_status,
            is_golden=is_golden,
            latest_any_debug=r.latest_any_debug,
        )
        # Only attach failure detail when there is no usable (success) run — i.e.
        # the status the page is showing is "failed". Reads the latest run's debug.
        failure = None
        if r.run_id is None and r.latest_any_id is not None:
            failure = _failure_info(r.latest_any_debug)
        out.append({
            "page_id": r.page_id,
            "url": r.url,
            "vertical": r.vertical,
            "page_type": r.page_type,
            "primary_category": r.primary_category,
            "run_id": r.run_id,
            "latest_run_id": r.latest_any_id,
            "run_at": r.run_at.isoformat() if r.run_at else None,
            "cards_returned": r.cards_returned or 0,
            "human_review_status": r.human_review_status,
            "validation": _validation_summary(r.validation),
            "is_golden": is_golden,
            "status": status,
            "failure": failure,
        })
    return out


def _empty_counts() -> Dict[str, int]:
    return {s: 0 for s in STATUS_ORDER}


def _process_for(vertical: Optional[str], page_type: Optional[str], sample_url: str) -> Dict[str, Any]:
    """The cataloguing-process identity a display section maps to.

    The process is the **vertical** (Finserv, Health, Home …) — one process per
    vertical, kept coarse on purpose so it stays manageable. The page-type combos
    (Calculator, Guide, Review …) are the per-combo *checks* within that process,
    not separate processes. Prompt addenda are keyed (page_type, vertical), so a
    process can still carry page-type-specific tuning without splitting.
    """
    route = resolve_prompt(page_type, vertical)
    mp = route.get("matched_path") or ("*", "*")
    is_base = tuple(mp) == ("*", "*")
    return {
        "section_slug": vertical_for(vertical, sample_url),
        "prompt_route": "base" if is_base else f"{mp[0]} / {mp[1]}",
        "base_only": is_base,
    }


# ---------------------------------------------------------------------------
# Fast dashboard rollup (existence-based status only)
# ---------------------------------------------------------------------------
def _section_counts_fast(
    session, *, region: str, engine: str
) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """SQL ``GROUP BY (vertical, page_type, status)`` rollup for the dashboard.

    Only valid for engines whose page status is purely *existence-based* — i.e.
    the deterministic engine, which never validates, human-reviews or freezes a
    golden. A page is:

      * ``catalogued`` — has a run with cards (cards_returned > 0),
      * ``failed``     — has a run but none produced cards,
      * ``untried``    — has no run for this engine.

    This pushes the counting into MySQL instead of materializing one Python dict
    per page (the dashboard's bottleneck — ~14k rows per load). Returns a dict
    keyed by (vertical, page_type) → {vertical, page_type, sample_url, counts}.
    """
    any_sq = (
        select(
            ContentBetaRun.url.label("url"),
            func.max(ContentBetaRun.id).label("max_id"),
        )
        .where(ContentBetaRun.engine == engine)
        .group_by(ContentBetaRun.url)
        .subquery()
    )
    ok_sq = _latest_beta_run_by_url_subq(engine)  # url, max_id (cards_returned > 0)
    # The latest successful run row, so we can read its human-review verdict and
    # promote a catalogued page to "approved" when a reviewer has passed it.
    SR = aliased(ContentBetaRun)
    # The latest run of ANY outcome, so we can read its debug.status and tell a
    # clean "no products" page apart from a real error ("failed").
    AR = aliased(ContentBetaRun)

    any_status = func.json_unquote(func.json_extract(AR.debug, "$.status"))

    status_expr = case(
        (and_(ok_sq.c.max_id.isnot(None), SR.human_review_status == "pass"), "approved"),
        (ok_sq.c.max_id.isnot(None), "catalogued"),
        (and_(any_sq.c.url.isnot(None), any_status == "no_data"), "no_products"),
        (any_sq.c.url.isnot(None), "failed"),
        else_="untried",
    ).label("status")

    q = (
        select(
            ContentPage.vertical.label("vertical"),
            ContentPage.page_type.label("page_type"),
            status_expr,
            func.count().label("n"),
            func.min(ContentPage.url).label("sample_url"),
        )
        .select_from(ContentPage)
        .join(any_sq, any_sq.c.url == ContentPage.url, isouter=True)
        .join(ok_sq, ok_sq.c.url == ContentPage.url, isouter=True)
        .join(SR, SR.id == ok_sq.c.max_id, isouter=True)
        .join(AR, AR.id == any_sq.c.max_id, isouter=True)
    )
    q = _apply_region_filter_pages(q, region)
    q = apply_not_excluded(q, session)
    q = q.group_by(ContentPage.vertical, ContentPage.page_type, status_expr)

    out: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for r in session.execute(q).all():
        key = (r.vertical or "", r.page_type or "")
        b = out.get(key)
        if b is None:
            b = {
                "vertical": r.vertical,
                "page_type": r.page_type,
                "sample_url": r.sample_url,
                "counts": _empty_counts(),
            }
            out[key] = b
        b["counts"][r.status] = b["counts"].get(r.status, 0) + int(r.n)
        if not b.get("sample_url"):
            b["sample_url"] = r.sample_url
    return out


def _sections_fast_response(region: str, target: int, engine: str) -> Dict[str, Any]:
    """Build the /sections response from the fast existence-based rollup."""
    with get_session() as session:
        buckets = _section_counts_fast(session, region=region, engine=engine)

    sections: List[Dict[str, Any]] = []
    for (vert, pt), b in buckets.items():
        counts = b["counts"]
        total = sum(counts.values())
        sections.append({
            "key": f"{vert}␟{pt}",
            "vertical": b["vertical"],
            "page_type": b["page_type"],
            "label": " · ".join([x for x in [b["vertical"] or "—", b["page_type"] or "—"]]),
            "process": _process_for(b["vertical"], b["page_type"], b["sample_url"] or ""),
            "target": target,
            "total_pages": total,
            "goldens": 0,
            "progress": 0.0,
            "status_counts": counts,
        })

    # Sort least-catalogued first so the work to do floats to the top. A page that
    # a reviewer has approved is also "done" — count both toward progress.
    def _done(s: Dict[str, Any]) -> int:
        c = s["status_counts"]
        return c.get("catalogued", 0) + c.get("approved", 0)
    # For sorting, a "no products" page is resolved too — there's nothing left to
    # catalogue — so it shouldn't drag a section up the to-do list.
    def _resolved(s: Dict[str, Any]) -> int:
        return _done(s) + s["status_counts"].get("no_products", 0)
    sections.sort(key=lambda s: (
        _resolved(s) / s["total_pages"] if s["total_pages"] else 0.0,
        -s["total_pages"],
        s["label"],
    ))

    # "Catalogued" = every page we've successfully processed, which INCLUDES
    # "no products" pages: they were catalogued fine, the cataloguer just found
    # nothing to record. Only untried/failed pages are genuinely outstanding, so
    # folding no_products in here is what makes the headline match reality (the
    # gap to "pages" was almost entirely these). Uses _resolved, not _done.
    catalogued_total = sum(_resolved(s) for s in sections)
    return {
        "target": target,
        "region": region,
        "engine": engine,
        "totals": {
            "sections": len(sections),
            "pages": sum(s["total_pages"] for s in sections),
            "goldens": 0,
            "catalogued": catalogued_total,
        },
        "sections": sections,
    }


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------
@router.get("/sections")
def list_sections(
    region: str = Query("us"),
    target: int = Query(DEFAULT_TARGET, ge=1, le=200),
    engine: str = Query("llm"),
) -> Dict[str, Any]:
    """Dashboard rollup: one entry per (vertical, page_type) display section."""
    engine = "deterministic" if engine.strip().lower() == "deterministic" else "llm"
    # The deterministic engine's status is purely existence-based (no validation,
    # review or goldens), so the dashboard can be computed with a single SQL
    # GROUP BY instead of materializing every page row in Python.
    if engine == "deterministic":
        return _sections_fast_response(region, target, engine)
    with get_session() as session:
        pages = _collect_pages(session, region=region, engine=engine)

    buckets: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for p in pages:
        key = (p["vertical"] or "", p["page_type"] or "")
        b = buckets.get(key)
        if b is None:
            b = {
                "vertical": p["vertical"],
                "page_type": p["page_type"],
                "_sample_url": p["url"],
                "total_pages": 0,
                "goldens": 0,
                "status_counts": _empty_counts(),
            }
            buckets[key] = b
        b["total_pages"] += 1
        b["status_counts"][p["status"]] = b["status_counts"].get(p["status"], 0) + 1
        if p["is_golden"]:
            b["goldens"] += 1

    sections: List[Dict[str, Any]] = []
    for (vert, pt), b in buckets.items():
        goldens = b["goldens"]
        sections.append({
            "key": f"{vert}␟{pt}",  # unit-separator so it round-trips cleanly
            "vertical": b["vertical"],
            "page_type": b["page_type"],
            "label": " · ".join([x for x in [b["vertical"] or "—", b["page_type"] or "—"]]),
            "process": _process_for(b["vertical"], b["page_type"], b["_sample_url"]),
            "target": target,
            "total_pages": b["total_pages"],
            "goldens": goldens,
            "progress": round(min(goldens / target, 1.0), 3),
            "status_counts": b["status_counts"],
        })

    # Sort: least-complete (fewest goldens vs target) first so the work to do
    # floats to the top; ties broken by section size then name.
    sections.sort(key=lambda s: (s["progress"], -s["total_pages"], s["label"]))

    return {
        "target": target,
        "region": region,
        "engine": engine,
        "totals": {
            "sections": len(sections),
            "pages": sum(s["total_pages"] for s in sections),
            "goldens": sum(s["goldens"] for s in sections),
            # "no_products" pages were catalogued successfully (just nothing to
            # record), so they count as catalogued — same rule as the fast path.
            "catalogued": sum(
                s["status_counts"].get("catalogued", 0)
                + s["status_counts"].get("validating", 0)
                + s["status_counts"].get("validated_clean", 0)
                + s["status_counts"].get("needs_fix", 0)
                + s["status_counts"].get("approved", 0)
                + s["status_counts"].get("perfect", 0)
                + s["status_counts"].get("no_products", 0)
                for s in sections
            ),
        },
        "sections": sections,
    }


class CatalogueRemainingRequest(BaseModel):
    region: str = "us"
    engine: str = "llm"
    # Omit BOTH to mean "the whole region" (global button). Provide both to scope
    # to a single (vertical, page_type) display section (per-tile button).
    # Provide ONLY vertical to scope to a whole section (all its page types).
    vertical: Optional[str] = None
    page_type: Optional[str] = None
    # "remaining" (default) = untried + previously-failed pages only.
    # "all" = every page in scope regardless of status — a full re-catalogue,
    # including pages already catalogued/approved/no-products. (Excluded pages
    # and ones already in flight are still skipped downstream.)
    mode: str = "remaining"
    # Safety valve: when the caller hasn't shown a confirm dialog yet, refuse to
    # enqueue more than this many at once. The UI passes confirm=True after the
    # user OKs the count.
    confirm: bool = False
    max_unconfirmed: int = 150


def _remaining_urls(pages: List[Dict[str, Any]]) -> List[str]:
    """Pick the URLs still worth cataloguing: never-tried pages plus pages whose
    last attempt was a real error — but NOT ones currently in flight, already
    catalogued/approved, or a clean "no products" outcome."""
    out: List[str] = []
    for p in pages:
        status = p.get("status")
        if status == "untried":
            out.append(p["url"])
        elif status == "failed":
            fk = (p.get("failure") or {}).get("kind")
            if fk != "in_progress":
                out.append(p["url"])
    return out


def _all_urls(pages: List[Dict[str, Any]]) -> List[str]:
    """Every page in scope, for a full re-catalogue — regardless of current
    status (catalogued/approved/no-products all included). Only pages currently
    mid-extraction are skipped here; the enqueue path also drops excluded URLs
    and any already in flight, so a re-click can't double-queue."""
    return [
        p["url"]
        for p in pages
        if (p.get("failure") or {}).get("kind") != "in_progress"
    ]


@router.post("/sections/catalogue-remaining")
def catalogue_remaining(body: CatalogueRemainingRequest) -> Dict[str, Any]:
    """Enqueue every page still worth cataloguing in a section (or whole region).

    "Remaining" = untried pages + pages whose last run was a real error
    (unreachable/redirect/soft-404/timeout/system). Skips no_products,
    catalogued/approved pages, and anything already in flight. Writes queued
    'pending' rows; the dispatcher drains them. Returns the enqueued count (and,
    when over the unconfirmed limit, asks the caller to confirm first)."""
    engine = "deterministic" if (body.engine or "llm").strip().lower() == "deterministic" else "llm"
    vertical = body.vertical or None
    page_type = body.page_type or None

    mode = (body.mode or "remaining").strip().lower()
    mode = "all" if mode == "all" else "remaining"

    with get_session() as session:
        pages = _collect_pages(
            session,
            region=body.region,
            vertical=vertical,
            page_type=page_type,
            engine=engine,
        )
    urls = _all_urls(pages) if mode == "all" else _remaining_urls(pages)
    remaining = len(urls)

    if remaining == 0:
        return {"queued": 0, "remaining": 0, "engine": engine, "mode": mode, "needs_confirm": False}

    if not body.confirm and remaining > body.max_unconfirmed:
        # Tell the UI how many would be enqueued so it can show a confirm dialog;
        # nothing is queued on this call.
        return {
            "queued": 0,
            "remaining": remaining,
            "engine": engine,
            "mode": mode,
            "needs_confirm": True,
        }

    result = _enqueue_catalogue_runs(engine, urls)
    result["remaining"] = remaining
    result["mode"] = mode
    result["needs_confirm"] = False
    return result


@router.get("/sections/detail")
def section_detail(
    vertical: Optional[str] = Query(None),
    page_type: Optional[str] = Query(None),
    region: str = Query("us"),
    target: int = Query(DEFAULT_TARGET, ge=1, le=200),
    engine: str = Query("llm"),
) -> Dict[str, Any]:
    """All pages in one display section, each with its computed status."""
    # Treat empty-string query params as "the NULL bucket" so the dashboard's
    # "—" sections are reachable.
    v = vertical if vertical else None
    pt = page_type if page_type else None
    engine = "deterministic" if engine.strip().lower() == "deterministic" else "llm"
    with get_session() as session:
        pages = _collect_pages(session, region=region, vertical=v, page_type=pt, engine=engine)

    status_counts = _empty_counts()
    goldens = 0
    for p in pages:
        status_counts[p["status"]] = status_counts.get(p["status"], 0) + 1
        if p["is_golden"]:
            goldens += 1

    # Order pages by how-done they are, then by URL.
    rank = {s: i for i, s in enumerate(STATUS_ORDER)}
    pages.sort(key=lambda p: (rank.get(p["status"], 99), p["url"]))

    sample_url = pages[0]["url"] if pages else ""
    return {
        "vertical": vertical,
        "page_type": page_type,
        "label": " · ".join([vertical or "—", page_type or "—"]),
        "region": region,
        "engine": engine,
        "target": target,
        "goldens": goldens,
        "progress": round(min(goldens / target, 1.0), 3),
        "process": _process_for(v, pt, sample_url),
        "status_counts": status_counts,
        "total_pages": len(pages),
        "pages": pages,
    }


# ---------------------------------------------------------------------------
# Capability / coverage map
# ---------------------------------------------------------------------------
# The component families the deterministic extractor can classify from the DOM.
# It reuses the same gather_product_contexts ancestor-DOM classification as the
# LLM pipeline, so "what the LLM has seen across sections" is also what the
# deterministic engine can catalogue. table_widget_mob is intentionally absent:
# mobile table renders are dropped at extraction and counted via the desktop row.
CAPABILITY_COMPONENTS: List[Dict[str, str]] = [
    {"key": "table_widget_desk", "category": "Tables", "label": "Comparison table",
     "description": "Forbes summary / comparison tables. Each product row becomes "
                    "one card; mobile and desktop renders are deduped to the "
                    "desktop row.",
     "dom_signal": "ancestor class summary-table_desk / table-container desk / "
                   "mkpl-desktop-table-container"},
    {"key": "product_card", "category": "Product cards", "label": "Product card",
     "description": "Standalone product cards outside a table or carousel — the "
                    "default classification for a data-ecom-product node.",
     "dom_signal": "data-ecom-product node with no table / carousel / cta ancestor"},
    {"key": "carousel_card", "category": "Carousels", "label": "Carousel card",
     "description": "Product cards rendered inside a horizontal carousel / slider rail.",
     "dom_signal": "ancestor swiper-slide / slick-slide / carousel-item / er-slide"},
    {"key": "fpo", "category": "FPOs", "label": "Featured Product Offer",
     "description": "Featured product offer blocks (the highlighted single-product unit).",
     "dom_signal": "data-ecom-product node classified as fpo"},
    {"key": "credit_card_fpo", "category": "FPOs", "label": "Credit card FPO",
     "description": "Credit-card-specific featured product offer.",
     "dom_signal": "data-ecom-product node classified as credit_card_fpo"},
    {"key": "cta_builder", "category": "CTA blocks", "label": "CTA builder",
     "description": "Standalone call-to-action blocks built with the CTA builder widget.",
     "dom_signal": "ancestor id / class contains cta-builder"},
]

_CAPABILITY_KEYS = {c["key"] for c in CAPABILITY_COMPONENTS}


@router.get("/capabilities")
def list_capabilities(
    engine: str = Query("all"),
    region: str = Query("all"),
) -> Dict[str, Any]:
    """Capability / coverage map: which component families we can catalogue and
    in which sections (verticals) we've actually seen them.

    The static capability list (CAPABILITY_COMPONENTS) is what the deterministic
    extractor *can* classify. The coverage figures come from real runs: for each
    card_type we count the cards produced and the verticals they landed in. With
    ``engine=all`` (default) the coverage spans both pipelines — justified
    because the DOM component-gathering is shared, so an LLM-observed component is
    deterministically catalogue-able too. Pass ``engine=deterministic`` to scope
    coverage to deterministic runs only.
    """
    import json  # noqa: PLC0415

    eng = engine.strip().lower()
    engine_filter = eng if eng in ("llm", "deterministic") else None

    with get_session() as session:
        success_sq = _latest_beta_run_by_url_subq(engine_filter)
        # We only need each card's card_type, not the full (heavy) cards blob —
        # pulling the whole JSON column was ~6x slower (24s vs 4s). On MySQL we
        # extract just the card_type array server-side; SQLite (dev) falls back to
        # the full column since it has little data.
        is_mysql = session.bind.dialect.name == "mysql"
        if is_mysql:
            ctypes_col = func.json_extract(ContentBetaRun.cards, "$[*].card_type")
        else:
            ctypes_col = ContentBetaRun.cards
        q = (
            select(ContentPage.vertical, ctypes_col.label("ctypes"))
            .select_from(ContentBetaRun)
            .join(success_sq, success_sq.c.max_id == ContentBetaRun.id)
            .join(ContentPage, ContentPage.url == ContentBetaRun.url, isouter=True)
        )
        q = _apply_region_filter_pages(q, region)
        rows = session.execute(q).all()

    def _card_types(raw: Any) -> List[str]:
        """The card_type values for one run, from either the JSON_EXTRACT array
        (MySQL) or the full cards list (SQLite)."""
        if raw is None:
            return []
        if is_mysql:
            try:
                arr = json.loads(raw) if isinstance(raw, str) else raw
            except (TypeError, ValueError):
                return []
            # A single-element path can come back as a bare scalar.
            if isinstance(arr, str):
                arr = [arr]
            return [t for t in arr if t] if isinstance(arr, list) else []
        if isinstance(raw, list):
            return [(c or {}).get("card_type") for c in raw if isinstance(c, dict)]
        return []

    # Aggregate card_type -> {total_cards, verticals: {vert: {cards, pages}}}.
    agg: Dict[str, Dict[str, Any]] = {}
    pages_total = 0
    for vert, raw in rows:
        types = [t for t in _card_types(raw) if t]
        if not types:
            continue
        pages_total += 1
        vertical = vert or "—"
        seen_here: set[str] = set()
        for ct in types:
            a = agg.setdefault(ct, {"total_cards": 0, "verticals": {}})
            a["total_cards"] += 1
            v = a["verticals"].setdefault(vertical, {"cards": 0, "pages": 0})
            v["cards"] += 1
            seen_here.add(ct)
        # One page-count increment per (card_type) it contains.
        for ct in seen_here:
            agg[ct]["verticals"][vertical]["pages"] += 1

    def _verts(a: Dict[str, Any]) -> List[Dict[str, Any]]:
        return sorted(
            ({"vertical": k, "cards": v["cards"], "pages": v["pages"]}
             for k, v in a["verticals"].items()),
            key=lambda x: (-x["cards"], x["vertical"]),
        )

    components: List[Dict[str, Any]] = []
    for meta in CAPABILITY_COMPONENTS:
        a = agg.get(meta["key"], {"total_cards": 0, "verticals": {}})
        components.append({
            **meta,
            "total_cards": a["total_cards"],
            "pages": sum(v["pages"] for v in a["verticals"].values()),
            "verticals": _verts(a),
        })

    # Surface any card_types seen in the data that aren't in the static catalogue
    # so the map never silently hides a component we're actually producing.
    extras: List[Dict[str, Any]] = []
    for ct, a in agg.items():
        if ct in _CAPABILITY_KEYS:
            continue
        extras.append({
            "key": ct, "category": "Other", "label": ct,
            "description": "Observed in runs but not in the curated capability list.",
            "dom_signal": "",
            "total_cards": a["total_cards"],
            "pages": sum(v["pages"] for v in a["verticals"].values()),
            "verticals": _verts(a),
        })
    extras.sort(key=lambda c: -c["total_cards"])

    all_verticals = sorted({
        v["vertical"]
        for comp in components + extras
        for v in comp["verticals"]
    })

    return {
        "engine": eng if engine_filter else "all",
        "region": region,
        "pages_with_cards": pages_total,
        "all_verticals": all_verticals,
        "components": components + extras,
    }


class BulkValidateRequest(BaseModel):
    run_ids: List[int]
    model: Optional[str] = None


@router.post("/validate-dual")
def bulk_validate_dual(body: BulkValidateRequest, background_tasks: BackgroundTasks) -> Dict[str, Any]:
    """Queue a dual (screenshot + HTML) validation for each run.

    Mirrors the single-run /content-api/runs/{id}/validate-dual endpoint
    but fans out over many runs so a section can be validated in one click.
    """
    queued: List[Tuple[int, str]] = []
    skipped: List[int] = []
    queued_at = datetime.utcnow().isoformat()
    with get_session() as session:
        for rid in body.run_ids:
            run = session.get(ContentBetaRun, rid)
            if run is None or not run.cards:
                skipped.append(rid)
                continue
            run.validation = {"status": "queued", "mode": "dual", "queued_at": queued_at}
            queued.append((rid, run.url))
        session.commit()

    # Schedule ONE background task that fans out with bounded concurrency.
    # Multiple add_task() calls would run sequentially (FastAPI executes queued
    # background tasks one-at-a-time), so a 50-page validate would be 50x slower.
    jobs: List[Dict[str, Any]] = []
    for rid, url in queued:
        page_type, vertical = _lookup_path_for_url(url)
        jobs.append({"run_id": rid, "model": body.model,
                     "page_type": page_type, "vertical": vertical})
    if jobs:
        background_tasks.add_task(_run_batch_validation, jobs)

    return {
        "queued": len(queued),
        "skipped": skipped,
        "run_ids": [rid for rid, _ in queued],
    }


# ---------------------------------------------------------------------------
# Issue bucket
#
# While reviewing a catalogued run the user flags a component (or the whole
# page) with a short comment. Flags accumulate into a bucket they can review,
# copy as context (markdown), or hand off as a fix campaign. Stored by value so
# a flag survives re-cataloguing of the underlying run.
# ---------------------------------------------------------------------------

def _issue_dict(it: ContentReviewIssue) -> Dict[str, Any]:
    return {
        "id": it.id,
        "run_id": it.run_id,
        "url": it.url,
        "vertical": it.vertical,
        "page_type": it.page_type,
        "region": it.region,
        "engine": it.engine,
        "card_type": it.card_type,
        "card_index": it.card_index,
        "component_label": it.component_label,
        "comment": it.comment,
        "status": it.status,
        "created_at": it.created_at.isoformat() if it.created_at else None,
        "created_by": it.created_by,
        "resolved_at": it.resolved_at.isoformat() if it.resolved_at else None,
    }


class CreateIssueRequest(BaseModel):
    run_id: Optional[int] = None
    url: str
    vertical: Optional[str] = None
    page_type: Optional[str] = None
    region: Optional[str] = None
    engine: str = "deterministic"
    card_type: Optional[str] = None
    card_index: Optional[int] = None
    component_label: Optional[str] = None
    comment: str
    created_by: Optional[str] = None


@router.post("/issues")
def create_issue(body: CreateIssueRequest) -> Dict[str, Any]:
    """Flag a component (or page) into the issue bucket."""
    with get_session() as session:
        it = ContentReviewIssue(
            run_id=body.run_id,
            url=body.url,
            vertical=body.vertical,
            page_type=body.page_type,
            region=body.region,
            engine=body.engine or "deterministic",
            card_type=body.card_type,
            card_index=body.card_index,
            component_label=body.component_label,
            comment=body.comment,
            status="open",
            created_at=datetime.utcnow(),
            created_by=body.created_by,
        )
        session.add(it)
        session.commit()
        session.refresh(it)
        return _issue_dict(it)


@router.get("/issues")
def list_issues(status: str = Query("open"), engine: Optional[str] = None) -> Dict[str, Any]:
    """List flagged issues, newest first. status=all returns every status."""
    with get_session() as session:
        q = select(ContentReviewIssue)
        if status and status != "all":
            q = q.where(ContentReviewIssue.status == status)
        if engine:
            q = q.where(ContentReviewIssue.engine == engine)
        q = q.order_by(ContentReviewIssue.created_at.desc())
        items = [_issue_dict(it) for it in session.execute(q).scalars().all()]

    # Group by page (url) so the bucket reads page-by-page.
    groups: Dict[str, Dict[str, Any]] = {}
    for it in items:
        g = groups.get(it["url"])
        if g is None:
            g = {
                "url": it["url"],
                "vertical": it["vertical"],
                "page_type": it["page_type"],
                "region": it["region"],
                "run_id": it["run_id"],
                "issues": [],
            }
            groups[it["url"]] = g
        g["issues"].append(it)

    open_count = sum(1 for it in items if it["status"] == "open")
    return {
        "total": len(items),
        "open": open_count,
        "issues": items,
        "groups": list(groups.values()),
    }


class UpdateIssueRequest(BaseModel):
    status: Optional[str] = None
    comment: Optional[str] = None


@router.patch("/issues/{issue_id}")
def update_issue(issue_id: int, body: UpdateIssueRequest) -> Dict[str, Any]:
    with get_session() as session:
        it = session.get(ContentReviewIssue, issue_id)
        if it is None:
            return {"ok": False, "error": "not found"}
        if body.comment is not None:
            it.comment = body.comment
        if body.status is not None:
            it.status = body.status
            it.resolved_at = datetime.utcnow() if body.status == "resolved" else None
        session.commit()
        session.refresh(it)
        return _issue_dict(it)


@router.delete("/issues/{issue_id}")
def delete_issue(issue_id: int) -> Dict[str, Any]:
    with get_session() as session:
        it = session.get(ContentReviewIssue, issue_id)
        if it is None:
            return {"ok": False, "error": "not found"}
        session.delete(it)
        session.commit()
        return {"ok": True, "id": issue_id}
