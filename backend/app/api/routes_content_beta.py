"""
Beta extraction API routes.

GET  /content-beta-api/runs          — list the N most recent beta runs
GET  /content-beta-api/runs/{id}     — single run detail
POST /content-beta-api/runs/seed     — seed DB from the two saved JSON fixtures
"""

from __future__ import annotations

import asyncio
import json
import random
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import sqlalchemy as sa
from fastapi import APIRouter, BackgroundTasks, HTTPException, Query, Response
from pydantic import BaseModel
from sqlalchemy import select, func, and_, or_

from app.core.config import settings
from app.models.db import get_session
from app.models.tables import ContentBetaRun, ContentPage
from app.utils.canonical import normalize_url

router = APIRouter(prefix="/content-beta-api")

# Paths to the pre-computed JSON fixtures (relative to this file's package root)
_DATA_DIR = Path(__file__).parent.parent.parent / "data"
_FIXTURES: list[dict[str, Any]] = [
    {
        "path": _DATA_DIR / "beta_extraction_test.json",
        "model_name": "gpt-4.1",
        "run_at": datetime(2026, 4, 28, 11, 0, 0),
    },
    {
        "path": _DATA_DIR / "beta_cc_test_full.json",
        "model_name": "gpt-4.1",
        "run_at": datetime(2026, 4, 28, 14, 30, 0),
    },
]


def _run_to_dict(run: ContentBetaRun) -> dict[str, Any]:
    return {
        "id": run.id,
        "url": run.url,
        "run_at": run.run_at.isoformat() if run.run_at else None,
        "model_name": run.model_name,
        "contexts_sent": run.contexts_sent,
        "cards_returned": run.cards_returned,
        "cards": run.cards,
        "debug": run.debug,
        "validation": run.validation,
    }


def _ensure_seeded(session) -> None:
    """If the table is empty, load the two fixture JSON files."""
    count = session.execute(select(ContentBetaRun)).first()
    if count is not None:
        return

    for fixture in _FIXTURES:
        path: Path = fixture["path"]
        if not path.exists():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue

        cards = data.get("cards", [])
        debug = data.get("debug", {})
        run = ContentBetaRun(
            url=data.get("url", str(path.name)),
            run_at=fixture["run_at"],
            model_name=fixture["model_name"],
            contexts_sent=debug.get("contexts_sent", len(cards)),
            cards_returned=len(cards),
            cards=cards,
            debug=debug,
        )
        session.add(run)
    session.commit()


@router.get("/pipeline")
def get_pipeline() -> dict[str, Any]:
    """Return the extraction pipeline description and live system prompt."""
    from app.ai.extract_beta import _SYSTEM_PROMPT  # noqa: PLC0415

    return {
        "system_prompt": _SYSTEM_PROMPT.strip(),
        "flow": [
            {
                "step": 1,
                "title": "Fetch HTML",
                "detail": "Page is fetched via ScrapingBee with JavaScript rendering enabled so React-hydrated data-ecom-product attributes are present.",
            },
            {
                "step": 2,
                "title": "Anchor on data-ecom-product",
                "detail": "BeautifulSoup selects every element with a data-ecom-product attribute. Each element carries a JSON payload with itemId, itemName, itemBrand, starRating, and affiliation. Nodes inside footnote / sources / citations blocks (id starts with 'footnote', or any ancestor has class footnotes-wrapper / source__container / addsource-wrapper / references-wrapper) are skipped — they carry data-ecom-product for click tracking but aren't product widgets.",
            },
            {
                "step": 3,
                "title": "Deterministic classification",
                "detail": "For each node the code walks its ancestor chain and returns the first matching rule — no LLM involved at this step.",
                "rules": [
                    {"hint": "carousel_card",     "condition": "Ancestor class contains swiper-slide, slick-slide, carousel-item, or er-slide"},
                    {"hint": "table_widget",       "condition": "Ancestor is an HTML <table>, or class matches summary-table / mkpl-market-table"},
                    {"hint": "table_widget_mob",   "condition": "Ancestor class contains summary-table_mob, table-container-mob, table-container mob (space-separated), or mkpl-mobile-table-container"},
                    {"hint": "table_widget_desk",  "condition": "Ancestor class contains summary-table_desk, table-container-desk, table-container desk (space-separated), or mkpl-desktop-table-container"},
                    {"hint": "cta_builder",        "condition": "Triggers on EITHER (a) the data-ecom-product is on an <a> element directly (anchor-as-product = a CTA button, e.g. <a class='compare-btn'>), OR (b) the element's own class/id OR any ancestor's class/id contains one of these banner-CTA tokens: cta-builder, hb-cta-wrapper, journey-cta, journey-wrapper, compare-cta, compare-plans-cta, advisor-cta-banner, advisor-journey, compare-buy-travel-insurance, compare-buy-, compare-btn. (We deliberately don't match the generic `cta-wrapper` because Forbes uses it inside product cards too, e.g. `apply-cta-wrapper`.)"},
                    {"hint": "sticky_header",      "condition": "Ancestor class contains sticky-cc-header"},
                    {"hint": "fpo",                "condition": "Element's own text contains 'Featured Partner(s)' (with optional 'offer/offers')"},
                    {"hint": "product_card",       "condition": "No ancestor rule matched — fallback"},
                ],
            },
            {
                "step": 4,
                "title": "Build compact context per node",
                "detail": "Each node is packaged into a context dict: structured signals from the JSON attribute (item_id, item_name, item_brand, star_rating, affiliation) plus pre-extracted link_signals (image / button / name link objects with url, link_type, nofollow, follow — sourced directly from data-link-placement and rel attributes), superlative badge text, 600-char HTML snippet, and the ancestor path string. The LLM uses link_signals verbatim rather than re-deriving links from raw HTML.",
            },
            {
                "step": 5,
                "title": "Single LLM call",
                "detail": "All N contexts are numbered #1–#N and sent to the model in one request with a strict JSON schema. The model must return exactly N cards in the same order.",
            },
            {
                "step": 6,
                "title": "Save to DB",
                "detail": "The result is stored in content_beta_runs with the full cards JSON, debug metadata (contexts_sent, cards_returned, widget_type_hints), model name, and timestamp.",
            },
        ],
    }


@router.get("/runs")
def list_runs(limit: int = 20) -> list[dict[str, Any]]:
    with get_session() as session:
        _ensure_seeded(session)
        rows = session.execute(
            select(ContentBetaRun).order_by(ContentBetaRun.run_at.desc()).limit(limit)
        ).scalars().all()
        return [_run_to_dict(r) for r in rows]


@router.get("/runs/validated")
def list_validated_runs(limit: int = 200, verdict: str | None = None) -> list[dict[str, Any]]:
    """
    Return runs that have a completed validation. Optionally filter by verdict
    (pass / issues_found / fail). Sorted by validated_at desc, run_at as tiebreaker.
    """
    with get_session() as session:
        rows = session.execute(
            select(ContentBetaRun)
            .where(ContentBetaRun.validation.isnot(None))
            .order_by(ContentBetaRun.run_at.desc())
        ).scalars().all()
        results: list[dict[str, Any]] = []
        for r in rows:
            v = r.validation or {}
            if (v.get("status") or "") != "complete":
                continue
            if verdict and (v.get("verdict") or "") != verdict:
                continue
            results.append(_run_to_dict(r))
            if len(results) >= limit:
                break
        return results


@router.get("/runs/by-ids")
def get_runs_by_ids(ids: str = Query(..., description="Comma-separated run IDs")) -> dict[str, Any]:
    """Slim status payload for a known set of run IDs. Used by the /progress view
    to poll a batch submission without re-fetching the full cards JSON each tick.
    """
    id_list: list[int] = []
    for raw in (ids or "").split(","):
        s = raw.strip()
        if s.isdigit():
            id_list.append(int(s))
    if not id_list:
        return {"runs": []}
    if len(id_list) > 500:
        raise HTTPException(status_code=400, detail="Too many ids (max 500)")

    with get_session() as session:
        rows = session.execute(
            select(
                ContentBetaRun.id,
                ContentBetaRun.url,
                ContentBetaRun.cards_returned,
                ContentBetaRun.debug,
                ContentBetaRun.run_at,
            ).where(ContentBetaRun.id.in_(id_list))
        ).all()

        out: list[dict[str, Any]] = []
        for r in rows:
            debug = r.debug or {}
            status = debug.get("status") or "pending"
            out.append({
                "id": r.id,
                "url": r.url,
                "status": status,
                "cards_returned": r.cards_returned or 0,
                "error": debug.get("error"),
                "http_status": debug.get("http_status"),
                "redirect_location": debug.get("redirect_location"),
                "finished_at": debug.get("finished_at"),
                "run_at": r.run_at.isoformat() if r.run_at else None,
            })
        return {"runs": out}


@router.get("/runs/by-url")
def get_run_by_url(url: str) -> dict[str, Any]:
    """
    Look up the most recent run for a URL where cards were returned.
    Matches on both the raw URL and its normalised form. Returns 404 if
    nothing usable exists.
    """
    from app.utils.canonical import normalize_url  # noqa: PLC0415

    raw = (url or "").strip()
    if not raw:
        raise HTTPException(status_code=400, detail="url is required")
    normalised = normalize_url(raw)
    candidates = list({raw, normalised, raw.rstrip("/"), normalised.rstrip("/")})

    with get_session() as session:
        run = session.execute(
            select(ContentBetaRun)
            .where(ContentBetaRun.url.in_(candidates))
            .where(ContentBetaRun.cards_returned > 0)
            .order_by(ContentBetaRun.run_at.desc())
            .limit(1)
        ).scalars().first()
        if run is None:
            raise HTTPException(status_code=404, detail="No run with cards found for this URL")
        return _run_to_dict(run)


@router.get("/runs/{run_id}")
def get_run(run_id: int) -> dict[str, Any]:
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        return _run_to_dict(run)


@router.get("/runs/{run_id}/s3-html")
async def get_run_s3_html(run_id: int) -> Response:
    """Stream the archived S3 HTML for this run's URL straight to the browser.

    Live pull on every request — no DB storage, no on-disk cache. Injects a
    `<base href="…">` tag so relative URLs (CSS, JS, images, internal links)
    resolve against the original Forbes origin rather than the backend.
    """
    import re  # noqa: PLC0415
    from app.utils.s3_utils import fetch_html_from_s3  # noqa: PLC0415

    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        url = run.url

    html, last_modified = await asyncio.to_thread(fetch_html_from_s3, url)
    if not html:
        raise HTTPException(status_code=404, detail=f"No archived HTML in S3 for {url}")

    base_tag = f'<base href="{url}">'
    if re.search(r"<head[^>]*>", html, flags=re.IGNORECASE):
        html_out = re.sub(
            r"(<head[^>]*>)",
            lambda m: m.group(1) + base_tag,
            html,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        html_out = base_tag + html

    return Response(
        content=html_out,
        media_type="text/html; charset=utf-8",
        headers={
            "Cache-Control": "no-store, must-revalidate",
            "X-S3-Last-Modified": last_modified.isoformat() if last_modified else "",
            "X-Source-Url": url,
        },
    )


class ExtractRequest(BaseModel):
    url: str
    model: str | None = None


async def _peek_url_status(url: str) -> tuple[int, str | None]:
    """Return (status_code, location_header_if_redirect).

    Uses a GET with follow_redirects=False so we surface the first hop's
    status. Doesn't actually read the body — closes immediately. Falls back
    to HEAD/GET errors gracefully.
    """
    import httpx  # noqa: PLC0415

    try:
        async with httpx.AsyncClient(follow_redirects=False, timeout=15.0) as client:
            try:
                resp = await client.head(url, headers={"User-Agent": "Mozilla/5.0"})
            except httpx.HTTPError:
                resp = await client.get(
                    url,
                    headers={"User-Agent": "Mozilla/5.0"},
                )
            # Some servers reject HEAD with 405 — retry with GET.
            if resp.status_code == 405:
                resp = await client.get(
                    url,
                    headers={"User-Agent": "Mozilla/5.0"},
                )
            location = resp.headers.get("location") if 300 <= resp.status_code < 400 else None
            return resp.status_code, location
    except Exception:
        return 0, None


async def _run_extraction_background(run_id: int, url: str, model: str | None) -> None:
    """Long-running extraction. Updates the run row in place as it progresses.

    Status transitions: pending → running → (complete | failed | no_data | redirected).
    Stored in debug.status so cloudflare/proxy timeouts on the POST are
    irrelevant — the frontend polls the DB row.
    """
    from app.ai.extract_beta import extract_beta  # noqa: PLC0415
    from app.crawler.scrape import fetch_html  # noqa: PLC0415

    def _patch(d_updates: dict[str, Any], **row_updates: Any) -> None:
        with get_session() as s:
            r = s.get(ContentBetaRun, run_id)
            if r is None:
                return
            d = dict(r.debug or {})
            d.update(d_updates)
            r.debug = d
            for k, v in row_updates.items():
                setattr(r, k, v)
            s.commit()

    _patch({"status": "running", "started_at": datetime.utcnow().isoformat()})

    # NOTE: the upfront ScrapingBee peek was removed. With S3 archive as the
    # primary fetch path, peeking on every job burned credits unnecessarily.
    # 3xx redirects from ScrapingBee are still surfaced via fetch_html's
    # returned status, which is handled directly below.
    try:
        status_code, html, resolved_url = await fetch_html(url, render_js=True)
        # ScrapingBee may also bubble a 3xx origin status as the main response code.
        if 300 <= (status_code or 0) < 400:
            _patch({
                "status": "redirected",
                "redirect_status": status_code,
                "redirect_location": resolved_url,
                "finished_at": datetime.utcnow().isoformat(),
            })
            return
        # Any 4xx is unreachable — even if ScrapingBee returned an HTML error
        # page body, the page itself didn't render. Block this BEFORE we try
        # to extract products from the error page.
        if status_code and 400 <= status_code < 500:
            _patch({
                "status": "unreachable",
                "http_status": status_code,
                "error": f"Page unreachable (HTTP {status_code})",
                "finished_at": datetime.utcnow().isoformat(),
            })
            return
        # 5xx or any other non-2xx with no usable html
        if not html or (status_code and status_code >= 500):
            _patch({
                "status": "failed",
                "error": f"fetch failed (status={status_code})",
                "finished_at": datetime.utcnow().isoformat(),
            })
            return

        result = await extract_beta(url, html, model_override=model)
        cards = result.get("cards", []) or []
        debug = result.get("debug", {}) or {}
        debug["status"] = "complete" if cards else "no_data"
        debug["finished_at"] = datetime.utcnow().isoformat()

        _patch(
            debug,
            contexts_sent=debug.get("contexts_sent", 0),
            cards_returned=len(cards),
            cards=cards,
        )
    except Exception as e:  # noqa: BLE001
        _patch({
            "status": "failed",
            "error": str(e)[:500],
            "finished_at": datetime.utcnow().isoformat(),
        })


@router.post("/runs/extract")
async def extract_run(req: ExtractRequest, background_tasks: BackgroundTasks) -> dict[str, Any]:
    """Queue an on-demand extraction. Returns the new run row immediately with
    status='pending' in debug; the actual work runs in a background task and
    the row is updated in place. Avoids cloudflare/proxy timeouts.
    """
    url = (req.url or "").strip()
    if not url:
        raise HTTPException(status_code=400, detail="url is required")

    with get_session() as session:
        run = ContentBetaRun(
            url=url,
            model_name=req.model or settings.openai_model,
            contexts_sent=0,
            cards_returned=0,
            cards=[],
            debug={
                "status": "pending",
                "queued_at": datetime.utcnow().isoformat(),
            },
        )
        session.add(run)
        session.commit()
        session.refresh(run)
        run_id = run.id
        run_dict = _run_to_dict(run)

    background_tasks.add_task(_run_extraction_background, run_id, url, req.model)
    return run_dict


async def _run_validation_background(run_id: int) -> None:
    """Run vision-LLM validation for an existing run. Updates the row in place."""
    from app.ai.validate_beta import validate_run  # noqa: PLC0415

    with get_session() as s:
        r = s.get(ContentBetaRun, run_id)
        if r is None:
            return
        url = r.url
        cards = list(r.cards or [])
        # Mark as running so the frontend can show a spinner
        r.validation = {"status": "running", "started_at": datetime.utcnow().isoformat()}
        s.commit()

    try:
        result = await validate_run(url, cards)
        result["status"] = "complete"
    except Exception as e:  # noqa: BLE001
        result = {"status": "failed", "error": str(e)[:500]}

    with get_session() as s:
        r = s.get(ContentBetaRun, run_id)
        if r is None:
            return
        r.validation = result
        s.commit()


@router.post("/runs/{run_id}/validate")
def validate_run_endpoint(run_id: int, background_tasks: BackgroundTasks) -> dict[str, Any]:
    """Queue a vision-LLM validation pass against the latest cards for this run."""
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        if not run.cards:
            raise HTTPException(status_code=400, detail="Run has no cards to validate")
        run.validation = {"status": "queued", "queued_at": datetime.utcnow().isoformat()}
        session.commit()
        session.refresh(run)
        run_dict = _run_to_dict(run)

    background_tasks.add_task(_run_validation_background, run_id)
    return run_dict


@router.delete("/runs/{run_id}")
def delete_run(run_id: int) -> dict[str, Any]:
    """Delete a single run by id."""
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        session.delete(run)
        session.commit()
        return {"deleted": run_id}


@router.post("/runs/seed")
def seed_runs() -> dict[str, Any]:
    """Seed the fixture JSON files into the DB (idempotent: skips if records already exist)."""
    with get_session() as session:
        already_has_data = session.execute(select(ContentBetaRun)).first() is not None
        if already_has_data:
            total = len(session.execute(select(ContentBetaRun)).scalars().all())
            return {"seeded": 0, "total": total}
        _ensure_seeded(session)
        total = len(session.execute(select(ContentBetaRun)).scalars().all())
        return {"seeded": total, "total": total}


# ─── evals ────────────────────────────────────────────────────────────────────

from app.ai.pricing import PRICING, PRICING_AS_OF, estimate_cost_usd as _estimate_cost_usd  # noqa: E402


def _link_filled(link: dict[str, Any] | None) -> bool:
    return bool(link and link.get("url"))


def _summarise_cards(cards: list[dict[str, Any]]) -> dict[str, Any]:
    """Field-completeness counters for one run's cards."""
    n = len(cards)
    if n == 0:
        return {"cards": 0}
    counts = {
        "cards": n,
        "brand_name": 0,
        "product_name": 0,
        "star_rating": 0,
        "network": 0,
        "image_link": 0,
        "name_link": 0,
        "any_button": 0,
        "any_other": 0,
        "is_image_only": 0,
        "is_text_only": 0,
        "monetised": 0,
    }
    button_link_total = 0
    other_link_total = 0
    by_card_type: dict[str, int] = {}
    for c in cards:
        if c.get("brand_name"):       counts["brand_name"] += 1
        if c.get("product_name"):     counts["product_name"] += 1
        if c.get("star_rating"):      counts["star_rating"] += 1
        if c.get("network"):          counts["network"] += 1
        if _link_filled(c.get("image_link")): counts["image_link"] += 1
        if _link_filled(c.get("name_link")):  counts["name_link"] += 1
        bl = [b for b in (c.get("button_links") or []) if _link_filled(b)]
        ol = [b for b in (c.get("other_links") or [])  if _link_filled(b)]
        button_link_total += len(bl)
        other_link_total += len(ol)
        if bl: counts["any_button"] += 1
        if ol: counts["any_other"]  += 1
        if c.get("is_image_only"): counts["is_image_only"] += 1
        if c.get("is_text_only"):  counts["is_text_only"]  += 1
        if c.get("is_monetised"):  counts["monetised"]     += 1
        ct = c.get("card_type") or "unknown"
        by_card_type[ct] = by_card_type.get(ct, 0) + 1
    counts["button_links_total"] = button_link_total
    counts["other_links_total"]  = other_link_total
    counts["by_card_type"] = by_card_type
    return counts


@router.get("/evals")
def evals_summary() -> dict[str, Any]:
    """Aggregate stats across all runs — for the Evals dashboard.

    Returns:
      summary       — totals + averages across every run
      by_model      — same metrics, grouped by model_name
      by_url        — completion ratio per URL (one row per distinct URL,
                      using the most recent run for that URL)
      runs          — full list of recent runs with eval-relevant fields only
                      (no `cards` payload, to keep the response small)
    """
    with get_session() as session:
        rows = session.execute(
            select(ContentBetaRun).order_by(ContentBetaRun.run_at.desc())
        ).scalars().all()

    total_runs = len(rows)
    total_input = total_output = total_cached = total_total = 0
    total_cost = 0.0
    total_duration_ms = 0
    duration_count = 0
    total_contexts_all = 0
    total_cards_all = 0
    field_totals = {
        "cards": 0, "brand_name": 0, "product_name": 0, "star_rating": 0,
        "network": 0, "image_link": 0, "name_link": 0, "any_button": 0,
        "any_other": 0, "is_image_only": 0, "is_text_only": 0, "monetised": 0,
        "button_links_total": 0, "other_links_total": 0,
    }
    by_card_type_total: dict[str, int] = {}

    by_model: dict[str, dict[str, Any]] = {}
    by_url_seen: dict[str, dict[str, Any]] = {}
    runs_summary: list[dict[str, Any]] = []

    for r in rows:
        debug = r.debug or {}
        cards = r.cards or []
        model = debug.get("model") or r.model_name or "unknown"
        in_tok = debug.get("input_tokens") or 0
        out_tok = debug.get("output_tokens") or 0
        tot_tok = debug.get("total_tokens") or (in_tok + out_tok)
        cached_tok = debug.get("cached_input_tokens") or 0
        duration = debug.get("duration_ms")
        cost = _estimate_cost_usd(model, in_tok, cached_tok, out_tok)
        ratio = (r.cards_returned / r.contexts_sent) if r.contexts_sent else 0.0
        per_card = _summarise_cards(cards)

        total_input  += in_tok
        total_output += out_tok
        total_cached += cached_tok
        total_total  += tot_tok
        total_cost   += cost
        if duration is not None:
            total_duration_ms += int(duration)
            duration_count += 1
        total_contexts_all += int(r.contexts_sent or 0)
        total_cards_all += int(r.cards_returned or 0)

        for k in ("cards", "brand_name", "product_name", "star_rating",
                  "network", "image_link", "name_link", "any_button",
                  "any_other", "is_image_only", "is_text_only", "monetised",
                  "button_links_total", "other_links_total"):
            field_totals[k] += int(per_card.get(k, 0) or 0)
        for ct, n in (per_card.get("by_card_type") or {}).items():
            by_card_type_total[ct] = by_card_type_total.get(ct, 0) + n

        # by_model
        m = by_model.setdefault(model, {
            "model": model, "runs": 0, "input_tokens": 0, "output_tokens": 0,
            "cached_input_tokens": 0, "total_tokens": 0, "cost_usd": 0.0,
            "duration_ms": 0, "duration_count": 0, "completion_sum": 0.0,
            "cards_total": 0, "contexts_total": 0,
        })
        m["runs"] += 1
        m["input_tokens"]  += in_tok
        m["output_tokens"] += out_tok
        m["cached_input_tokens"] += cached_tok
        m["total_tokens"] += tot_tok
        m["cost_usd"] += cost
        if duration is not None:
            m["duration_ms"] += int(duration)
            m["duration_count"] += 1
        m["completion_sum"] += ratio
        m["cards_total"] += r.cards_returned or 0
        m["contexts_total"] += r.contexts_sent or 0

        # by_url — keep most recent only
        if r.url not in by_url_seen:
            by_url_seen[r.url] = {
                "url": r.url,
                "latest_run_id": r.id,
                "latest_run_at": r.run_at.isoformat() if r.run_at else None,
                "contexts": r.contexts_sent,
                "cards": r.cards_returned,
                "completion": ratio,
                "model": model,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "duration_ms": duration,
                "cost_usd": cost,
            }

        runs_summary.append({
            "id": r.id,
            "url": r.url,
            "run_at": r.run_at.isoformat() if r.run_at else None,
            "model": model,
            "contexts_sent": r.contexts_sent,
            "cards_returned": r.cards_returned,
            "completion": round(ratio, 3),
            "input_tokens": in_tok,
            "output_tokens": out_tok,
            "cached_input_tokens": cached_tok,
            "total_tokens": tot_tok,
            "duration_ms": duration,
            "cost_usd": round(cost, 6),
            "response_status": debug.get("response_status"),
            "incomplete_reason": debug.get("incomplete_reason"),
        })

    # finalise per-model averages
    by_model_list = []
    for m in by_model.values():
        # Weighted completion: total cards extracted / total contexts sent.
        # Reflects total products captured, not the per-run ratio mean.
        m["avg_completion"] = round(m["cards_total"] / m["contexts_total"], 3) if m["contexts_total"] else 0
        m["avg_duration_ms"] = (m["duration_ms"] // m["duration_count"]) if m["duration_count"] else None
        m["cost_usd"] = round(m["cost_usd"], 4)
        m.pop("completion_sum", None)
        m.pop("duration_count", None)
        m.pop("duration_ms", None)
        by_model_list.append(m)

    cards_total = field_totals["cards"]
    field_pct = {}
    if cards_total > 0:
        for k in ("brand_name", "product_name", "star_rating", "network",
                  "image_link", "name_link", "any_button", "any_other",
                  "is_image_only", "is_text_only", "monetised"):
            field_pct[k] = round(field_totals[k] / cards_total, 4)
        field_pct["avg_button_links_per_card"] = round(
            field_totals["button_links_total"] / cards_total, 3
        )
        field_pct["avg_other_links_per_card"] = round(
            field_totals["other_links_total"] / cards_total, 3
        )

    # Weighted: how many products did we actually extract vs ask for, total?
    avg_completion = round(total_cards_all / total_contexts_all, 3) if total_contexts_all else 0
    avg_duration_ms = (total_duration_ms // duration_count) if duration_count else None

    return {
        "summary": {
            "total_runs": total_runs,
            "total_input_tokens": total_input,
            "total_output_tokens": total_output,
            "total_cached_input_tokens": total_cached,
            "total_tokens": total_total,
            "total_cost_usd": round(total_cost, 4),
            "avg_completion": avg_completion,
            "avg_duration_ms": avg_duration_ms,
            "cache_hit_rate": round(total_cached / total_input, 4) if total_input else 0,
            "cards_total": cards_total,
            "field_completeness": field_pct,
            "by_card_type": by_card_type_total,
        },
        "by_model": by_model_list,
        "by_url": list(by_url_seen.values()),
        "runs": runs_summary,
        # Pricing context — surfaced so the UI can warn that costs are estimates.
        "pricing": {
            "as_of": PRICING_AS_OF,
            "currency": "USD",
            "unit": "per_million_tokens",
            "table": PRICING,
        },
    }


# ─── Pages view ───────────────────────────────────────────────────────────────
# /content-beta-api/pages — content_pages joined with the latest beta run per URL.

def _apply_region_filter_pages(query, region: str):
    region_norm = (region or "us").strip().lower()
    if region_norm == "all":
        return query
    if region_norm in ("uk", "ca", "au"):
        return query.where(ContentPage.url.ilike(f"%/{region_norm}/%"))
    return query.where(
        ~ContentPage.url.ilike("%/uk/%"),
        ~ContentPage.url.ilike("%/ca/%"),
        ~ContentPage.url.ilike("%/au/%"),
    )


def _latest_beta_run_by_url_subq():
    return (
        select(
            ContentBetaRun.url.label("url"),
            func.max(ContentBetaRun.id).label("max_id"),
        )
        .where(ContentBetaRun.cards_returned > 0)
        .group_by(ContentBetaRun.url)
        .subquery()
    )


_KNOWN_COMPONENTS = {
    "has_fpo": "fpo",
    "has_credit_card_fpo": "credit_card_fpo",
    "has_product_card": "product_card",
    "has_cta_builder": "cta_builder",
}


@router.get("/pages")
def list_beta_pages(
    search: Optional[str] = Query(None),
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    page_type: Optional[str] = Query(None),
    region: str = Query("us"),
    component_filters: Optional[str] = Query(None),
    brand_name: Optional[str] = Query(None),
    product_id: Optional[str] = Query(None),
    limit: int = Query(50, le=200),
    offset: int = Query(0),
):
    """List catalogued pages with their latest beta extraction summary."""
    requested_tokens = (
        {t.strip().lower() for t in component_filters.split(",") if t.strip()}
        if component_filters is not None else None
    )

    with get_session() as session:
        latest_sq = _latest_beta_run_by_url_subq()
        base = (
            select(
                ContentPage.id,
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.primary_category,
                ContentPage.team,
                ContentPage.channel,
                ContentPage.page_type,
                ContentPage.airtable_id,
                ContentPage.last_seen,
                ContentBetaRun.id.label("run_id"),
                ContentBetaRun.run_at.label("run_at"),
                ContentBetaRun.cards.label("cards"),
                ContentBetaRun.cards_returned.label("cards_returned"),
            )
            .select_from(ContentPage)
            .join(latest_sq, latest_sq.c.url == ContentPage.url, isouter=True)
            .join(ContentBetaRun, ContentBetaRun.id == latest_sq.c.max_id, isouter=True)
            .where(ContentBetaRun.id.isnot(None))
        )
        base = _apply_region_filter_pages(base, region)
        if search:
            s = (search or "").strip()
            if s:
                base = base.where(ContentPage.url.ilike(f"%{s}%"))
        if vertical:
            base = base.where(ContentPage.vertical == vertical)
        if primary_category:
            base = base.where(ContentPage.primary_category == primary_category)
        if page_type:
            base = base.where(ContentPage.page_type == page_type)

        rows = session.execute(base).all()

    brand_q = (brand_name or "").strip().lower() or None
    product_q = (product_id or "").strip() or None

    def _matches_components(card_types: set[str]) -> bool:
        if requested_tokens is None:
            return True
        for token, ct in _KNOWN_COMPONENTS.items():
            if token not in requested_tokens and ct in card_types:
                return False
        return True

    items: list[dict] = []
    for r in rows:
        cards = r.cards or []
        # Normalise card_type for filter & counts
        card_types: set[str] = set()
        type_counts: dict[str, int] = {}
        for c in cards:
            ct = (c.get("card_type") or "").strip()
            if ct.startswith("table_widget"):
                ct = "table_widget"
            if ct:
                card_types.add(ct)
                type_counts[ct] = type_counts.get(ct, 0) + 1

        if not _matches_components(card_types):
            continue
        if brand_q and not any(brand_q in ((c.get("brand_name") or "").lower()) for c in cards):
            continue
        if product_q and not any(product_q == ((c.get("item_id") or "").strip()) for c in cards):
            continue

        items.append({
            "page_id": r.page_id,
            "url": r.url,
            "vertical": r.vertical,
            "primary_category": r.primary_category,
            "team": r.team,
            "channel": r.channel,
            "page_type": r.page_type,
            "airtable_id": r.airtable_id,
            "last_seen": r.last_seen.isoformat() if r.last_seen else None,
            "run_id": r.run_id,
            "run_at": r.run_at.isoformat() if r.run_at else None,
            "cards_returned": r.cards_returned or 0,
            "card_type_counts": type_counts,
        })

    total = len(items)
    page = items[offset:offset + limit]
    return {"items": page, "total": total, "limit": limit, "offset": offset}


@router.get("/pages/facets")
def list_beta_pages_facets():
    with get_session() as session:
        verts = session.execute(
            select(ContentPage.vertical).where(ContentPage.vertical.isnot(None)).distinct()
        ).scalars().all()
        cats = session.execute(
            select(ContentPage.primary_category).where(ContentPage.primary_category.isnot(None)).distinct()
        ).scalars().all()
        ptypes = session.execute(
            select(ContentPage.page_type).where(ContentPage.page_type.isnot(None)).distinct()
        ).scalars().all()
        return {
            "verticals": sorted({v for v in verts if v}),
            "primary_categories": sorted({c for c in cats if c}),
            "page_types": sorted({p for p in ptypes if p}),
        }


@router.get("/pages/{page_id}")
def get_beta_page(page_id: str):
    """Detail for a single page — page metadata + latest beta run."""
    with get_session() as session:
        page = session.execute(
            select(ContentPage).where(ContentPage.page_id == page_id).limit(1)
        ).scalars().first()
        if page is None:
            raise HTTPException(status_code=404, detail="Page not found")
        latest = session.execute(
            select(ContentBetaRun)
            .where(ContentBetaRun.url == page.url)
            .where(ContentBetaRun.cards_returned > 0)
            .order_by(ContentBetaRun.id.desc())
            .limit(1)
        ).scalars().first()
        return {
            "page_id": page.page_id,
            "url": page.url,
            "vertical": page.vertical,
            "primary_category": page.primary_category,
            "team": page.team,
            "channel": page.channel,
            "airtable_id": page.airtable_id,
            "run": (
                {
                    "id": latest.id,
                    "run_at": latest.run_at.isoformat() if latest.run_at else None,
                    "model_name": latest.model_name,
                    "contexts_sent": latest.contexts_sent,
                    "cards_returned": latest.cards_returned,
                    "cards": latest.cards,
                    "debug": latest.debug,
                    "validation": latest.validation,
                }
                if latest else None
            ),
        }


# ─── To Do view ───────────────────────────────────────────────────────────────

@router.get("/todo")
def list_beta_todo(
    vertical: Optional[str] = Query(None),
    primary_category: Optional[str] = Query(None),
    page_type: Optional[str] = Query(None),
    region: str = Query("us"),
    bucket: str = Query("uncatalogued"),
    limit: int = Query(100, le=500),
    offset: int = Query(0),
):
    """Pages needing attention. Bucket: uncatalogued | failed | all."""
    with get_session() as session:
        latest_any_sq = (
            select(ContentBetaRun.url.label("url"), func.max(ContentBetaRun.id).label("max_id"))
            .group_by(ContentBetaRun.url)
            .subquery()
        )
        latest_success_sq = _latest_beta_run_by_url_subq()

        base = (
            select(
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.primary_category,
                ContentPage.team,
                ContentPage.channel,
                ContentPage.page_type,
                ContentPage.airtable_id,
                latest_any_sq.c.max_id.label("latest_run_id"),
                latest_success_sq.c.max_id.label("latest_success_id"),
            )
            .select_from(ContentPage)
            .join(latest_any_sq, latest_any_sq.c.url == ContentPage.url, isouter=True)
            .join(latest_success_sq, latest_success_sq.c.url == ContentPage.url, isouter=True)
        )
        base = _apply_region_filter_pages(base, region)
        if vertical:
            base = base.where(ContentPage.vertical == vertical)
        if primary_category:
            base = base.where(ContentPage.primary_category == primary_category)
        if page_type:
            base = base.where(ContentPage.page_type == page_type)

        if bucket == "uncatalogued":
            base = base.where(latest_success_sq.c.max_id.is_(None))
        elif bucket == "failed":
            base = base.where(
                and_(
                    latest_any_sq.c.max_id.isnot(None),
                    latest_success_sq.c.max_id.is_(None),
                )
            )

        rows = session.execute(base).all()
        items: list[dict] = []
        for r in rows:
            status = "untried"
            if r.latest_success_id is not None:
                status = "catalogued"
            elif r.latest_run_id is not None:
                status = "failed"
            items.append({
                "page_id": r.page_id,
                "url": r.url,
                "vertical": r.vertical,
                "primary_category": r.primary_category,
                "team": r.team,
                "channel": r.channel,
                "page_type": r.page_type,
                "airtable_id": r.airtable_id,
                "status": status,
                "latest_run_id": r.latest_run_id,
            })

    total = len(items)
    page = items[offset:offset + limit]
    return {"items": page, "total": total, "limit": limit, "offset": offset}


class SampleRequest(BaseModel):
    n: int = 20
    region: str = "us"
    bucket: str = "uncatalogued"
    vertical: Optional[str] = None
    primary_category: Optional[str] = None
    page_type: Optional[str] = None
    stratify_by: str = "category"  # "category" | "vertical" | "page_type" | "none"


@router.post("/todo/sample")
def sample_beta_todo(body: SampleRequest):
    """Stratified random sample. `stratify_by` controls the strata:
      - "category":  one bucket per (vertical, category) pair (default)
      - "vertical":  one bucket per vertical
      - "page_type": one bucket per page_type
      - "none":      pure random
    """
    all_items = list_beta_todo(
        vertical=body.vertical, primary_category=body.primary_category,
        page_type=body.page_type,
        region=body.region, bucket=body.bucket,
        limit=10_000, offset=0,
    )["items"]
    if not all_items:
        return {"items": [], "total": 0, "groups_covered": 0}

    groups: dict[tuple, list[dict]] = {}
    if body.stratify_by == "none":
        groups[("__all__",)] = list(all_items)
    elif body.stratify_by == "vertical":
        for it in all_items:
            key = (it.get("vertical") or "—",)
            groups.setdefault(key, []).append(it)
    elif body.stratify_by == "page_type":
        for it in all_items:
            key = (it.get("page_type") or "—",)
            groups.setdefault(key, []).append(it)
    else:  # category (default)
        for it in all_items:
            key = (it.get("vertical") or "—", it.get("primary_category") or "—")
            groups.setdefault(key, []).append(it)

    n = max(1, min(int(body.n), 200))
    total_avail = len(all_items)
    sorted_groups = sorted(groups.items(), key=lambda kv: -len(kv[1]))
    per_group: list[tuple] = []
    rolling = 0
    for key, members in sorted_groups:
        share = max(1, round(n * len(members) / total_avail))
        share = min(share, len(members))
        per_group.append((key, members, share))
        rolling += share

    while rolling > n:
        per_group.sort(key=lambda kv: kv[2], reverse=True)
        per_group[0] = (per_group[0][0], per_group[0][1], per_group[0][2] - 1)
        rolling -= 1
    while rolling < n:
        topped = False
        for i, (key, members, share) in enumerate(per_group):
            if share < len(members):
                per_group[i] = (key, members, share + 1)
                rolling += 1
                topped = True
                if rolling >= n:
                    break
        if not topped:
            break

    sampled: list[dict] = []
    for key, members, share in per_group:
        if share <= 0:
            continue
        sampled.extend(random.sample(members, share))

    return {"items": sampled, "total": len(sampled), "groups_covered": len(per_group)}


class TodoCatalogueRequest(BaseModel):
    urls: list[str]
    concurrency: int = 10


# Process-wide cap. Even if multiple batches are queued simultaneously, no more than
# this many extractions are in flight at once across the whole backend.
_BATCH_SEMAPHORE = asyncio.Semaphore(10)


async def _run_batch_extraction(jobs: list[dict[str, Any]], per_batch_concurrency: int) -> None:
    """Run a batch of extractions concurrently with bounded parallelism.

    - per_batch_concurrency: how many of THIS batch run in parallel
    - _BATCH_SEMAPHORE: process-wide cap so concurrent batches don't dogpile
    """
    inner_sem = asyncio.Semaphore(max(1, per_batch_concurrency))

    async def _one(job: dict[str, Any]) -> None:
        async with _BATCH_SEMAPHORE:
            async with inner_sem:
                try:
                    await _run_extraction_background(job["id"], job["url"], None)
                except Exception as e:  # noqa: BLE001
                    # Persist the failure so the run row doesn't stay 'pending' forever.
                    try:
                        with get_session() as s:
                            r = s.get(ContentBetaRun, job["id"])
                            if r is not None:
                                d = dict(r.debug or {})
                                d["status"] = "failed"
                                d["error"] = f"batch task crashed: {str(e)[:200]}"
                                d["finished_at"] = datetime.utcnow().isoformat()
                                r.debug = d
                                s.commit()
                    except Exception:
                        pass

    await asyncio.gather(*(_one(j) for j in jobs), return_exceptions=True)


@router.post("/todo/catalogue")
def todo_catalogue(body: TodoCatalogueRequest, background_tasks: BackgroundTasks):
    """Queue extraction for selected URLs. Returns the new run rows.

    Runs all jobs concurrently in one background task with bounded parallelism
    (default 5 in-flight). Avoids the FastAPI BackgroundTasks gotcha where
    multiple `add_task` calls execute sequentially.
    """
    urls = [u.strip() for u in (body.urls or []) if u and u.strip()]
    if not urls:
        return {"queued": 0, "runs": []}
    if len(urls) > 200:
        raise HTTPException(status_code=400, detail="Max 200 URLs per call")

    queued_at = datetime.utcnow().isoformat()
    runs = [
        ContentBetaRun(
            url=url,
            model_name=settings.openai_model,
            contexts_sent=0,
            cards_returned=0,
            cards=[],
            debug={"status": "pending", "queued_at": queued_at},
        )
        for url in urls
    ]
    with get_session() as session:
        session.add_all(runs)
        # Single commit for all rows — one round-trip, not N.
        session.commit()
        for r in runs:
            session.refresh(r)
        created = [{"id": r.id, "url": r.url} for r in runs]

    background_tasks.add_task(_run_batch_extraction, created, body.concurrency)
    return {"queued": len(created), "runs": created, "concurrency": body.concurrency}
