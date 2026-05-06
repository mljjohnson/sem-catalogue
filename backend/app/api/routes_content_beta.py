"""
Beta extraction API routes.

GET  /content-beta-api/runs          — list the N most recent beta runs
GET  /content-beta-api/runs/{id}     — single run detail
POST /content-beta-api/runs/seed     — seed DB from the two saved JSON fixtures
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import APIRouter, BackgroundTasks, HTTPException
from pydantic import BaseModel
from sqlalchemy import select

from app.core.config import settings
from app.models.db import get_session
from app.models.tables import ContentBetaRun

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
                    {"hint": "table_widget_mob",   "condition": "Ancestor class contains summary-table_mob"},
                    {"hint": "table_widget_desk",  "condition": "Ancestor class contains summary-table_desk"},
                    {"hint": "cta_builder",        "condition": "Element's own class/id OR any ancestor's class/id contains cta-builder, cta-wrapper, or hb-cta-wrapper"},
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


@router.get("/runs/{run_id}")
def get_run(run_id: int) -> dict[str, Any]:
    with get_session() as session:
        run = session.get(ContentBetaRun, run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Run not found")
        return _run_to_dict(run)


class ExtractRequest(BaseModel):
    url: str
    model: str | None = None


async def _run_extraction_background(run_id: int, url: str, model: str | None) -> None:
    """Long-running extraction. Updates the run row in place as it progresses.

    Status transitions: pending → running → (complete | failed | no_data).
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

    try:
        status_code, html, _ = await fetch_html(url, render_js=True)
        if not html:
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

# OpenAI pricing per 1M tokens (USD). Update as new models arrive.
_PRICING = {
    "gpt-4.1":      {"input": 2.00, "cached_input": 0.50, "output": 8.00},
    "gpt-4.1-mini": {"input": 0.40, "cached_input": 0.10, "output": 1.60},
    "gpt-4.1-nano": {"input": 0.10, "cached_input": 0.025, "output": 0.40},
    "gpt-4o":       {"input": 2.50, "cached_input": 1.25, "output": 10.00},
    "gpt-4o-mini":  {"input": 0.15, "cached_input": 0.075, "output": 0.60},
}


def _estimate_cost_usd(model: str | None, input_tok: int | None,
                       cached_input_tok: int | None, output_tok: int | None) -> float:
    """Estimate USD cost for one run. Returns 0.0 if pricing unknown."""
    if not model:
        return 0.0
    rates = _PRICING.get(model)
    if not rates:
        return 0.0
    inp = int(input_tok or 0)
    cached = int(cached_input_tok or 0)
    out = int(output_tok or 0)
    fresh_input = max(inp - cached, 0)
    return (
        fresh_input * rates["input"] / 1_000_000
        + cached * rates["cached_input"] / 1_000_000
        + out * rates["output"] / 1_000_000
    )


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
    }
