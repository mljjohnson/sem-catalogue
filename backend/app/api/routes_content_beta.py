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

from fastapi import APIRouter, HTTPException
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
                "detail": "BeautifulSoup selects every element with a data-ecom-product attribute. Each element carries a JSON payload with itemId, itemName, itemBrand, starRating, and affiliation.",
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


@router.post("/runs/extract")
async def extract_run(req: ExtractRequest) -> dict[str, Any]:
    """On-demand extraction: fetch URL, run beta pipeline, save to DB, return run."""
    from app.ai.extract_beta import extract_beta  # noqa: PLC0415
    from app.crawler.scrape import fetch_html  # noqa: PLC0415

    url = (req.url or "").strip()
    if not url:
        raise HTTPException(status_code=400, detail="url is required")

    status, html, _ = await fetch_html(url, render_js=True)
    if not html:
        raise HTTPException(status_code=502, detail=f"Failed to fetch URL (status={status})")

    result = await extract_beta(url, html, model_override=req.model)
    debug = result.get("debug", {})
    cards = result.get("cards", [])

    with get_session() as session:
        run = ContentBetaRun(
            url=url,
            model_name=req.model or settings.openai_model,
            contexts_sent=debug.get("contexts_sent", 0),
            cards_returned=len(cards),
            cards=cards,
            debug=debug,
        )
        session.add(run)
        session.commit()
        session.refresh(run)
        return _run_to_dict(run)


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
