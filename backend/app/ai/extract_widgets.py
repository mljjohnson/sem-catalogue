"""
Per-widget LLM extraction for content catalogue.

Architecture:
  1. detect_widgets(html) → list of WidgetContainer (type fixed at detection)
  2. For each container, call the LLM with that container's HTML and a
     widget-type-specific prompt. The model never picks the widget type — it
     only extracts product fields (brand, name, rating, links, etc.).
  3. Assemble per-container outputs into a single content-catalogue-shaped
     result: {url, cards: [...], other_promotions: [], ...}.

Why this exists: the existing single-pass extractor (`extract_content.py`) lets
the LLM decide widget classification, which causes table rows to be extracted
as `product_card` and vice versa when the same products appear in multiple
widgets (typical Forbes Health / Advisor pages). Pre-fixing the type per call
eliminates that conflation by construction.

Phase 1: HTML-only per-widget calls (no per-container screenshots yet).
"""

from __future__ import annotations

import asyncio
import base64
import json
from typing import Any

from openai import AsyncOpenAI

from app.ai.extract import clean_html
from app.ai.widget_detector import WidgetContainer, detect_widgets
from app.core.config import settings

# ─── per-widget JSON schema ─────────────────────────────────────────────────
# One row schema, reused for each widget call. The widget type is fixed by the
# caller (post-extraction stamp), so the LLM doesn't need a card_type field.

_LINK_OBJ = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "url": {"type": "string"},
        "link_type": {"type": "string", "enum": ["internal", "external", "none"]},
        "nofollow": {"type": "boolean"},
        "follow": {"type": "boolean"},
    },
    "required": ["url", "link_type", "nofollow", "follow"],
}

_ROW_PROPERTIES = {
    "brand_name": {"type": "string"},
    "product_name": {"type": "string"},
    "superlative": {"type": "string"},  # e.g. "Most Popular", "Best Overall"
    "star_rating": {"type": "string"},  # numeric string, "" if absent
    "item_id": {"type": "string"},  # data-ecom-product / data-product-id
    "is_monetised": {"type": "boolean"},
    "has_cta": {"type": "boolean"},
    "cta_text": {"type": "string"},
    "image_link": _LINK_OBJ,
    "button_link": _LINK_OBJ,
    "name_link": _LINK_OBJ,
    "has_promotion": {"type": "boolean"},
    "promotion_text": {"type": "string"},
}

_ROW_REQUIRED = list(_ROW_PROPERTIES.keys())


def _widget_schema() -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "rows": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": _ROW_PROPERTIES,
                    "required": _ROW_REQUIRED,
                },
            }
        },
        "required": ["rows"],
    }


# ─── per-widget prompts ─────────────────────────────────────────────────────

_PROMPT_PRODUCT_CARD = """You are extracting from a single PRODUCT CARD widget — one standalone product block (one product, one CTA, often with tabs / Pros & Cons / Expert Review).

Hard rules:
- Emit exactly ONE row in `rows` (this is a single-product widget).
- `brand_name` is the manufacturer/company; `product_name` is the model/SKU.
- If a "Most Popular" / "Editor's Pick" / "Best Overall" badge is on the card, put its text in `superlative`. Otherwise empty string.
- If there is no star rating, set `star_rating` to "".
- For each link object: set `url=""` and `link_type="none"` if that link variant is absent.
"""

_PROMPT_TABLE_WIDGET = """You are extracting from a TABLE WIDGET (a product comparison table). Each visible product row becomes one entry in `rows`.

Hard rules:
- Emit ONE row per visible product row in the table — preserve the table's order.
- Skip the header row.
- Skip rows that don't have product identity (no brand/product, just a divider/spacer).
- The CTA (`cta_text`, `button_link`) is whatever button/link appears in that row's last column (Shop Now / View More / Learn More / Apply / Compare).
- `superlative` = the row's "Best For …" / "Most Popular" badge text, if any.
- For each link object: set `url=""` and `link_type="none"` if that link variant is absent.
- Do not deduplicate against products visible elsewhere on the page — the same product may legitimately appear in this table even if it's also a product card or carousel slide.
"""

_PROMPT_CAROUSEL = """You are extracting from a CAROUSEL widget (a horizontal slide rail). Each product slide becomes one entry in `rows`.

Hard rules:
- Emit ONE row per slide that contains a product — preserve slide order.
- Skip slides that are not product slides (e.g. author/expert photos, intro slides).
- For each link object: set `url=""` and `link_type="none"` if that link variant is absent.
- Do not deduplicate against products visible elsewhere on the page.
"""

_PROMPTS_BY_TYPE = {
    "product_card": _PROMPT_PRODUCT_CARD,
    "table_widget": _PROMPT_TABLE_WIDGET,
    "carousel": _PROMPT_CAROUSEL,
}


# ─── per-widget LLM call ────────────────────────────────────────────────────


async def _extract_one_widget(
    client: AsyncOpenAI,
    widget: WidgetContainer,
    *,
    model_name: str,
) -> list[dict[str, Any]]:
    """Run one focused LLM call for one detected widget container."""
    prompt = _PROMPTS_BY_TYPE.get(widget.type)
    if prompt is None:
        return []

    cleaned = clean_html(widget.html)
    schema = _widget_schema()

    resp = await client.responses.create(
        model=model_name,
        input=[
            {
                "role": "system",
                "content": [
                    {
                        "type": "input_text",
                        "text": (
                            "You are a meticulous extraction engine. Output strict JSON conforming "
                            "to the provided schema. Extract only what is in the supplied HTML; do "
                            "not hallucinate."
                        ),
                    }
                ],
            },
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Schema:\n" + json.dumps(schema)},
                    {"type": "input_text", "text": prompt},
                    {"type": "input_text", "text": f"Widget DOM path: {widget.path}"},
                    {"type": "input_text", "text": "Widget HTML:\n" + cleaned},
                ],
            },
        ],
        text={
            "format": {
                "type": "json_schema",
                "name": f"widget_{widget.type}_extract",
                "schema": schema,
            }
        },
    )

    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        data = json.loads(text)
    except Exception:
        data = {"rows": []}
    return data.get("rows", []) or []


# ─── orchestrator ───────────────────────────────────────────────────────────


_LISTING_SECTION_BY_TYPE = {
    "product_card": "main",
    "table_widget": "main",
    "carousel": "carousel",
}

_CARD_TYPE_BY_WIDGET = {
    "product_card": "product_card",
    "table_widget": "table_widget",
    "carousel": "carousel_card",
}


def _stamp_card(
    row: dict[str, Any],
    widget: WidgetContainer,
    position: int,
    carousel_rail_index: int,
) -> dict[str, Any]:
    return {
        "card_type": _CARD_TYPE_BY_WIDGET[widget.type],
        "listing_section": _LISTING_SECTION_BY_TYPE[widget.type],
        "carousel_rail_index": carousel_rail_index,
        "position": position,
        "is_monetised": bool(row.get("is_monetised", False)),
        "network": "",
        "brand_name": row.get("brand_name", ""),
        "product_name": row.get("product_name", ""),
        "superlative": row.get("superlative", ""),
        "star_rating": row.get("star_rating", ""),
        "item_id": row.get("item_id", ""),
        "has_cta": bool(row.get("has_cta", False)),
        "cta_text": row.get("cta_text", ""),
        "image_link": row.get("image_link") or {"url": "", "link_type": "none", "nofollow": False, "follow": False},
        "button_link": row.get("button_link") or {"url": "", "link_type": "none", "nofollow": False, "follow": False},
        "name_link": row.get("name_link") or {"url": "", "link_type": "none", "nofollow": False, "follow": False},
        "has_promotion": bool(row.get("has_promotion", False)),
        "promotion_text": row.get("promotion_text", ""),
        "_widget_path": widget.path,
    }


async def extract_widgets_from_page(
    url: str,
    html: str,
    *,
    model_override: str | None = None,
    parallelism: int = 4,
) -> dict[str, Any]:
    """Run the per-widget extraction pipeline on one page.

    Returns:
        dict with keys: url, cards, other_promotions, debug.detector_report
    """
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")

    widgets = detect_widgets(html, include_duplicates=False)

    if not widgets:
        return {
            "url": url,
            "cards": [],
            "other_promotions": [],
            "debug": {"detector_report": [], "note": "no widgets detected"},
        }

    client = AsyncOpenAI(api_key=settings.openai_api_key)
    model_name = model_override or settings.openai_model

    sem = asyncio.Semaphore(parallelism)

    async def run_one(w: WidgetContainer) -> tuple[WidgetContainer, list[dict[str, Any]]]:
        async with sem:
            rows = await _extract_one_widget(client, w, model_name=model_name)
            return w, rows

    results = await asyncio.gather(*(run_one(w) for w in widgets))

    cards: list[dict[str, Any]] = []
    # per-family position counters
    pos_counters: dict[str, int] = {"product_card": 0, "table_widget": 0, "carousel_card": 0}
    rail_idx_by_carousel: dict[str, int] = {}

    for widget, rows in results:
        if widget.type == "carousel":
            rail_idx_by_carousel.setdefault(widget.path, len(rail_idx_by_carousel) + 1)
            rail_idx = rail_idx_by_carousel[widget.path]
            slide_pos = 0
            for row in rows:
                slide_pos += 1
                cards.append(_stamp_card(row, widget, slide_pos, rail_idx))
        else:
            ct = _CARD_TYPE_BY_WIDGET[widget.type]
            for row in rows:
                pos_counters[ct] += 1
                cards.append(_stamp_card(row, widget, pos_counters[ct], 0))

    return {
        "url": url,
        "cards": cards,
        "other_promotions": [],
        "debug": {
            "detector_report": [w.to_dict() for w in widgets],
            "widget_counts": {t: sum(1 for w in widgets if w.type == t) for t in {w.type for w in widgets}},
        },
    }
