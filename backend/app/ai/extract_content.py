"""
Content catalogue LLM extraction — schema, prompt, and OpenAI call.

Extracts structured card-level data from Forbes Advisor / Health / Home content pages.
**Current pipeline:** fpo, credit_card_fpo, product_card, **cta_builder**.  
**Not extracted:** `table_widget`, `carousel_card` (no cards from comparison tables or carousel/swiper rails).
See `04_widget_table_widget.md` etc. in repo (disabled) for old table rules.

For each card the model extracts brand, superlative badge, star rating,
all three link variants (image / button / name), link type
(internal | external | none), nofollow and follow flags, and any LTO/promotion.

The natural-language instructions live in `app/ai/prompts/content_catalogue/*.md`
(loaded in filename order) so widget-specific rules stay easy to find and edit.
"""

from __future__ import annotations

import base64
import json
import re
from pathlib import Path
from typing import Any, Dict

from bs4 import BeautifulSoup
from openai import AsyncOpenAI

from app.ai.extract import clean_html  # reuse existing HTML cleaner
from app.core.config import settings

# Forbes-owned domains that count as "internal" links
INTERNAL_DOMAINS = (
    "forbes.com/advisor",
    "forbes.com/health",
    "forbes.com/home-improvement",
)

PRODUCT_COMPONENT_TYPE_HINTS = {
    "generic product widget",
    "banking product",
    "generic product",
    "widget credit card 2021",
    "sniper product widget",
    "loan product",
}

# Table component types not counted in hints (tables not extracted as cards).
TABLE_COMPONENT_TYPE_HINTS: frozenset[str] = frozenset()
CTA_COMPONENT_TYPE_HINTS: frozenset[str] = frozenset({"cta builder"})

# Ordered fragments — product + FPO + CTA builder; no table or carousel prompt parts.
_CONTENT_CATALOGUE_PROMPT_DIR = Path(__file__).resolve().parent / "prompts" / "content_catalogue"
_CONTENT_CATALOGUE_PROMPT_FILES: tuple[str, ...] = (
    "00_intro",
    "01_global_rules",
    "02_component_types",
    "05_widget_cta_builder",
    "06_widget_product_card",
    # "03_extraction_order", "04_widget_table_widget", "07_widget_carousel", "08_multi_widget_output_rules", "14_layout_archetypes",
    "09_page_template",
    "10_listing_position",
    "11_fields_identity",
    "12_fields_links_cta_promos",
    "13_vertical_and_strictness",
)


def _load_content_catalogue_prompt() -> str:
    parts: list[str] = []
    for stem in _CONTENT_CATALOGUE_PROMPT_FILES:
        path = _CONTENT_CATALOGUE_PROMPT_DIR / f"{stem}.md"
        if not path.is_file():
            raise FileNotFoundError(f"Content catalogue prompt file missing: {path}")
        parts.append(path.read_text(encoding="utf-8").strip())
    return "\n\n".join(parts) + "\n\n"


def build_content_schema() -> Dict[str, Any]:
    link_obj = {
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

    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "url": {"type": "string"},
            "primary_category": {"type": "string"},
            "vertical": {"type": "string"},
            "is_llm_template": {"type": "boolean"},
            "has_promotions": {"type": "boolean"},
            # Page-level or non-card promos (sticky bars, headers, editorial callouts) — not tied to a cards[] row
            "other_promotions": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "description": {"type": "string"},
                        "code": {"type": "string"},
                        "affiliate_link": {"type": "string"},
                        "item_id": {"type": "string"},
                    },
                    "required": ["description", "code", "affiliate_link", "item_id"],
                },
            },
            "cards": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        # ── Classification ────────────────────────────────────
                        "card_type": {
                            "type": "string",
                            "enum": [
                                "fpo",
                                "product_card",
                                "credit_card_fpo",
                                "cta_builder",
                            ],
                        },
                        "listing_section": {"type": "string", "enum": ["main"]},
                        "carousel_rail_index": {
                            "type": "integer",
                            "description": "Always 0 (carousel rows are not extracted).",
                        },
                        # Per-widget-family order (server reassigns): FPO+credit_card_fpo share 1..N; product_card 1..N; cta_builder 1..N.
                        "position": {"type": "integer"},
                        "is_monetised": {"type": "boolean"},

                        # ── Product identity ──────────────────────────────────
                        "network": {
                            "type": "string",
                            "description": (
                                "Partner/affiliate network label ONLY when itemBrand or data-brand on THIS card "
                                "is literally one of: Rakuten, Impact, CJ, Commission Junction, Comission Junction, "
                                "Fintel, Tune, Short.io (case-insensitive). Otherwise MUST be empty string. "
                                "Never put promo/badge text (e.g. 'Has Offers'), CTA text, or generic labels here."
                            ),
                        },
                        "brand_name": {"type": "string"},
                        "product_name": {"type": "string"},
                        # Badge text, e.g. "BEST 9-MONTH, 18-MONTH AND 5-YEAR CDS"
                        "superlative": {"type": "string"},
                        # Numeric string, e.g. "4.7". Empty string when absent.
                        "star_rating": {"type": "string"},
                        # Stable product identifier from card markup when present
                        # (e.g. data-ecom-product, data-product-id, item id fields).
                        "item_id": {"type": "string"},

                        # ── CTA ───────────────────────────────────────────────
                        "has_cta": {"type": "boolean"},
                        "cta_text": {"type": "string"},

                        # ── Links ─────────────────────────────────────────────
                        # Logo / product image link
                        "image_link": link_obj,
                        # Primary CTA button link
                        "button_link": link_obj,
                        # Product name link when present; leave url="" otherwise
                        "name_link": link_obj,

                        # ── Promotion / LTO ───────────────────────────────────
                        "has_promotion": {"type": "boolean"},
                        "promotion_text": {"type": "string"},
                    },
                    "required": [
                        "card_type", "listing_section", "carousel_rail_index", "position", "is_monetised",
                        "network", "brand_name", "product_name", "superlative", "star_rating", "item_id",
                        "has_cta", "cta_text",
                        "image_link", "button_link", "name_link",
                        "has_promotion", "promotion_text",
                    ],
                },
            },
        },
        "required": [
            "url",
            "primary_category",
            "vertical",
            "is_llm_template",
            "has_promotions",
            "other_promotions",
            "cards",
        ],
    }


def build_content_prompt(url: str) -> str:
    return _load_content_catalogue_prompt() + f"Page URL: {url}\n"


def _build_hints(raw_html: str) -> str:
    """Surface FPO, product, and CTA-builder signals (no table/carousel product extraction)."""
    soup = BeautifulSoup(raw_html, "lxml")
    hints: list[str] = []

    # High-level widget presence summary (kept early + high-priority)
    mkpl_instances = len(soup.select(".mkpl-shortcode-instance"))
    mkpl_rows = len(soup.select(".mkpl-shortcode-instance .mkpl-single-row"))
    cta_builder_blocks = len(
        soup.select("#cta-builder, [id='cta-builder'], .cta-builder, [class*='cta-builder__wrap']")
    )
    table_count = 0
    data_ecom_product_nodes = len(soup.select("[data-ecom-product]"))
    all_cardboxes = len(soup.select(".all-cardboxes"))
    cc_widget_wrappers = len(soup.select(".cc-widget-wrapper, .credit-card-widget, .cc-wrapper"))
    title_above_card_headings = len(soup.select(".title_above_card"))
    expert_take_sections = len(soup.select(".expert-take, [id*='expert-take'], [class*='expert-take']"))
    card_details_sections = len(soup.select("[id*='card-details'], [class*='card-details']"))
    product_component_blocks = 0
    table_component_blocks = 0
    cta_component_blocks = 0
    for node in soup.select("[data-ecom-container]"):
        payload = str(node.get("data-ecom-container") or "")
        match = re.search(r'"componentType"\s*:\s*"([^"]+)"', payload, flags=re.IGNORECASE)
        if not match:
            continue
        component_type = (match.group(1) or "").strip().lower()
        if component_type in PRODUCT_COMPONENT_TYPE_HINTS:
            product_component_blocks += 1
        if component_type in TABLE_COMPONENT_TYPE_HINTS:
            table_component_blocks += 1
        if component_type in CTA_COMPONENT_TYPE_HINTS:
            cta_component_blocks += 1
        if component_type in PRODUCT_COMPONENT_TYPE_HINTS:
            product_rows = len(node.select("[data-ecom-product], .cc-widget-wrapper-inner[data-ecom-product]"))
            hints.append(
                "product_component_candidate: "
                f"component_type={component_type} rows={product_rows}"
            )
    hints.append(
        "widget_presence_summary: "
        f"mkpl_instances={mkpl_instances} mkpl_rows={mkpl_rows} "
        f"cta_builder_blocks={cta_builder_blocks} tables={table_count} "
        f"data_ecom_product_nodes={data_ecom_product_nodes} "
        f"product_component_blocks={product_component_blocks} "
        f"table_component_blocks={table_component_blocks} "
        f"cta_component_blocks={cta_component_blocks}"
    )
    hints.append(
        "product_widget_summary: "
        f"all_cardboxes={all_cardboxes} expert_take_sections={expert_take_sections} "
        f"card_details_sections={card_details_sections} "
        f"cc_widget_wrappers={cc_widget_wrappers} title_above_card_headings={title_above_card_headings}"
    )

    # Table/carousel product rows are not targeted (no table_widget / carousel_card cards).
    # TemplateName is usually present in script data and gets stripped by clean_html().
    # Surface it here from raw HTML so the model can still classify card types correctly.
    for pattern in (r'"TemplateName"\s*:\s*"([^"]+)"', r'"templateName"\s*:\s*"([^"]+)"'):
        match = re.search(pattern, raw_html, flags=re.IGNORECASE)
        if not match:
            continue
        template_name = (match.group(1) or "").strip()
        if not template_name:
            continue
        hints.append(f"template_name: {template_name}")
        if template_name.lower() == "best listing v2":
            hints.append(
                "template_hint: Best Listing V2 detected."
            )
        break

    # FPO / partner offer containers (strict markers only to avoid over-bias)
    for el in soup.select(
        "#featured-partners, .featured-partners-container, .featured-partner-wrapper, "
        "[class*='featured-partners'], [id*='featured-partners'], [class*='featured-products-curated']"
    )[:10]:
        cls = " ".join(el.get("class") or [])
        hints.append(f"fpo_candidate: tag={el.name} class={cls} text={el.get_text(' ', strip=True)[:80]}")

    # Superlative badges
    for el in soup.select("[class*='badge'], [class*='pill'], [class*='tag'], [class*='label'], [class*='superlative']")[:20]:
        txt = el.get_text(" ", strip=True)
        if txt:
            hints.append(f"badge_candidate: {txt[:100]}")

    # Star ratings
    for el in soup.select("[class*='rating'], [class*='stars'], [class*='score']")[:20]:
        txt = el.get_text(" ", strip=True)
        if txt:
            hints.append(f"rating_candidate: {txt[:60]}")

    # Item/product id candidates from common card attributes
    id_attrs = ["data-ecom-product", "data-product-id", "data-item-id", "data-productid", "data-itemid"]
    for attr in id_attrs:
        for el in soup.select(f"[{attr}]")[:50]:
            val = (el.get(attr) or "").strip()
            if val:
                txt = el.get_text(" ", strip=True)[:60]
                hints.append(f"item_id_candidate: attr={attr} value={val[:120]} text={txt}")

    # External links (affiliate)
    for a in soup.find_all("a", href=True)[:100]:
        href = a.get("href", "")
        rel = " ".join(a.get("rel") or [])
        if href.startswith("http") and not any(d in href for d in INTERNAL_DOMAINS):
            txt = a.get_text(" ", strip=True)[:40]
            hints.append(f"external_link: href={href[:120]} rel={rel} text={txt}")

    if cta_builder_blocks or cta_component_blocks:
        hints.append(
            f"cta_builder_candidate: dom_blocks={cta_builder_blocks} componentType_hits={cta_component_blocks}"
        )

    priority_prefixes = (
        "template_name:",
        "template_hint:",
        "product_component_candidate:",
        "cta_builder_candidate:",
    )
    priority_hints = [h for h in hints if h.startswith(priority_prefixes)]
    other_hints = [h for h in hints if not h.startswith(priority_prefixes)]
    ordered = priority_hints + other_hints
    return "\n".join(ordered[:250])


async def extract_content_with_openai(
    url: str,
    html: str,
    screenshot_bytes: bytes | None = None,
    include_meta: bool = False,
    model_override: str | None = None,
) -> Dict[str, Any] | tuple[Dict[str, Any], Dict[str, Any]]:
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")

    client = AsyncOpenAI(api_key=settings.openai_api_key)
    schema = build_content_schema()
    system_msg = "You are a meticulous extraction engine that outputs strict JSON conforming to the provided schema."

    content_parts: list[dict] = [
        {"type": "input_text", "text": "Schema (JSON Schema):\n" + json.dumps(schema)},
        {"type": "input_text", "text": build_content_prompt(url)},
        {"type": "input_text", "text": clean_html(html)},
        {"type": "input_text", "text": "Hints (FPO containers, badges, ratings, external links):\n" + _build_hints(html)},
    ]

    if screenshot_bytes:
        b64 = base64.b64encode(screenshot_bytes).decode("ascii")
        content_parts.append({
            "type": "input_image",
            "image_url": f"data:image/png;base64,{b64}",
            "detail": "high",
        })

    model_name = model_override or settings.openai_model
    resp = await client.responses.create(
        model=model_name,
        input=[
            {"role": "system", "content": [{"type": "input_text", "text": system_msg}]},
            {"role": "user", "content": content_parts},
        ],
        text={
            "format": {
                "type": "json_schema",
                "name": "ace_content_extract",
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
        data = {"raw": text}

    if not include_meta:
        return data

    usage = getattr(resp, "usage", None)
    usage_dump = usage.model_dump() if hasattr(usage, "model_dump") else (usage or {})
    response_meta = {
        "model": getattr(resp, "model", model_name),
        "id": getattr(resp, "id", None),
        "usage": usage_dump,
    }
    return data, response_meta
