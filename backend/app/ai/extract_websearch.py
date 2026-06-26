"""Experimental WEB-SEARCH extraction pipeline.

A STANDALONE experiment, deliberately separate from the beta pipeline
(`extract_beta.py`) and the vision experiment (`extract_vision.py`). Nothing is
persisted.

The hypothesis: instead of fetching the page ourselves (ScrapingBee) and/or
reading an archived copy (S3) and then parsing the DOM, we hand the URL and a
target schema straight to an OpenAI model that has the built-in `web_search`
tool. The model browses the live page and returns the monetisable components
structured the way we want them. This skips BOTH S3 and ScrapingBee entirely —
no HTML parsing, no DOM helpers — so it is a clean test of whether a browsing
LLM can do the cataloguing on its own.

Flow:
  1. One `responses.create` call with `tools=[{"type": "web_search"}]` and a
     json_schema response format. The prompt tells the model exactly which
     fields we want per component / per product.
  2. We return the parsed components plus debug (model, tool calls, usage,
     timing). The frontend renders them in a simple table.

Caveats vs the DOM pipelines: web_search has no access to `data-ecom-product`
JSON, so `network` / precise `is_monetised` / raw link classification are
best-effort inferences by the model, not deterministic DOM facts.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from loguru import logger
from openai import AsyncOpenAI

from app.core.config import settings

# ─── target schema ───────────────────────────────────────────────────────────
#
# Mirrors the SHAPE of the vision inventory so the two experiments are
# comparable, but with richer per-item fields the browsing model can fill from
# the live page (cta_url, network guess, monetisation guess).

_WEBSEARCH_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "components": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "properties": {
                    "index": {"type": "integer"},
                    "widget_type": {
                        "type": "string",
                        "enum": [
                            "product_card",
                            "fpo",
                            "table",
                            "carousel",
                            "cta",
                            "sticky_header",
                            "other",
                        ],
                    },
                    "heading": {"type": "string"},
                    "items": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "properties": {
                                "product_name": {"type": "string"},
                                "brand": {"type": "string"},
                                "network": {"type": "string"},
                                "star_rating": {"type": "string"},
                                "superlative": {"type": "string"},
                                "price_or_detail": {"type": "string"},
                                "cta_text": {"type": "string"},
                                "cta_url": {"type": "string"},
                                "is_monetised": {"type": "boolean"},
                                "promotion": {"type": "string"},
                                "is_most_popular": {"type": "boolean"},
                                "notes": {"type": "string"},
                            },
                            "required": [
                                "product_name",
                                "brand",
                                "network",
                                "star_rating",
                                "superlative",
                                "price_or_detail",
                                "cta_text",
                                "cta_url",
                                "is_monetised",
                                "promotion",
                                "is_most_popular",
                                "notes",
                            ],
                        },
                    },
                    "notes": {"type": "string"},
                },
                "required": ["index", "widget_type", "heading", "items", "notes"],
            },
        }
    },
    "required": ["components"],
}

_WEBSEARCH_PROMPT = """You are a precise cataloguer of Forbes Advisor content pages.

You will be given a single URL. Use the web_search tool to OPEN and READ that
exact page, then catalogue every MONETISABLE product/offer component on it,
top-to-bottom. Return the result in the required JSON schema. Catalogue ONLY
what is actually on that page — do not invent products, and do not pull in
products from other pages or general knowledge.

Classify each component's widget_type:

- product_card  A self-contained card: product image/logo, name, usually a star
                rating, often a "Best for…" badge, and a CTA button.
- fpo           Visually a product card BUT sitting under a "Featured Partner",
                "Featured Partner Offer", "Featured Sponsor", "Partner Offer" or
                "Advertiser Disclosure" banner/label. The banner is the only
                thing distinguishing it from a plain product card — look for it.
- table         A comparison TABLE of PRODUCT rows with CTAs. Ignore plain
                informational/spec tables with no products and no CTAs.
- carousel      A horizontally scrolling rail of product cards.
- cta           A self-contained promotional call-to-action widget (lead-gen,
                "Compare Cards From Our Partners", "Get Matched") with NO specific
                product, rating or price. NOT an editorial heading with a
                "Learn More" link.
- sticky_header A thin pinned bar offering a product or CTA.
- other         A monetisable element fitting none of the above.

For EACH component:
- index:    1-based, top-to-bottom.
- heading:  the visible section/banner heading. "" if none.
- items:    ONE entry per product/offer (one per card, one per table row, one
            per carousel card). For a `cta` with no specific product, emit a
            single item with the CTA label in cta_text and product_name="".
- notes:    what helped you classify it.

For EACH item fill everything you can read:
- product_name, brand
- network:        the affiliate network if identifiable (e.g. Rakuten, Impact,
                  CJ, Awin), "" if unknown.
- star_rating:    numeric, e.g. "4.5". "" if none.
- superlative:    "Best for…" / award badge text.
- price_or_detail
- cta_text:       the button label.
- cta_url:        the destination URL of the CTA if you can determine it, "" if not.
- is_monetised:   true if the CTA goes to a partner/affiliate destination (off
                  the forbes.com domain), false otherwise. Best-effort.
- promotion:      limited-time-offer / promo text.
- is_most_popular: true only if a "MOST POPULAR" flag is shown.
- notes

BE CONSERVATIVE: emit each visible component exactly once; better to omit a
doubtful component than invent one. Exclude site navigation, unrelated ads,
related-article links, newsletter signups and editorial body text.
"""


def _usage_dict(usage: Any) -> dict[str, Any] | None:
    if not usage:
        return None
    return {
        "input_tokens": getattr(usage, "input_tokens", None),
        "output_tokens": getattr(usage, "output_tokens", None),
        "total_tokens": getattr(usage, "total_tokens", None),
    }


def _extract_output_text(resp: Any) -> str:
    """Pull the final text payload from a Responses API result.

    With the web_search tool the output list contains tool-call items as well as
    the final message, so `output_text` is the reliable accessor; fall back to
    scanning output items for a message with text content.
    """
    text = getattr(resp, "output_text", None)
    if text:
        return text
    out = getattr(resp, "output", None) or []
    for item in out:
        if getattr(item, "type", None) == "message":
            for part in getattr(item, "content", None) or []:
                t = getattr(part, "text", None)
                if t:
                    return t
    return "{}"


def _count_tool_calls(resp: Any) -> int:
    out = getattr(resp, "output", None) or []
    return sum(1 for item in out if "web_search" in (getattr(item, "type", "") or ""))


def _count_components(components: list[dict[str, Any]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for comp in components:
        t = (comp.get("widget_type") or "other").strip()
        n_items = len(comp.get("items") or []) or 1
        out[t] = out.get(t, 0) + n_items
    return out


async def run_websearch_extraction(
    url: str,
    *,
    model_override: str | None = None,
) -> dict[str, Any]:
    """Catalogue a page via the OpenAI web_search tool — no S3, no ScrapingBee.

    Returns {url, components, debug}. Nothing is persisted.
    """
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")

    started = time.time()
    model = model_override or settings.openai_model

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=200.0)
    logger.info(f"[websearch] → extract via web_search to {model} | url={url}")
    _t0 = time.perf_counter()
    resp = await asyncio.wait_for(
        client.responses.create(
            model=model,
            tools=[{"type": "web_search"}],
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": _WEBSEARCH_PROMPT}]},
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "input_text",
                            "text": (
                                f"Catalogue this exact page using web_search, then return the "
                                f"monetisable components in the required schema.\nURL: {url}"
                            ),
                        }
                    ],
                },
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": "websearch_catalogue",
                    "schema": _WEBSEARCH_SCHEMA,
                }
            },
        ),
        timeout=220.0,
    )
    elapsed = time.perf_counter() - _t0

    text = _extract_output_text(resp)
    try:
        data = json.loads(text)
    except Exception:
        logger.warning(f"[websearch] could not parse JSON | url={url} text={text[:200]!r}")
        data = {"components": []}
    components = data.get("components", []) or []
    n_items = sum(len(c.get("items") or []) for c in components)
    tool_calls = _count_tool_calls(resp)
    logger.info(
        f"[websearch] ← done | url={url} components={len(components)} items={n_items} "
        f"web_searches={tool_calls} took={elapsed:.1f}s"
    )

    return {
        "url": url,
        "components": components,
        "debug": {
            "model": model,
            "component_count": len(components),
            "item_count": n_items,
            "component_counts": _count_components(components),
            "web_search_calls": tool_calls,
            "took_s": round(elapsed, 1),
            "usage": _usage_dict(getattr(resp, "usage", None)),
            "duration_ms": int((time.time() - started) * 1000),
        },
    }
