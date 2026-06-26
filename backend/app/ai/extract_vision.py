"""Experimental SCREENSHOT-FIRST two-pass extraction pipeline.

This is a STANDALONE experiment, deliberately kept separate from the active
beta pipeline (`extract_beta.py`). Nothing here is persisted — it exists so we
can evaluate whether leading with vision improves widget classification (the
FPO-vs-product_card problem in particular).

The hypothesis: the structural signal that tells an FPO apart from a plain
product card (the "Featured Partner" banner) is visually obvious but lives
OUTSIDE the per-product HTML snippet, so the HTML-first pipeline keeps
mis-classifying it. A vision model looking at the rendered page does not have
that blind spot.

Flow:
  1. PASS 1 (vision): screenshot the page -> an LLM returns a DETAILED spec of
     every monetisable component it can SEE, with the products in each (names,
     brands, ratings, CTAs, badges). This is the authoritative description of
     what is on the page.
  2. PASS 2 (extraction): we gather the DOM `data-ecom-product` contexts using
     the existing robust helpers from extract_beta, then run the SAME beta
     extraction LLM call over them — beta's schema and prompt, so the output is
     identical in shape to the live tool (links, network, monetisation, etc.) —
     but with the vision spec injected as AUTHORITATIVE classification guidance.
     The vision spec fixes card_type (FPO from its visible banner); everything
     else is extracted exactly as the beta pipeline does. Links / is_monetised /
     cta_text are injected deterministically server-side, identical to beta.

We reuse extract_beta's gather/collapse helpers AND its schema + prompt on
purpose: the DOM extraction already works — only classification is being
re-approached, by feeding it the screenshot's view of the page.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
from typing import Any

from loguru import logger
from openai import AsyncOpenAI

from app.ai.extract_beta import (
    _SYSTEM_PROMPT,
    _build_schema,
    _collapse_table_rows,
    _empty_link,
    _promote_section_siblings,
    _synthesize_missing_table_rows,
    gather_product_contexts,
)
from app.core.config import settings
from app.crawler.scrape import fetch_html, fetch_screenshot

# ─── pass 1: vision inventory ────────────────────────────────────────────────

_INVENTORY_SCHEMA: dict[str, Any] = {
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
                    "approx_position": {
                        "type": "string",
                        "enum": ["top", "upper-middle", "middle", "lower-middle", "bottom"],
                    },
                    "items": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "properties": {
                                "product_name": {"type": "string"},
                                "brand": {"type": "string"},
                                "star_rating": {"type": "string"},
                                "superlative": {"type": "string"},
                                "price_or_detail": {"type": "string"},
                                "cta_text": {"type": "string"},
                                "promotion": {"type": "string"},
                                "is_most_popular": {"type": "boolean"},
                                "notes": {"type": "string"},
                            },
                            "required": [
                                "product_name",
                                "brand",
                                "star_rating",
                                "superlative",
                                "price_or_detail",
                                "cta_text",
                                "promotion",
                                "is_most_popular",
                                "notes",
                            ],
                        },
                    },
                    "notes": {"type": "string"},
                },
                "required": [
                    "index",
                    "widget_type",
                    "heading",
                    "approx_position",
                    "items",
                    "notes",
                ],
            },
        }
    },
    "required": ["components"],
}

_INVENTORY_PROMPT = """You are a precise visual analyst for Forbes Advisor content pages.

You are given a full-page SCREENSHOT. Your job is to produce a DETAILED SPEC of
every monetisable product/offer component on the page, in top-to-bottom order,
capturing AS MUCH DETAIL AS YOU CAN READ. A second system will use your spec as
the definitive list of what is on the page, so detail matters: read every product
name, brand, rating, CTA label, badge and price you can see. Enumerate, don't
summarise.

Classify each component's widget_type by WHAT IT LOOKS LIKE on the page:

- product_card   LOOKS LIKE: a self-contained card — product image/logo, a
                 product name/title, usually a star rating, often a "Best for…"
                 badge, and a CTA button ("Apply Now", "Learn More"). Appears
                 singly or in a grid of similar cards. NOT inside a comparison
                 table and NO "Featured Partner" banner around it.
- fpo            LOOKS LIKE: visually almost identical to a product_card (image,
                 name, rating, CTA button) BUT it sits under / is wrapped by a
                 small label or banner reading "Featured Partner", "Featured
                 Partner Offer(s)", "Featured Sponsor", "Featured Offer",
                 "Partner Offer", "Advertiser Disclosure" or "Advertisement".
                 The banner is the ONLY thing distinguishing it from a plain
                 product card — read it carefully; catching this is the whole
                 point of looking at the screenshot.
- table          LOOKS LIKE: a comparison TABLE — multiple PRODUCT rows aligned
                 in columns (name/logo column, rating column, CTA column, etc.).
                 Only classify as `table` if the rows are PRODUCTS/OFFERS with
                 CTAs. IGNORE plain informational/spec/feature tables that
                 contain no products and no CTAs.
- carousel       LOOKS LIKE: a horizontally scrolling RAIL of product cards
                 (arrows / a scrollbar / cards clipped at the edge).
- cta            LOOKS LIKE: a SELF-CONTAINED promotional call-to-action WIDGET —
                 a distinct (often coloured / boxed) block whose whole purpose is
                 a single action button: lead-gen, "find/compare for me", or a
                 partner funnel ("Get Matched Now", "Compare Cards From Our
                 Partners", "Find the Best…"). It has NO specific product, NO star
                 rating, NO price.
                 It is NOT a `cta` if it is just an EDITORIAL SECTION HEADING that
                 happens to have a "Learn More" / "Read More" link to another
                 article (e.g. a "Best 0% APR Credit Cards" section header with a
                 read-more link is editorial navigation, NOT a CTA widget). When
                 in doubt, it is NOT a cta.
- sticky_header  LOOKS LIKE: a thin bar pinned to the top/bottom of the viewport
                 offering a product or CTA.
- other          A monetisable element fitting none of the above.

For EACH component provide:
- index:           1-based, top-to-bottom.
- heading:         the visible section/banner heading above it. "" if none.
- approx_position: where it sits vertically.
- items:           ONE entry PER product/offer shown (one per card, one per table
                   ROW, one per carousel card). For each item fill EVERYTHING
                   visible: product_name, brand, star_rating (numeric e.g. "4.5",
                   "" if none), superlative ("best for"/award badge), price_or_detail,
                   cta_text (visible button label), promotion (LTO/promo text),
                   is_most_popular (true only if a "MOST POPULAR" flag is shown),
                   notes. For a `cta` component with no specific product, emit a
                   single item with the CTA label in cta_text and product_name="".
- notes:           what helped you classify it (e.g. "has a 'Featured Partner'
                   banner", "3-column comparison table").

BE CONSERVATIVE — only emit what you can actually SEE:
- Emit a component ONLY if it is clearly rendered. Do NOT infer or guess.
- Emit each visible component EXACTLY ONCE; do not duplicate or split one block.
- It is better to omit a doubtful component than to invent one.

DO NOT include: site navigation, unrelated ads, related-article links, newsletter
signups, or editorial body text. Only product/offer components.
"""


async def _inventory_from_screenshot(
    url: str, screenshot_bytes: bytes, *, model: str
) -> dict[str, Any]:
    """Pass 1: ask a vision model for a detailed spec of the page's components."""
    image_b64 = base64.b64encode(screenshot_bytes).decode("ascii")
    image_data_url = f"data:image/png;base64,{image_b64}"

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=200.0)
    logger.info(f"[vision] → Pass 1 inventory to {model} | url={url} bytes={len(screenshot_bytes)}")
    _t0 = time.perf_counter()
    resp = await asyncio.wait_for(
        client.responses.create(
            model=model,
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": _INVENTORY_PROMPT}]},
                {
                    "role": "user",
                    "content": [
                        {"type": "input_text", "text": f"Page URL: {url}"},
                        {"type": "input_image", "image_url": image_data_url, "detail": "high"},
                    ],
                },
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": "vision_inventory",
                    "schema": _INVENTORY_SCHEMA,
                }
            },
        ),
        timeout=220.0,
    )
    elapsed = time.perf_counter() - _t0
    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        data = json.loads(text)
    except Exception:
        data = {"components": []}
    components = data.get("components", []) or []
    n_items = sum(len(c.get("items") or []) for c in components)
    logger.info(
        f"[vision] ← Pass 1 done | url={url} components={len(components)} "
        f"items={n_items} took={elapsed:.1f}s"
    )
    return {
        "components": components,
        "model": model,
        "took_s": round(elapsed, 1),
        "usage": _usage_dict(getattr(resp, "usage", None)),
    }


# ─── pass 2: beta extraction, guided by the vision spec ───────────────────────
#
# Pass 2 is the EXACT beta extraction — beta's schema + system prompt over the
# DOM contexts — so the output is identical in shape to the live tool (links,
# network from item_brand, monetisation, promo). The only addition is the vision
# spec, injected as AUTHORITATIVE classification guidance so card_type is right
# (an FPO is caught from its visible banner). Values are still read from the DOM
# contexts; nothing is invented.

# Map the vision component widget_type to the catalogue card_type vocabulary, so
# the guidance we hand the extractor speaks the same language as its schema.
_WIDGET_TO_CARD_TYPE: dict[str, str] = {
    "product_card": "product_card",
    "fpo": "fpo",
    "table": "table_widget",
    "carousel": "carousel_card",
    "cta": "cta_builder",
    "sticky_header": "sticky_header",
    "other": "product_card",
}


def _spec_view(components: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A compact, ordered view of the vision spec for the extractor prompt."""
    out: list[dict[str, Any]] = []
    for comp in components:
        wtype = (comp.get("widget_type") or "other").strip()
        out.append(
            {
                "component": comp.get("index"),
                "card_type": _WIDGET_TO_CARD_TYPE.get(wtype, "product_card"),
                "vision_widget_type": wtype,
                "heading": comp.get("heading", ""),
                "products": [
                    {
                        "product_name": (it.get("product_name") or "").strip(),
                        "brand": (it.get("brand") or "").strip(),
                        "star_rating": (it.get("star_rating") or "").strip(),
                        "cta_text": (it.get("cta_text") or "").strip(),
                    }
                    for it in (comp.get("items") or [])
                ],
            }
        )
    return out


_VISION_GUIDANCE = """\

────────────────────────────────────────────────────────────────────────────
VISION GROUND TRUTH — AUTHORITATIVE FOR card_type
────────────────────────────────────────────────────────────────────────────
A vision model looked at the RENDERED screenshot of this page and identified the
components below, top-to-bottom, with the products in each. Use this as the
authoritative source for classifying card_type — ESPECIALLY fpo vs product_card.
The "Featured Partner" banner that makes a card an fpo is visible in the
screenshot but usually lives OUTSIDE the per-node HTML snippet, so the HTML alone
mis-classifies it. For each numbered DOM context, find the vision product with
the same/closest name and set card_type to that component's card_type.

Hard rules:
- If the vision component is `fpo`, every DOM context matching its products is an
  `fpo` (never product_card), even if the HTML snippet looks like a plain card.
- Do NOT invent values. Only use the fields present in the context — in
  particular NEVER fabricate a star_rating; use the context's star_rating field,
  "" if blank.
- Still output one card per genuine DOM product context, following all the
  earlier rules for brand_name / network / links / position.

Vision components (JSON):
"""


async def _extract_cards_with_vision(
    url: str,
    contexts: list[dict[str, Any]],
    components: list[dict[str, Any]],
    *,
    model: str,
) -> dict[str, Any]:
    """Pass 2: run beta's extraction LLM call, with the vision spec as guidance."""
    schema = _build_schema()
    numbered = [{"#": i + 1, **c} for i, c in enumerate(contexts)]
    contexts_text = json.dumps(numbered, ensure_ascii=False, indent=2)
    spec_text = json.dumps(_spec_view(components), ensure_ascii=False, indent=2)
    n = len(contexts)

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=200.0)
    logger.info(f"[vision] → Pass 2 extract {n} contexts to {model} | url={url}")
    _t0 = time.perf_counter()
    resp = await asyncio.wait_for(
        client.responses.create(
            model=model,
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": _SYSTEM_PROMPT}]},
                {
                    "role": "user",
                    "content": [
                        {"type": "input_text", "text": f"Page URL: {url}"},
                        {
                            "type": "input_text",
                            "text": f"Total contexts: {n}. Output one card per genuine "
                            "product/service context (skip non-products per the system "
                            "prompt). Set context_number to the input # value for each card.\n"
                            "Schema:\n" + json.dumps(schema),
                        },
                        {"type": "input_text", "text": _VISION_GUIDANCE + spec_text},
                        {
                            "type": "input_text",
                            "text": f"Product contexts (#1 to #{n}):\n" + contexts_text,
                        },
                    ],
                },
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": "vision_guided_extract",
                    "schema": schema,
                }
            },
        ),
        timeout=220.0,
    )
    elapsed = time.perf_counter() - _t0
    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        data = json.loads(text)
    except Exception:
        data = {"cards": []}
    cards = data.get("cards", []) or []
    logger.info(f"[vision] ← Pass 2 done | url={url} cards={len(cards)} took={elapsed:.1f}s")
    return {
        "cards": cards,
        "model": model,
        "took_s": round(elapsed, 1),
        "usage": _usage_dict(getattr(resp, "usage", None)),
    }


def _synthesize_missing_cta_cards(
    cards: list[dict[str, Any]], contexts: list[dict[str, Any]]
) -> None:
    """Beta backstop: guarantee a card for every cta_builder context the LLM
    skipped (mirrors extract_beta). The link-injection loop fills the rest."""
    emitted = {c.get("context_number") for c in cards if c.get("context_number")}
    existing_cta_pos = [c.get("position") or 0 for c in cards if c.get("card_type") == "cta_builder"]
    next_pos = max(existing_cta_pos) if existing_cta_pos else 0
    for i, ctx in enumerate(contexts, start=1):
        if ctx.get("widget_type_hint") != "cta_builder" or i in emitted:
            continue
        next_pos += 1
        item_name = (ctx.get("item_name") or "").strip()
        title = (ctx.get("title_text_hint") or "").strip()
        iid = (ctx.get("item_id") or "").strip()
        product_name = item_name or title or iid
        brand = (ctx.get("item_brand") or "").strip() or product_name
        cards.append(
            {
                "context_number": i,
                "item_id": iid,
                "card_type": "cta_builder",
                "is_image_only": bool(ctx.get("is_image_only")),
                "is_text_only": bool(ctx.get("is_text_only")),
                "is_most_popular": bool(ctx.get("is_most_popular")),
                "listing_section": "main",
                "carousel_rail_index": 0,
                "position": next_pos,
                "is_monetised": False,
                "network": "",
                "brand_name": brand,
                "product_name": product_name,
                "superlative": "",
                "star_rating": (ctx.get("star_rating") or "").strip(),
                "has_cta": False,
                "cta_text": "",
                "has_promotion": False,
                "promotion_text": "",
                "_synthesized_cta": True,
            }
        )


# ─── link injection (deterministic, mirrors extract_beta exactly) ─────────────

def _inject_links(cards: list[dict[str, Any]], contexts: list[dict[str, Any]]) -> None:
    """Attach each card's DOM link_signals + compute is_monetised / cta_text,
    keyed on context_number — identical to extract_beta's post-loop. Network is
    left as the LLM emitted it (derived from item_brand per the beta prompt)."""
    ctx_by_num: dict[int, dict[str, Any]] = {i + 1: c for i, c in enumerate(contexts)}
    for i, card in enumerate(cards):
        ctx_num = card.get("context_number")
        ctx = ctx_by_num.get(ctx_num) if ctx_num else (contexts[i] if i < len(contexts) else None)
        if ctx is None:
            continue
        ls = ctx.get("link_signals") or {}
        image_link = ls.get("image_link") or _empty_link()
        name_link = ls.get("name_link") or _empty_link()
        button_links = list(ls.get("button_links") or [])
        phone_links = list(ls.get("phone_links") or [])
        other_links = list(ls.get("other_links") or [])

        card["image_link"] = image_link
        card["name_link"] = name_link
        card["button_links"] = button_links
        card["phone_links"] = phone_links
        card["other_links"] = other_links

        primary_external = (
            (image_link.get("link_type") == "external")
            or (name_link.get("link_type") == "external")
            or any((b or {}).get("link_type") == "external" for b in button_links)
            or any((p or {}).get("link_type") == "external" for p in phone_links)
        )
        card["is_monetised"] = bool(primary_external)

        # cta_text: DOM button wins when present; else keep the LLM's; phone fallback.
        primary_btn = next(
            (b for b in button_links if (b or {}).get("url") and ((b or {}).get("text") or "").strip()),
            None,
        )
        if primary_btn:
            card["has_cta"] = True
            card["cta_text"] = (primary_btn.get("text") or "").strip()
        elif phone_links and not (card.get("has_cta") and (card.get("cta_text") or "").strip()):
            first_phone = phone_links[0] or {}
            phone_text = (first_phone.get("display_text") or first_phone.get("text") or "").strip()
            if phone_text:
                card["has_cta"] = True
                card["cta_text"] = phone_text


def _usage_dict(usage: Any) -> dict[str, Any] | None:
    if not usage:
        return None
    return {
        "input_tokens": getattr(usage, "input_tokens", None),
        "output_tokens": getattr(usage, "output_tokens", None),
        "total_tokens": getattr(usage, "total_tokens", None),
    }


# ─── orchestration ───────────────────────────────────────────────────────────

async def run_vision_extraction(
    url: str,
    *,
    model_override: str | None = None,
    force_live: bool = False,
) -> dict[str, Any]:
    """Run the experimental screenshot-first two-pass extraction for one URL.

    Returns {url, inventory, cards, debug}. Nothing is persisted. `cards` are in
    the exact same shape as the beta pipeline (image/name/button/phone/other
    links, network, is_monetised, …) so the existing GroupedCards UI renders them.
    """
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")

    started = time.time()
    # Vision pass benefits from the stronger model; extraction reuses it too so
    # the experiment is a clean A/B vs the screenshot signal (single knob).
    model = model_override or settings.openai_validation_model

    # Fetch screenshot + HTML concurrently — independent calls.
    logger.info(f"[vision] fetching screenshot + html | url={url} model={model}")
    screenshot_bytes, (status, html, _resolved) = await asyncio.gather(
        fetch_screenshot(url, render_js=True, force_live=force_live),
        fetch_html(url, render_js=True, force_live=force_live),
    )
    if not screenshot_bytes:
        raise RuntimeError("screenshot capture returned no bytes")
    if not html:
        raise RuntimeError("could not fetch page HTML")

    # PASS 1 — detailed vision spec (the authoritative description of the page).
    pass1 = await _inventory_from_screenshot(url, screenshot_bytes, model=model)
    inventory = pass1["components"]

    # Build DOM contexts using the proven beta helpers (these supply the links).
    raw_contexts = gather_product_contexts(html)
    raw_contexts.extend(_promote_section_siblings(raw_contexts))
    raw_contexts.extend(_synthesize_missing_table_rows(html, raw_contexts))
    raw_contexts.sort(key=lambda c: c.get("_dom_idx", float("inf")))
    contexts = _collapse_table_rows(raw_contexts)

    if not contexts:
        return {
            "url": url,
            "inventory": inventory,
            "cards": [],
            "debug": {
                "note": "no data-ecom-product nodes found in HTML",
                "pass1": _pass_debug(pass1),
                "screenshot_bytes": len(screenshot_bytes),
                "inventory_counts": _count_inventory(inventory),
                "duration_ms": int((time.time() - started) * 1000),
            },
        }

    # PASS 2 — beta extraction over the contexts, guided by the vision spec.
    pass2 = await _extract_cards_with_vision(url, contexts, inventory, model=model)
    cards = pass2["cards"]

    # Mirror beta post-processing: CTA backstop, link injection, sort.
    _synthesize_missing_cta_cards(cards, contexts)
    _inject_links(cards, contexts)
    cards.sort(key=lambda c: (c.get("card_type") or "", c.get("position") or 999))

    return {
        "url": url,
        "inventory": inventory,
        "cards": cards,
        "debug": {
            "model": model,
            "screenshot_bytes": len(screenshot_bytes),
            "contexts": len(contexts),
            "raw_contexts": len(raw_contexts),
            "cards_returned": len(cards),
            "inventory_counts": _count_inventory(inventory),
            "card_counts": _count_cards(cards),
            "pass1": _pass_debug(pass1),
            "pass2": _pass_debug(pass2),
            "duration_ms": int((time.time() - started) * 1000),
        },
    }


def _pass_debug(p: dict[str, Any]) -> dict[str, Any]:
    return {"model": p.get("model"), "took_s": p.get("took_s"), "usage": p.get("usage")}


def _count_inventory(inventory: list[dict[str, Any]]) -> dict[str, int]:
    """Count ITEMS (individual products/offers) per widget_type across components."""
    out: dict[str, int] = {}
    for comp in inventory:
        t = (comp.get("widget_type") or "other").strip()
        n_items = len(comp.get("items") or []) or 1
        out[t] = out.get(t, 0) + n_items
    return out


def _count_cards(cards: list[dict[str, Any]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for c in cards:
        t = (c.get("card_type") or "?").strip()
        out[t] = out.get(t, 0) + 1
    return out
