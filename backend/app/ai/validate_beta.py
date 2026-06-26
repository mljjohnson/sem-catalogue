"""
Vision-LLM validation pass for beta extraction runs.

Captures a desktop screenshot of the page, sends it to the vision validation
model (settings.openai_validation_model, gpt-5.5 by default) along with the
extracted card list and a description of the widget types we catalogue, and
returns a structured pass/issues report.

The model is asked to compare what is visible on the screenshot against what
we extracted, and flag missing widgets, extra cards, or wrong field values.
"""
from __future__ import annotations

import asyncio
import base64
import json
import time
from typing import Any

from loguru import logger
from openai import AsyncOpenAI

from app.crawler.scrape import fetch_screenshot
from app.core.config import settings


# Vision model for screenshot validation. Defaults to the shared validation
# model (gpt-5.5) but can be overridden per-call. Must support image input.
VALIDATION_MODEL = settings.openai_validation_model

# What we tell the LLM about the widget vocabulary it should recognise on the
# screenshot. These mirror the deterministic classification rules used in
# extract_beta.py.
WIDGET_CATALOGUE = """
We catalogue the following widget types on Forbes pages:

- product_card: A standalone branded card. Usually has a product image, brand
  name, product/title text, optional star rating, optional badge ("Most Popular",
  "Best Overall"), and a CTA button (Shop Now / View More / Apply Now).
- carousel_card: An individual BRANDED PRODUCT card living inside a
  horizontally-scrolling RAIL (a side-scroll) — multiple narrow cards visible
  side-by-side with arrow controls or a visible scroll affordance. Each card
  names a specific brand/product and has its own CTA, exactly like a
  product_card, just laid out in a scroller. A carousel "card" is ONE product,
  NOT the rail and NOT its heading.
  IMPORTANT — these are NOT carousel cards (do not report them):
  editorial section / list HEADINGS or titles that introduce a group of
  picks, such as "Top Picks for X", "Top 6 X", "Editors' Picks", "Our Picks",
  "Best X Sites", "Featured", etc. A title is article text, not a product. Only
  report a carousel_card when you can see an actual branded product card inside
  a side-scrolling rail.
- table_widget / table_widget_mob / table_widget_desk: PRODUCT comparison tables
  — each ROW is a specific named product or brand that MUST have its own per-row
  CTA button like "Learn More" / "Apply Now" / "View Rates" (usually also a
  per-row rating and price/key facts). The per-row CTA button is mandatory: a
  table without clear per-row CTA buttons is NOT one of these. Mobile and desktop
  renders are tracked separately. These are the ONLY tables we catalogue — see
  "WHICH TABLES COUNT" below.
- fpo: A "Featured Partner(s)" / "Featured Partner Offer(s)" promo block.
  Visually distinct, often a full-width banner with a single highlighted
  brand and an "Featured Partner" or "Featured Partners" label/badge.
- cta_builder: A standalone banner-style CTA. Examples: "Compare Plans",
  "Get a Quote", "Find Plans", journey/funnel banners. NOT the CTA button
  inside a product card — those are part of product_card.
- header_cta: A Forbes-internal "Get Matched" / "Find a Financial Advisor"
  funnel entry-point banner. Cataloguer marks these via a GENERIC itemId
  ("forbes", "advisor") that doesn't refer to a real product. Visually
  similar to cta_builder but specifically the Forbes-owned funnel
  rather than a partner-facing comparison banner.
- sticky_header: A pinned bar at the top of the screen (typically credit-card
  pages) showing a product preview while scrolling.

Things that are NOT widgets we catalogue (please ignore):
- Article body text, headings, paragraphs.
- Footnotes, citation/sources lists.
- The site nav, header, footer, ads.
- Author bylines, "Updated on" timestamps.
- Same-page anchor links (table-of-contents lists).

WHICH TABLES COUNT (read carefully — tables are the #1 source of false alarms)

THE BRIGHT-LINE TEST — a table counts ONLY if its rows have a clear, per-row
CTA BUTTON. By CTA button we mean a visually-styled, clickable action button on
each row with text like "Learn More", "Apply Now", "View Rates", "Shop Now",
"Get Started", "View Offer", "Compare" (or similar). If you cannot point to an
obvious CTA button on the rows, the table DOES NOT COUNT — full stop. This single
test resolves the vast majority of cases: no per-row CTA button -> ignore the
table entirely.

If (and only if) that CTA test passes, also confirm the rows are specific,
named, brandable PRODUCTS — each row tied to a real product/brand. Examples that
count: a table of credit cards (one row per card, each with an "Apply Now"
button), savings accounts (one row per bank, each with a "Learn More" button),
insurers, brokers, mattresses.

DO NOT treat these as catalogued tables (never flag them as a missing
table_widget, and never flag their rows as missing products):
- ANY table whose rows lack a clear CTA button — even if it lists branded
  products. No button -> not catalogued. This is the most common mistake.
- Tables that have RADIO BUTTONS (or checkboxes) next to the rows — these are
  interactive filter/selector/calculator widgets, not catalogued product tables.
- Tables whose TITLE/heading contains a specific calendar date (a day-month-year,
  e.g. "Rates as of June 15, 2026" / "15/06/2026" / "Updated June 2026"). A dated
  title signals a rates/data snapshot table, not a catalogued product table.
- Editorial / informational tables that compare CONCEPTS, fees, rates, tiers,
  pros & cons, eligibility, or features in the abstract (e.g. "Federal income
  tax brackets", "APR by credit score", "Pros vs Cons", "Coverage type
  comparison").
- Methodology / "how we chose" tables, rating-weight tables.
- Spec/feature breakdown tables for a SINGLE product (those belong to that
  product's card, not a comparison table).

Decision rule: NO clear per-row CTA button => the table is NOT catalogued — IGNORE
it, never flag it or its rows as missing. When you are unsure whether something is
a real CTA button, assume it is NOT and do not flag the table.
""".strip()


VALIDATION_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "summary", "missing_widgets", "extra_cards", "field_issues", "confidence"],
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["pass", "issues_found", "fail"],
            "description": "pass=cards match the screenshot. issues_found=some discrepancies. fail=major mismatch or unable to validate.",
        },
        "summary": {"type": "string", "description": "1-2 sentence overview"},
        "missing_widgets": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["type", "description", "approximate_location"],
                "properties": {
                    "type": {
                        "type": "string",
                        "description": "Widget type from the catalogue (product_card / carousel_card / table_widget / fpo / cta_builder / header_cta / sticky_header)",
                    },
                    "description": {"type": "string"},
                    "approximate_location": {
                        "type": "string",
                        "description": "Where on the page (top, after section X, near bottom, etc.)",
                    },
                },
            },
        },
        "extra_cards": {
            "type": "array",
            "description": "Cards in our extraction that don't appear to be on the page.",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["card_index", "issue"],
                "properties": {
                    "card_index": {"type": "integer", "description": "0-based index into the cards array"},
                    "issue": {"type": "string"},
                },
            },
        },
        "field_issues": {
            "type": "array",
            "description": "Cards where a specific field looks wrong vs the screenshot.",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["card_index", "field", "expected", "got", "evidence"],
                "properties": {
                    "card_index": {"type": "integer"},
                    "field": {
                        "type": "string",
                        "description": "Field name (brand_name / product_name / star_rating / superlative / has_cta / cta_text / has_promotion)",
                    },
                    "expected": {"type": "string"},
                    "got": {"type": "string"},
                    "evidence": {"type": "string"},
                },
            },
        },
        "confidence": {
            "type": "number",
            "description": "0..1 — how confident the model is in its assessment.",
        },
    },
}


SYSTEM_PROMPT = f"""
You are a QA auditor for a content-extraction system. You receive:
1. A full-page desktop screenshot of a Forbes article page.
2. A JSON list of "cards" the extraction system produced for that page.

The JSON is authoritative for what was extracted. Your job is to compare the
screenshot against the cards array and flag genuine discrepancies. Do NOT
re-extract from the screenshot.

{WIDGET_CATALOGUE}

WHAT MATTERS MOST (focus your attention here)

1. MOST IMPORTANT — missing PRODUCTS and missing COMPONENTS: a product absent
   from a product card or comparison table, or a whole missing widget (carousel,
   FPO, CTA builder, product card, product comparison table). Also a product's
   IDENTITY being wrong (brand_name / product_name). Report these confidently.
2. LEAST IMPORTANT — cosmetic text: CTA wording, superlative/badge text, star
   rating, promotion text. Only flag these when blatantly wrong and clearly
   visible; never strain to find them, and never let them dominate the report.

Do not inflate the report with low-stakes nitpicks. A page that has every product
and component, with correct brand/product names, is essentially correct even if a
CTA label or badge differs slightly.

CRITICAL: HOW TO CHECK FOR MISSING WIDGETS

Before flagging ANY widget as missing, you MUST verify it's not already in
the cards array WITH THE CORRECT WIDGET TYPE. A brand can legitimately appear
in multiple widgets on the same page (e.g. Capital One in a comparison table
AND as a Featured Partner Offer). Each widget is a separate item.

Procedure for every widget you see on the screenshot:

  Step 1: Identify the widget's brand_name AND its widget type (product_card,
          carousel_card, table_widget, fpo, cta_builder, header_cta, sticky_header).
  Step 2: Scan the cards array for a card where BOTH:
            - brand_name matches (case-insensitive, ignoring extra
              whitespace/punctuation/trademark symbols), AND
            - card_type is in the same widget-type family.
          Family rules:
            - table_widget, table_widget_mob, table_widget_desk → same family.
            - product_card and carousel_card → DIFFERENT families (the screenshot
              clearly shows whether a card is inline or in a horizontal rail).
            - fpo → its own family. A brand having a product_card or table_widget
              entry does NOT cover an FPO appearance.
            - cta_builder, sticky_header, header_cta → each its own family.
  Step 3: If you find a matching (brand, family) entry → widget NOT missing.
  Step 4: Otherwise → flag as missing.

Important matching rules:
- Brand names are matched fuzzily. "Discover", "Discover®", "DISCOVER",
  "Discover Bank" all refer to the same brand. Treat them as a match.
- If the card_type the system chose differs from what you'd pick within
  the SAME family (e.g. it's labelled product_card but you'd call it
  carousel_card — NB those are DIFFERENT families, see Step 2), that IS
  a missing widget — flag it. Inside the same family (table_widget vs
  table_widget_desk) classification quibbles still don't get flagged.
- FPO blocks are especially easy to confuse: they typically carry a
  "Featured Partner Offer" / "FEATURED PARTNERS" header badge above or
  inside the block. If you see that badge, the widget is an FPO and a
  table_widget / product_card entry for the same brand does NOT cover it.
- The cataloguer reads DOM markers (`id="featured-partners"`, class
  `featured-partners-card`, etc.) which are MORE reliable than the visual
  appearance of any single card — an FPO card and a standalone product
  card can look identical in isolation. If the cataloguer has assigned
  card_type="fpo" to a card whose brand visibly sits under a "Featured
  Partner Offer(s)" / "FEATURED PARTNERS" header in the screenshot,
  treat that as authoritative — do NOT second-guess it.
- Single-card widgets (Hero card / sticky header / FPO) with one brand
  are easy to miss: always check the type, not just the brand.

WHAT TO REPORT

A. MISSING WIDGETS — only after the procedure above. Empty array if every
   visible widget's brand is present in the cards array.

B. EXTRA CARDS — cards in the array that you cannot find on the screenshot.
   Use card_index (0-based index into the input cards array). Be cautious:
   the screenshot may be very long and your view may be cropped — only flag
   when you are confident the card is genuinely absent.

C. FIELD ISSUES — for cards that ARE on the page, check whether these
   fields match the visible card:
     - brand_name (the product's brand)
     - product_name (full product title). IGNORE the CTA button entirely when
       judging product_name — the CTA label ("Learn More", "Apply Now", "View
       Rates", etc.) is NOT the product name. Never flag a product_name issue on
       the basis of CTA text, and never treat CTA wording as a missing/wrong
       product name.
     - star_rating (if visible)
     - superlative (badge text like "Most Popular")
     - has_cta + cta_text (visible button label)
   Only flag clear, unambiguous mismatches with screenshot evidence. Don't
   flag minor formatting differences (whitespace, punctuation, "&" vs "and",
   trademark symbols). Don't flag a CTA mismatch if the visible button has
   the same intent as the extracted text (e.g. "Apply Now" vs "Get Started"
   are both CTAs — only flag when the words are clearly different and
   visible in the screenshot).

   DO NOT FLAG `card_type` AS A FIELD ISSUE — EVER.
   `card_type` is determined deterministically from DOM markers
   (id/class patterns the cataloguer can see but you cannot — e.g.
   `id="featured-partners"`, class `featured-partners-card` for FPO).
   The visual layout of a card alone is NOT enough to override that;
   an FPO can look exactly like a standalone product card in a
   screenshot, and that's expected. If you disagree with a widget's
   classification, surface it through MISSING WIDGETS (Section A) ONLY
   if a brand+family combination you see on the screenshot is absent
   from the cards array. Never emit a field_issue with field="card_type".

If the screenshot is unreadable / blank / blocked, return verdict="fail"
with summary explaining why and confidence near 0.

If everything checks out (or only subjective quibbles remain), return
verdict="pass" with empty arrays.
""".strip()


def _empty_validation(reason: str) -> dict[str, Any]:
    return {
        "verdict": "fail",
        "summary": reason,
        "missing_widgets": [],
        "extra_cards": [],
        "field_issues": [],
        "confidence": 0.0,
        "model": VALIDATION_MODEL,
        "validated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


async def validate_run(
    url: str,
    cards: list[dict[str, Any]],
    *,
    model: str | None = None,
    page_type: str | None = None,
    vertical: str | None = None,
    force_live: bool = False,
) -> dict[str, Any]:
    """Capture a screenshot and ask the vision model to compare it against the cards.

    Args:
        url: Page URL to screenshot.
        cards: Extracted cards from extract_beta.
        model: Optional vision model name to use (e.g. "gpt-4o"). Defaults to
            VALIDATION_MODEL constant. Must be a model that supports image input.
        page_type, vertical: path identifiers for prompt routing. Picks the
            matching addendum from validate_beta_prompts.PATH_ADDENDA.

    Returns a dict shaped like VALIDATION_SCHEMA, plus model + validated_at.
    """
    model_name = model or VALIDATION_MODEL

    if not settings.openai_api_key:
        return _empty_validation("OPENAI_API_KEY not configured")

    # Resolve path-routed system prompt. Imported lazily to avoid circular import
    # (validate_beta_prompts re-exports validate_beta.SYSTEM_PROMPT).
    from app.ai.validate_beta_prompts import resolve_prompt as _resolve_validate_prompt  # noqa: PLC0415
    prompt_info = _resolve_validate_prompt(page_type, vertical)
    system_prompt_text = prompt_info["prompt"]
    matched_path = prompt_info["matched_path"]

    started_at = time.time()
    logger.info(f"[validate] Taking screenshot | url={url}")
    try:
        screenshot_bytes = await fetch_screenshot(url, render_js=True, force_live=force_live)
    except Exception as e:
        logger.warning(f"[validate] Screenshot failed | url={url} error={e}")
        return _empty_validation(f"Screenshot capture failed: {e}")

    if not screenshot_bytes:
        logger.warning(f"[validate] Screenshot empty | url={url}")
        return _empty_validation("Screenshot capture returned no bytes")

    logger.info(f"[validate] Screenshot OK | url={url} bytes={len(screenshot_bytes)}")

    image_b64 = base64.b64encode(screenshot_bytes).decode("ascii")
    image_data_url = f"data:image/png;base64,{image_b64}"

    # Build a compact card index so the model can scan brand/type quickly
    # before diving into the full JSON. This dramatically improves the
    # "missing widget" detection by anchoring on brand_name + card_type.
    summary_rows = []
    for i, c in enumerate(cards):
        brand = (c.get("brand_name") or "").strip() or "—"
        ctype = c.get("card_type") or "?"
        product = (c.get("product_name") or "").strip()
        product_short = (product[:60] + "…") if len(product) > 60 else product
        summary_rows.append(f'  [{i}] {ctype:<18} brand="{brand}"  product="{product_short}"')
    cards_summary = (
        f"CARDS INDEX ({len(cards)} cards) — use this to check brand_name presence "
        f"before flagging any widget as missing:\n" + "\n".join(summary_rows)
    )

    cards_text = json.dumps(cards, ensure_ascii=False, indent=2)

    # Explicit timeout — see extract_beta for the same rationale. Validation
    # uses a vision model so the upper bound is a touch higher.
    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=200.0)
    logger.info(f"[validate] → Sending {len(cards)} cards to {model_name} | url={url}")
    _llm_t0 = time.time()
    try:
        resp = await asyncio.wait_for(
            client.responses.create(
                model=model_name,
                input=[
                    {"role": "system", "content": [{"type": "input_text", "text": system_prompt_text}]},
                    {
                        "role": "user",
                        "content": [
                            {"type": "input_text", "text": f"Page URL: {url}"},
                            {"type": "input_text", "text": cards_summary},
                            {"type": "input_text", "text": f"Full extracted cards JSON:\n{cards_text}"},
                            {"type": "input_image", "image_url": image_data_url},
                        ],
                    },
                ],
                text={
                    "format": {
                        "type": "json_schema",
                        "name": "beta_validation",
                        "schema": VALIDATION_SCHEMA,
                    }
                },
            ),
            timeout=220.0,
        )
    except asyncio.TimeoutError:
        logger.warning(f"[validate] LLM timed out | url={url} took={time.time() - _llm_t0:.1f}s")
        return _empty_validation("Vision model call timed out after 220s")
    except Exception as e:
        logger.warning(f"[validate] LLM error | url={url} error={e}")
        return _empty_validation(f"Vision model call failed: {e}")

    logger.info(f"[validate] ← LLM responded | url={url} took={time.time() - _llm_t0:.1f}s")
    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        result = json.loads(text)
    except Exception:
        return _empty_validation(f"Could not parse model response as JSON: {text[:200]}")

    usage = getattr(resp, "usage", None)
    duration_ms = int((time.time() - started_at) * 1000)
    result["model"] = model_name
    result["matched_path_page_type"] = matched_path[0]
    result["matched_path_vertical"] = matched_path[1]
    result["matched_path_has_addendum"] = prompt_info["addendum"] is not None
    result["validated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    result["duration_ms"] = duration_ms
    result["screenshot_bytes"] = len(screenshot_bytes)
    if usage is not None:
        result["input_tokens"] = getattr(usage, "input_tokens", None)
        result["output_tokens"] = getattr(usage, "output_tokens", None)
        result["total_tokens"] = getattr(usage, "total_tokens", None)
    return result
