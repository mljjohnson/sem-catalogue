"""
Vision-LLM validation pass for beta extraction runs.

Captures a desktop screenshot of the page, sends it to GPT-4o along with the
extracted card list and a description of the widget types we catalogue, and
returns a structured pass/issues report.

The model is asked to compare what is visible on the screenshot against what
we extracted, and flag missing widgets, extra cards, or wrong field values.
"""
from __future__ import annotations

import base64
import json
import time
from typing import Any

from openai import AsyncOpenAI

from app.crawler.scrape import fetch_screenshot
from app.core.config import settings


VALIDATION_MODEL = "gpt-4o"

# What we tell the LLM about the widget vocabulary it should recognise on the
# screenshot. These mirror the deterministic classification rules used in
# extract_beta.py.
WIDGET_CATALOGUE = """
We catalogue the following widget types on Forbes pages:

- product_card: A standalone branded card. Usually has a product image, brand
  name, product/title text, optional star rating, optional badge ("Most Popular",
  "Best Overall"), and a CTA button (Shop Now / View More / Apply Now).
- carousel_card: A product card inside a horizontally-scrolling rail. Usually
  visually narrower; multiple cards visible side-by-side with arrow controls
  or visible scroll affordance.
- table_widget / table_widget_mob / table_widget_desk: Comparison tables —
  rows of products with columns for features (rating, price, key facts, CTA).
  Mobile and desktop renders are tracked separately.
- fpo: A "Featured Partner(s)" / "Featured Partner Offer(s)" promo block.
  Visually distinct, often a full-width banner with a single highlighted
  brand and an "Featured Partner" or "Featured Partners" label/badge.
- cta_builder: A standalone banner-style CTA. Examples: "Compare Plans",
  "Get a Quote", "Find Plans", journey/funnel banners. NOT the CTA button
  inside a product card — those are part of product_card.
- sticky_header: A pinned bar at the top of the screen (typically credit-card
  pages) showing a product preview while scrolling.

Things that are NOT widgets we catalogue (please ignore):
- Article body text, headings, paragraphs.
- Footnotes, citation/sources lists.
- The site nav, header, footer, ads.
- Author bylines, "Updated on" timestamps.
- Same-page anchor links (table-of-contents lists).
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
                        "description": "Widget type from the catalogue (product_card / carousel_card / table_widget / fpo / cta_builder / sticky_header)",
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

CRITICAL: HOW TO CHECK FOR MISSING WIDGETS

Before flagging ANY widget as missing, you MUST verify it is not already in
the cards array. Follow this procedure for every widget you see on the
screenshot:

  Step 1: Identify the widget's brand_name (the visible brand/issuer/lender).
  Step 2: Scan the cards array for a card where brand_name matches
          (case-insensitive, ignoring extra whitespace/punctuation).
  Step 3: If you find a matching brand, the widget is NOT missing — it was
          extracted. Do not flag it.
  Step 4: Only flag as missing when no card in the array has that brand.

Important matching rules:
- Brand names are matched fuzzily. "Discover", "Discover®", "DISCOVER",
  "Discover Bank" all refer to the same brand. Treat them as a match.
- If the card_type the system chose differs from what you'd pick (e.g.
  it's a product_card but you'd call it a carousel_card), THAT IS NOT A
  MISSING WIDGET — at most a classification quibble, and we don't flag
  those. Only flag when the brand is genuinely absent from the array.
- Single-card widgets (Hero card / Discover section / FPO) and CTA banners
  with one brand are easy to miss: search by brand_name first.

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
     - product_name (full product title)
     - star_rating (if visible)
     - superlative (badge text like "Most Popular")
     - has_cta + cta_text (visible button label)
   Only flag clear, unambiguous mismatches with screenshot evidence. Don't
   flag minor formatting differences (whitespace, punctuation, "&" vs "and",
   trademark symbols). Don't flag a CTA mismatch if the visible button has
   the same intent as the extracted text (e.g. "Apply Now" vs "Get Started"
   are both CTAs — only flag when the words are clearly different and
   visible in the screenshot).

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


async def validate_run(url: str, cards: list[dict[str, Any]]) -> dict[str, Any]:
    """Capture a screenshot and ask GPT-4o to compare it against the cards.

    Returns a dict shaped like VALIDATION_SCHEMA, plus model + validated_at.
    """
    if not settings.openai_api_key:
        return _empty_validation("OPENAI_API_KEY not configured")

    started_at = time.time()
    try:
        screenshot_bytes = await fetch_screenshot(url, render_js=True)
    except Exception as e:
        return _empty_validation(f"Screenshot capture failed: {e}")

    if not screenshot_bytes:
        return _empty_validation("Screenshot capture returned no bytes")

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

    client = AsyncOpenAI(api_key=settings.openai_api_key)
    try:
        resp = await client.responses.create(
            model=VALIDATION_MODEL,
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": SYSTEM_PROMPT}]},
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
        )
    except Exception as e:
        return _empty_validation(f"Vision model call failed: {e}")

    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        result = json.loads(text)
    except Exception:
        return _empty_validation(f"Could not parse model response as JSON: {text[:200]}")

    usage = getattr(resp, "usage", None)
    duration_ms = int((time.time() - started_at) * 1000)
    result["model"] = VALIDATION_MODEL
    result["validated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    result["duration_ms"] = duration_ms
    result["screenshot_bytes"] = len(screenshot_bytes)
    if usage is not None:
        result["input_tokens"] = getattr(usage, "input_tokens", None)
        result["output_tokens"] = getattr(usage, "output_tokens", None)
        result["total_tokens"] = getattr(usage, "total_tokens", None)
    return result
