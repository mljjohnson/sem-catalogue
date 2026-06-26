"""
HTML-LLM validation pass for beta extraction runs (the non-vision checker).

A second, independent QA checker that complements the screenshot validator in
`validate_beta.py`. Where the vision validator sees what a *user* sees (pixels),
this one sees what the *cataloguer* saw (the DOM) — so it is strong exactly
where vision is weak:

  * precise field correctness (star_rating, brand/product names, exact CTA text)
    checked against the markup rather than a possibly-cropped screenshot;
  * coverage misses on long pages — the screenshot can be cropped past a widget,
    but the cleaned HTML carries the whole document.

It is deliberately framed as an *adversarial checker*, NOT a re-extractor: it is
given the page HTML AND the cataloguer's output and asked to find what's wrong.
Asking it to re-extract would only produce a disagreement we couldn't
adjudicate; asking it to critique produces targeted, actionable issues.

Independence caveat: this checker reads the same modality (DOM) the cataloguer
read, so it can share blind spots. Two mitigations: (1) it runs on a stronger
model (gpt-5.5) than extraction, and (2) it is fed the *full cleaned HTML*, not
just the gathered contexts, so it can catch widgets the cataloguer's selectors
never gathered. The screenshot validator remains the truly-independent voter.

Output schema mirrors validate_beta.VALIDATION_SCHEMA so both checkers normalise
into one issue digest downstream (see dual_validate.py).
"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from loguru import logger
from openai import AsyncOpenAI

from app.ai.extract import clean_html
from app.core.config import settings
from app.ai.validate_beta import WIDGET_CATALOGUE


VALIDATION_MODEL = settings.openai_validation_model

# Cleaned HTML can still be large; cap it so a single call stays bounded. gpt-5.5
# has a big context window, but there's no point paying for a megabyte of markup.
# If we truncate we tell the model so it doesn't flag the tail as "missing".
MAX_HTML_CHARS = 400_000


# Same shape as validate_beta.VALIDATION_SCHEMA, but "evidence" fields point at
# DOM snippets / attributes rather than screenshot locations.
HTML_VALIDATION_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "summary", "missing_widgets", "extra_cards", "field_issues", "confidence"],
    "properties": {
        "verdict": {
            "type": "string",
            "enum": ["pass", "issues_found", "fail"],
            "description": "pass=cards match the HTML. issues_found=some discrepancies. fail=major mismatch or unable to validate.",
        },
        "summary": {"type": "string", "description": "1-2 sentence overview"},
        "missing_widgets": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["type", "description", "dom_evidence"],
                "properties": {
                    "type": {"type": "string", "description": "Widget type from the catalogue"},
                    "description": {"type": "string", "description": "Brand + what the widget is"},
                    "dom_evidence": {
                        "type": "string",
                        "description": "The DOM marker that proves it exists (attribute/class/id or a short tag snippet).",
                    },
                },
            },
        },
        "extra_cards": {
            "type": "array",
            "description": "Cards in our extraction that have no corresponding element in the HTML.",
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
            "description": "Cards where a field value disagrees with the markup.",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["card_index", "field", "expected", "got", "evidence"],
                "properties": {
                    "card_index": {"type": "integer"},
                    "field": {
                        "type": "string",
                        "description": "Field name (brand_name / product_name / star_rating / superlative / has_cta / cta_text / has_promotion / promotion_text)",
                    },
                    "expected": {"type": "string", "description": "What the markup says it should be"},
                    "got": {"type": "string", "description": "What the cataloguer produced"},
                    "evidence": {"type": "string", "description": "DOM snippet / attribute backing the correction"},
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
1. The cleaned HTML of a Forbes article page (scripts/styles/nav stripped).
2. A JSON list of "cards" the extraction system produced from that HTML.

The JSON is authoritative for what was extracted. Your job is to compare the
HTML against the cards array and flag genuine discrepancies. Do NOT re-extract
the page from scratch — critique the existing output.

{WIDGET_CATALOGUE}

WHAT MATTERS MOST (focus your attention here)

1. MOST IMPORTANT — missing PRODUCTS and missing COMPONENTS: a product absent
   from a product card or comparison table, or a whole missing widget (carousel,
   FPO, CTA builder, product card, product comparison table). Also a product's
   IDENTITY being wrong (brand_name / product_name). Report these confidently.
2. LEAST IMPORTANT — cosmetic text: CTA wording, superlative/badge text, star
   rating, promotion text. Only flag these when the markup clearly contradicts
   the cataloguer; never strain to find them.

Do not inflate the report with low-stakes nitpicks. Tables are the #1 false-alarm
source — apply "WHICH TABLES COUNT" strictly before flagging any table or its
rows.

HOW THE CATALOGUER READS THE DOM (so you check the right markers)

- Product/branded items are anchored on nodes carrying a `data-ecom-product`
  attribute (its JSON holds the itemId, brand, product name).
- Featured Partner blocks (fpo) sit under `id="featured-partners"` or carry a
  class like `featured-partners-card`. A brand appearing in an FPO is a SEPARATE
  widget from the same brand in a comparison table.
- Comparison tables are `<table>` / row structures; the same logical row can be
  rendered twice (mobile + desktop) — do NOT flag the second render as extra.
- CTA buttons are anchors; their visible text is the cta_text.

WHAT TO REPORT

A. MISSING WIDGETS — a widget clearly present in the HTML (by the DOM markers
   above) with no matching (brand, widget-family) entry in the cards array.
   Cite the DOM marker in `dom_evidence`. Before flagging, scan the cards index
   for the brand within the SAME family:
     - table_widget / table_widget_mob / table_widget_desk → one family.
     - product_card and carousel_card → DIFFERENT families.
     - fpo → its own family (a table/product entry does NOT cover it).
     - cta_builder / sticky_header / header_cta → each its own family.
   Brand names match fuzzily ("Discover", "Discover®", "Discover Bank" are one).

B. EXTRA CARDS — cards in the array with no corresponding element in the HTML.
   Be cautious with table rows: mobile + desktop renders are expected
   duplicates, not extras. Use card_index (0-based).

C. FIELD ISSUES — for cards that DO correspond to an element, check the field
   values against the markup:
     - brand_name, product_name (vs the data-ecom-product JSON / visible title).
       IGNORE the CTA anchor entirely when judging product_name — the CTA label
       ("Learn More", "Apply Now", "View Rates", etc.) is NOT the product name.
       Never flag a product_name issue on the basis of CTA text.
     - star_rating (vs the rating shown in the row/card)
     - superlative (badge text like "Most Popular")
     - has_cta + cta_text (vs the anchor's visible text)
     - has_promotion + promotion_text
   Only flag clear, evidenced mismatches. Ignore formatting-only differences
   (whitespace, punctuation, "&" vs "and", trademark symbols). Put the backing
   DOM snippet/attribute in `evidence`.

   DO NOT FLAG `card_type` AS A FIELD ISSUE — EVER. Classification is
   deterministic from DOM markers the cataloguer already applied; if you believe
   a widget is genuinely absent, surface it through MISSING WIDGETS instead.

If the HTML was truncated (you'll be told), do NOT flag widgets as missing in
the part you couldn't see.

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


async def validate_run_html(
    url: str,
    cards: list[dict[str, Any]],
    html: str,
    *,
    model: str | None = None,
    page_type: str | None = None,
    vertical: str | None = None,
) -> dict[str, Any]:
    """Ask the text model to check the cataloguer's cards against the page HTML.

    Args:
        url: Page URL (for logging / context only — HTML is supplied, not fetched).
        cards: Extracted cards from extract_beta.
        html: Raw page HTML (this function cleans + truncates it).
        model: Optional model override. Defaults to settings.openai_validation_model.
        page_type, vertical: path identifiers for prompt routing.

    Returns a dict shaped like HTML_VALIDATION_SCHEMA, plus metadata.
    """
    model_name = model or VALIDATION_MODEL

    if not settings.openai_api_key:
        return _empty_validation("OPENAI_API_KEY not configured")
    if not html:
        return _empty_validation("No HTML supplied to HTML checker")

    from app.ai.validate_html_beta_prompts import resolve_prompt as _resolve_html_prompt  # noqa: PLC0415
    prompt_info = _resolve_html_prompt(page_type, vertical)
    system_prompt_text = prompt_info["prompt"]
    matched_path = prompt_info["matched_path"]

    started_at = time.time()
    try:
        cleaned = clean_html(html)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[validate-html] clean_html failed | url={url} error={e}")
        cleaned = html
    truncated = len(cleaned) > MAX_HTML_CHARS
    if truncated:
        cleaned = cleaned[:MAX_HTML_CHARS]

    # Compact card index so the model can scan brand/type before the full JSON.
    summary_rows = []
    for i, c in enumerate(cards):
        brand = (c.get("brand_name") or "").strip() or "—"
        ctype = c.get("card_type") or "?"
        product = (c.get("product_name") or "").strip()
        product_short = (product[:60] + "…") if len(product) > 60 else product
        summary_rows.append(f'  [{i}] {ctype:<18} brand="{brand}"  product="{product_short}"')
    cards_summary = (
        f"CARDS INDEX ({len(cards)} cards) — check brand presence within the same "
        f"widget family before flagging anything missing:\n" + "\n".join(summary_rows)
    )
    cards_text = json.dumps(cards, ensure_ascii=False, indent=2)
    html_note = (
        "NOTE: the HTML below was truncated to fit — do not flag widgets as missing "
        "in the portion you cannot see.\n\n" if truncated else ""
    )

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=200.0)
    logger.info(f"[validate-html] → {len(cards)} cards, {len(cleaned)} html chars to {model_name} | url={url}")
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
                            {"type": "input_text", "text": f"{html_note}Cleaned page HTML:\n{cleaned}"},
                        ],
                    },
                ],
                text={
                    "format": {
                        "type": "json_schema",
                        "name": "beta_html_validation",
                        "schema": HTML_VALIDATION_SCHEMA,
                    }
                },
            ),
            timeout=220.0,
        )
    except asyncio.TimeoutError:
        logger.warning(f"[validate-html] LLM timed out | url={url} took={time.time() - _llm_t0:.1f}s")
        return _empty_validation("HTML checker call timed out after 220s")
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[validate-html] LLM error | url={url} error={e}")
        return _empty_validation(f"HTML checker call failed: {e}")

    logger.info(f"[validate-html] ← responded | url={url} took={time.time() - _llm_t0:.1f}s")
    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        result = json.loads(text)
    except Exception:  # noqa: BLE001
        return _empty_validation(f"Could not parse model response as JSON: {text[:200]}")

    usage = getattr(resp, "usage", None)
    duration_ms = int((time.time() - started_at) * 1000)
    result["model"] = model_name
    result["matched_path_page_type"] = matched_path[0]
    result["matched_path_vertical"] = matched_path[1]
    result["matched_path_has_addendum"] = prompt_info["addendum"] is not None
    result["validated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    result["duration_ms"] = duration_ms
    result["html_chars"] = len(cleaned)
    result["html_truncated"] = truncated
    if usage is not None:
        result["input_tokens"] = getattr(usage, "input_tokens", None)
        result["output_tokens"] = getattr(usage, "output_tokens", None)
        result["total_tokens"] = getattr(usage, "total_tokens", None)
    return result
