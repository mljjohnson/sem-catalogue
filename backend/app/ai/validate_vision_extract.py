"""Independent vision extraction for validation.

Unlike validate_beta.validate_run (a *grader* that is shown our cards and asked
"is this right?"), this module asks the vision model to extract the page's
monetisable components and products FROM SCRATCH — it never sees our catalogue.
Its output is then diffed against our cards deterministically in
validate_reconcile.reconcile().

Keeping the extraction blind to our answer removes the anchoring bias of the
grader: we get a genuine second opinion, then compare two peer extractions
rather than self-grading.

The "what counts" rules MUST mirror the cataloguer (CTA-button bright-line for
tables, ignore radio-button / dated-title tables, FPO / product-card / CTA
definitions) — otherwise the model reports components we deliberately exclude and
the diff fills with phantom misses. We reuse the shared WIDGET_CATALOGUE for
exactly that reason.
"""
from __future__ import annotations

import asyncio
import base64
import json
import time
from typing import Any

from loguru import logger
from openai import AsyncOpenAI

from app.ai.validate_beta import VALIDATION_MODEL, WIDGET_CATALOGUE
from app.crawler.scrape import fetch_screenshot
from app.core.config import settings


_EXTRACT_SYSTEM_PROMPT = f"""
You are auditing a Forbes Advisor page from a SCREENSHOT. Your job is to
INDEPENDENTLY list the monetisable components and the products inside them that a
reader would act on. You are NOT given any prior catalogue and must not assume
one — report only what you can actually see in the screenshot.

{WIDGET_CATALOGUE}

WHAT TO INCLUDE
- Every component above (FPO, product card, comparison table, CTA builder, etc.)
  that a reader could act on, and the products listed within each.
- For each product report: product_name (the full visible product/offer name),
  brand_name (the issuer/brand), and cta_text (the exact text on its call-to-action
  button, e.g. "Learn More", "Apply Now", "View Rates" — "" if it has none).

WHAT TO EXCLUDE (do NOT list these — listing them creates false mismatches)
- Any comparison TABLE whose rows lack a clear per-row CTA button.
- Tables with radio buttons / checkboxes next to the rows.
- Tables whose title/heading contains a specific calendar date (day-month-year).
- Pure editorial content, navigation, ads, and anything not a monetisable product.

If the screenshot is blank, blocked, a captcha, or otherwise unreadable, set
readable=false and explain in detail; leave components empty.

Return ONLY the JSON in the given schema.
""".strip()


_EXTRACT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["readable", "detail", "components"],
    "properties": {
        "readable": {
            "type": "boolean",
            "description": "false if the screenshot is blank/blocked/captcha/unreadable",
        },
        "detail": {"type": "string", "description": "Brief note; reason if not readable"},
        "components": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["component_type", "products"],
                "properties": {
                    "component_type": {
                        "type": "string",
                        "description": "One of the widget vocabulary types (fpo, product_card, table_widget, cta_builder, carousel_card, etc.)",
                    },
                    "products": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["product_name", "brand_name", "cta_text"],
                            "properties": {
                                "product_name": {"type": "string"},
                                "brand_name": {"type": "string"},
                                "cta_text": {"type": "string"},
                            },
                        },
                    },
                },
            },
        },
    },
}


def _unreadable(reason: str) -> dict[str, Any]:
    return {
        "readable": False,
        "detail": reason,
        "components": [],
        "model": VALIDATION_MODEL,
        "validated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


async def extract_vision(
    url: str,
    *,
    model: str | None = None,
    page_type: str | None = None,
    vertical: str | None = None,
    force_live: bool = False,
) -> dict[str, Any]:
    """Capture a screenshot and independently extract components + products.

    Returns {readable, detail, components:[{component_type, products:[...]}],
    model, validated_at}. On any capture/parse failure returns readable=false so
    the reconcile step can map it to a 'fail' verdict (validation couldn't run),
    not to a wall of false missing/extra.
    """
    model_name = model or VALIDATION_MODEL
    if not settings.openai_api_key:
        return _unreadable("OPENAI_API_KEY not configured")

    started_at = time.time()
    logger.info(f"[vision-extract] Taking screenshot | url={url}")
    try:
        screenshot_bytes = await fetch_screenshot(url, render_js=True, force_live=force_live)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[vision-extract] Screenshot failed | url={url} error={e}")
        return _unreadable(f"Screenshot capture failed: {e}")

    if not screenshot_bytes:
        # fetch_screenshot returns empty on a ScrapingBee 4xx (target soft-blocked
        # / returned an error status) or a non-image response. This is a
        # validation-couldn't-run condition, NOT a cataloguing defect.
        return _unreadable(
            "Could not capture a screenshot of the page (it was blocked or "
            "returned an error status), so validation could not run. Re-validate "
            "to retry — this is a capture problem, not a cataloguing issue."
        )

    image_b64 = base64.b64encode(screenshot_bytes).decode("ascii")
    image_data_url = f"data:image/png;base64,{image_b64}"

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=200.0)
    logger.info(f"[vision-extract] -> {model_name} | url={url}")
    _llm_t0 = time.time()
    try:
        resp = await asyncio.wait_for(
            client.responses.create(
                model=model_name,
                input=[
                    {"role": "system", "content": [{"type": "input_text", "text": _EXTRACT_SYSTEM_PROMPT}]},
                    {
                        "role": "user",
                        "content": [
                            {"type": "input_text", "text": f"Page URL: {url}"},
                            {"type": "input_image", "image_url": image_data_url},
                        ],
                    },
                ],
                text={
                    "format": {
                        "type": "json_schema",
                        "name": "vision_extract",
                        "schema": _EXTRACT_SCHEMA,
                    }
                },
            ),
            timeout=220.0,
        )
    except asyncio.TimeoutError:
        logger.warning(f"[vision-extract] LLM timed out | url={url}")
        return _unreadable("Vision model call timed out after 220s")
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[vision-extract] LLM error | url={url} error={e}")
        return _unreadable(f"Vision model call failed: {e}")

    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    try:
        result = json.loads(text)
    except Exception:  # noqa: BLE001
        return _unreadable(f"Could not parse model response as JSON: {text[:200]}")

    result["model"] = model_name
    result["page_type"] = page_type
    result["vertical"] = vertical
    result["duration_ms"] = int((time.time() - started_at) * 1000)
    result["validated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    logger.info(
        f"[vision-extract] <- parsed | url={url} components={len(result.get('components') or [])} "
        f"took={time.time() - _llm_t0:.1f}s"
    )
    return result
