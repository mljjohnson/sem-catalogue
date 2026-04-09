"""
Content catalogue LLM extraction — schema, prompt, and OpenAI call.

Extracts structured card-level data from Forbes Advisor content pages:
  - Featured Partner Offers (FPOs)  → card_type=fpo, position=0, is_monetised=true
  - Standard product cards           → card_type=product_card, position=1-N
  - LLM-template product cards       → card_type=llm_template_card, position=1-N
  - Credit card FPOs                 → card_type=credit_card_fpo, position=0
  - Carousel cards                   → card_type=carousel_card, position=1-N (carousel-local)

For each card the model extracts brand, superlative badge, star rating,
all three link variants (image / button / name), link type
(internal | external | none), nofollow flag, and any LTO/promotion.
"""

from __future__ import annotations

import base64
import json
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


def build_content_schema() -> Dict[str, Any]:
    link_obj = {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "url": {"type": "string"},
            "link_type": {"type": "string", "enum": ["internal", "external", "none"]},
            "nofollow": {"type": "boolean"},
        },
        "required": ["url", "link_type", "nofollow"],
    }

    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "url": {"type": "string"},
            "primary_category": {"type": "string"},
            "vertical": {"type": "string"},
            "has_promotions": {"type": "boolean"},
            "cards": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        # ── Classification ────────────────────────────────────
                        "card_type": {
                            "type": "string",
                            "enum": ["fpo", "product_card", "llm_template_card", "credit_card_fpo", "carousel_card"],
                        },
                        # 0 = FPO; 1, 2, 3 … = non-monetised product cards in DOM order
                        "position": {"type": "integer"},
                        "is_monetised": {"type": "boolean"},

                        # ── Product identity ──────────────────────────────────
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
                        # Product name link (LLM template cards only; leave url="" otherwise)
                        "name_link": link_obj,

                        # ── Promotion / LTO ───────────────────────────────────
                        "has_promotion": {"type": "boolean"},
                        "promotion_text": {"type": "string"},
                    },
                    "required": [
                        "card_type", "position", "is_monetised",
                        "brand_name", "product_name", "superlative", "star_rating", "item_id",
                        "has_cta", "cta_text",
                        "image_link", "button_link", "name_link",
                        "has_promotion", "promotion_text",
                    ],
                },
            },
        },
        "required": ["url", "primary_category", "vertical", "has_promotions", "cards"],
    }


def build_content_prompt(url: str) -> str:
    return (
        "You are extracting structured card-level data from a Forbes Advisor content page.\n"
        "Output must strictly match the provided JSON Schema. Do not add extra keys.\n"
        "\n"
        "## Card types\n"
        "Identify every product/offer card on the page and classify it as one of:\n"
        "  - fpo            → Card with an explicit 'FEATURED PARTNER OFFER' label/banner. Always is_monetised=true, position=0.\n"
        "  - credit_card_fpo → Same as fpo but on a credit-card page — must have the explicit 'FEATURED PARTNER OFFER' label.\n"
        "  - product_card   → Standard ranked product card (classic Forbes Advisor layout with logo, rating, superlative badge).\n"
        "                     Even if it has an affiliate/external link, it is product_card if there is no 'FEATURED PARTNER OFFER' label.\n"
        "  - llm_template_card → LLM-template product card (different visual layout, brand name appears\n"
        "                       as a text link at the top rather than a logo block).\n"
        "  - carousel_card  → A card rendered inside a carousel/swiper rail (e.g. classes/id contain 'swiper' or 'carousel').\n"
        "                     Extract carousel cards separately from main ranked list cards.\n"
        "\n"
        "IMPORTANT: Having an affiliate link or an 'Apply Now' button does NOT make a card an FPO.\n"
        "Only cards with a visible 'FEATURED PARTNER OFFER' (or 'Featured Partner') label are fpo/credit_card_fpo.\n"
        "All other ranked cards — even those with affiliate links — are product_card or llm_template_card.\n"
        "If the same product appears in both carousel and non-carousel sections, keep BOTH rows.\n"
        "Never merge, deduplicate, or transfer fields between rows from different sections.\n"
        "\n"
        "## Position\n"
        "  - FPO cards (fpo / credit_card_fpo): always position=0.\n"
        "  - Main list cards (product_card / llm_template_card): number them 1, 2, 3 … in the main ranked list order.\n"
        "  - Carousel cards: number 1, 2, 3 … globally across all carousel sections on the page,\n"
        "    following left-to-right / top-to-bottom DOM order.\n"
        "  - Do NOT reuse main-list positions for carousel cards.\n"
        "  - Do NOT infer position from analytics attributes like itemCategory/quantity if visible card order disagrees.\n"
        "\n"
        "## brand_name\n"
        "  The product/provider brand shown to users. Extract from provider-facing card text/logo, not affiliate tracking labels.\n"
        "  Extract from:\n"
        "    - Logo alt text or data-brand attribute\n"
        "    - Heading text immediately above or inside the card\n"
        "    - For llm_template_card: the text link at the top of the card\n"
        "  Do NOT use journey/network labels as brand_name (examples to ignore: 'Compare Coverage - Travel Insurance Journey',\n"
        "  generic widget labels, partnerNetwork telemetry labels).\n"
        "\n"
        "## product_name\n"
        "  Full product name as shown on the card (may include brand, e.g.\n"
        "  'American Express® High Yield Savings Account'). Do not strip brand.\n"
        "  If no distinct product name exists, set equal to brand_name.\n"
        "  In many Forbes data-ecom-product payloads, itemName/title maps to product_name and itemBrand/data-brand maps to brand_name.\n"
        "\n"
        "## item_id\n"
        "  Extract a stable product identifier for each card when present in HTML attributes or embedded JSON.\n"
        "  Common locations include data-ecom-product, data-product-id, data-item-id, product/item id fields\n"
        "  in inline JSON, or card dataset attributes. Copy EXACTLY as shown (string), no transformations.\n"
        "  If no reliable id is visible for a card, set item_id=''. Never invent or derive one.\n"
        "  CRITICAL: item_id is row-local. If a carousel row has no id, keep item_id='' even if the same product has an id elsewhere on page.\n"
        "  Never copy item_id from a different card.\n"
        "\n"
        "## superlative\n"
        "  The badge/pill text on the card, e.g. 'BEST 9-MONTH, 18-MONTH AND 5-YEAR CDS',\n"
        "  'BEST FOR EXISTING CUSTOMERS', 'BEST INTRO APR CARD FOR FLEXIBLE REWARDS'.\n"
        "  Set '' if no badge is present. FPOs typically have no superlative.\n"
        "\n"
        "## star_rating\n"
        "  Numeric rating as a string, e.g. '5.0', '4.7'. Set '' if not shown on the card.\n"
        "  Always extract the rating if it is visible on the card, regardless of card type —\n"
        "  credit card FPOs and product cards commonly have ratings, and some standard FPOs do too.\n"
        "\n"
        "## Links — image_link, button_link, name_link\n"
        "  Each card can have up to three links:\n"
        "    - image_link:  the href attribute of the <a> element that WRAPS the product logo or image.\n"
        "                   This is NOT the src of the <img> tag — it is the href of the clickable anchor\n"
        "                   around the image. On most Forbes Advisor cards the logo/image is a hyperlink.\n"
        "    - button_link: the href on the primary CTA button (e.g. 'Learn More', 'Apply Now')\n"
        "    - name_link:   the href on the product name text (llm_template_card only;\n"
        "                   set url='' for other card types)\n"
        "\n"
        "  For each link, set:\n"
        "    - url: the href attribute value (absolute URL). Use '' if no <a> wraps that element.\n"
        "      IMPORTANT: Never use an <img src> as a link URL. Only use href attributes from <a> tags.\n"
        "      IMPORTANT: When both href and data-url exist on the same element, always use href.\n"
        "      IMPORTANT: data-* URL attributes are metadata; URL must come from clickable anchor href.\n"
        "    - link_type:\n"
        "        'internal' if the URL is on forbes.com/advisor, forbes.com/health,\n"
        "                   or forbes.com/home-improvement\n"
        "        'external' if the URL points to any other domain (affiliate networks,\n"
        "                   brand websites, etc.)\n"
        "        'none'     if url is '' (no link present)\n"
        "    - nofollow: true if the link element has rel='nofollow' (or rel contains 'nofollow');\n"
        "                false otherwise. ALL external links should have nofollow — flag any that don't.\n"
        "\n"
        "## has_cta / cta_text\n"
        "  has_cta=true if a CTA button is present on the card.\n"
        "  cta_text: visible button text, e.g. 'Learn More', 'Apply Now', 'Compare Rates'.\n"
        "  Set has_cta=false and cta_text='' when no button exists.\n"
        "\n"
        "## has_promotion / promotion_text\n"
        "  A promotion is an ADDITIONAL offer on top of the standard product — something time-limited,\n"
        "  a cash bonus, a coupon code, or an explicit 'offer' callout. It will be visually distinct\n"
        "  on the card (e.g. highlighted text, a badge, a separate callout box).\n"
        "  Examples of promotions:\n"
        "    - 'LIMITED TIME OFFER: Get 50% off first year w/ code FORBES50'\n"
        "    - 'Earn $250 cash back' / 'Get $400 bonus after qualifying activities'\n"
        "    - 'Earn 60,000 bonus points after spending $4,000 in first 3 months'\n"
        "    - Coupon codes or referral codes displayed on the card\n"
        "  NOT promotions (these are standard product features, not offers):\n"
        "    - Standard APY/APR rates (e.g. '4.50% APY', '0% intro APR for 15 months' as a product spec)\n"
        "    - Cashback percentages that are the product's normal earning rate (e.g. '1.5% cash back')\n"
        "    - General product descriptions or feature lists\n"
        "  Set has_promotion=true and populate promotion_text with the exact visible promo text.\n"
        "  Set has_promotion=false and promotion_text='' if no genuine promo present.\n"
        "  Set page-level has_promotions=true if ANY card has has_promotion=true.\n"
        "\n"
        "## Credit cards\n"
        "  Credit card pages are built differently — source code structure differs from banking/insurance.\n"
        "  Apply the same rules but take extra care: star ratings and promotions are common here.\n"
        "\n"
        "## Strictness\n"
        "  - Do not hallucinate URLs, ratings, or badge text.\n"
        "  - Use '' for missing strings and false for missing booleans.\n"
        "  - Ignore telemetry-only/generic click widgets with no meaningful product card content (e.g., empty itemId + generic CTA-only row)\n"
        "    unless they clearly render a visible product card for users.\n"
        "  - Extract primary_category and vertical from page metadata if visible\n"
        "    (dataLayer, pageLevelData, breadcrumbs, URL structure).\n"
        "  - cards may be empty [] if no recognisable product cards exist on the page.\n"
        f"\nPage URL: {url}\n"
    )


def _build_hints(raw_html: str) -> str:
    """Surface FPO banners, superlative badges, and star-rating elements to help the model."""
    soup = BeautifulSoup(raw_html, "lxml")
    hints: list[str] = []

    # FPO / partner offer containers
    for el in soup.select("[class*='featured'], [class*='partner'], [class*='fpo'], [class*='sponsored']")[:10]:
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

    return "\n".join(hints[:250])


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
