"""
Content catalogue LLM extraction — schema, prompt, and OpenAI call.

Extracts structured card-level data from Forbes Advisor content pages:
  - Featured Partner Offers (FPOs)   → card_type=fpo, position=0, is_monetised=true
  - Standard product cards            → card_type=product_card, position=1-N
  - Credit card FPOs                  → card_type=credit_card_fpo, position=0
  - Carousel cards                    → card_type=carousel_card, listing_section=carousel, per-rail positions 1–N
  - Product table rows                → card_type=table_widget
  - CTA builder blocks                → card_type=cta_builder

For each card the model extracts brand, superlative badge, star rating,
all three link variants (image / button / name), link type
(internal | external | none), nofollow and follow flags, and any LTO/promotion.
"""

from __future__ import annotations

import base64
import json
import re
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
                                "carousel_card",
                                "table_widget",
                                "cta_builder",
                            ],
                        },
                        # main = page hero + main ranked list; carousel = inside a swiper/carousel rail
                        "listing_section": {"type": "string", "enum": ["main", "carousel"]},
                        # When listing_section=carousel: which rail (1,2,3…) in top-to-bottom / DOM order. Use 0 when main.
                        "carousel_rail_index": {"type": "integer"},
                        # main: 0 for FPO; 1..N for product_card. carousel: 1..M per rail (restart at 1 for each rail).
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
    return (
        "You are extracting structured card-level data from a Forbes Advisor content page.\n"
        "Output must strictly match the provided JSON Schema. Do not add extra keys.\n"
        "\n"
        "## Card types\n"
        "Identify every product/offer card on the page and classify it as one of:\n"
        "  - fpo            → Card with an explicit 'FEATURED PARTNER OFFER' label/banner. Always is_monetised=true.\n"
        "                     On listing_section=main use position=0. Inside a carousel rail use listing_section=carousel,\n"
        "                     set carousel_rail_index, and position = slot order within that rail (often 1 if first).\n"
        "  - credit_card_fpo → Same as fpo but on a credit-card page — must have the explicit 'FEATURED PARTNER OFFER' label.\n"
        "                     Same position rules as fpo (main: 0; carousel: per-rail order).\n"
        "  - product_card   → Standard ranked product card (classic Forbes Advisor layout with logo, rating, superlative badge).\n"
        "                     Even if it has an affiliate/external link, it is product_card if there is no 'FEATURED PARTNER OFFER' label.\n"
        "  - carousel_card  → Non-FPO product card inside a carousel/swiper rail.\n"
        "                     Use listing_section=carousel and carousel_rail_index>=1.\n"
        "  - table_widget   → Product row from a true product comparison table widget.\n"
        "                     Keep listing_section=main and carousel_rail_index=0.\n"
        "  - cta_builder    → CTA Builder block (for example #cta-builder / .cta-builder).\n"
        "                     Keep listing_section=main and carousel_rail_index=0.\n"
        "\n"
        "IMPORTANT: Having an affiliate link or an 'Apply Now' button does NOT make a card an FPO.\n"
        "Only cards with a visible 'FEATURED PARTNER OFFER' (or 'Featured Partner') label are fpo/credit_card_fpo.\n"
        "All other ranked cards — even those with affiliate links — are product_card (main list) or carousel_card (carousel).\n"
        "Do NOT classify table rows or CTA builder blocks as product_card/carousel_card.\n"
        "FPO inside a carousel: still use fpo or credit_card_fpo (NOT carousel_card), listing_section=carousel,\n"
        "carousel_rail_index set, is_monetised=true, and position = order within THAT rail (usually 1 if first slot).\n"
        "If the same product appears in both carousel and non-carousel sections, keep BOTH rows.\n"
        "Never merge, deduplicate, or transfer fields between rows from different sections.\n"
        "Ignore third-party mortgage rate widgets whose class/id contains 'mrc-' or 'mortgage-rate-table'.\n"
        "Ignore third-party ad widgets and ad tables (for example Kevel/Adzerk placements), and ignore iframe-embedded content.\n"
        "If content appears to be an advertisement placement instead of editorial product data, do not emit a row.\n"
        "Featured Partners blocks (for example '#featured-partners') should be classified as FPO/credit_card_fpo, not product_card.\n"
        "\n"
        "## Component type allowlists (high priority)\n"
        "When data-ecom-container.componentType is visible, use these allowlists.\n"
        "  Product-card widget component types:\n"
        "    - Generic Product Widget\n"
        "    - Banking Product\n"
        "    - Generic Product\n"
        "    - Widget Credit Card 2021\n"
        "    - Sniper Product Widget\n"
        "    - Loan Product\n"
        "  Table widget component types:\n"
        "    - Simple Table\n"
        "    - Textual Summary Table\n"
        "    - Ninja Table Block\n"
        "    - Summary Table\n"
        "    - Product Summary Table\n"
        "If componentType is one of the table types above, classify as table_widget (not product_card).\n"
        "If componentType is one of the product types above, classify as product_card/carousel_card/FPO depending on labels and placement.\n"
        "\n"
        "## Page template flag\n"
        "  Set is_llm_template=true ONLY when page template metadata indicates Best Listing V2\n"
        "  (e.g. hints include template_name='Best Listing V2'). Otherwise set false.\n"
        "\n"
        "## listing_section / carousel_rail_index / position\n"
        "  - listing_section=main for the page hero area and the main ranked product list (non-carousel).\n"
        "  - listing_section=carousel for any card inside a carousel/swiper rail.\n"
        "  - table_widget and cta_builder must use listing_section=main and carousel_rail_index=0.\n"
        "  - carousel_rail_index: use 0 when listing_section=main. When listing_section=carousel, number distinct rails\n"
        "    1, 2, 3 … in page order (top-to-bottom, then left-to-right within a row of rails).\n"
        "  - Main section positions:\n"
        "      • fpo / credit_card_fpo on the main page: position=0.\n"
        "      • product_card in the main list: position=1, 2, 3 … in main list order only.\n"
        "  - Carousel section positions (CRITICAL):\n"
        "      • Within EACH carousel rail, positions restart at 1, 2, 3 … in slide order.\n"
        "      • Never continue main-list numbering into a carousel (e.g. if main list ends at 10, the first card in\n"
        "        carousel rail 1 is position=1, NOT 11).\n"
        "      • Multiple rails: rail 1 has its own 1..N, rail 2 has its own 1..M, etc.\n"
        "      • FPO inside a carousel uses fpo/credit_card_fpo + listing_section=carousel; position is still the\n"
        "        slot order within that rail (often 1 if it is the first slide).\n"
        "  - Do NOT infer position from analytics attributes like itemCategory/quantity if visible card order disagrees.\n"
        "\n"
        "## brand_name\n"
        "  The product/provider brand shown to users. Extract from provider-facing card text/logo, not affiliate tracking labels.\n"
        "  Extract from:\n"
        "    - Logo alt text or data-brand attribute\n"
        "    - Heading text immediately above or inside the card\n"
        "    - Product title link text when present\n"
        "  Do NOT use journey/network labels as brand_name (examples to ignore: 'Compare Coverage - Travel Insurance Journey',\n"
        "  generic widget labels, partnerNetwork telemetry labels).\n"
        "  CRITICAL partner-network override for brand_name:\n"
        "    When itemBrand/data-brand contains partner-network names, treat that value as network, NOT brand_name.\n"
        "    Known partner networks: Rakuten, Impact, CJ, Commission Junction, Comission Junction, Fintel, Tune, Short.io.\n"
        "    In those cases infer brand_name from visible product/provider text (usually itemName/title), e.g.\n"
        "    itemName='Synchrony High Yield Savings' => brand_name='Synchrony'.\n"
        "    This rule applies to ALL card types and sections (main product cards, carousel cards, FPOs, credit-card FPOs).\n"
        "\n"
        "## network (STRICT — same rule for every card row)\n"
        "  network is ONLY for known partner/affiliate networks, taken from THIS card's itemBrand or data-brand\n"
        "  when that value is literally one of: Rakuten, Impact, CJ, Commission Junction, Comission Junction,\n"
        "  Fintel, Tune, Short.io (match case-insensitively; normalize spelling to the canonical form you see in markup).\n"
        "  If itemBrand/data-brand is anything else — including marketing or widget labels such as 'Has Offers',\n"
        "  'Advisor Internal Journey', journey names, or generic partner labels — set network=''.\n"
        "  Never infer network from superlative text, CTA copy, button text, or the presence of an external affiliate link.\n"
        "  Never copy network from a different card/section; each row's network must be justified by THAT row's markup.\n"
        "  If you are not 100% sure the label is one of the known networks above, set network=''.\n"
        "\n"
        "## product_name\n"
        "  Full product name as shown on the card (may include brand, e.g.\n"
        "  'American Express® High Yield Savings Account'). Do not strip brand.\n"
        "  If no distinct product name exists, set equal to brand_name.\n"
        "  In many Forbes data-ecom-product payloads, itemName/title maps to product_name.\n"
        "  itemBrand/data-brand usually maps to brand_name UNLESS it is one of the known partner networks listed under ## network;\n"
        "  in that partner-network case put it in network (canonical partner name) and infer brand_name from product/provider text.\n"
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
        "    - name_link:   the href on the product name text (if present; else url='')\n"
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
        "    - follow: true if the same anchor has a non-empty href AND rel does NOT contain 'nofollow'\n"
        "              (case-insensitive), including when rel is absent or empty. false when rel contains 'nofollow'.\n"
        "              false when url is '' or link_type is 'none'. Must match: follow == (not nofollow) when url is non-empty.\n"
        "\n"
        "## has_cta / cta_text\n"
        "  has_cta=true if a CTA button is present on the card.\n"
        "  cta_text: visible button text, e.g. 'Learn More', 'Apply Now', 'Compare Rates'.\n"
        "  Set has_cta=false and cta_text='' when no button exists.\n"
        "  For cta_builder rows, capture the builder button text/link as CTA.\n"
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
        "  Set page-level has_promotions=true if ANY card has has_promotion=true OR other_promotions is non-empty.\n"
        "\n"
        "## other_promotions (page-level / non-card promos)\n"
        "  Use the other_promotions array ONLY for genuine promotional offers that are NOT tied to a specific\n"
        "  product card row in cards[] — e.g. site-wide sticky banners, newsletter signup bonuses in the header,\n"
        "  or editorial coupon callouts that are not duplicated on any FPO/product/carousel card.\n"
        "  Do NOT duplicate a promo that already appears on a card: card promos belong in that card's\n"
        "  has_promotion / promotion_text only.\n"
        "  Each item: description (visible offer text), code (coupon code or ''), affiliate_link (destination URL or ''),\n"
        "  item_id (product id if the promo references one, else '').\n"
        "  If there are no such standalone promos, set other_promotions to [].\n"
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
        "  - Many pages have multiple Simple Table widgets; not all are real product tables.\n"
        "    For table_widget rows, prefer the main table with product-style headers\n"
        "    (company/provider + one of best for/highlights/features/price/rating/learn more)\n"
        "    and multiple data-ecom-product rows.\n"
        "  - Ignore MRC third-party mortgage widgets completely (id/class includes mrc-/mortgage-rate-table).\n"
        "  - Ignore ad/monetization placement widgets (for example Kevel/Adzerk ad tables, ad slots, ad containers)\n"
        "    and ignore any iframe-embedded content.\n"
        "  - For Featured Partners blocks (e.g., id/class containing 'featured-partners'), use FPO/credit_card_fpo and never product_card.\n"
        "  - Do not emit rows from ad widgets even if they visually resemble product/table cards.\n"
        "  - Extract primary_category and vertical from page metadata if visible\n"
        "    (dataLayer, pageLevelData, breadcrumbs, URL structure).\n"
        "  - cards may be empty [] if no recognisable product cards exist on the page.\n"
        f"\nPage URL: {url}\n"
    )


def _build_hints(raw_html: str) -> str:
    """Surface FPO banners, superlative badges, and star-rating elements to help the model."""
    soup = BeautifulSoup(raw_html, "lxml")
    hints: list[str] = []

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
