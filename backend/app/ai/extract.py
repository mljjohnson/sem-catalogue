from __future__ import annotations

import json
import re
from dataclasses import dataclass
from html import unescape as html_unescape
from typing import Any, Dict

from bs4 import BeautifulSoup
from loguru import logger
from openai import AsyncOpenAI
import base64

from app.core.config import settings


def clean_html(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    # Drop scripts/styles/nav/header/footer
    for selector in ["script", "style", "noscript", "header", "footer", "nav", "iframe"]:
        for node in soup.select(selector):
            node.decompose()
    # Attribute selectors (no leading dot!)
    for selector in [
        "[class*='header']",
        "[class*='footer']",
        "[role='navigation']",
        "[class*='cookie']",
        "[id*='header']",
        "[id*='footer']",
    ]:
        for node in soup.select(selector):
            node.decompose()
    text = str(soup)
    # collapse whitespace
    text = re.sub(r"\s+", " ", text)
    return text


def build_schema() -> Dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "url": {"type": "string"},
            "primary_category": {"type": "string"},
            "template_type": {"type": "string"},
            "page_type": {"type": "string", "enum": ["listing", "single_product"]},
            "has_coupons": {"type": "boolean"},
            "has_promotions": {"type": "boolean"},
            "listings": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "selector": {"type": "string"},
                        "description": {"type": "string"},
                        "code": {"type": "string"},
                        "affiliate_link": {"type": "string"},
                        "brand_name": {"type": "string"},
                        "product_name": {"type": "string"},
                        "product_offer_name": {"type": "string"},
                        "position": {"type": "string"},
                        "location": {"type": "string", "enum": ["main_list", "other"]},
                        "container_type": {"type": "string", "enum": ["main_list", "sidebar", "banner", "inline", "other"]},
                        "container_selector": {"type": "string"},
                        "has_promotion": {"type": "boolean"},
                        "active": {"type": "boolean"},
                        "item_id": {"type": "string"}
                    },
                    "required": [
                        "selector",
                        "description",
                        "code",
                        "affiliate_link",
                        "brand_name",
                        "product_name",
                        "product_offer_name",
                        "position",
                        "location",
                        "container_type",
                        "container_selector",
                        "has_promotion",
                        "active",
                        "item_id"
                    ]
                }
            },
            "other_promotions": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "description": {"type": "string"},
                        "code": {"type": "string"},
                        "affiliate_link": {"type": "string"},
                        "item_id": {"type": "string"}
                    },
                    "required": ["description", "code", "affiliate_link", "item_id"]
                }
            }
        },
        "required": [
            "url",
            "primary_category",
            "template_type",
            "page_type",
            "has_coupons",
            "has_promotions",
            "listings",
            "other_promotions"
        ]
    }


def build_prompt(url: str) -> str:
    return (
        "You are extracting structured selectors and signals from an SEM page.\n"
        "Output must strictly match the provided JSON Schema. Do not add extra keys.\n"
        "\n"
        "Page classification:\n"
        "- Set page_type='listing' when the page presents multiple distinct brand/product entries.\n"
        "- Set page_type='single_product' when the page focuses on one product/brand (e.g., a review or dedicated product page).\n"
        "\n"
        "Listings (always include products):\n"
        "- Always include product entries in 'listings'.\n"
        "  • For page_type='single_product', add the single product as one listing with position='P1' and location='main_list'.\n"
        "  • For page_type='listing', identify the primary ranked list/grid. For EACH listing card/row, fill fields as follows:\n"
        "  • selector: CSS for the smallest container wrapping the entire listing card/row. Prefer stable id/class/data-*; avoid brittle selectors; only use :nth-of-type when unavoidable.\n"
        "  • description: One concise sentence describing ONLY the deal/offer/promotion (percent/currency off, free months, intro pricing, free gift/credit, bonus/reward). Include numbers/units. If there is no promotion for this listing, set description to ''. Do not include general features/specs.\n"
        "  • code: Visible coupon/promo code text (e.g., SAVE20). Extract from phrases like 'Use code SAVE20' or 'Copy code'. If hidden behind 'Reveal code' or absent, set ''. Never invent.\n"
        "  • affiliate_link: Outbound URL used by the primary CTA/button in the listing. Prefer external brand domain or known affiliate networks (impact.com, cj.com, awin.com, partnerize.com). If only internal anchors or none, set ''. Must be absolute URL or ''. IMPORTANT: When both href and data-url attributes exist on the same link, ALWAYS use href (it contains full tracking parameters). Only use data-url if href is not present.\n"
        "  • brand_name: The product/provider brand shown to users on the page (not affiliate networks). Derive from logo alt, data-brand, nearby heading. If still unclear, infer from the affiliate_link destination domain by stripping affiliate hosts (impact.com, cj.com, awin.com, partnerize.com) and using the brand domain (e.g., 'mint.com' → 'Mint'). No plan names.\n"
        "  • product_name: ONLY the product/plan name; do NOT include deal/offer words (exclude 'free', '% off', 'sale', '$X for Y', etc.) or other text that does not represent the product/plan name. If there is no distinct product name, or the brand is the product, set product_name = brand_name.\n"
        "  • position: If in the main ranked list, return P1, P2, … by visual order. If there are multiple main-list sections on the page, continue numbering across sections (e.g., first list ends at P6, next main list starts at P7). For non-main placements, set ''.\n"
        "  • location: 'main_list' if part of primary ranked list; else 'other'.\n"
        "  • container_type: main_list | sidebar | banner | inline | other based on the surrounding area (aside=sidebar, hero=banner).\n"
        "  • container_selector: CSS selector for the section containing the listing (list wrapper, sidebar block, hero). Prefer stable ids/classes.\n"
        "  • has_promotion: true if description has discount/offer language OR code != ''; else false.\n"
        "  • active: set true for every listing (this page type carries no hidden-product signal).\n"
        "  • item_id: If you clearly see a stable product id on the listing card (data-ecom-product JSON, data-product-id, or visible id text), copy it exactly; else ''. Do NOT invent. "
        "A second pass matches ids from the full HTML to your rows using brand_name, product_name, and affiliate_link—those fields must be accurate so matching succeeds.\n"
        "\n"
        "Critical quality rules:\n"
        "- Products must be true products/plans from providers, not page headers or generic category titles.\n"
        "- For page_type='single_product', still include the single product in listings (P1), and put any extra banner/sidebar promos in other_promotions.\n"
        "- Ensure at least one listing exists: a page will always have at least one product/brand.\n"
        "\n"
        "Other promotions (not in the main list):\n"
        "- Always scan for hero/inline banners, sidebar offers, sitewide bars. For each, add description, code ('' if none), and affiliate_link (or ''). Use screenshot and HTML cues to avoid missing banners/sidebars.\n"
        "\n"
        "Promotion definition (STRICT):\n"
        "- Include ONLY items that confer direct economic value to the user: explicit discounts (percent or currency off), free/bonus periods (e.g., '3 months free'), free gifts/credits, introductory/limited-time pricing ('X for $Y for first Z months'), benefits unlocked by a coupon code, BONUSES and REWARDS (points/cashback/credit) offered to the user.\n"
        "- EXCLUDE general features/specs/benefits that do not represent a discount or free value. Do NOT treat statements like 'Rechargeable model gives you added juice for on-the-go lifestyles', product specs, feature bullets, shipping speed, warranties, accessibility, or device capabilities as promotions.\n"
        "- If uncertain whether a text is a promotion or a generic feature, EXCLUDE it.\n"
        "\n"
        "Metadata and flags:\n"
        "- Extract primary_category and template_type from explicit page data if present (e.g., dataLayer/pageLevelData).\n"
        "- Set has_promotions=true if any listing has has_promotion=true OR other_promotions length > 0.\n"
        "\n"
        "Strictness:\n"
        "- Do not hallucinate. Use '' for missing strings. Keep strings short and trimmed. No HTML/Markdown.\n"
        "- Always return listings and other_promotions arrays; they may be empty.\n"
        "- Normalize URLs by dropping fragments when obvious; keep query strings.\n"
        f"Page URL: {url}\n"
    )


# ── wui landing-page product list ────────────────────────────────────────────
#
# Forbes SEM landing pages (/advisor/l/...) render their product comparison from
# a `<wui-product-list-N>` custom element whose `list="..."` attribute holds the
# full product list as HTML-entity-encoded JSON (the same shape as the browser's
# resolved product_list). Everything we need — item_id, brand, affiliate URL,
# hideProduct, ranked order — is in there, exact. We hand that straight to the
# LLM as the authoritative source instead of making it read the raw page.
#
# The number varies by layout (usually -3; credit-card pages use -2), and the
# page renders both a desktop (showranking) and a secondary/mobile instance —
# we take the ranked desktop one and drop any mobileAndTabletOnly product.

def extract_wui_product_list(html: str) -> list[dict] | None:
    """Return the desktop ranked wui-product-list slots (all of them, in order),
    or None if the page has no such widget."""
    if not html:
        return None
    candidates: list[tuple[bool, int, list]] = []
    for m in re.finditer(r'<wui-product-list-\d+\b([^>]*?)\blist="', html):
        showranking = "showranking" in m.group(1)
        start = m.end()
        end = html.find('"', start)  # value is entity-encoded, so first real " closes it
        if end == -1:
            continue
        try:
            cards = json.loads(html_unescape(html[start:end]))
        except Exception:  # noqa: BLE001
            continue
        if isinstance(cards, list) and cards:
            candidates.append((showranking, len(cards), cards))
    if not candidates:
        return None
    # Prefer the ranked (desktop) element, then the one carrying the most cards.
    candidates.sort(key=lambda c: (c[0], c[1]), reverse=True)
    cards = candidates[0][2]
    # Desktop view only: drop products flagged mobile/tablet-only.
    cards = [c for c in cards if not (c.get("product") or {}).get("mobileAndTabletOnly")]
    return cards or None


def _wui_slots_for_llm(cards: list[dict]) -> list[dict]:
    """Trim each raw wui slot to the fields the LLM needs, order preserved.

    hideProduct is passed through verbatim (True / False / None-when-absent) so
    the model can apply the 'absent => active' rule itself.
    """
    slots: list[dict] = []
    for i, c in enumerate(cards, start=1):
        p = c.get("product") or {}
        sup = c.get("superlative") or {}
        slots.append({
            "order": i,
            "item_id": (p.get("tracking") or {}).get("itemId") or p.get("productIdentifier") or "",
            "brand_name": p.get("brandName") or p.get("name") or "",
            "product_name": p.get("name") or p.get("displayTitle") or "",
            "product_title": p.get("productTitle") or "",
            "affiliate_link": p.get("affiliateUrl") or "",
            "hideProduct": c.get("hideProduct", None),
            "cta_label": c.get("ctaLabel") or "",
            "cta_subtext": c.get("ctaSubtext") or "",
            "superlative": (sup.get("superlativeText") if isinstance(sup, dict) else "") or "",
            "bullet_points": [b.get("text", "") for b in (c.get("bulletPoints") or []) if isinstance(b, dict)],
            "promotions": p.get("productPromotions") or c.get("promotions") or [],
        })
    return slots


def build_wui_prompt(url: str) -> str:
    return (
        "You are cataloguing an SEM landing page. You are given the page's DESKTOP\n"
        "product list as a JSON array called 'wui_slots' (each entry is one rendered\n"
        "slot, in visual order). This array is the AUTHORITATIVE and ONLY source of\n"
        "products — do not invent products or pull them from anywhere else.\n"
        "Output must strictly match the provided JSON Schema. Set page_type='listing'.\n"
        "\n"
        "Build 'listings' from wui_slots with these rules:\n"
        "- DEDUPE by item_id: the same product can appear in several slots; output it\n"
        "  exactly ONCE (one listing per unique item_id).\n"
        "- active: a product is active=true UNLESS every slot for that item_id has\n"
        "  hideProduct=true. If any slot has hideProduct=false, null, or missing, it is\n"
        "  active. (A missing/absent hideProduct always means active.)\n"
        "- position: number the ACTIVE products P1, P2, P3 … in ascending 'order' of\n"
        "  their first active slot, with NO gaps. Non-active products get position=''.\n"
        "- location='main_list' and container_type='main_list' for every product.\n"
        "- item_id: copy the slot's item_id exactly.\n"
        "- brand_name: the slot's brand_name. product_name: the slot's product_name\n"
        "  (the plan/provider name only — never offer words like 'free' or '% off').\n"
        "- affiliate_link: copy the slot's affiliate_link exactly (do not alter tracking\n"
        "  params or placeholders such as PARTNER_TID_VALUE).\n"
        "- description: ONE concise sentence describing ONLY a deal/offer (%/currency off,\n"
        "  free months, bonus/credit, intro pricing) drawn from superlative/promotions/\n"
        "  bullet_points. If there is no genuine promotion, set ''. Never treat plain\n"
        "  features/specs as promotions.\n"
        "- code: coupon/promo code if explicitly present, else ''. Never invent.\n"
        "- has_promotion: true iff description != '' or code != ''.\n"
        "- product_offer_name: '' unless a distinct offer name is clearly present.\n"
        "- selector/container_selector: '' (not needed for this page type).\n"
        "\n"
        "other_promotions: leave as an empty array (products all come from wui_slots).\n"
        "has_promotions: true iff any listing has has_promotion=true.\n"
        "Do not hallucinate. Use '' for missing strings. No HTML/Markdown.\n"
        f"Page URL: {url}\n"
    )


async def extract_with_openai(
    url: str,
    html: str,
    screenshot_bytes: bytes | None = None,
    product_list: list[dict] | None = None,
) -> Dict[str, Any]:
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")
    client = AsyncOpenAI(api_key=settings.openai_api_key)

    content_clean = clean_html(html)
    schema = build_schema()
    system_msg = "You are a meticulous extraction engine that outputs strict JSON conforming to the provided schema."
    user_msg = build_prompt(url)

    # Build sidebar/banner/brand hints to steer the model
    def build_hints(raw_html: str) -> str:
        soup = BeautifulSoup(raw_html, "lxml")
        hints: list[str] = []
        # potential promo containers
        containers = soup.select(
            "aside, [class*='sidebar'], [id*='sidebar'], [class*='banner'], [id*='banner'], [class*='promo'], [class*='deal'], [class*='offer']"
        )
        for idx, el in enumerate(containers[:20], start=1):
            cls = " ".join(el.get("class") or [])
            idv = el.get("id") or ""
            hints.append(f"container#{idx}: tag={el.name} id={idv} class={cls}")
        # brand candidates from img alt and anchor text
        for img in soup.find_all("img")[:50]:
            alt = (img.get("alt") or "").strip()
            if alt and 2 <= len(alt) <= 80:
                hints.append(f"brand_candidate_img_alt: {alt}")
        for a in soup.find_all("a")[:100]:
            txt = (a.get_text(" ", strip=True) or "").strip()
            if txt and 2 <= len(txt) <= 80:
                hints.append(f"brand_candidate_anchor: {txt}")
        return "\n".join(hints[:200])

    # Build multimodal input for Responses API.
    if product_list:
        # wui landing page: feed ONLY the authoritative desktop slots. No raw HTML,
        # no hints, no screenshot — the structured list is exact and complete, and
        # extra context is what confused the model before.
        slots = _wui_slots_for_llm(product_list)
        user_msg = build_wui_prompt(url)
        content_parts: list[dict] = [
            {"type": "input_text", "text": "Schema (JSON Schema):\n" + json.dumps(schema)},
            {"type": "input_text", "text": user_msg},
            {"type": "input_text", "text": "wui_slots (authoritative desktop product list):\n"
                + json.dumps(slots, ensure_ascii=False)},
        ]
    else:
        content_parts = [
            {"type": "input_text", "text": "Schema (JSON Schema):\n" + json.dumps(schema)},
            {"type": "input_text", "text": user_msg},
            {"type": "input_text", "text": content_clean},
            {"type": "input_text", "text": "Hints (containers and brand candidates):\n" + build_hints(html)},
        ]
        if screenshot_bytes:
            b64 = base64.b64encode(screenshot_bytes).decode("ascii")
            content_parts.append({
                "type": "input_image",
                "image_url": f"data:image/png;base64,{b64}",
                "detail": "high",
            })

    async def _call_once() -> Dict[str, Any]:
        resp = await client.responses.create(
            model=settings.openai_model,
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": system_msg}]},
                {"role": "user", "content": content_parts},
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": "ace_sem_extract",
                    "schema": schema,
                }
            },
        )
        if resp is None:
            raise RuntimeError("OpenAI API call failed: no response received")
        # recent SDKs expose output_text
        out = getattr(resp, "output_text", None) or (resp.output[0].content[0].text if getattr(resp, "output", None) else "{}")
        try:
            return json.loads(out)
        except Exception:
            return {"raw": out}

    # Completeness guard for the wui path: the slots tell us exactly which unique
    # item_ids must appear, so if the model drops one (it occasionally does when
    # deduping), retry and keep the most complete response. No-op off the wui path.
    expected_ids: set[str] = set()
    if product_list:
        for card in product_list:
            prod = card.get("product") or {}
            iid = ((prod.get("tracking") or {}).get("itemId") or prod.get("productIdentifier") or "").strip()
            if iid:
                expected_ids.add(iid)

    def _missing(d: Dict[str, Any]) -> set[str]:
        got = {(l.get("item_id") or "").strip() for l in (d.get("listings") or []) if isinstance(l, dict)}
        return expected_ids - got

    max_attempts = 3 if expected_ids else 1
    data: Dict[str, Any] = {}
    best: Dict[str, Any] | None = None
    best_missing = None
    for attempt in range(1, max_attempts + 1):
        data = await _call_once()
        if not expected_ids:
            best = data
            break
        miss = _missing(data)
        if best_missing is None or len(miss) < len(best_missing):
            best, best_missing = data, miss
        if not miss:
            break
        logger.warning(
            "wui extract for {} missing {}/{} products (attempt {}/{}): {} — retrying",
            url, len(miss), len(expected_ids), attempt, max_attempts, sorted(miss),
        )
    data = best if best is not None else data
    if expected_ids and best_missing:
        logger.error(
            "wui extract for {} still missing {} product(s) after {} attempts: {}",
            url, len(best_missing), max_attempts, sorted(best_missing),
        )

    # Mirror the LLM's `active` flag onto `hidden` (the field the store/UI split on).
    # Absent/true active => visible; only active=false is hidden.
    if isinstance(data, dict):
        for listing in data.get("listings") or []:
            if isinstance(listing, dict):
                listing["hidden"] = not bool(listing.get("active", True))
    return data


