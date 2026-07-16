from __future__ import annotations

"""Deterministic SEM-page categoriser.

Produces the SAME output shape as the LLM categoriser
(``app.ai.extract.extract_with_openai`` / ``build_schema``) — the dict stored
in ``page_ai_extracts.data`` — but WITHOUT an OpenAI call.

How: it reuses the deterministic *content* engine
(``app.ai.extract_deterministic.extract_deterministic``), which turns a page's
HTML into catalogue cards from pure DOM signals (``data-ecom-product``
identity, link_signals, widget classification). Each card is then mapped onto
one SEM ``listing`` row, and the page-level fields (``page_type``,
``has_coupons``, ``has_promotions``, ``primary_category``, ``template_type``)
are derived from the cards + the page-level data script.

Because the output shape is identical, everything downstream —
``reconcile_one``, ``upsert_page``, the Page Details UI, extract history —
works unchanged. The extract is stamped with ``"engine": "deterministic"`` so
it can be told apart from LLM extracts (extra keys in the stored JSON are
harmless; the JSON schema only constrains the LLM).

Limits (same as the content engine): the DOM heuristics key off Forbes
markup (``data-ecom-product`` et al.). Non-Forbes / partner pages typically
yield ZERO listings — callers wanting coverage there should use the ``auto``
engine in ``process.process_url`` (deterministic first, LLM fallback).
"""

import re
import time
from typing import Any, Dict, List

from app.ai.extract_deterministic import extract_deterministic
from app.crawler.run import extract_page_meta


# ── card_type → SEM placement mapping ────────────────────────────────────────
#
# The LLM categoriser's notion of "main_list" is the primary ranked list of
# products on the page. In the deterministic card model that corresponds to
# the product-bearing widget families; rails/banners/CTA blocks are "other".
_MAIN_LIST_TYPES = {
    "product_card",
    "fpo",
    "credit_card_fpo",
    "table_widget",
    "table_widget_desk",
    "table_widget_mob",  # engine drops mobile renders, but map it safely anyway
}

# container_type enum: main_list | sidebar | banner | inline | other
_CONTAINER_TYPE_BY_CARD = {
    "carousel_card": "inline",
    "cta_builder": "inline",
    "header_cta": "banner",
    "sticky_header": "banner",
}

# Conservative promo-code detector, mirroring the LLM rule ("Use code SAVE20").
# Requires an explicit "code" cue; the code token itself must look like one
# (uppercase letters/digits, 3–20 chars). Never invents.
_PROMO_CODE_RE = re.compile(
    r"\bcode\b[:\s ]*[\"'“]?([A-Z0-9][A-Z0-9-]{2,19})[\"'”]?",
    re.IGNORECASE,
)


def _promo_code(*texts: str | None) -> str:
    for text in texts:
        if not text:
            continue
        m = _PROMO_CODE_RE.search(text)
        if not m:
            continue
        token = m.group(1)
        # Only accept tokens that read as a CODE (all caps/digits with at least
        # one letter), not a word or year that happened to follow "code" in
        # prose (e.g. "code 2024" or "code below").
        if token == token.upper() and any(ch.isalpha() for ch in token):
            return token
    return ""


def _affiliate_link(card: Dict[str, Any]) -> str:
    """Primary outbound URL for the listing.

    Same priority the PID report uses: external links win, button → name →
    image. Phone links (tel:) and other_links (citations) are excluded —
    matching the LLM rule "If only internal anchors or none, set ''".
    """
    button_links = [b for b in (card.get("button_links") or []) if isinstance(b, dict)]
    name_link = card.get("name_link") or {}
    image_link = card.get("image_link") or {}

    ordered = button_links + [name_link, image_link]
    for link in ordered:
        if link.get("link_type") == "external" and (link.get("url") or "").strip():
            return link["url"].strip()
    return ""


def _selector_for(card: Dict[str, Any]) -> str:
    """Best-effort stable CSS selector for the listing container.

    The deterministic engine doesn't carry per-node CSS paths, but every
    identified product node is a ``data-ecom-product`` element whose JSON
    attribute embeds the item_id — an attribute-substring selector on that is
    stable across renders and unique per product.
    """
    item_id = (card.get("item_id") or "").strip()
    if item_id:
        return f'[data-ecom-product*="{item_id}"]'
    return ""


def _card_to_listing(card: Dict[str, Any]) -> Dict[str, Any]:
    card_type = (card.get("card_type") or "").strip()
    is_main = card_type in _MAIN_LIST_TYPES

    promotion_text = (card.get("promotion_text") or "").strip()
    code = _promo_code(promotion_text, card.get("cta_text"))
    selector = _selector_for(card)

    return {
        "selector": selector,
        "description": promotion_text,
        "code": code,
        "affiliate_link": _affiliate_link(card),
        "brand_name": (card.get("brand_name") or "").strip(),
        "product_name": (card.get("product_name") or "").strip(),
        "product_offer_name": "",
        "position": "",  # P-numbers assigned after main-list ordering
        "location": "main_list" if is_main else "other",
        "container_type": "main_list" if is_main else _CONTAINER_TYPE_BY_CARD.get(card_type, "other"),
        "container_selector": selector,
        "has_promotion": bool(card.get("has_promotion")) or bool(code),
        "item_id": (card.get("item_id") or "").strip(),
        # Extra (not in the LLM schema, harmless in stored JSON): lets reports
        # tell which widget produced the listing.
        "card_type": card_type,
    }


def _listing_identity(listing: Dict[str, Any]) -> str:
    item_id = listing.get("item_id") or ""
    if item_id:
        return f"id:{item_id}"
    return (
        "np:"
        + (listing.get("brand_name") or "").casefold().strip()
        + "|"
        + (listing.get("product_name") or "").casefold().strip()
    )


def map_cards_to_sem_data(url: str, html: str, det_result: Dict[str, Any]) -> Dict[str, Any]:
    """Map a deterministic-content-engine result onto the SEM extract shape."""
    cards: List[Dict[str, Any]] = list(det_result.get("cards") or [])

    # DOM order: cards carry context_number (contexts are DOM-sorted), so use
    # it to recover cross-family visual order for P-numbering. Fall back to
    # (card_type, position) if a card is missing one.
    def _dom_key(c: Dict[str, Any]):
        cn = c.get("context_number")
        return (0, cn) if isinstance(cn, int) else (1, c.get("position") or 999)

    listings: List[Dict[str, Any]] = []
    seen_main: set[str] = set()
    p_counter = 0
    for card in sorted(cards, key=_dom_key):
        listing = _card_to_listing(card)
        if listing["location"] == "main_list":
            # Safety dedupe: the engine already collapses mobile/desktop table
            # renders and duplicate rows, but never emit the same product twice
            # into the ranked list.
            ident = _listing_identity(listing)
            if ident in seen_main:
                continue
            seen_main.add(ident)
            p_counter += 1
            listing["position"] = f"P{p_counter}"
        listings.append(listing)

    primary_category, template_type = extract_page_meta(html or "")

    main_identities = {
        _listing_identity(li) for li in listings if li["location"] == "main_list"
    }
    page_type = "listing" if len(main_identities) > 1 else "single_product"

    has_coupons = any(li.get("code") for li in listings)
    other_promotions: List[Dict[str, Any]] = []  # content engine emits none today
    has_promotions = any(li.get("has_promotion") for li in listings) or bool(other_promotions)

    det_debug = det_result.get("debug") or {}
    return {
        "url": url,
        "primary_category": primary_category or "",
        "template_type": template_type or "",
        "page_type": page_type,
        "has_coupons": has_coupons,
        "has_promotions": has_promotions,
        "listings": listings,
        "other_promotions": other_promotions,
        # Extra keys (not in the LLM schema — stored JSON tolerates them):
        "engine": "deterministic",
        "debug": {
            "engine": "deterministic",
            "model": det_debug.get("model") or "deterministic-v1",
            "cards": len(cards),
            "contexts_sent": det_debug.get("contexts_sent"),
            "duration_ms": det_debug.get("duration_ms"),
            "note": det_debug.get("note"),
        },
    }


async def extract_sem_deterministic(url: str, html: str) -> Dict[str, Any]:
    """Deterministic counterpart to ``extract_with_openai``.

    Same return shape (the ``page_ai_extracts.data`` dict), no OpenAI call, no
    screenshot needed. Sub-second, CPU-bound (runs on the content engine's
    dedicated parse pool, off the event loop).
    """
    started = time.time()
    det_result = await extract_deterministic(url, html)
    data = map_cards_to_sem_data(url, html, det_result)
    data["debug"]["total_ms"] = int((time.time() - started) * 1000)
    return data
