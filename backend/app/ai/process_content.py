"""
Content catalogue extraction pipeline.

Mirrors process.py but writes to content_pages / content_page_extracts /
content_listings instead of the SEM tables.

Entry point: process_content_url(url)
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import date, datetime
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import sqlalchemy as sa
from bs4 import BeautifulSoup
from loguru import logger

from app.ai.extract_content import extract_content_with_openai
from app.crawler.run import extract_canonical
from app.crawler.scrape import fetch_html, fetch_screenshot
from app.models.db import get_session
from app.models.tables import ContentListing, ContentPage, ContentPageExtract
from app.utils.canonical import normalize_url, page_id_from_canonical
from app.utils.forbes_dates import extract_audited_verified_from_html

PARTNER_NETWORKS = {
    "rakuten",
    "impact",
    "cj",
    "commission junction",
    "comission junction",
    "fintel",
    "tune",
    "short.io",
    "shortio",
}

VALID_CARD_TYPES = {
    "fpo",
    "product_card",
    "credit_card_fpo",
    "cta_builder",
}

# Legacy / alternate model strings → canonical. Table and carousel are not extracted as cards (dropped in normalise).
CARD_TYPE_ALIASES = {
    "product": "product_card",
    "cta builder": "cta_builder",
    "cta-builder": "cta_builder",
    "table widget": "table_widget",
    "table-widget": "table_widget",
    "carousel": "carousel_card",
    "carousel widget": "carousel_card",
    "carousel_card": "carousel_card",
    "table_widget": "table_widget",
}

TABLE_HEADER_PRIMARY_KEYWORDS = ("company", "provider", "platform", "product", "lender", "account", "bank")
TABLE_HEADER_SIGNAL_KEYWORDS = ("best for", "highlights", "features", "price", "rating", "learn more")

PRODUCT_COMPONENT_TYPES = {
    "generic product widget",
    "banking product",
    "generic product",
    "widget credit card 2021",
    "sniper product widget",
    "loan product",
}

TABLE_COMPONENT_TYPES = {
    "simple table",
    "textual summary table",
    "ninja table block",
    "summary table",
    "product summary table",
}

CTA_COMPONENT_TYPES = {"cta builder"}

# LLM-only: no HTML backfill. Set any to True to merge missing rows from DOM (insurance for missed widgets).
ENABLE_DETERMINISTIC_WIDGET_BACKFILL = False
ENABLE_FEATURED_PARTNERS_FPO_HTML_MERGE = False
ENABLE_CTA_BUILDER_HTML_MERGE = False
ENABLE_CONTEXT_RETYPE_OVERRIDES = False

AD_CONTAINER_TOKENS = (
    "kevel",
    "adzerk",
    "gpt-ad",
    "ad-slot",
    "adslot",
    "advertisement",
    "ad-placement",
    "ad_container",
    "adcontainer",
    "taboola",
    "outbrain",
    "teads",
)


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------

def _upsert_content_page(
    session,
    *,
    page_id: str,
    url: str,
    canonical_url: str,
    status_code: int,
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    has_promotions: bool = False,
    fpo_count: int = 0,
    product_card_count: int = 0,
    carousel_card_count: int = 0,
    catalogued: int = 1,
    # Airtable fields — only set when provided, never overwrite with None
    airtable_id: Optional[str] = None,
    channel: Optional[str] = None,
    team: Optional[str] = None,
    brand: Optional[str] = None,
    page_status: Optional[str] = None,
    audited_verified_at: Optional[datetime] = None,
) -> None:
    """Update existing row for this page_id, or insert if not found.

    content_pages has no UNIQUE constraint on page_id so we can't rely on
    ON DUPLICATE KEY UPDATE — instead we SELECT first then UPDATE or INSERT.
    """
    today = date.today()

    existing = session.execute(
        sa.select(ContentPage)
        .where(ContentPage.page_id == page_id)
        .order_by(ContentPage.id.desc())
        .limit(1)
    ).scalars().first()

    if existing:
        existing.url = url
        existing.canonical_url = canonical_url
        existing.status_code = status_code
        existing.has_promotions = has_promotions
        existing.fpo_count = fpo_count
        existing.product_card_count = product_card_count
        existing.carousel_card_count = carousel_card_count
        existing.catalogued = catalogued
        existing.last_seen = today
        # Only overwrite Airtable/metadata fields when explicitly provided
        if primary_category is not None:
            existing.primary_category = primary_category
        if vertical is not None:
            existing.vertical = vertical
        if airtable_id is not None:
            existing.airtable_id = airtable_id
        if channel is not None:
            existing.channel = channel
        if team is not None:
            existing.team = team
        if brand is not None:
            existing.brand = brand
        if page_status is not None:
            existing.page_status = page_status
        if audited_verified_at is not None:
            existing.audited_verified_at = audited_verified_at
    else:
        session.add(ContentPage(
            page_id=page_id,
            url=url,
            canonical_url=canonical_url,
            status_code=status_code,
            primary_category=primary_category,
            vertical=vertical,
            has_promotions=has_promotions,
            fpo_count=fpo_count,
            product_card_count=product_card_count,
            carousel_card_count=carousel_card_count,
            catalogued=catalogued,
            first_seen=today,
            last_seen=today,
            airtable_id=airtable_id,
            channel=channel,
            team=team,
            brand=brand,
            page_status=page_status,
            audited_verified_at=audited_verified_at,
        ))


def _save_content_extract(
    session,
    *,
    page_id: str,
    url: str,
    html_bytes: int,
    screenshot_bytes: int,
    data: dict,
) -> int:
    """Insert a raw extraction record and return its id."""
    extract = ContentPageExtract(
        page_id=page_id,
        url=url,
        created_at=datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
        html_bytes=html_bytes,
        screenshot_bytes=screenshot_bytes,
        data=data,
    )
    session.add(extract)
    session.flush()  # populate extract.id before we reference it
    return extract.id


def _save_content_listings(session, *, page_id: str, extract_id: int, cards: list[dict]) -> None:
    """Insert one ContentListing row per card returned by the LLM."""
    for card in cards:
        def _link(key: str) -> dict:
            raw = card.get(key) or {}
            url = (raw.get("url") or "").strip()
            lt = (raw.get("link_type") or "none").strip().lower()
            if lt not in ("internal", "external", "none"):
                lt = "none"
            if not url:
                lt = "none"
            nf = bool(raw.get("nofollow", False))
            fw_raw = raw.get("follow")
            if fw_raw is None:
                fw = bool(url and lt != "none" and not nf)
            else:
                fw = bool(fw_raw)
            return {"url": url, "link_type": lt, "nofollow": nf, "follow": fw}

        img = _link("image_link")
        btn = _link("button_link")
        name = _link("name_link")

        card_type = card.get("card_type", "product_card")
        # Business rule: only explicit FPO placements are monetised.
        is_monetised = card_type in ("fpo", "credit_card_fpo")

        section = (card.get("listing_section") or "main").strip().lower()
        if section not in ("main", "carousel"):
            section = "main"
        rail_raw = card.get("carousel_rail_index")
        try:
            rail_idx = int(rail_raw) if rail_raw is not None else 0
        except (TypeError, ValueError):
            rail_idx = 0
        if section == "main":
            rail_idx = None
        elif rail_idx < 1:
            rail_idx = 1

        listing = ContentListing(
            page_id=page_id,
            extract_id=extract_id,
            card_type=card_type,
            listing_section=section,
            carousel_rail_index=rail_idx,
            position=card.get("position"),
            is_monetised=is_monetised,
            network=card.get("network") or None,
            brand_name=card.get("brand_name") or None,
            product_name=card.get("product_name") or None,
            superlative=card.get("superlative") or None,
            star_rating=card.get("star_rating") or None,
            item_id=card.get("item_id") or None,
            has_cta=bool(card.get("has_cta", False)),
            cta_text=card.get("cta_text") or None,
            image_link_url=img.get("url") or None,
            image_link_type=img.get("link_type") or "none",
            image_link_nofollow=bool(img.get("nofollow", False)),
            image_link_follow=bool(img.get("follow", False)),
            button_link_url=btn.get("url") or None,
            button_link_type=btn.get("link_type") or "none",
            button_link_nofollow=bool(btn.get("nofollow", False)),
            button_link_follow=bool(btn.get("follow", False)),
            name_link_url=name.get("url") or None,
            name_link_type=name.get("link_type") or "none",
            name_link_nofollow=bool(name.get("nofollow", False)),
            name_link_follow=bool(name.get("follow", False)),
            has_promotion=bool(card.get("has_promotion", False)),
            is_lto="LIMITED TIME OFFER" in (card.get("promotion_text") or "").upper(),
            promotion_text=card.get("promotion_text") or None,
            created_at=datetime.utcnow(),
        )
        session.add(listing)


def _count_cards(cards: list[dict]) -> tuple[int, int, int]:
    """Return (fpo_count, main product_card_count, carousel_card_count)."""
    fpo = sum(1 for c in cards if c.get("card_type") in ("fpo", "credit_card_fpo"))
    product = sum(
        1 for c in cards
        if c.get("card_type") == "product_card"
        and (c.get("listing_section") or "main") == "main"
    )
    carousel = sum(1 for c in cards if c.get("card_type") == "carousel_card")
    return fpo, product, carousel


def _find_existing(session, url: str) -> Optional[ContentPage]:
    norm = normalize_url(url)
    return session.execute(
        sa.select(ContentPage)
        .where(ContentPage.url == norm)
        .order_by(ContentPage.last_seen.desc())
    ).scalars().first()


def _is_context_or_token_error(err: Exception) -> bool:
    msg = str(err or "").lower()
    hints = (
        "context_length_exceeded",
        "maximum context length",
        "max context length",
        "too many tokens",
        "token limit",
        "input is too long",
        "prompt is too long",
    )
    return any(h in msg for h in hints)


def _normalise_cards(cards: list[dict]) -> list[dict]:
    """
    Normalize model output: fold llm_template_card; drop table_widget and carousel_card (not extracted);
    only FPO variants are monetised; listing_section=main; carousel_rail_index=0.
    """
    normalised: list[dict] = []
    for card in cards:
        if not isinstance(card, dict):
            continue
        item = dict(card)
        card_type = str(item.get("card_type", "product_card") or "product_card").strip().lower()
        card_type = CARD_TYPE_ALIASES.get(card_type, card_type)
        if card_type == "llm_template_card":
            card_type = "product_card"
        if card_type in ("table_widget", "carousel_card"):
            continue
        if card_type not in VALID_CARD_TYPES:
            card_type = "product_card"
        item["card_type"] = card_type

        network = (item.get("network") or "").strip()
        if network and network.lower() not in PARTNER_NETWORKS:
            network = ""
        item["network"] = network

        brand_name = (item.get("brand_name") or "").strip()
        if not network:
            low_brand = brand_name.lower()
            if low_brand in PARTNER_NETWORKS:
                network = brand_name
                item["network"] = network
        elif brand_name and brand_name.lower() in PARTNER_NETWORKS:
            # Enforce prompt contract: partner network labels should not be used as brand.
            item["brand_name"] = ""

        # Product + FPO only: all listings are "main"; carousel_rail_index unused (always 0).
        item["listing_section"] = "main"
        item["carousel_rail_index"] = 0

        # Main FPO placement uses position 0.
        if card_type in ("fpo", "credit_card_fpo"):
            item["position"] = 0

        item["is_monetised"] = card_type in ("fpo", "credit_card_fpo")
        normalised.append(item)
    return normalised


def _link_payload_for_product_card(href: str, rel: str, text: str) -> dict:
    href_norm = (href or "").strip()
    if not href_norm:
        return {"url": "", "link_type": "none", "nofollow": False, "follow": False}
    parsed = urlparse(href_norm)
    host = (parsed.netloc or "").lower()
    is_internal = host.endswith("forbes.com") or host.endswith("forbesadvisor.com")
    nofollow = "nofollow" in (rel or "").lower()
    return {
        "url": href_norm,
        "link_type": "internal" if is_internal else "external",
        "nofollow": nofollow,
        "follow": not nofollow,
        "text": (text or "").strip(),
    }


def _parse_data_ecom_product(raw: str) -> dict[str, Any]:
    txt = (raw or "").strip()
    if not txt:
        return {}
    try:
        parsed = json.loads(txt)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _node_has_token(node: Any, token: str) -> bool:
    token = token.lower()
    cur = node
    while cur is not None:
        node_id = str(cur.get("id") or "").lower()
        classes = " ".join(cur.get("class") or []).lower()
        if token in node_id or token in classes:
            return True
        cur = cur.parent
    return False


def _is_mrc_widget_node(node: Any) -> bool:
    return _node_has_token(node, "mrc-") or _node_has_token(node, "mortgage-rate-table")


def _is_featured_partners_node(node: Any) -> bool:
    """
    True only inside Forbes' monetised Featured Partners module.

    Includes full-width horizontal strips (e.g. `.full-width-featured-partners`) when they
    present the monetised "Featured Partners" module (heading + partner cards, often with
    "Advertisement" disclosure). Those blocks must not be treated as generic editorial carousels.
    """
    heading_tokens = ("featured partners", "featured partner offers")
    cur = node
    while cur is not None:
        nid = str(cur.get("id") or "").lower()
        class_blob = " ".join(cur.get("class") or []).lower()
        payload = " ".join(
            [
                str(cur.get("data-ecom-list") or ""),
                str(cur.get("data-ecom-container") or ""),
            ]
        ).lower()
        if "full-width-featured-partners" in class_blob:
            heads = cur.select("h1, h2, h3, h4, .featured-partners-heading, [class*='featured-partners-heading']")
            if any(h.get_text(" ", strip=True).lower().startswith(heading_tokens) for h in heads):
                return True
            if cur.select_one("[data-ecom-product]"):
                return True
        if nid == "featured-partners":
            return True
        if "featured-products-curated" in nid:
            return True
        if "featured-partners-container" in class_blob or "featured-partner-wrapper" in class_blob:
            return True
        if "featured-partners-heading" in class_blob:
            return True
        if any(tok in payload for tok in heading_tokens):
            return True
        heading = cur.select_one("h1, h2, h3, h4, p.featured-partners-heading")
        if heading:
            txt = heading.get_text(" ", strip=True).lower()
            if any(tok in txt for tok in heading_tokens):
                return True
        cur = cur.parent
    return False


def _is_ad_widget_node(node: Any) -> bool:
    cur = node
    while cur is not None:
        tag = str(getattr(cur, "name", "") or "").lower()
        if tag == "iframe" or tag.startswith("wu-"):
            return True
        getter = getattr(cur, "get", None)
        get_attr = getter if callable(getter) else (lambda _key: "")
        attrs_blob = " ".join(
            [
                str(get_attr("id") or ""),
                " ".join(get_attr("class") or []),
                str(get_attr("data-ecom-container") or ""),
                str(get_attr("data-custom-value") or ""),
                str(get_attr("data-entity-id") or ""),
            ]
        ).lower()
        if any(tok in attrs_blob for tok in AD_CONTAINER_TOKENS):
            return True
        cur = cur.parent
    return False


def _component_type_of_nearest_container(node: Any) -> str:
    cur = node
    while cur is not None:
        payload = str(cur.get("data-ecom-container") or "")
        if payload:
            parsed_type = ""
            try:
                parsed = json.loads(payload)
                if isinstance(parsed, dict):
                    parsed_type = str(parsed.get("componentType") or "").strip().lower()
            except Exception:
                parsed_type = ""
            if parsed_type:
                return parsed_type
            low = payload.lower()
            match = re.search(r'componenttype"\s*:\s*"([^"]+)"', low)
            if match:
                return (match.group(1) or "").strip().lower()
        cur = cur.parent
    return ""


def _is_blocked_product_container(node: Any) -> bool:
    if _is_mrc_widget_node(node):
        return True
    if _is_featured_partners_node(node):
        return True
    if _is_ad_widget_node(node):
        return True
    if node.find_parent(class_=lambda c: isinstance(c, str) and "mkpl-shortcode-instance" in c):
        return True
    if node.find_parent(id=lambda v: isinstance(v, str) and "cta-builder" in v.lower()):
        return True
    if node.find_parent(class_=lambda c: isinstance(c, str) and "cta-builder" in c):
        return True
    component_type = _component_type_of_nearest_container(node)
    if component_type in TABLE_COMPONENT_TYPES or component_type in CTA_COMPONENT_TYPES:
        return True
    return False


def _is_inside_carousel(node: Any) -> bool:
    cur = node
    while cur is not None:
        classes = " ".join(cur.get("class") or []).lower()
        if any(t in classes for t in ("swiper", "carousel", "slick")):
            return True
        cur = cur.parent
    return False


def _is_true_product_card_node(node: Any) -> bool:
    if _is_blocked_product_container(node):
        return False
    if _is_inside_carousel(node):
        return False
    if not (node.get("data-ecom-product") or "").strip():
        return False

    classes = [c.lower() for c in (node.get("class") or [])]
    component_type = _component_type_of_nearest_container(node)
    if component_type and (
        component_type in TABLE_COMPONENT_TYPES or component_type in CTA_COMPONENT_TYPES
    ):
        return False
    is_product_card_widget = any("product-card-widget" in c for c in classes)
    is_generic_cc_wrapper = any("cc-wrapper" == c or c.endswith("cc-wrapper") for c in classes) and (
        bool(node.find_parent(id=lambda v: isinstance(v, str) and v.lower().startswith("genericproductwidget")))
        or bool(node.find_parent(class_=lambda c: isinstance(c, str) and "generic-widget-wrapper" in c))
    )
    is_component_type_product = component_type in PRODUCT_COMPONENT_TYPES if component_type else False
    if not (is_product_card_widget or is_generic_cc_wrapper or is_component_type_product):
        return False

    has_cta = bool(node.find("a", href=True))
    has_title = bool(
        node.select_one(
            ".product-card-title, .cc-card__top-wrap, .cc-list-card__right, .brand-name, h2, h3, h4"
        )
    )
    return has_cta or has_title


def _extract_true_main_product_cards_from_html(url: str, html: str) -> list[dict]:
    """Extract deterministic main-list product cards from true product-card widget containers only."""
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    candidates = []
    for node in soup.select("[data-ecom-product]"):
        if _is_true_product_card_node(node):
            candidates.append(node)

    cards: list[dict] = []
    for idx, node in enumerate(candidates, start=1):
        item = _parse_data_ecom_product(node.get("data-ecom-product") or "")

        item_id = str(item.get("itemId") or item.get("productIdentifier") or "").strip()
        brand_name = str(item.get("itemBrand") or "").strip()
        product_name = str(item.get("itemName") or item.get("productTitle") or "").strip()
        superlative = str(item.get("superlative") or item.get("itemText") or "").strip()

        a = node.find("a", href=True)
        href = a.get("href", "").strip() if a else ""
        rel = " ".join(a.get("rel") or []) if a else ""
        cta_text = a.get_text(" ", strip=True) if a else ""
        link = _link_payload_for_product_card(href, rel, cta_text)

        cards.append(
            {
                "card_type": "product_card",
                "listing_section": "main",
                "carousel_rail_index": 0,
                "position": idx,
                "is_monetised": False,
                "network": "",
                "brand_name": brand_name,
                "product_name": product_name,
                "superlative": superlative,
                "star_rating": "",
                "item_id": item_id,
                "has_cta": bool(link["url"]),
                "cta_text": link.get("text", "") if link["url"] else "",
                "image_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "button_link": {k: link[k] for k in ("url", "link_type", "nofollow", "follow")},
                "name_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "has_promotion": False,
                "promotion_text": "",
            }
        )
    return cards


def _table_headers(container: Any) -> list[str]:
    headers = []
    for th in container.select("th"):
        txt = th.get_text(" ", strip=True).lower()
        if txt:
            headers.append(txt)
    return headers


def _table_product_candidates(container: Any) -> list[dict]:
    rows: list[dict] = []
    if _is_ad_widget_node(container):
        return rows
    mkpl_rows = container.select(".mkpl-single-row")
    if mkpl_rows:
        for row in mkpl_rows:
            product_name = ""
            name_node = row.select_one(".mkpl-product-name")
            if name_node:
                product_name = name_node.get_text(" ", strip=True)
            if not product_name:
                continue
            if _is_ad_widget_node(row):
                continue

            star_rating = ""
            rating_node = row.select_one(".mkpl-product-rating-txt")
            if rating_node:
                star_rating = rating_node.get_text(" ", strip=True)

            best_for = ""
            for col in row.select(".mkpl-single-column"):
                col_name = (col.select_one(".mkpl-col-name") or col).get_text(" ", strip=True).lower()
                if "best for" in col_name:
                    val_node = col.select_one(".mkpl-col-value")
                    best_for = (val_node.get_text(" ", strip=True) if val_node else col.get_text(" ", strip=True)).strip()
                    break

            a = row.select_one("a.mkpl-product-cta-button[href]") or row.find("a", href=True)
            item_id = ""
            brand_name = ""
            raw_node = row.select_one("[data-ecom-product]")
            if raw_node:
                item = _parse_data_ecom_product(raw_node.get("data-ecom-product") or "")
                raw_id = str(item.get("itemId") or item.get("productIdentifier") or "").strip()
                raw_brand = str(item.get("itemBrand") or "").strip()
                if raw_id.lower() not in {"forbes", "linksynergy"}:
                    item_id = raw_id
                if raw_brand.lower() not in {"forbes", "linksynergy"}:
                    brand_name = raw_brand

            rows.append(
                {
                    "node": row,
                    "item": {},
                    "anchor": a,
                    "product_name": product_name,
                    "brand_name": brand_name,
                    "superlative": best_for,
                    "star_rating": star_rating,
                    "item_id": item_id,
                }
            )
        if rows:
            return rows

    # Tables without .mkpl-single-row: scope to one logical product per tbody row.
    # Otherwise every tracking/data cell becomes a fake "row" (dozens of junk cards).
    table = container.select_one("table")
    if table is not None:
        for tr in table.select("tbody tr"):
            row_nodes = tr.select("[data-ecom-product]")
            if not row_nodes:
                continue
            chosen_node: Any = None
            chosen_item: dict[str, Any] = {}
            best_len = -1
            for node in row_nodes:
                if _is_mrc_widget_node(node):
                    continue
                if _is_ad_widget_node(node):
                    continue
                item = _parse_data_ecom_product(node.get("data-ecom-product") or "")
                if not item:
                    continue
                name = str(item.get("itemName") or item.get("productTitle") or "").strip()
                if not name:
                    continue
                low = name.lower()
                if low in {"forbes", "linksynergy"}:
                    continue
                if len(name) > best_len:
                    best_len = len(name)
                    chosen_node = node
                    chosen_item = item
            if chosen_node is None:
                chosen_node = row_nodes[0]
                chosen_item = _parse_data_ecom_product(chosen_node.get("data-ecom-product") or "") or {}
            item_name = str(chosen_item.get("itemName") or chosen_item.get("productTitle") or "").strip()
            item_id = str(chosen_item.get("itemId") or chosen_item.get("productIdentifier") or "").strip()
            if item_id.lower() in {"forbes", "linksynergy"}:
                item_id = ""
            brand_name = str(chosen_item.get("itemBrand") or "").strip()
            if brand_name.lower() in {"forbes", "linksynergy"}:
                brand_name = ""
            sup_el = tr.select_one(".mkpl-col-value, .er-card-superlative, strong")
            superlative = (
                str(chosen_item.get("superlative") or chosen_item.get("itemText") or "").strip()
                or (sup_el.get_text(" ", strip=True) if sup_el else "")
            )
            a = (
                chosen_node.select_one("a.mkpl-product-cta-button[href]")
                or chosen_node.find("a", href=True)
                or tr.find("a", href=True)
            )
            rows.append(
                {
                    "node": chosen_node,
                    "item": chosen_item,
                    "anchor": a,
                    "product_name": item_name,
                    "brand_name": brand_name,
                    "superlative": superlative,
                    "star_rating": "",
                    "item_id": item_id,
                }
            )
        if rows:
            return rows

    for node in container.select("[data-ecom-product]"):
        if _is_mrc_widget_node(node):
            continue
        if _is_ad_widget_node(node):
            continue
        item = _parse_data_ecom_product(node.get("data-ecom-product") or "")
        if not item:
            continue
        item_name = str(item.get("itemName") or item.get("productTitle") or "").strip()
        item_id = str(item.get("itemId") or item.get("productIdentifier") or "").strip()
        if not item_name and not item_id:
            continue
        a = node.find("a", href=True)
        rows.append(
            {
                "node": node,
                "item": item,
                "anchor": a,
                "product_name": item_name,
                "brand_name": str(item.get("itemBrand") or "").strip(),
                "superlative": str(item.get("superlative") or item.get("itemText") or "").strip(),
                "star_rating": "",
                "item_id": item_id,
            }
        )
    return rows


def _is_main_product_table(container: Any) -> tuple[bool, list[dict]]:
    headers = _table_headers(container)
    has_primary_col = any(any(k in h for k in TABLE_HEADER_PRIMARY_KEYWORDS) for h in headers)
    has_signal_col = any(any(k in h for k in TABLE_HEADER_SIGNAL_KEYWORDS) for h in headers)
    if not (has_primary_col and has_signal_col):
        return False, []

    rows = _table_product_candidates(container)
    distinct_names = {str(r.get("product_name") or "").strip().lower() for r in rows}
    non_empty_names = {n for n in distinct_names if n}
    if len(non_empty_names) < 3:
        return False, []
    return True, rows


def _extract_table_widgets_from_html(html: str) -> list[dict]:
    """(Unused when ENABLE_DETERMINISTIC_WIDGET_BACKFILL and augment are off.) Extract table_widget rows."""
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")

    candidates = []
    for container in soup.select("[data-ecom-container], .mkpl-shortcode-instance"):
        if _is_mrc_widget_node(container):
            continue
        if _is_ad_widget_node(container):
            continue
        payload = str(container.get("data-ecom-container") or "").lower()
        component_type = _component_type_of_nearest_container(container)
        class_txt = " ".join(container.get("class") or []).lower()
        is_known_table_type = component_type in TABLE_COMPONENT_TYPES
        if not is_known_table_type and "simple table" not in payload and "mkpl-shortcode-instance" not in class_txt:
            continue
        ok, rows = _is_main_product_table(container)
        if ok:
            candidates.append((container, rows))

    if not candidates:
        return []

    container, rows = max(candidates, key=lambda t: len(t[1]))
    cards: list[dict] = []
    for idx, row in enumerate(rows, start=1):
        item = row["item"]
        anchor = row["anchor"]
        href = anchor.get("href", "").strip() if anchor else ""
        rel = " ".join(anchor.get("rel") or []) if anchor else ""
        cta_text = anchor.get_text(" ", strip=True) if anchor else ""
        link = _link_payload_for_product_card(href, rel, cta_text)

        cards.append(
            {
                "card_type": "table_widget",
                "listing_section": "main",
                "carousel_rail_index": 0,
                "position": idx,
                "is_monetised": False,
                "network": "",
                "brand_name": str(row.get("brand_name") or item.get("itemBrand") or "").strip(),
                "product_name": str(row.get("product_name") or item.get("itemName") or item.get("productTitle") or "").strip(),
                "superlative": str(row.get("superlative") or item.get("superlative") or item.get("itemText") or "").strip(),
                "star_rating": str(row.get("star_rating") or "").strip(),
                "item_id": str(row.get("item_id") or item.get("itemId") or item.get("productIdentifier") or "").strip(),
                "has_cta": bool(link["url"]),
                "cta_text": link.get("text", "") if link["url"] else "",
                "image_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "button_link": {k: link[k] for k in ("url", "link_type", "nofollow", "follow")},
                "name_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "has_promotion": False,
                "promotion_text": "",
            }
        )

    if cards:
        logger.info("[content] Extracted {} table_widget rows from validated main table", len(cards))
    return cards


def _extract_cta_builder_from_html(html: str) -> list[dict]:
    """Extract CTA builder blocks (id #cta-builder, .cta-builder, or data-ecom-container componentType CTA Builder)."""
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    seen_nodes: set[int] = set()
    cards: list[dict] = []

    raw_blocks: list[Any] = list(soup.select("#cta-builder, [id='cta-builder'], .cta-builder"))
    seen_block_ids: set[int] = {id(b) for b in raw_blocks}
    for node in soup.select("[data-ecom-container]"):
        if id(node) in seen_block_ids:
            continue
        pl = str(node.get("data-ecom-container") or "")
        m = re.search(r'"componentType"\s*:\s*"([^"]+)"', pl, flags=re.IGNORECASE)
        if m and (m.group(1) or "").strip().lower() == "cta builder":
            raw_blocks.append(node)
            seen_block_ids.add(id(node))
    blocks = raw_blocks
    for idx, block in enumerate(blocks, start=1):
        if id(block) in seen_nodes:
            continue
        seen_nodes.add(id(block))
        if _is_mrc_widget_node(block):
            continue
        if _is_ad_widget_node(block):
            continue

        payload = str(block.get("data-ecom-container") or "").lower()
        class_txt = " ".join(block.get("class") or []).lower()
        if "cta builder" not in payload and "cta-builder" not in class_txt and str(block.get("id") or "").lower() != "cta-builder":
            continue

        wrap = block.select_one(".cta-builder__wrap[data-ecom-product], [data-ecom-product]")
        item = _parse_data_ecom_product((wrap.get("data-ecom-product") if wrap else "") or "")
        title = block.select_one(".cta-builder__title")

        a = block.select_one(".cta-builder__btn[href], .cta-builder-button[href]") or block.find("a", href=True)
        href = a.get("href", "").strip() if a else ""
        rel = " ".join(a.get("rel") or []) if a else ""
        cta_text = a.get_text(" ", strip=True) if a else ""
        link = _link_payload_for_product_card(href, rel, cta_text)

        cards.append(
            {
                "card_type": "cta_builder",
                "listing_section": "main",
                "carousel_rail_index": 0,
                "position": idx,
                "is_monetised": False,
                "network": "",
                "brand_name": str(item.get("itemBrand") or "").strip(),
                "product_name": str(item.get("itemName") or item.get("productTitle") or (title.get_text(" ", strip=True) if title else "")).strip(),
                "superlative": "",
                "star_rating": "",
                "item_id": str(item.get("itemId") or item.get("productIdentifier") or "").strip(),
                "has_cta": bool(link["url"]),
                "cta_text": link.get("text", "") if link["url"] else "",
                "image_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "button_link": {k: link[k] for k in ("url", "link_type", "nofollow", "follow")},
                "name_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "has_promotion": False,
                "promotion_text": "",
            }
        )

    if cards:
        logger.info("[content] Extracted {} cta_builder blocks", len(cards))
    return cards


def _extract_carousel_cards_from_html(html: str) -> list[dict]:
    """
    Unused in product+FPO-only augment. Swiper slides with data-ecom-product → carousel_card rows (legacy backfill).
    """
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    slides = soup.select(".swiper-slide[data-ecom-product]")
    if not slides:
        return []

    cards: list[dict] = []
    seen_product: set[str] = set()
    position = 0

    for slide in slides:
        if _is_mrc_widget_node(slide) or _is_ad_widget_node(slide):
            continue
        if slide.find_parent(class_=lambda c: isinstance(c, str) and "mkpl-shortcode-instance" in c):
            continue

        raw = (slide.get("data-ecom-product") or "").strip()
        item = _parse_data_ecom_product(raw)
        if not item:
            inner = slide.select_one("[data-ecom-product]")
            if inner:
                item = _parse_data_ecom_product(inner.get("data-ecom-product") or "")
        if not item:
            continue

        product_name = str(item.get("itemName") or item.get("productTitle") or "").strip()
        item_id = str(item.get("itemId") or item.get("productIdentifier") or "").strip()
        if not product_name:
            continue

        dedupe_key = (item_id or product_name).strip().lower()
        if dedupe_key in seen_product:
            continue
        seen_product.add(dedupe_key)

        position += 1
        brand_name = str(item.get("itemBrand") or "").strip()
        super_el = slide.select_one(".er-card-superlative, .product-card-superlative")
        superlative = (super_el.get_text(" ", strip=True) if super_el else "").strip() or str(
            item.get("superlative") or item.get("itemText") or ""
        ).strip()

        a = (
            slide.select_one("a.er-card-cta-link[href]")
            or slide.select_one("a.er-card-wrap-link[href]")
            or slide.select_one("a.product-card-cta[href]")
            or slide.find("a", href=True)
        )
        href = a.get("href", "").strip() if a else ""
        rel = " ".join(a.get("rel") or []) if a else ""
        cta_text = a.get_text(" ", strip=True) if a else ""
        link = _link_payload_for_product_card(href, rel, cta_text)

        cards.append(
            {
                "card_type": "carousel_card",
                "listing_section": "carousel",
                "carousel_rail_index": 1,
                "position": position,
                "is_monetised": False,
                "network": "",
                "brand_name": brand_name,
                "product_name": product_name,
                "superlative": superlative,
                "star_rating": "",
                "item_id": item_id,
                "has_cta": bool(link["url"]),
                "cta_text": link.get("text", "") if link["url"] else "",
                "image_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "button_link": {k: link[k] for k in ("url", "link_type", "nofollow", "follow")},
                "name_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                "has_promotion": False,
                "promotion_text": "",
            }
        )

    if cards:
        logger.info("[content] Extracted {} carousel_card rows from swiper HTML", len(cards))
    return cards


def _extract_featured_partners_fpo_from_html(html: str) -> list[dict]:
    """Extract featured partners cards as FPO rows (never product_card)."""
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    cards: list[dict] = []
    seen: set[tuple[str, str, str]] = set()

    fp_containers = (
        "#featured-partners, .featured-partners-container, .featured-partner-wrapper, "
        ".full-width-featured-partners, [class*='full-width-featured-partners']"
    )
    for container in soup.select(fp_containers):
        if _is_mrc_widget_node(container):
            continue
        for node in container.select("[data-ecom-product]"):
            item = _parse_data_ecom_product(node.get("data-ecom-product") or "")
            item_id = str(item.get("itemId") or item.get("productIdentifier") or "").strip()
            brand_name = str(item.get("itemBrand") or "").strip()
            product_name = str(item.get("itemName") or item.get("productTitle") or "").strip()
            if not (item_id or product_name):
                continue

            a = node.find("a", href=True)
            href = a.get("href", "").strip() if a else ""
            rel = " ".join(a.get("rel") or []) if a else ""
            cta_text = a.get_text(" ", strip=True) if a else ""
            link = _link_payload_for_product_card(href, rel, cta_text)

            sig = (
                item_id.lower(),
                product_name.lower(),
                str(link.get("url") or "").strip().lower(),
            )
            if sig in seen:
                continue
            seen.add(sig)

            cards.append(
                {
                    "card_type": "fpo",
                    "listing_section": "main",
                    "carousel_rail_index": 0,
                    "position": 0,
                    "is_monetised": True,
                    "network": "",
                    "brand_name": brand_name,
                    "product_name": product_name,
                    "superlative": str(item.get("superlative") or item.get("itemText") or "").strip(),
                    "star_rating": "",
                    "item_id": item_id,
                    "has_cta": bool(link["url"]),
                    "cta_text": link.get("text", "") if link["url"] else "",
                    "image_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                    "button_link": {k: link[k] for k in ("url", "link_type", "nofollow", "follow")},
                    "name_link": {"url": "", "link_type": "none", "nofollow": False, "follow": False},
                    "has_promotion": False,
                    "promotion_text": "",
                }
            )

    if cards:
        logger.info("[content] Extracted {} featured-partners FPO rows", len(cards))
    return cards


def _collect_link_contexts_from_html(html: str) -> dict[str, set[str]]:
    """
    Map link href -> inferred widget contexts from ancestor markup.
    Context values can include: "mrc", known component types.
    """
    if not html:
        return {}
    soup = BeautifulSoup(html, "lxml")
    contexts: dict[str, set[str]] = {}
    for a in soup.find_all("a", href=True):
        href = str(a.get("href") or "").strip().lower()
        if not href:
            continue
        flags = contexts.setdefault(href, set())
        if _is_mrc_widget_node(a):
            flags.add("mrc")
        ctype = _component_type_of_nearest_container(a)
        if ctype:
            flags.add(ctype)
        if a.find_parent(id=lambda v: isinstance(v, str) and "cta-builder" in v.lower()):
            flags.add("cta builder")
        if a.find_parent(class_=lambda c: isinstance(c, str) and "cta-builder" in c):
            flags.add("cta builder")
        if a.find_parent(class_=lambda c: isinstance(c, str) and "mkpl-shortcode-instance" in c):
            flags.add("simple table")
        if _is_featured_partners_node(a):
            flags.add("featured partners")
        if a.find_parent(class_=lambda c: isinstance(c, str) and "card-review-block" in c):
            flags.add("our verdict")
        if a.find_parent(class_=lambda c: isinstance(c, str) and "verdict-label" in c):
            flags.add("our verdict")
    return contexts


def _card_link_urls(card: dict) -> list[str]:
    urls: list[str] = []
    for key in ("button_link", "name_link", "image_link"):
        raw = card.get(key) or {}
        href = str(raw.get("url") or "").strip().lower()
        if href:
            urls.append(href)
    return urls


def _looks_like_mrc_card(card: dict, link_contexts: dict[str, set[str]]) -> bool:
    for href in _card_link_urls(card):
        if "mrc" in (link_contexts.get(href) or set()):
            return True

    blob = " ".join(
        [
            str(card.get("network") or ""),
            str(card.get("brand_name") or ""),
            str(card.get("product_name") or ""),
            str(card.get("cta_text") or ""),
        ]
    ).lower()
    return bool(
        re.search(r"\bmrc\b", blob)
        or "mortgage research center" in blob
        or "mortgage rates near you" in blob
    )


def _looks_like_ad_card(card: dict, link_contexts: dict[str, set[str]]) -> bool:
    for href in _card_link_urls(card):
        contexts = link_contexts.get(href) or set()
        if any(ctx.startswith("ad") or "kevel" in ctx or "adzerk" in ctx for ctx in contexts):
            return True
        if any(tok in href for tok in ("adzerk", "kevel", "doubleclick", "googlesyndication")):
            return True

    blob = " ".join(
        [
            str(card.get("network") or ""),
            str(card.get("brand_name") or ""),
            str(card.get("product_name") or ""),
            str(card.get("cta_text") or ""),
        ]
    ).lower()
    return any(tok in blob for tok in ("kevel", "adzerk", "advertisement", "sponsored ad", "ad slot"))


def _reclassify_cards_by_widget_context(cards: list[dict], html: str) -> list[dict]:
    """
    Final safety pass:
    - Drop MRC widget rows completely.
    - Keep business-critical row type overrides only.
    """
    link_contexts = _collect_link_contexts_from_html(html)
    out: list[dict] = []
    dropped_mrc = 0
    dropped_ads = 0
    retyped_featured_partners_fpo = 0
    retyped_verdict = 0
    retyped_cta = 0

    for card in cards:
        if _looks_like_mrc_card(card, link_contexts):
            dropped_mrc += 1
            continue
        if _looks_like_ad_card(card, link_contexts):
            dropped_ads += 1
            continue

        card_type = str(card.get("card_type") or "").strip().lower()
        contexts: set[str] = set()
        for href in _card_link_urls(card):
            contexts.update(link_contexts.get(href) or set())

        if card_type == "product_card" and "cta builder" in contexts:
            card = dict(card)
            card["card_type"] = "cta_builder"
            card["listing_section"] = "main"
            card["carousel_rail_index"] = 0
            card["is_monetised"] = False
            card_type = "cta_builder"
            retyped_cta += 1

        if ENABLE_CONTEXT_RETYPE_OVERRIDES:
            # Featured partners should be represented as FPO rows, not product_card.
            if card_type == "product_card" and "featured partners" in contexts:
                card = dict(card)
                card["card_type"] = "fpo"
                card["listing_section"] = "main"
                card["carousel_rail_index"] = 0
                card["position"] = 0
                retyped_featured_partners_fpo += 1

            # "Our Verdict" card should be treated as product_card, not FPO.
            if card_type in ("fpo", "credit_card_fpo") and "our verdict" in contexts:
                card = dict(card)
                card["card_type"] = "product_card"
                card["listing_section"] = "main"
                card["carousel_rail_index"] = 0
                if not card.get("position"):
                    card["position"] = 1
                retyped_verdict += 1

        out.append(card)

    if dropped_mrc:
        logger.info("[content] Dropped {} MRC widget rows", dropped_mrc)
    if dropped_ads:
        logger.info("[content] Dropped {} ad widget rows", dropped_ads)
    if retyped_featured_partners_fpo:
        logger.info("[content] Reclassified {} featured-partners rows to fpo", retyped_featured_partners_fpo)
    if retyped_verdict:
        logger.info("[content] Reclassified {} verdict rows to product_card", retyped_verdict)
    if retyped_cta:
        logger.info("[content] Reclassified {} CTA builder rows to cta_builder", retyped_cta)
    return out


def _extract_main_product_cards_from_html(url: str, html: str) -> list[dict]:
    """Compatibility wrapper retained for existing call sites."""
    return _extract_true_main_product_cards_from_html(url, html)


def _append_unique_deterministic_widget_rows(cards: list[dict], extracted: list[dict]) -> list[dict]:
    """Append HTML backfill rows; de-duplicate by item id / product / button url signature (same as legacy augment)."""
    if not extracted:
        return cards

    existing_main_positions: set[int] = set()
    existing_signatures: set[tuple[str, str, str, str, str]] = set()
    existing_fpo_keys: set[tuple[str, str, str, str]] = set()
    for c in cards:
        ctype = str(c.get("card_type") or "").strip().lower()
        section = str(c.get("listing_section") or "main").strip().lower() or "main"
        if ctype == "product_card" and section == "main":
            try:
                pos = int(c.get("position"))
            except (TypeError, ValueError):
                pos = 0
            if pos >= 1:
                existing_main_positions.add(pos)

        btn = c.get("button_link") or {}
        existing_signatures.add(
            (
                ctype,
                section,
                str(c.get("item_id") or "").strip().lower(),
                str(c.get("product_name") or "").strip().lower(),
                str(btn.get("url") or "").strip().lower(),
            )
        )
        if ctype in ("fpo", "credit_card_fpo"):
            existing_fpo_keys.add(
                (
                    ctype,
                    section,
                    str(c.get("item_id") or "").strip().lower(),
                    str(c.get("product_name") or "").strip().lower(),
                )
            )

    to_add: list[dict] = []
    for item in extracted:
        ctype = str(item.get("card_type") or "").strip().lower()
        section = str(item.get("listing_section") or "main").strip().lower() or "main"
        if ctype in ("fpo", "credit_card_fpo"):
            fpo_key = (
                ctype,
                section,
                str(item.get("item_id") or "").strip().lower(),
                str(item.get("product_name") or "").strip().lower(),
            )
            if fpo_key in existing_fpo_keys:
                continue
            existing_fpo_keys.add(fpo_key)
        if ctype == "product_card" and section == "main":
            if int(item.get("position") or 0) in existing_main_positions:
                continue
        btn = item.get("button_link") or {}
        sig = (
            ctype,
            section,
            str(item.get("item_id") or "").strip().lower(),
            str(item.get("product_name") or "").strip().lower(),
            str(btn.get("url") or "").strip().lower(),
        )
        if sig in existing_signatures:
            continue
        existing_signatures.add(sig)
        to_add.append(item)

    if to_add:
        logger.info("[content] Backfilled {} deterministic widget rows from HTML", len(to_add))
    return cards + to_add


def _augment_main_product_cards_from_html(url: str, html: str, cards: list[dict]) -> list[dict]:
    """Backfill deterministic widgets from HTML (optional main, Featured Partners FPO, CTA builder)."""
    extracted: list[dict] = []
    if ENABLE_DETERMINISTIC_WIDGET_BACKFILL:
        extracted.extend(_extract_main_product_cards_from_html(url, html))
    if ENABLE_FEATURED_PARTNERS_FPO_HTML_MERGE:
        extracted.extend(_extract_featured_partners_fpo_from_html(html))
    if ENABLE_CTA_BUILDER_HTML_MERGE:
        extracted.extend(_extract_cta_builder_from_html(html))
    if not extracted:
        return cards
    return _append_unique_deterministic_widget_rows(cards, extracted)


def _safety_add_missing_product_cards_from_cc_widgets(url: str, html: str, cards: list[dict]) -> list[dict]:
    """
    Narrow safeguard:
    If LLM returned zero product_card but page clearly has stacked credit-card widgets
    (Widget Credit Card 2021), recover those product cards deterministically.
    """
    if not html:
        return cards
    if any(str(c.get("card_type") or "").lower() == "product_card" for c in cards):
        return cards

    soup = BeautifulSoup(html, "lxml")
    component_hits = 0
    for node in soup.select("[data-ecom-container]"):
        payload = str(node.get("data-ecom-container") or "")
        match = re.search(r'"componentType"\s*:\s*"([^"]+)"', payload, flags=re.IGNORECASE)
        if not match:
            continue
        if (match.group(1) or "").strip().lower() == "widget credit card 2021":
            component_hits += 1

    if component_hits < 3:
        return cards
    if len(soup.select(".cc-widget-wrapper, .all-cardboxes")) < 1:
        return cards

    recovered = _extract_true_main_product_cards_from_html(url, html)
    if not recovered:
        return cards

    logger.info("[content] Safety-added {} product_card rows from cc widgets", len(recovered))
    return cards + recovered


def _normalize_other_promotions_and_flags(data: dict, cards: list[dict]) -> None:
    """Ensure other_promotions is well-formed; set has_promotions from cards + standalone promos."""
    raw = data.get("other_promotions")
    if not isinstance(raw, list):
        data["other_promotions"] = []
    else:
        cleaned: list[dict] = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            cleaned.append(
                {
                    "description": str(item.get("description") or ""),
                    "code": str(item.get("code") or ""),
                    "affiliate_link": str(item.get("affiliate_link") or ""),
                    "item_id": str(item.get("item_id") or ""),
                }
            )
        data["other_promotions"] = cleaned
    any_card_promo = any(bool(c.get("has_promotion")) for c in cards)
    any_standalone = len(data["other_promotions"]) > 0
    data["has_promotions"] = bool(data.get("has_promotions")) or any_card_promo or any_standalone


def _detect_llm_template(raw_html: str) -> bool:
    """Detect Best Listing V2 template marker from raw HTML/script payloads."""
    if not raw_html:
        return False
    for pattern in (r'"TemplateName"\s*:\s*"([^"]+)"', r'"templateName"\s*:\s*"([^"]+)"'):
        match = re.search(pattern, raw_html, flags=re.IGNORECASE)
        if not match:
            continue
        template_name = (match.group(1) or "").strip().lower()
        return template_name == "best listing v2"
    return False


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

async def process_content_url(
    url: str,
    skip_if_exists: bool = True,
    primary_model: Optional[str] = None,
    fallback_model: Optional[str] = None,
    fallback_on_context_error: bool = False,
    extraction_timeout_seconds: Optional[int] = None,
    # Optional Airtable metadata
    airtable_id: Optional[str] = None,
    channel: Optional[str] = None,
    team: Optional[str] = None,
    brand: Optional[str] = None,
    page_status: Optional[str] = None,
    vertical: Optional[str] = None,
    primary_category: Optional[str] = None,
    html_cache_dir: Optional[str] = None,
) -> Dict[str, Any]:
    url = url.strip().strip('"').strip("'")
    if not url.startswith("http://") and not url.startswith("https://"):
        url = "https://" + url
    url = normalize_url(url)

    parsed = urlparse(url)
    if not parsed.netloc:
        return {"url": url, "skipped": True, "status": 0, "error": "Malformed URL (no host)"}

    logger.info("[content] Processing {}", url)

    if skip_if_exists:
        with get_session() as session:
            existing = _find_existing(session, url)
        if existing and existing.catalogued == 1:
            logger.info("[content] Skipping already-catalogued {}", url)
            return {"url": url, "skipped": True, "page_id": existing.page_id}

    # ── Fetch HTML (ScrapingBee-only: local cache intentionally bypassed) ──
    html_status: int = 0
    html: str = ""
    resolved_url: Optional[str] = None
    if html_cache_dir:
        # Keep parameter for backwards compatibility, but do not read local HTML cache.
        logger.info("[content] Local HTML cache disabled; using ScrapingBee fetch | url={}", url)
    html_status, html, resolved_url = await fetch_html(url, render_js=True)

    if html_status == 599:
        raise RuntimeError(f"[content] Network error fetching {url} (status 599)")

    if html_status >= 400 or len(html or "") < 1000:
        html_status2, html2, resolved_url2 = await fetch_html(url, render_js=False)
        if html_status2 != 599 and html_status2 < 400 and len(html2 or "") > len(html or ""):
            html_status, html, resolved_url = html_status2, html2, resolved_url2

    if html_status == 599:
        raise RuntimeError(f"[content] Network error fetching {url} after retry (status 599)")

    logger.info("[content] HTML fetched status={} bytes={}", html_status, len(html or ""))

    av_meta = extract_audited_verified_from_html(html or "")
    audited_verified_at: Optional[datetime] = av_meta.get("parsed_dt")
    if audited_verified_at:
        logger.info(
            "[content] Audited & Verified: {} (selector={})",
            audited_verified_at.isoformat(),
            av_meta.get("selector"),
        )
    elif av_meta.get("parse_error"):
        logger.debug("[content] Audited & Verified not parsed: {}", av_meta.get("parse_error"))

    # ── Redirects / 404 ────────────────────────────────────────────────────
    if int(html_status or 0) in (301, 302, 303, 307, 308):
        canonical = resolved_url or normalize_url(url)
        with get_session() as session:
            existing = _find_existing(session, url)
            page_id = existing.page_id if existing else page_id_from_canonical(canonical)
            _upsert_content_page(
                session,
                page_id=page_id, url=normalize_url(url), canonical_url=canonical,
                status_code=html_status, catalogued=1,
            )
            session.commit()
        return {"url": url, "status": html_status, "skipped": True, "redirect": canonical}

    if int(html_status or 0) == 404:
        canonical = resolved_url or extract_canonical(html or "", url) or normalize_url(url)
        with get_session() as session:
            existing = _find_existing(session, url)
            page_id = existing.page_id if existing else page_id_from_canonical(canonical)
            _upsert_content_page(
                session,
                page_id=page_id, url=normalize_url(url), canonical_url=canonical,
                status_code=404, catalogued=2,
            )
            session.commit()
        return {"url": url, "status": 404, "skipped": True}

    # ── Screenshot ─────────────────────────────────────────────────────────
    screenshot = b""
    try:
        screenshot = await fetch_screenshot(url, render_js=True)
    except Exception:
        pass
    logger.info("[content] Screenshot {} bytes={}", "ok" if screenshot else "failed", len(screenshot or b""))

    # ── LLM extraction ─────────────────────────────────────────────────────
    logger.info("[content] Sending to OpenAI")
    t0 = time.perf_counter()
    model_used = primary_model
    extraction_source = "primary"

    async def _extract_with_model(model_name: Optional[str]) -> Dict[str, Any]:
        coro = extract_content_with_openai(
            url,
            html or "",
            screenshot or None,
            model_override=model_name,
        )
        if extraction_timeout_seconds and extraction_timeout_seconds > 0:
            return await asyncio.wait_for(coro, timeout=extraction_timeout_seconds)
        return await coro

    try:
        data = await _extract_with_model(primary_model)
    except Exception as e:
        can_fallback = (
            fallback_on_context_error
            and bool(fallback_model)
            and (fallback_model != primary_model)
            and (isinstance(e, asyncio.TimeoutError) or _is_context_or_token_error(e))
        )
        if not can_fallback:
            raise
        logger.warning(
            "[content] Primary model failed for {} with {}. Retrying with fallback model={}",
            url,
            type(e).__name__,
            fallback_model,
        )
        data = await _extract_with_model(fallback_model)
        model_used = fallback_model
        extraction_source = "fallback"

    logger.info("[content] OpenAI done in {:.2f}s", time.perf_counter() - t0)

    cards: list[dict] = data.get("cards", []) if isinstance(data, dict) else []
    cards = _normalise_cards(cards)
    if (
        ENABLE_DETERMINISTIC_WIDGET_BACKFILL
        or ENABLE_FEATURED_PARTNERS_FPO_HTML_MERGE
        or ENABLE_CTA_BUILDER_HTML_MERGE
    ):
        cards = _augment_main_product_cards_from_html(url, html or "", cards)
    cards = _normalise_cards(cards)
    cards = _reclassify_cards_by_widget_context(cards, html or "")
    cards = _safety_add_missing_product_cards_from_cc_widgets(url, html or "", cards)
    cards = _normalise_cards(cards)
    if isinstance(data, dict):
        data["cards"] = cards
        data["is_llm_template"] = _detect_llm_template(html or "")
        _normalize_other_promotions_and_flags(data, cards)
    has_promotions = bool(data.get("has_promotions")) if isinstance(data, dict) else False
    fpo_count, product_card_count, carousel_card_count = _count_cards(cards)

    # Determine canonical
    canonical = extract_canonical(html or "", url)
    if not canonical and resolved_url and resolved_url != url:
        canonical = resolved_url
    if not canonical:
        canonical = normalize_url(url)

    # page_id
    with get_session() as session:
        existing = _find_existing(session, url)
        page_id = existing.page_id if existing else page_id_from_canonical(canonical)

    # LLM may return category/vertical — only use if not provided by caller
    extracted_category = data.get("primary_category") if isinstance(data, dict) else None
    extracted_vertical = data.get("vertical") if isinstance(data, dict) else None

    with get_session() as session:
        extract_id = _save_content_extract(
            session,
            page_id=page_id,
            url=normalize_url(url),
            html_bytes=len(html or ""),
            screenshot_bytes=len(screenshot or b""),
            data=data if isinstance(data, dict) else {"raw": str(data)},
        )
        _save_content_listings(session, page_id=page_id, extract_id=extract_id, cards=cards)
        _upsert_content_page(
            session,
            page_id=page_id,
            url=normalize_url(url),
            canonical_url=canonical,
            status_code=int(html_status or 0),
            primary_category=primary_category or extracted_category,
            vertical=vertical or extracted_vertical,
            has_promotions=has_promotions,
            fpo_count=fpo_count,
            product_card_count=product_card_count,
            carousel_card_count=carousel_card_count,
            catalogued=1,
            airtable_id=airtable_id,
            channel=channel,
            team=team,
            brand=brand,
            page_status=page_status,
            audited_verified_at=audited_verified_at,
        )
        session.commit()

    logger.info(
        "[content] Saved {} — {} cards ({} FPO, {} main products, {} carousel cards), has_promotions={}",
        url, len(cards), fpo_count, product_card_count, carousel_card_count, has_promotions,
    )

    return {
        "url": url,
        "page_id": page_id,
        "status": html_status,
        "model_used": model_used,
        "extraction_source": extraction_source,
        "cards": len(cards),
        "fpo_count": fpo_count,
        "product_card_count": product_card_count,
        "carousel_card_count": carousel_card_count,
        "has_promotions": has_promotions,
        "audited_verified_at": audited_verified_at.isoformat() if audited_verified_at else None,
    }
