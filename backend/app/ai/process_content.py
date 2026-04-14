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
from pathlib import Path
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

# Local HTML cache files smaller than this are treated as missing (same order of magnitude as fetch retry threshold).
MIN_LOCAL_HTML_CACHE_BYTES = 1000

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
    Normalize model output to match current contract:
    - llm_template_card is folded into product_card
    - only FPO variants are monetised
    - listing_section / carousel_rail_index defaults
    """
    normalised: list[dict] = []
    for card in cards:
        if not isinstance(card, dict):
            continue
        item = dict(card)
        card_type = item.get("card_type", "product_card")
        if card_type == "llm_template_card":
            card_type = "product_card"
        item["card_type"] = card_type

        network = (item.get("network") or "").strip()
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

        section = (item.get("listing_section") or "").strip().lower()
        if section not in ("main", "carousel"):
            section = "carousel" if card_type == "carousel_card" else "main"
        item["listing_section"] = section

        # Non-FPO cards in a carousel rail should be carousel_card for counts/filters.
        if section == "carousel" and card_type == "product_card":
            card_type = "carousel_card"
            item["card_type"] = card_type

        rail_raw = item.get("carousel_rail_index")
        try:
            rail_idx = int(rail_raw) if rail_raw is not None else 0
        except (TypeError, ValueError):
            rail_idx = 0
        if section == "main":
            item["carousel_rail_index"] = 0
        else:
            item["carousel_rail_index"] = rail_idx if rail_idx >= 1 else 1

        # Main FPO placement uses position 0; carousel FPOs keep per-rail positions from the model.
        if section == "main" and card_type in ("fpo", "credit_card_fpo"):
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


def _extract_main_product_cards_from_html(url: str, html: str) -> list[dict]:
    """Extract deterministic main-list product cards from product-card-widget containers."""
    if not html:
        return []
    soup = BeautifulSoup(html, "lxml")
    nodes = soup.select("[class*='product-card-widget'][data-ecom-product]")
    cards: list[dict] = []
    for idx, node in enumerate(nodes, start=1):
        raw = (node.get("data-ecom-product") or "").strip()
        item: dict[str, Any] = {}
        if raw:
            try:
                item = json.loads(raw)
            except Exception:
                item = {}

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


def _augment_main_product_cards_from_html(url: str, html: str, cards: list[dict]) -> list[dict]:
    """Backfill main product cards from HTML without cross-section ID matching."""
    extracted_main = _extract_main_product_cards_from_html(url, html)
    if not extracted_main:
        return cards

    existing_main_positions: set[int] = set()
    for c in cards:
        if c.get("card_type") != "product_card":
            continue
        if (c.get("listing_section") or "main") != "main":
            continue
        try:
            pos = int(c.get("position"))
        except (TypeError, ValueError):
            continue
        if pos >= 1:
            existing_main_positions.add(pos)

    to_add = [c for c in extracted_main if int(c.get("position") or 0) not in existing_main_positions]
    if to_add:
        logger.info(
            "[content] Backfilled {} main product cards from HTML product-card-widget blocks",
            len(to_add),
        )
    return cards + to_add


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

    # ── Fetch HTML (optional local cache: {page_id}.html written by download_content_html_cache.py) ──
    html_status: int = 0
    html: str = ""
    resolved_url: Optional[str] = None
    cache_path: Optional[Path] = None
    if html_cache_dir:
        pid = page_id_from_canonical(url)
        cache_path = Path(html_cache_dir) / f"{pid}.html"
        if cache_path.is_file() and cache_path.stat().st_size >= MIN_LOCAL_HTML_CACHE_BYTES:
            html = cache_path.read_text(encoding="utf-8", errors="ignore")
            html_status = 200
            resolved_url = url
            logger.info(
                "[content] Loaded HTML from local cache {} ({} bytes)",
                cache_path,
                len(html or ""),
            )
        else:
            if cache_path.is_file():
                logger.info(
                    "[content] Local cache too small or empty, refetching | {}",
                    cache_path,
                )
            html_status, html, resolved_url = await fetch_html(url, render_js=True)
    else:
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
    cards = _augment_main_product_cards_from_html(url, html or "", cards)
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
