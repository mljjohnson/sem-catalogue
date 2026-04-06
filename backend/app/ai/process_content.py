"""
Content catalogue extraction pipeline.

Mirrors process.py but writes to content_pages / content_page_extracts /
content_listings instead of the SEM tables.

Entry point: process_content_url(url)
"""

from __future__ import annotations

import time
from datetime import date, datetime
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import sqlalchemy as sa
from loguru import logger
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from app.ai.extract_content import extract_content_with_openai
from app.crawler.run import extract_canonical
from app.crawler.scrape import fetch_html, fetch_screenshot
from app.models.db import get_session, engine
from app.models.tables import ContentListing, ContentPage, ContentPageExtract
from app.utils.canonical import normalize_url, page_id_from_canonical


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
    catalogued: int = 1,
    # Airtable fields — only set when provided, never overwrite with None
    airtable_id: Optional[str] = None,
    channel: Optional[str] = None,
    team: Optional[str] = None,
    brand: Optional[str] = None,
    page_status: Optional[str] = None,
) -> None:
    today = date.today()
    dialect = engine.dialect.name

    insert_values = dict(
        page_id=page_id,
        url=url,
        canonical_url=canonical_url,
        status_code=status_code,
        primary_category=primary_category,
        vertical=vertical,
        has_promotions=has_promotions,
        fpo_count=fpo_count,
        product_card_count=product_card_count,
        catalogued=catalogued,
        first_seen=today,
        last_seen=today,
        airtable_id=airtable_id,
        channel=channel,
        team=team,
        brand=brand,
        page_status=page_status,
    )

    if dialect == "mysql":
        stmt = mysql_insert(ContentPage).values(**insert_values)
        stmt = stmt.on_duplicate_key_update(
            url=url,
            canonical_url=canonical_url,
            status_code=status_code,
            has_promotions=has_promotions,
            fpo_count=fpo_count,
            product_card_count=product_card_count,
            catalogued=catalogued,
            last_seen=today,
            # Only update Airtable fields when explicitly provided
            **({} if airtable_id is None else {"airtable_id": airtable_id}),
            **({} if channel is None else {"channel": channel}),
            **({} if team is None else {"team": team}),
            **({} if brand is None else {"brand": brand}),
            **({} if page_status is None else {"page_status": page_status}),
            **({} if primary_category is None else {"primary_category": primary_category}),
            **({} if vertical is None else {"vertical": vertical}),
        )
    else:
        # SQLite fallback
        stmt = sqlite_insert(ContentPage).values(**insert_values)
        stmt = stmt.on_conflict_do_update(
            index_elements=["page_id"],
            set_=dict(
                url=url,
                canonical_url=canonical_url,
                status_code=status_code,
                has_promotions=has_promotions,
                fpo_count=fpo_count,
                product_card_count=product_card_count,
                catalogued=catalogued,
                last_seen=today,
            ),
        )

    session.execute(stmt)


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
            return card.get(key) or {"url": "", "link_type": "none", "nofollow": False}

        img = _link("image_link")
        btn = _link("button_link")
        name = _link("name_link")

        listing = ContentListing(
            page_id=page_id,
            extract_id=extract_id,
            card_type=card.get("card_type", "product_card"),
            position=card.get("position"),
            is_monetised=bool(card.get("is_monetised", False)),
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
            button_link_url=btn.get("url") or None,
            button_link_type=btn.get("link_type") or "none",
            button_link_nofollow=bool(btn.get("nofollow", False)),
            name_link_url=name.get("url") or None,
            name_link_type=name.get("link_type") or "none",
            name_link_nofollow=bool(name.get("nofollow", False)),
            has_promotion=bool(card.get("has_promotion", False)),
            promotion_text=card.get("promotion_text") or None,
            created_at=datetime.utcnow(),
        )
        session.add(listing)


def _count_cards(cards: list[dict]) -> tuple[int, int]:
    """Return (fpo_count, product_card_count)."""
    fpo = sum(1 for c in cards if c.get("card_type") in ("fpo", "credit_card_fpo"))
    product = sum(1 for c in cards if c.get("card_type") in ("product_card", "llm_template_card"))
    return fpo, product


def _find_existing(session, url: str) -> Optional[ContentPage]:
    norm = normalize_url(url)
    return session.execute(
        sa.select(ContentPage)
        .where(ContentPage.url == norm)
        .order_by(ContentPage.last_seen.desc())
    ).scalars().first()


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

async def process_content_url(
    url: str,
    skip_if_exists: bool = True,
    # Optional Airtable metadata
    airtable_id: Optional[str] = None,
    channel: Optional[str] = None,
    team: Optional[str] = None,
    brand: Optional[str] = None,
    page_status: Optional[str] = None,
    vertical: Optional[str] = None,
    primary_category: Optional[str] = None,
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

    # ── Fetch HTML ─────────────────────────────────────────────────────────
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
    data = await extract_content_with_openai(url, html or "", screenshot or None)
    logger.info("[content] OpenAI done in {:.2f}s", time.perf_counter() - t0)

    cards: list[dict] = data.get("cards", []) if isinstance(data, dict) else []
    has_promotions = bool(data.get("has_promotions")) if isinstance(data, dict) else False
    fpo_count, product_card_count = _count_cards(cards)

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
            catalogued=1,
            airtable_id=airtable_id,
            channel=channel,
            team=team,
            brand=brand,
            page_status=page_status,
        )
        session.commit()

    logger.info(
        "[content] Saved {} — {} cards ({} FPO, {} product), has_promotions={}",
        url, len(cards), fpo_count, product_card_count, has_promotions,
    )

    return {
        "url": url,
        "page_id": page_id,
        "status": html_status,
        "cards": len(cards),
        "fpo_count": fpo_count,
        "product_card_count": product_card_count,
        "has_promotions": has_promotions,
    }
