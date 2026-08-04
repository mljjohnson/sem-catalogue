from __future__ import annotations

import asyncio
from typing import List, Dict, Any, Optional
import time
from urllib.parse import urlparse

from loguru import logger
from app.core.config import settings
from app.crawler.scrape import fetch_html, fetch_screenshot
from app.ai.extract import extract_with_openai, extract_wui_product_list
from app.ai.extract_sem_deterministic import extract_sem_deterministic
from app.ai.reconcile import reconcile_one
from app.utils.item_id_extract import enrich_extract_data
from app.crawler.run import extract_canonical, extract_page_meta
from app.utils.canonical import normalize_url, page_id_from_canonical
from app.utils.mappings import map_vertical
from app.models.db import get_session
import sqlalchemy as sa
from app.models.tables import PageSEMInventory
from app.services.pages import upsert_page, save_ai_extract
from app.utils.s3_utils import ARCHIVE_ERROR, ARCHIVE_HIT, ARCHIVE_MISS


def _fetch_source_label(meta: dict) -> str:
    """Name the fetcher that produced the HTML, for page_ai_extracts.fetch_source.

    Reads the `archive_status` fetch_html writes into its `meta` dict: "skipped"
    when S3 was bypassed entirely, "hit" when the archive served the bytes,
    "miss"/"error" when it couldn't and ScrapingBee covered for it.
    """
    status = (meta or {}).get("archive_status")
    if status == ARCHIVE_HIT:
        return "s3"
    if status in (ARCHIVE_MISS, ARCHIVE_ERROR):
        return "scrapingbee_fallback"
    return "scrapingbee"


def find_existing_page_by_url(session, url: str) -> Optional[PageSEMInventory]:
    """
    Find existing page record by URL with flexible matching.
    Handles:
    - Scheme differences (http vs https)
    - Trailing slash differences
    - URL format variations
    - Preserves ?check=b distinction (CMS variants are separate URLs)
    
    This ensures that:
    - New URLs with ?check=b from Airtable sync are found correctly
    - URLs with ?check=b from crawler updates are found correctly
    - Base URLs (without ?check=b) are matched correctly
    - Existing unified_XXXXXX page_ids are preserved
    
    Returns the most recent matching record, or None if not found.
    """
    normalized_search_url = normalize_url(url)
    
    # Strategy 1: Exact normalized match
    existing = session.execute(
        sa.select(PageSEMInventory)
        .where(PageSEMInventory.url == normalized_search_url)
        .order_by(PageSEMInventory.last_seen.desc())
    ).scalars().first()
    
    if existing:
        return existing
    
    # Strategy 2: Try scheme variant (http ↔ https)
    scheme_variant = url.replace('https://', 'http://') if url.startswith('https://') else url.replace('http://', 'https://')
    existing = session.execute(
        sa.select(PageSEMInventory)
        .where(PageSEMInventory.url == normalize_url(scheme_variant))
        .order_by(PageSEMInventory.last_seen.desc())
    ).scalars().first()
    
    if existing:
        return existing
    
    # Strategy 3: Search by path/query pattern and normalize in Python
    # This handles cases where stored URL format differs but represents the same page
    # IMPORTANT: This preserves ?check=b distinction - URLs with and without ?check=b
    # are treated as different URLs (which is correct for CMS variants)
    parsed = urlparse(url)
    path_query = f"{parsed.path.rstrip('/')}{('?' + parsed.query) if parsed.query else ''}"
    
    # Search for URLs containing the same path/query
    candidates = session.execute(
        sa.select(PageSEMInventory)
        .where(sa.or_(
            PageSEMInventory.url.like(f'%{path_query}'),
            PageSEMInventory.url.like(f'%{path_query.rstrip("/")}'),
        ))
        .order_by(PageSEMInventory.last_seen.desc())
    ).scalars().all()
    
    # Find the first candidate that normalizes to the same value
    # This ensures ?check=b variants are matched correctly (they normalize differently)
    for candidate in candidates:
        if normalize_url(candidate.url) == normalized_search_url:
            return candidate
    
    return None


async def process_url(
    url: str,
    skip_if_exists: bool = True,
    record_id: int = None,
    engine: Optional[str] = None,
) -> Dict[str, Any]:
    """Full SEM cataloguing pipeline for one URL.

    engine: "llm" (OpenAI, original behaviour), "deterministic" (pure-DOM,
    no OpenAI call, no screenshot fetch), or "auto" (deterministic first,
    LLM fallback when deterministic finds zero listings). Defaults to
    settings.sem_extract_engine (env SEM_EXTRACT_ENGINE, default "llm").
    """
    # Parse record_id from URL if it's in format "id|url"
    if "|" in url:
        parts = url.split("|", 1)
        record_id = int(parts[0])
        url = parts[1]
    
    url = url.strip().strip('"').strip("'")
    if not url.startswith("http://") and not url.startswith("https://"):
        url = "https://" + url
    
    # Normalize URL EARLY to strip tracking params and standardize format
    url = normalize_url(url)

    # Validate absolute URL (must have host)
    parsed = urlparse(url)
    if not parsed.netloc:
        logger.warning("Skipping relative/malformed URL without host: {}", url)
        return {"url": url, "skipped": True, "status": 0, "error": "Relative or malformed URL (no host)"}

    logger.info("Working on {} (record_id={})", url, record_id)
    # Skip if already present by url match (only if no specific record_id)
    if skip_if_exists and not record_id:
        with get_session() as session:
            existing = session.execute(
                sa.select(PageSEMInventory).where(PageSEMInventory.url == normalize_url(url))
            ).scalars().first()
        if existing:
            logger.info("Skipping existing page {}", url)
            return {"url": url, "skipped": True}
    logger.info("Getting HTML for {}", url)
    # SEM catalogues from the live page, not the S3 archive. The archive is
    # refreshed by a separate crawl and ran months behind on some URLs, so it
    # catalogued products that had since been retired or hidden.
    live_only = bool(settings.sem_fetch_live_only)
    fetch_meta: dict = {}
    html_status, html, resolved_url = await fetch_html(
        url, render_js=True, force_live=live_only, meta=fetch_meta
    )
    
    logger.info(f"🔍 DEBUG: First fetch returned html_status={html_status} (type={type(html_status).__name__}), html_len={len(html or '')}")
    
    # 599 = Network/ScrapingBee error (see scrape.py)
    if html_status == 599:
        logger.error("❌ FETCH FAILED for {} - Network/ScrapingBee error, cannot proceed with cataloguing", url)
        raise RuntimeError(f"Failed to fetch HTML for {url}: Network/ScrapingBee error (status 599)")
    
    if html_status >= 400 or len(html or "") < 1000:
        fetch_meta2: dict = {}
        html_status2, html2, resolved_url2 = await fetch_html(
            url, render_js=False, force_live=live_only, meta=fetch_meta2
        )
        logger.info(f"🔍 DEBUG: Second fetch returned html_status2={html_status2} (type={type(html_status2).__name__}), html2_len={len(html2 or '')}")
        if html_status2 == 599:
            logger.error("❌ FETCH FAILED for {} - Network/ScrapingBee error on retry, cannot proceed", url)
            raise RuntimeError(f"Failed to fetch HTML for {url}: Network/ScrapingBee error on retry (status 599)")
        if html_status2 < 400 and len(html2 or "") > len(html or ""):
            logger.info(f"🔍 DEBUG: Using second fetch results (html_status2={html_status2} < 400 and len > first fetch)")
            html_status, html, resolved_url = html_status2, html2, resolved_url2
            fetch_meta = fetch_meta2
        else:
            logger.info(f"🔍 DEBUG: Keeping first fetch results (html_status2={html_status2}, condition not met)")
    
    # CRITICAL: Final check - if we still have 599 after both attempts, STOP
    if html_status == 599:
        logger.error("❌ BOTH FETCH ATTEMPTS FAILED for {} - Network/ScrapingBee error (status 599), cannot proceed", url)
        raise RuntimeError(f"Failed to fetch HTML for {url}: All fetch attempts returned 599 (network error)")
    
    fetch_source = _fetch_source_label(fetch_meta)
    logger.info(
        "HTML fetched for {} status={} resolved={} bytes={} source={}",
        url, html_status, resolved_url or url, len(html or ""), fetch_source,
    )

    # If 301/302 redirect, check if resolved URL normalizes to the same as requested
    if int(html_status or 0) in [301, 302, 303, 307, 308]:
        norm_req = normalize_url(url)
        norm_res = normalize_url(resolved_url) if resolved_url else None
        if norm_res and norm_res == norm_req:
            logger.info("Redirect resolves to same canonical ({}). Continuing processing as 200.", norm_req)
            html_status = 200
        else:
            canonical = resolved_url or norm_req
            # Look up existing page_id by URL first to avoid creating duplicates
            with get_session() as session:
                existing = find_existing_page_by_url(session, norm_req)
                page_id = existing.page_id if existing else page_id_from_canonical(canonical)
            _, template = extract_page_meta(html or "")
            with get_session() as session:
                upsert_page(
                    session,
                    page_id=page_id,
                    url=norm_req,
                    canonical_url=canonical,
                    status_code=html_status,
                    template_type=template,
                    has_coupons=False,
                    has_promotions=False,
                    brand_list=[],
                    brand_positions=None,
                    product_list=[],
                    product_positions=None,
                    record_id=record_id,
                )
                session.commit()
            logger.info("Upserted {} redirect for {} -> {}", html_status, url, canonical)
            return {"url": url, "status": html_status, "skipped": True, "redirect": canonical}

    # If 404, upsert status and exit early (no screenshot/LLM)
    if int(html_status or 0) == 404:
        # Use resolved URL from ScrapingBee, or extract canonical from HTML, or fall back to original URL
        canonical = resolved_url or extract_canonical(html or "", url) or normalize_url(url)
        # Look up existing page_id by URL first to avoid creating duplicates
        with get_session() as session:
            existing = find_existing_page_by_url(session, url)
            page_id = existing.page_id if existing else page_id_from_canonical(canonical)
            
        _, template = extract_page_meta(html or "")
        with get_session() as session:
            upsert_page(
                session,
                page_id=page_id,
                url=normalize_url(url),
                canonical_url=canonical,
                status_code=404,
                # Don't set category/vertical - Airtable owns that data
                template_type=template,
                has_coupons=False,
                has_promotions=False,
                brand_list=[],
                brand_positions=None,
                product_list=[],
                product_positions=None,
                record_id=record_id,
            )
            session.commit()
        logger.info("Upserted 404 for {}", url)
        return {"url": url, "status": 404, "skipped": True}

    # ── Extraction engine selection ──────────────────────────────────────────
    # "llm" (default): screenshot + OpenAI, original behaviour.
    # "deterministic": pure-DOM extraction — no screenshot, no OpenAI.
    # "auto": deterministic first; if it finds ZERO listings (typical for
    # non-Forbes/partner markup with no data-ecom-product nodes) fall back to
    # the LLM so coverage doesn't regress.
    engine = (engine or settings.sem_extract_engine or "llm").strip().lower()
    if engine not in ("llm", "deterministic", "auto"):
        logger.warning("Unknown SEM extract engine '{}' — falling back to 'llm'", engine)
        engine = "llm"

    data: Dict[str, Any] | None = None
    screenshot = b""

    if engine in ("deterministic", "auto"):
        logger.info("Running deterministic SEM extraction for {}", url)
        t_det_start = time.perf_counter()
        try:
            data = await extract_sem_deterministic(url, html or "")
        except Exception as e:
            logger.error(
                "Deterministic extraction failed for {} after {:.2f}s: {}",
                url, (time.perf_counter() - t_det_start), e,
            )
            if engine == "deterministic":
                # Strict mode: do NOT write anything to the database
                raise
            data = None  # auto: fall through to the LLM
        else:
            logger.info(
                "Deterministic extraction done for {} in {:.2f}s listings={}",
                url, (time.perf_counter() - t_det_start), len(data.get("listings") or []),
            )
            if engine == "auto" and not data.get("listings"):
                logger.info(
                    "Deterministic engine found no listings for {} — falling back to LLM",
                    url,
                )
                data = None

    if data is None:
        # SEM landing pages render their products from a <wui-product-list-N>
        # widget whose `list=` attribute holds the exact, ranked product list
        # (item_id, brand, affiliate URL, hideProduct). When present we feed that
        # straight to the LLM as the authoritative source and skip the screenshot
        # entirely — the structured list is complete and the screenshot only added
        # mobile/render noise. Pages without the widget fall back to the original
        # screenshot + HTML extraction.
        wui_list = extract_wui_product_list(html or "")
        screenshot = b""
        if wui_list:
            logger.info("wui-product-list found for {} ({} slots) — LLM from structured list, no screenshot", url, len(wui_list))
        else:
            logger.info("No wui-product-list for {} — getting screenshot for LLM fallback", url)
            try:
                # Same live-only rule as the HTML fetch above: the screenshot path
                # would otherwise read the archive to render locally, which both
                # reintroduces stale HTML and costs an S3 round trip per URL.
                screenshot = await fetch_screenshot(url, render_js=True, force_live=live_only)
            except Exception:
                screenshot = b""
            logger.info("Screenshot {} for {} bytes={}", "succeeded" if screenshot else "failed", url, len(screenshot or b""))

        logger.info("Sending {} to OpenAI", url)
        t_ai_start = time.perf_counter()
        try:
            data = await extract_with_openai(url, html or "", screenshot or None, product_list=wui_list)
        except Exception as e:
            t_ai_end = time.perf_counter()
            logger.error("OpenAI extraction failed for {} after {:.2f}s: {}", url, (t_ai_end - t_ai_start), e)
            # Do NOT write anything to the database if extraction fails
            raise
        t_ai_end = time.perf_counter()
        logger.info("OpenAI response received for {} in {:.2f}s", url, (t_ai_end - t_ai_start))

        # Enrich listings and other_promotions with item_id from full HTML scan.
        # (Deterministic extracts already carry exact item_ids from the DOM.)
        if isinstance(data, dict):
            data = enrich_extract_data(html or "", data)
            # The LLM owns active/hidden on these pages. enrich_extract_data
            # re-tags `hidden` deterministically from the hideProduct payload;
            # for any listing the LLM classified (has `active`), the LLM's call
            # is the final word so re-assert it after enrichment.
            for listing in data.get("listings") or []:
                if isinstance(listing, dict) and "active" in listing:
                    listing["hidden"] = not bool(listing.get("active", True))

    merged = reconcile_one(data if isinstance(data, dict) else {})
    logger.info("Merged signals for {} has_promotions={} brands={} products={}", url, merged.get("has_promotions"), len(merged.get("brand_list", [])), len(merged.get("product_list", [])))

    # Determine canonical URL:
    # 1. For redirects (301/302): Use resolved_url from ScrapingBee
    # 2. For 200s: Extract canonical from HTML <link rel="canonical"> tag
    # 3. Fallback: Use the original URL
    if html_status in [301, 302, 303, 307, 308] and resolved_url:
        # Redirect - use the resolved URL
        canonical = resolved_url
    else:
        # 200 or other - check HTML for canonical tag first, then use resolved_url if different
        canonical = extract_canonical(html or "", url)
        if not canonical and resolved_url and resolved_url != url:
            # No canonical tag but ScrapingBee resolved to different URL
            canonical = resolved_url
        if not canonical:
            canonical = normalize_url(url)
    
    # CRITICAL: Look up existing page_id by URL first to avoid creating duplicates
    # This handles both base URLs and CMS variants (?check=b) correctly
    # Uses flexible matching to find records regardless of URL format differences
    with get_session() as session:
        existing = find_existing_page_by_url(session, url)
        page_id = existing.page_id if existing else page_id_from_canonical(canonical)
        
    primary_category, template = extract_page_meta(html or "")

    with get_session() as session:
        # save raw extraction
        save_ai_extract(
            session,
            page_id=page_id,
            url=normalize_url(url),
            html_bytes=len(html or ""),
            screenshot_bytes=len(screenshot or b""),
            data=data if isinstance(data, dict) else {"raw": str(data)},
            fetch_source=fetch_source,
        )

        # IMPORTANT: Category/vertical are ONLY set by Airtable sync
        # The cataloguer NEVER updates these fields - Airtable is the source of truth
        # If a URL is not in Airtable (airtable_id = NULL), category/vertical stay NULL
        
        # Prepare upsert arguments - NEVER include category/vertical
        upsert_args = {
            "session": session,
            "page_id": page_id,
            "url": normalize_url(url),
            "canonical_url": canonical,
            "status_code": int(html_status or 0),
            "template_type": template,
            "has_coupons": bool(data.get("has_coupons")) if isinstance(data, dict) else False,
            "has_promotions": bool(merged.get("has_promotions")),
            "brand_list": merged.get("brand_list", []),
            "brand_positions": merged.get("brand_positions"),
            "product_list": merged.get("product_list", []),
            "product_positions": merged.get("product_positions"),
        }
            
        # upsert page with merged flags/brands
        upsert_page(**upsert_args, record_id=record_id)
        session.commit()
    logger.info("Upserted {} has_promotions={} brands={}", url, bool(merged.get("has_promotions")), len(merged.get("brand_list", [])))

    return {
        "url": url,
        "page_id": page_id,
        "has_promotions": bool(merged.get("has_promotions")),
        "brands": merged.get("brand_list", []),
    }


