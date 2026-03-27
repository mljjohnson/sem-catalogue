"""
Partner Hub combined list-pages API.

Fetches pages from all partner hub endpoints, converts URLs to production domains,
and returns combined results. Optional date filter for publishedDate/lastModifiedDate.
"""
import asyncio
import logging
from datetime import datetime
from typing import Any, Optional

import httpx
from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse

from app.config.partner_hub_mapping import convert_partner_hub_url_to_production
from app.core.config import settings
from app.utils.safe_log import redact_partner_hub_access_in_text

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/partner-hubs", tags=["partner-hubs"])

# Partner hub endpoints (path may vary: /api/list-pages or /l/api/list-pages)
PARTNER_HUB_ENDPOINTS = [
    "https://partners-hub-bild-sem.vercel.app/vergleiche/api/list-pages",
    "https://partners-hub-carshield-sem.vercel.app/api/list-pages",
    "https://partners-hub-casino-sem.vercel.app/api/list-pages",
    "https://partners-hub-dream-advisor-sem.vercel.app/l/api/list-pages",
    "https://partners-hub-expertise-sem.vercel.app/l/api/list-pages",
    "https://partners-hub-forbes-advisor-ca-sem.vercel.app/api/list-pages",
    "https://partners-hub-forbes-advisor-sem.vercel.app/api/list-pages",
    "https://partners-hub-forbes-advisor-uk-sem.vercel.app/api/list-pages",
    "https://partners-hub-forbes-health-com-sem.vercel.app/api/list-pages",
    "https://partners-hub-forbes-health-sem.vercel.app/api/list-pages",
    "https://partners-hub-forbes-vetted-sem.vercel.app/api/list-pages",
    "https://partners-hub-mnet-forbes-advisor-sem.vercel.app/api/list-pages",
    "https://partners-hub-mnet-forbes-health-sem.vercel.app/api/list-pages",
    "https://partners-hub-quinn-sem.vercel.app/api/list-pages",
    "https://partners-hub-rba.vercel.app/api/list-pages",
    "https://partners-hub-select-sem.vercel.app/api/list-pages",
]


def _parse_date(s: Optional[str]) -> Optional[datetime]:
    """Parse ISO date string to datetime for comparison."""
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


async def _fetch_hub_pages(
    client: httpx.AsyncClient,
    endpoint: str,
    access_token: str,
) -> list[dict[str, Any]]:
    """Fetch pages from a single partner hub endpoint."""
    url = f"{endpoint}?access={access_token}"
    try:
        resp = await client.get(url, timeout=30.0)
        resp.raise_for_status()
        data = resp.json()
        return data.get("pages", [])
    except Exception as e:
        logger.warning(
            "Failed to fetch %s: %s",
            endpoint,
            redact_partner_hub_access_in_text(str(e)),
        )
        return []


def _filter_by_date(
    pages: list[dict],
    since_date: Optional[datetime],
    date_field: str = "lastModifiedDate",
) -> list[dict]:
    """Filter pages where date_field falls on since_date's calendar day only (not on or after)."""
    if not since_date:
        return pages
    since_date_only = since_date.date()
    filtered = []
    for p in pages:
        dt = _parse_date(p.get(date_field))
        if dt and dt.date() == since_date_only:
            filtered.append(p)
    return filtered


@router.get("/list-pages")
async def list_pages_combined(
    access: Optional[str] = Query(None, description="Access token (or use PARTNERS_HUB_ACCESS_TOKEN env)"),
    since: Optional[str] = Query(
        None,
        description="Filter to pages whose date_field is on this calendar day only (YYYY-MM-DD). If omitted, returns all.",
    ),
    date_field: str = Query(
        "lastModifiedDate",
        description="Date field to filter by: publishedDate or lastModifiedDate",
    ),
):
    """
    Fetch and combine pages from all partner hub endpoints.

    - Converts partner hub URLs to production URLs (e.g. partners-hub-expertise-sem.vercel.app -> expertise.com)
    - Optional `since` filter: only pages whose date_field falls on that calendar day (YYYY-MM-DD)
    - Returns combined list with url, publishedDate, lastModifiedDate, postId, and production_url
    """
    token = access or settings.partners_hub_access_token
    if not token:
        return JSONResponse(
            status_code=400,
            content={
                "error": "Access token required. Provide ?access=TOKEN or set PARTNERS_HUB_ACCESS_TOKEN env.",
            },
        )

    since_date = None
    if since:
        try:
            since_date = datetime.strptime(since, "%Y-%m-%d")
        except ValueError:
            return JSONResponse(
                status_code=400,
                content={"error": "Invalid since date. Use YYYY-MM-DD format."},
            )

    if date_field not in ("publishedDate", "lastModifiedDate"):
        return JSONResponse(
            status_code=400,
            content={"error": "date_field must be publishedDate or lastModifiedDate"},
        )

    all_pages: list[dict[str, Any]] = []

    async with httpx.AsyncClient(follow_redirects=True) as client:
        tasks = [
            _fetch_hub_pages(client, endpoint, token)
            for endpoint in PARTNER_HUB_ENDPOINTS
        ]
        results = await asyncio.gather(*tasks)

    for page_list in results:
        for p in page_list:
            original_url = p.get("url", "")
            production_url = convert_partner_hub_url_to_production(original_url)
            page = {
                "url": original_url,
                "production_url": production_url,
                "publishedDate": p.get("publishedDate"),
                "lastModifiedDate": p.get("lastModifiedDate"),
                "postId": p.get("postId"),
            }
            all_pages.append(page)

    # Apply date filter
    if since_date:
        all_pages = _filter_by_date(all_pages, since_date, date_field)

    # Sort by lastModifiedDate descending (most recent first)
    all_pages.sort(
        key=lambda x: (_parse_date(x.get("lastModifiedDate")) or datetime.min),
        reverse=True,
    )

    return {
        "total": len(all_pages),
        "since": since,
        "date_field": date_field,
        "pages": all_pages,
    }
