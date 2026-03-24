"""
Synchronous fetch of Partner Hub list-pages (same hubs as /partner-hubs/list-pages).
Used by daily_tasks check_updated_urls without calling the FastAPI app.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Optional

import httpx

from app.config.partner_hub_mapping import convert_partner_hub_url_to_production
from app.api.partner_hubs import PARTNER_HUB_ENDPOINTS
from app.utils.safe_log import redact_partner_hub_access_in_text

logger = logging.getLogger(__name__)


def _parse_hub_date(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


def filter_partner_pages_by_since(
    pages: list[dict[str, Any]],
    since_date: datetime,
    date_field: str = "lastModifiedDate",
) -> list[dict[str, Any]]:
    """Keep pages where date_field date >= since_date (calendar day)."""
    since_only = since_date.date()
    out = []
    for p in pages:
        dt = _parse_hub_date(p.get(date_field))
        if dt and dt.date() >= since_only:
            out.append(p)
    return out


def fetch_all_partner_hub_pages_sync(
    access_token: str,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """
    GET each hub's list-pages and return combined rows with production_url set.
    On failure for a hub, logs warning and continues.
    """
    if not access_token:
        return []

    combined: list[dict[str, Any]] = []
    # Vercel often 308-redirects to trailing-slash URLs; follow or GET fails.
    with httpx.Client(timeout=timeout, follow_redirects=True) as client:
        for endpoint in PARTNER_HUB_ENDPOINTS:
            url = f"{endpoint}?access={access_token}"
            try:
                resp = client.get(url)
                resp.raise_for_status()
                data = resp.json()
                for p in data.get("pages", []):
                    original = p.get("url", "") or ""
                    combined.append(
                        {
                            "url": original,
                            "production_url": convert_partner_hub_url_to_production(original),
                            "publishedDate": p.get("publishedDate"),
                            "lastModifiedDate": p.get("lastModifiedDate"),
                            "postId": p.get("postId"),
                        }
                    )
            except Exception as e:
                logger.warning(
                    "Partner hub fetch failed %s: %s",
                    endpoint,
                    redact_partner_hub_access_in_text(str(e)),
                )
    return combined


def fetch_partner_hub_updates_for_window(
    access_token: str,
    since_yyyy_mm_dd: str,
    date_field: str = "lastModifiedDate",
    timeout: float = 120.0,
) -> list[dict[str, Any]]:
    """
    Fetch all hub pages, then filter to those with date_field on/after since_yyyy_mm_dd.
    """
    all_pages = fetch_all_partner_hub_pages_sync(access_token, timeout=timeout)
    try:
        since_dt = datetime.strptime(since_yyyy_mm_dd, "%Y-%m-%d")
    except ValueError:
        logger.error("Invalid since date: %s", since_yyyy_mm_dd)
        return []
    return filter_partner_pages_by_since(all_pages, since_dt, date_field=date_field)


def filter_partner_pages_last_modified_on_crawler_days(
    pages: list[dict[str, Any]],
    days: int,
    date_field: str = "lastModifiedDate",
) -> list[dict[str, Any]]:
    """
    Keep only pages whose lastModifiedDate falls on one of the same calendar days the
    crawler uses: yesterday, 2 days ago, ... up to `days` days ago — never today.

    This avoids overlap across daily runs (e.g. "since yesterday" including today would
    re-list the same URLs tomorrow).
    """
    if days < 1:
        return []
    today = datetime.now().date()
    target_dates = {today - timedelta(days=i + 1) for i in range(days)}
    out: list[dict[str, Any]] = []
    for p in pages:
        dt = _parse_hub_date(p.get(date_field))
        if dt and dt.date() in target_dates:
            out.append(p)
    return out
