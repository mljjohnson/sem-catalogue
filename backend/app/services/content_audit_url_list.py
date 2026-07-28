"""Audit an uploaded URL list against this DB's Content Catalogue inventory.

Used by ``POST /content-api/admin/audit-url-list``.

Classifies each input URL as:

  * ``usable`` — has deterministic cards (``cards_returned > 0``) — what the
    Content Catalogue UI counts
  * ``excluded`` — on ``content_pages`` but excluded (rules / dead status / flag)
  * ``in_pages_no_cards`` — on ``content_pages``, not excluded, no usable det cards
  * ``missing`` — not on ``content_pages`` at all
"""
from __future__ import annotations

from collections import Counter
from typing import Any, Optional

from app.services.content_catalogue_gap_sync import (
    _excluded_urls,
    _page_urls,
    _region_of,
    _url_in_region,
    _usable_det_urls,
    normalize_url_list,
    target_engine,
)


def audit_url_list(
    urls: list[str],
    *,
    region: str = "all",
    sample_limit: int = 30,
    include_urls: bool = False,
    max_urls: int = 20000,
) -> dict[str, Any]:
    """Compare an external URL list (e.g. JO CCAT export) to this DB."""
    sample_limit = max(0, min(int(sample_limit), 200))
    max_urls = max(1, min(int(max_urls), 20000))
    region = (region or "all").strip().lower()
    if region not in ("all", "us", "uk", "ca", "au"):
        region = "all"

    urls = normalize_url_list(urls)
    by_region_input = Counter(_region_of(u) for u in urls)
    if region != "all":
        urls = [u for u in urls if _url_in_region(u, region)]

    engine = target_engine()
    usable = _usable_det_urls(engine)
    in_usable = [u for u in urls if u in usable]
    not_usable = [u for u in urls if u not in usable]

    in_pages = _page_urls(engine, not_usable)
    excluded = _excluded_urls([u for u in not_usable if u in in_pages])
    # Also: input URLs that are usable but would be hidden by exclusion if we
    # re-check pages (UI applies exclusions on list). Check all input in pages.
    all_in_pages = _page_urls(engine, urls)
    excluded_any = _excluded_urls([u for u in urls if u in all_in_pages])

    missing = [u for u in not_usable if u not in in_pages]
    no_cards = [u for u in not_usable if u in in_pages and u not in excluded]
    excluded_gap = [u for u in not_usable if u in excluded]

    by_region_gap = Counter(_region_of(u) for u in not_usable)

    def _sample(xs: list[str]) -> list[str]:
        return xs[:sample_limit]

    out: dict[str, Any] = {
        "region": region,
        "counts": {
            "input_urls": len(urls) if region != "all" else sum(by_region_input.values()),
            "input_after_region_filter": len(urls),
            "usable_in_catalogue": len(in_usable),
            "not_in_catalogue_ui": len(not_usable),
            "excluded": len(excluded_gap),
            "in_pages_no_cards": len(no_cards),
            "missing_from_content_pages": len(missing),
            "excluded_anywhere_in_input": len(excluded_any),
            "db_usable_total": len(usable),
        },
        "input_by_region": {
            k: by_region_input[k] for k in ("us", "uk", "ca", "au") if by_region_input.get(k)
        },
        "gap_by_region": {
            k: by_region_gap[k] for k in ("us", "uk", "ca", "au") if by_region_gap.get(k)
        },
        "sample": {
            "excluded": _sample(excluded_gap),
            "in_pages_no_cards": _sample(no_cards),
            "missing_from_content_pages": _sample(missing),
        },
        "definitions": {
            "usable_in_catalogue": (
                "URL has a deterministic content_beta_runs row with cards_returned > 0 "
                "(matches Content Catalogue page list before client pagination)."
            ),
            "excluded": (
                "On content_pages and matches Inventory exclusion (manual flag, "
                "dead/redirect status, or exclusion rules e.g. calculator)."
            ),
            "in_pages_no_cards": "On content_pages, not excluded, but no usable det cards yet.",
            "missing_from_content_pages": "Not present in content_pages at all.",
        },
        "note": (
            "JO CCAT status=200 is often multi-region. UI default region=US explains "
            "most of a 16k vs 14k gap before exclusions."
        ),
    }

    if include_urls:
        out["urls"] = {
            "excluded": excluded_gap[:max_urls],
            "in_pages_no_cards": no_cards[:max_urls],
            "missing_from_content_pages": missing[:max_urls],
        }
        out["urls_truncated"] = {
            "excluded": len(excluded_gap) > max_urls,
            "in_pages_no_cards": len(no_cards) > max_urls,
            "missing_from_content_pages": len(missing) > max_urls,
        }

    return out
