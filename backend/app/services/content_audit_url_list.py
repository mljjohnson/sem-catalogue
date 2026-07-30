"""Audit an uploaded URL list against this DB's Content Catalogue inventory.

Used by ``POST /content-api/admin/audit-url-list``.

Classifies each input URL as:

  * ``usable`` — has deterministic cards (``cards_returned > 0``)
  * ``excluded`` — on ``content_pages`` but excluded (rules / dead status / flag)
  * ``in_pages_no_cards`` — on ``content_pages``, not excluded, no usable det cards
  * ``missing`` — not on ``content_pages`` at all

For excluded URLs, also breaks down **why** (manual / status / which rule).
"""
from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any

from sqlalchemy import select

from app.models.db import get_session
from app.models.tables import ContentPage
from app.services.content_catalogue_gap_sync import (
    _page_urls,
    _region_of,
    _url_in_region,
    _usable_det_urls,
    normalize_url_list,
    target_engine,
)
from app.services.exclusions import exclusion_meta, load_rules


def _exclusion_breakdown(urls: list[str], *, sample_limit: int) -> dict[str, Any]:
    """Classify excluded URLs by source (manual / status / rule) and rule reason."""
    if not urls:
        return {
            "by_source": {},
            "by_rule_reason": {},
            "sample_by_source": {},
        }

    by_source: Counter[str] = Counter()
    by_rule_reason: Counter[str] = Counter()
    samples: dict[str, list[str]] = defaultdict(list)

    with get_session() as session:
        rules = load_rules(session)
        # Chunk IN queries
        for i in range(0, len(urls), 400):
            batch = urls[i : i + 400]
            pages = session.execute(
                select(ContentPage).where(ContentPage.url.in_(batch))
            ).scalars().all()
            for page in pages:
                meta = exclusion_meta(page, rules)
                if not meta.get("excluded"):
                    continue
                src = str(meta.get("source") or "unknown")
                by_source[src] += 1
                if src == "rule":
                    reason = str(meta.get("reason") or "rule")
                    by_rule_reason[reason] += 1
                    key = f"rule:{reason}"
                else:
                    key = src
                if len(samples[key]) < sample_limit:
                    samples[key].append(page.url)

    return {
        "by_source": dict(by_source),
        "by_rule_reason": dict(by_rule_reason),
        "sample_by_source": dict(samples),
    }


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
    gap_on_pages = [u for u in not_usable if u in in_pages]

    excluded_gap: list[str] = []
    no_cards: list[str] = []
    with get_session() as session:
        rules = load_rules(session)
        excl_set: set[str] = set()
        for i in range(0, len(gap_on_pages), 400):
            batch = gap_on_pages[i : i + 400]
            pages = session.execute(
                select(ContentPage).where(ContentPage.url.in_(batch))
            ).scalars().all()
            for page in pages:
                meta = exclusion_meta(page, rules)
                if meta.get("excluded"):
                    excl_set.add(page.url)
        excluded_gap = [u for u in gap_on_pages if u in excl_set]
        no_cards = [u for u in gap_on_pages if u not in excl_set]

    excl_break = _exclusion_breakdown(excluded_gap, sample_limit=sample_limit)
    missing = [u for u in not_usable if u not in in_pages]

    # Excluded anywhere in full input (including ones that still have cards).
    all_in_pages = _page_urls(engine, urls)
    excl_any_break = _exclusion_breakdown(
        [u for u in urls if u in all_in_pages], sample_limit=min(sample_limit, 10)
    )
    excluded_anywhere = sum(excl_any_break["by_source"].values())

    by_region_gap = Counter(_region_of(u) for u in not_usable)

    def _sample(xs: list[str]) -> list[str]:
        return xs[:sample_limit]

    # Known Inventory rules (for a quick yes/no in the response).
    three_rule_keys = (
        "page_type = calculator",
        "page_type = methodology",
        "url contains '/advisory-board/'",
    )
    # Reasons are built as `page_type = Calculator` etc — match case-insensitive.
    by_reason_l = {k.lower(): v for k, v in excl_break["by_rule_reason"].items()}
    three_rules_total = 0
    three_rules_detail: dict[str, int] = {}
    for key in three_rule_keys:
        # fuzzy: calculator / methodology / advisory-board
        matched = 0
        if "calculator" in key:
            matched = sum(v for r, v in by_reason_l.items() if "calculator" in r)
        elif "methodology" in key:
            matched = sum(v for r, v in by_reason_l.items() if "methodology" in r)
        elif "advisory-board" in key:
            matched = sum(v for r, v in by_reason_l.items() if "advisory-board" in r)
        three_rules_detail[key] = matched
        three_rules_total += matched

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
            "excluded_anywhere_in_input": excluded_anywhere,
            "db_usable_total": len(usable),
        },
        "excluded_breakdown": {
            **excl_break,
            "three_inventory_rules_total": three_rules_total,
            "three_inventory_rules": three_rules_detail,
            "other_excluded": max(0, len(excluded_gap) - three_rules_total),
            "note": (
                "source=rule → Inventory Exclusion rules; "
                "source=status → auto dead/redirect (301/404/…); "
                "source=manual → content_pages.excluded flag. "
                "other_excluded = excluded gap not matched to the 3 known rules."
            ),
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
                "URL has a deterministic content_beta_runs row with cards_returned > 0."
            ),
            "excluded": (
                "On content_pages and matches Inventory exclusion (manual flag, "
                "dead/redirect status, or exclusion rules)."
            ),
            "in_pages_no_cards": "On content_pages, not excluded, but no usable det cards yet.",
            "missing_from_content_pages": "Not present in content_pages at all.",
        },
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
