"""Audit content_pages: no catalogue data, exclusion rules, and non-200 status.

Used by ``GET /content-api/admin/catalogue-gaps``.

**Has catalogue data** = finished ``content_beta_runs`` row (any engine; not
pending/running/queued/cancelled) OR a legacy ``content_page_extracts`` row.
A finished ``no_data`` run counts as data (we catalogued; page had no products).

**No catalogue data** = in ``content_pages``, not excluded, and no finished
run / legacy extract (same “true no-data” idea as the selective backfill).

**Exclusion rules** = the inventory “Exclusion rules” table
(``content_exclusion_rules``) — e.g. url contains ``/advisory-board/``,
``page_type=calculator``, ``page_type=methodology`` — with per-rule URL lists.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any, Optional

import sqlalchemy as sa
from sqlalchemy import select

from app.models.db import get_session
from app.models.tables import ContentExclusionRule, ContentPage
from app.services.exclusions import (
    AUTO_EXCLUDED_STATUS_CODES,
    _rule_matches_page,
    excluded_clause,
    exclusion_meta,
    load_rules,
)

_ACTIVE = ("pending", "running", "queued", "cancelled")


def _status_path(dialect: str, *, alias: str = "") -> str:
    col = f"{alias}.debug" if alias else "debug"
    if dialect == "mysql":
        return f"JSON_UNQUOTE(JSON_EXTRACT({col}, '$.status'))"
    return f"json_extract({col}, '$.status')"


def _page_row(p: ContentPage, rules: list[ContentExclusionRule]) -> dict[str, Any]:
    meta = exclusion_meta(p, rules)
    return {
        "url": p.url,
        "page_id": p.page_id,
        "status_code": p.status_code,
        "catalogued": int(p.catalogued or 0),
        "page_type": p.page_type,
        "vertical": p.vertical,
        "primary_category": p.primary_category,
        "excluded": bool(meta.get("excluded")),
        "exclusion_source": meta.get("source"),
        "exclusion_reason": meta.get("reason"),
    }


def _url_list(items: list[dict[str, Any]]) -> list[str]:
    return [r["url"] for r in items if r.get("url")]


def _slice(
    items: list[dict[str, Any]],
    *,
    sample_limit: int,
    include_urls: bool,
    max_urls: int,
) -> dict[str, Any]:
    """Return count + sample rows; optionally a capped URL-string list."""
    out: dict[str, Any] = {
        "count": len(items),
        "sample": items[:sample_limit],
    }
    if include_urls:
        all_urls = _url_list(items)
        capped = all_urls[:max_urls]
        out["urls"] = capped
        out["urls_truncated"] = len(all_urls) > len(capped)
        out["urls_returned"] = len(capped)
    return out


def _rule_bucket(
    rule: ContentExclusionRule,
    rows: list[dict[str, Any]],
    *,
    sample_limit: int,
    include_urls: bool,
    max_urls: int,
) -> dict[str, Any]:
    rows = sorted(rows, key=lambda r: r["url"] or "")
    return {
        "id": rule.id,
        "field": rule.field,
        "value": rule.value,
        "reason": rule.reason,
        "matches": len(rows),
        **_slice(
            rows,
            sample_limit=sample_limit,
            include_urls=include_urls,
            max_urls=max_urls,
        ),
    }


def run_catalogue_gaps(
    *,
    sample_limit: int = 50,
    include_urls: bool = False,
    max_urls: int = 5000,
) -> dict[str, Any]:
    """Summarise inventory gaps: no data / exclusion rules / excluded / non-200."""
    sample_limit = max(0, min(int(sample_limit), 500))
    max_urls = max(1, min(int(max_urls), 20000))

    with get_session() as session:
        dialect = session.bind.dialect.name
        st = _status_path(dialect, alias="")
        active_list = ", ".join(f"'{s}'" for s in _ACTIVE)
        rules = load_rules(session)

        pages = list(
            session.execute(
                select(ContentPage)
                .where(ContentPage.url.isnot(None))
                .where(ContentPage.url != "")
            ).scalars()
        )

        excl_ids = {
            int(i)
            for i in session.execute(
                select(ContentPage.id).where(excluded_clause(session, rules))
            ).scalars().all()
        }

        has_finished = {
            u
            for u in session.execute(
                sa.text(
                    f"""
                    SELECT DISTINCT url FROM content_beta_runs
                    WHERE url IS NOT NULL AND url != ''
                      AND {st} NOT IN ({active_list})
                    """
                )
            ).scalars().all()
            if u
        }

        legacy_urls = {
            u
            for u in session.execute(
                sa.text(
                    """
                    SELECT DISTINCT url FROM content_page_extracts
                    WHERE url IS NOT NULL AND url != ''
                    UNION
                    SELECT DISTINCT p.url
                    FROM content_pages p
                    INNER JOIN content_page_extracts e ON e.page_id = p.page_id
                    """
                )
            ).scalars().all()
            if u
        }

        has_data_urls = has_finished | legacy_urls

        no_data: list[dict[str, Any]] = []
        excluded_rows: list[dict[str, Any]] = []
        non_200: list[dict[str, Any]] = []
        status_counts: Counter[int] = Counter()
        excl_source_counts: Counter[Optional[str]] = Counter()
        # rule_id -> matching page rows (same match semantics as inventory UI)
        by_rule: dict[int, list[dict[str, Any]]] = defaultdict(list)

        for p in pages:
            row = _page_row(p, rules)
            code = int(p.status_code) if p.status_code is not None else None
            if code is not None and code != 200:
                non_200.append(row)
                status_counts[code] += 1

            for r in rules:
                if _rule_matches_page(p, r):
                    by_rule[int(r.id)].append(row)

            if p.id in excl_ids:
                excluded_rows.append(row)
                excl_source_counts[row.get("exclusion_source") or "unknown"] += 1
                continue

            if p.url not in has_data_urls:
                no_data.append(row)

        no_data.sort(key=lambda r: r["url"] or "")
        excluded_rows.sort(key=lambda r: r["url"] or "")
        non_200.sort(key=lambda r: (r.get("status_code") or 0, r["url"] or ""))

        rule_buckets = [
            _rule_bucket(
                r,
                by_rule.get(int(r.id), []),
                sample_limit=sample_limit,
                include_urls=include_urls,
                max_urls=max_urls,
            )
            for r in rules
        ]
        # Unique URLs matched by any exclusion rule (UI “Exclusion rules” set)
        rule_matched_urls = sorted(
            {
                row["url"]
                for rows in by_rule.values()
                for row in rows
                if row.get("url")
            }
        )
        rule_matched_rows = sorted(
            {
                row["url"]: row
                for rows in by_rule.values()
                for row in rows
                if row.get("url")
            }.values(),
            key=lambda r: r["url"] or "",
        )

        return {
            "counts": {
                "total_pages": len(pages),
                "with_catalogue_data": sum(1 for p in pages if p.url in has_data_urls),
                "no_catalogue_data": len(no_data),
                "excluded_total": len(excluded_rows),
                "excluded_by_rules": len(rule_matched_rows),
                "non_200": len(non_200),
            },
            "no_catalogue_data": _slice(
                no_data,
                sample_limit=sample_limit,
                include_urls=include_urls,
                max_urls=max_urls,
            ),
            "exclusion_rules": {
                "count": len(rules),
                "matches_total": len(rule_matched_rows),
                "rules": rule_buckets,
                "sample": rule_matched_rows[:sample_limit],
                **(
                    {
                        "urls": rule_matched_urls[:max_urls],
                        "urls_truncated": len(rule_matched_urls) > max_urls,
                        "urls_returned": min(len(rule_matched_urls), max_urls),
                    }
                    if include_urls
                    else {}
                ),
            },
            "excluded": {
                **_slice(
                    excluded_rows,
                    sample_limit=sample_limit,
                    include_urls=include_urls,
                    max_urls=max_urls,
                ),
                "by_source": dict(excl_source_counts),
                "auto_excluded_status_codes": sorted(AUTO_EXCLUDED_STATUS_CODES),
                "note": (
                    "All excluded pages: manual flag + auto dead/redirect status "
                    "+ exclusion rules. For the inventory rules list only, use "
                    "exclusion_rules."
                ),
            },
            "non_200": {
                **_slice(
                    non_200,
                    sample_limit=sample_limit,
                    include_urls=include_urls,
                    max_urls=max_urls,
                ),
                "by_status_code": {
                    str(k): v
                    for k, v in sorted(status_counts.items(), key=lambda x: x[0])
                },
            },
            "definitions": {
                "catalogue_data": (
                    "Finished content_beta_runs (any engine; status not "
                    "pending/running/queued/cancelled) OR legacy content_page_extracts. "
                    "Finished no_data counts as data."
                ),
                "no_catalogue_data": (
                    "content_pages URL that is NOT excluded and has no catalogue data."
                ),
                "exclusion_rules": (
                    "Pages matching content_exclusion_rules (same as Inventory "
                    "→ Exclusion rules UI), broken out per rule."
                ),
                "excluded": (
                    "manual content_pages.excluded, auto dead/redirect status_code, "
                    "or matching content_exclusion_rules."
                ),
                "non_200": "content_pages.status_code is set and not equal to 200.",
            },
            "note": (
                "Default returns counts + samples only. "
                "Pass include_urls=true for capped full lists (max_urls)."
            ),
        }
