"""URL pruning: manual exclusion flags + reusable exclusion rules.

A content page is "excluded" (the human doesn't want it catalogued/healed or
cluttering the workspace) when ANY of:

  * its ``content_pages.excluded`` flag is set (a per-URL manual block), or
  * it matches an active ``ContentExclusionRule`` (a whole-bucket block, e.g.
    every ``page_type = "Calculator"`` page), or
  * its Airtable crawl ``status_code`` is a dead/redirect status we never
    catalogue (see ``AUTO_EXCLUDED_STATUS_CODES``) — built in, not a rule.

Rules (and the built-in status filter) are applied DYNAMICALLY (not materialised
onto rows) so that a freshly Airtable-synced URL is auto-excluded with no
backfill step.

This module centralises that logic so the workspace listing, the inventory
views, and the cataloguing/heal selection all agree on what's excluded.
"""
from __future__ import annotations

from typing import Any, Dict, Iterable, List, Optional

from sqlalchemy import and_, func, not_, or_, select

from app.models.tables import ContentExclusionRule, ContentPage

# The ContentPage attributes a rule may match on. Kept as a allowlist so a bad
# `field` value can never turn into an arbitrary column reference.
#   * url            -> case-insensitive "contains" (substring) match — for
#                       pattern-blocking, e.g. value "/calculator/" blocks every
#                       URL containing that path segment.
#   * everything else -> exact match.
RULE_FIELDS: tuple[str, ...] = ("url", "page_type", "vertical", "primary_category", "status_code")


def _escape_like(value: str) -> str:
    """Escape SQL LIKE wildcards so a url-contains rule matches literally."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _rule_default_reason(field: str, value: str) -> str:
    if field == "url":
        return f"url contains '{value}'"
    return f"{field} = {value}"

# HTTP statuses we NEVER catalogue, regardless of any rule. Sourced from
# Airtable's "Status Code (from Crawl)" lookup (final hop) at sync time — see
# app/services/content_airtable.py. A page that redirects (3xx) has no content
# of its own to catalogue; 404/410 are dead. RETIRED pages are coerced to 301
# at sync, so 3xx covers them too. 403 is deliberately excluded from this set:
# it's usually a transient bot block, not a dead URL. Built in (not a rule) so
# it can't be accidentally deleted and auto-applies to every future sync.
AUTO_EXCLUDED_STATUS_CODES: frozenset[int] = frozenset({301, 302, 303, 307, 308, 404, 410})

# Status used when retiring phased-out ``?check=b`` CMS variants (one-shot admin).
# Already in AUTO_EXCLUDED_STATUS_CODES — content catalogue / workspace skip them;
# SEM list/export should too once status is set.
RETIRED_CHECK_B_STATUS: int = 410


def is_check_b_url(url: Optional[str]) -> bool:
    """True for CMS variant URLs (``?check=b`` / ``&check=b``)."""
    if not url:
        return False
    return "check=b" in str(url).lower()


def is_dead_status(status_code: Optional[int]) -> bool:
    """True for redirect/dead crawl statuses we never treat as live inventory."""
    try:
        return int(status_code) in AUTO_EXCLUDED_STATUS_CODES  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False


def dead_status_sql_tuple() -> tuple[int, ...]:
    """Ordered tuple for ``status_code NOT IN :codes`` bindparams."""
    return tuple(sorted(AUTO_EXCLUDED_STATUS_CODES))


def _status_reason(code: Optional[int]) -> str:
    if code in (301, 302, 303, 307, 308):
        return f"{code} redirect — auto-skipped (no content to catalogue)"
    if code in (404, 410):
        return f"{code} dead page — auto-skipped"
    return "dead/redirect status — auto-skipped"


def load_rules(session) -> List[ContentExclusionRule]:
    return list(session.execute(select(ContentExclusionRule)).scalars())


def _rule_clause(rules: Iterable[ContentExclusionRule]):
    """A SQLAlchemy OR clause that is true for any page matching any rule.

    status_code is stored as int on the page but as text on the rule, so it's
    compared via cast-to-string for dialect-portability.
    """
    clauses = []
    for r in rules:
        if r.field not in RULE_FIELDS:
            continue
        col = getattr(ContentPage, r.field)
        if r.field == "status_code":
            # value like "301" / "403"; tolerate non-numeric gracefully.
            try:
                clauses.append(col == int(r.value))
            except (TypeError, ValueError):
                continue
        elif r.field == "url":
            # Substring match, case-insensitive; LIKE wildcards in the value are
            # escaped so the pattern is treated literally.
            clauses.append(col.ilike(f"%{_escape_like(r.value)}%", escape="\\"))
        else:
            # Exact match, case-insensitive — done explicitly via lower() so the
            # behaviour is identical on SQLite (dev) and MySQL (prod) regardless
            # of column collation. A rule typed "calculator" must match
            # page_type "Calculator".
            clauses.append(func.lower(col) == r.value.lower())
    if not clauses:
        return None
    return or_(*clauses)


def _status_clause():
    """TRUE for pages whose Airtable crawl status is a dead/redirect code."""
    return ContentPage.status_code.in_(tuple(AUTO_EXCLUDED_STATUS_CODES))


def excluded_clause(session, rules: Optional[Iterable[ContentExclusionRule]] = None):
    """SQLAlchemy predicate that is TRUE for excluded pages.

    Excluded == manual flag OR dead/redirect status OR any matching rule.
    """
    if rules is None:
        rules = load_rules(session)
    parts = [ContentPage.excluded.is_(True), _status_clause()]
    rc = _rule_clause(rules)
    if rc is not None:
        parts.append(rc)
    return or_(*parts)


def apply_not_excluded(query, session, rules: Optional[Iterable[ContentExclusionRule]] = None):
    """Add a WHERE that drops excluded pages from a ContentPage query."""
    return query.where(not_(excluded_clause(session, rules)))


def _rule_matches_page(page: ContentPage, rule: ContentExclusionRule) -> bool:
    """In-Python equivalent of one rule's SQL clause (mirrors _rule_clause)."""
    if rule.field not in RULE_FIELDS:
        return False
    val = getattr(page, rule.field, None)
    if rule.field == "status_code":
        try:
            return val == int(rule.value)
        except (TypeError, ValueError):
            return False
    if rule.field == "url":
        return val is not None and rule.value.lower() in str(val).lower()
    # Exact match, case-insensitive (mirrors the func.lower() SQL clause).
    return val is not None and str(val).lower() == rule.value.lower()


def is_excluded(page: ContentPage, rules: Iterable[ContentExclusionRule]) -> bool:
    """In-Python check for a single loaded page (mirrors excluded_clause)."""
    if page.excluded:
        return True
    if page.status_code in AUTO_EXCLUDED_STATUS_CODES:
        return True
    return any(_rule_matches_page(page, r) for r in rules)


def fields_match_exclusion(
    *,
    url: Optional[str] = None,
    page_type: Optional[str] = None,
    vertical: Optional[str] = None,
    primary_category: Optional[str] = None,
    status_code: Optional[int] = None,
    excluded: bool = False,
    rules: Iterable[ContentExclusionRule],
    check_auto_status: bool = True,
) -> bool:
    """True if raw fields would be excluded (Airtable sync / pre-insert checks).

    Same rules as ``is_excluded``, without needing a persisted ``ContentPage``.
    """
    from types import SimpleNamespace

    if excluded:
        return True
    if check_auto_status and status_code in AUTO_EXCLUDED_STATUS_CODES:
        return True
    page = SimpleNamespace(
        excluded=False,
        excluded_reason=None,
        url=url,
        page_type=page_type,
        vertical=vertical,
        primary_category=primary_category,
        status_code=status_code,
    )
    return any(_rule_matches_page(page, r) for r in rules)


def exclusion_meta(page: ContentPage, rules: Iterable[ContentExclusionRule]) -> Dict[str, Any]:
    """Why a page is excluded, for the UI: source + reason (or not excluded)."""
    if page.excluded:
        return {"excluded": True, "source": "manual", "reason": page.excluded_reason}
    if page.status_code in AUTO_EXCLUDED_STATUS_CODES:
        return {"excluded": True, "source": "status", "reason": _status_reason(page.status_code)}
    for r in rules:
        if _rule_matches_page(page, r):
            return {
                "excluded": True,
                "source": "rule",
                "rule_id": r.id,
                "reason": r.reason or _rule_default_reason(r.field, r.value),
            }
    return {"excluded": False, "source": None, "reason": None}


def excluded_urls(session) -> set[str]:
    """All URLs currently excluded (flag, dead status, or rule) — for fast filtering."""
    rules = load_rules(session)
    rows = session.execute(
        select(ContentPage.url).where(excluded_clause(session, rules))
    ).all()
    return {u for (u,) in rows if u}
