"""
Parse Forbes Advisor on-page 'Audited & Verified' timestamp from raw HTML.

This is the editorial stamp shown to users (e.g. in a publish-date module or
bb-timestamp / hb-timestamp). It is not the same as og/article modified_time,
which can reflect technical or non-editorial updates.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Optional

from bs4 import BeautifulSoup

# e.g. "Mar 23, 2026, 9:22am" or "Dec 1, 2025, 3:05pm"
_FORBES_STAMP_RE = re.compile(
    r"\b([A-Za-z]{3})\s+(\d{1,2}),\s+(\d{4}),\s+(\d{1,2}):(\d{2})(am|pm)\b",
    re.IGNORECASE,
)

_DOM_SELECTORS: tuple[str, ...] = (
    '[data-testid="publish-date-root"]',
    '[class*="PublishDate-module"]',
    ".bb-timestamp",
    ".hb-timestamp",
)


def _parse_stamp_fragment(frag: str) -> Optional[datetime]:
    m = _FORBES_STAMP_RE.search(frag)
    if not m:
        return None
    s = m.group(0)
    fmt = "%b %d, %Y, %I:%M%p"
    try:
        return datetime.strptime(s, fmt)
    except ValueError:
        try:
            return datetime.strptime(s.title(), fmt)
        except ValueError:
            return None


def extract_audited_verified_from_html(html: Optional[str]) -> dict[str, Any]:
    """
    Return parsed editorial stamp if found.

    Keys: found, selector, raw_text, parsed_dt, parse_error
    """
    out: dict[str, Any] = {
        "found": False,
        "selector": None,
        "raw_text": None,
        "parsed_dt": None,
        "parse_error": None,
    }
    if not html or len(html) < 200:
        out["parse_error"] = "empty_or_short_html"
        return out

    soup = BeautifulSoup(html, "lxml")
    el = None
    for sel in _DOM_SELECTORS:
        el = soup.select_one(sel)
        if el:
            out["selector"] = sel
            break

    raw: Optional[str] = None
    if el:
        raw = el.get_text(" ", strip=True)
    else:
        # Plain <p>…Audited & Verified…</p> (no module class)
        for p in soup.find_all("p"):
            t = p.get_text(" ", strip=True)
            if "Audited" in t and "Verified" in t and _FORBES_STAMP_RE.search(t):
                el = p
                out["selector"] = "p[audited+verified]"
                raw = t
                break

    if not raw and "Audited" in html and "Verified" in html:
        m = _FORBES_STAMP_RE.search(html)
        if m:
            out["selector"] = "regex:stamp_in_html"
            raw = m.group(0)

    if not raw:
        out["parse_error"] = "audited_verified_element_not_found"
        return out

    out["raw_text"] = raw
    out["found"] = True
    dt = _parse_stamp_fragment(raw)
    if dt is None:
        out["parse_error"] = "no_date_pattern_in_audited_text"
        return out
    out["parsed_dt"] = dt
    return out
