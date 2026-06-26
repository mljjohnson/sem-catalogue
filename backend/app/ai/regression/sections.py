"""Website-section identity for the regression harness.

Two related but distinct ideas live here:

1. **Section** — the *fine* forbes.com area a page lives in: `banking`,
   `taxes`, `credit-cards`, `health`, … Derived from the URL path. This is the
   **unit of isolation**: fixtures, regression scores, and prompt addenda all
   roll up to a section, so a fix to `banking` can be verified not to break
   `taxes`.

2. **Vertical** — the *coarse* Airtable grouping a section belongs to:
   Finserv, Health, Home, Insurance, SMB, Growth, … Multiple fine sections roll
   up to one vertical (banking, taxes, credit-cards, personal-loans → finserv).

Why keep both? The vertical is the **kinship / inheritance hint**. When we
start tuning a brand-new section (say `taxes`) we don't cold-start from BASE or
borrow from an unrelated section like `health` — we warm-start from the closest
already-tuned *sibling in the same vertical* (`banking`, also Finserv) and
refine from there. Same-vertical pages share layout and product conventions, so
the sibling's addendum is a far better starting point than a generic one.

`section_for()` is the isolation key. `vertical_for()` is the kinship key used
when picking a sibling to inherit an addendum from.
"""
from __future__ import annotations

from typing import Optional
from urllib.parse import urlparse

_REGION_TOKENS = {"uk", "ca", "au"}
# Landing-page prefixes: `/advisor/l/<slug>` and `/advisor/in/<slug>` carry no
# section in the URL (the slug is the article), so we fall back to the vertical.
_LANDING_PREFIXES = {"l", "in"}


def section_for(url: Optional[str], vertical: Optional[str] = None) -> str:
    """Return the fine section slug for a URL (e.g. "banking", "credit-cards").

    This is the unit of isolation. Strategy: first meaningful path segment after
    `/advisor/`, skipping region and structural tokens. Falls back to a
    slugified vertical, then "unknown".
    """
    path_section = _section_from_url(url)
    if path_section:
        return path_section
    if vertical and vertical.strip():
        return _slug(vertical)
    return "unknown"


def vertical_for(vertical: Optional[str], url: Optional[str] = None) -> str:
    """Return the coarse vertical slug for kinship (e.g. "finserv", "health").

    The Airtable vertical wins; if it's missing we fall back to the fine section
    (so a section is at worst its own kin), then "unknown". Use this to find
    sibling sections to inherit a prompt addendum from when bootstrapping a new
    section.
    """
    if vertical and vertical.strip():
        return _slug(vertical)
    path_section = _section_from_url(url)
    if path_section:
        return path_section
    return "unknown"


def _section_from_url(url: Optional[str]) -> str:
    if not url:
        return ""
    try:
        path = urlparse(url).path
    except Exception:  # noqa: BLE001
        path = url
    segments = [s for s in path.lower().split("/") if s]
    # Section is the first segment after "advisor" (or the path start if there
    # is no "advisor"), skipping any leading region tokens.
    if "advisor" in segments:
        rest = segments[segments.index("advisor") + 1:]
    else:
        rest = segments
    i = 0
    while i < len(rest) and rest[i] in _REGION_TOKENS:
        i += 1
    if i >= len(rest):
        return ""
    seg = rest[i]
    # A landing prefix means the next segment is an article slug, not a
    # section — signal "no URL section" so the caller falls back to vertical.
    if seg in _LANDING_PREFIXES:
        return ""
    return seg


def _slug(s: str) -> str:
    return "-".join(s.strip().lower().split())
