"""
URL normalization for joining Google Ads landing-page URLs with the existing
canonical URL form used by the catalogue.

We DELEGATE to app.utils.canonical.normalize_url for the actual canonicalisation
— same trailing-slash convention, same `check=b` handling, same lowercase
scheme/host — so ads URLs end up in exactly the form pages_sem_inventory.url
already uses. This is the single source of truth for canonical URLs in the app.

The only thing we add on top is ads-specific cleanup that canonical.normalize_url
doesn't know about:

  - Strip unexpanded Google Ads ValueTrack template tokens ({ignore}, {lpurl},
    {keyword:default}, etc.) which sometimes leak into landing_page_view reports.
  - Force scheme to https (ads data occasionally returns http://; canonical
    preserves whatever scheme it receives so we override before passing it on).

Note: canonical.normalize_url already enforces `?check=b`-only param policy
(strips everything else), trailing slash on non-root paths, and host lowercase.
"""
from __future__ import annotations

import re
from typing import Optional
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

from app.utils.canonical import normalize_url as _canonical_normalize_url


# Matches unexpanded ValueTrack tokens like {ignore}, {lpurl}, {keyword:default}
_VALUETRACK_TOKEN_RE = re.compile(r"\{[a-zA-Z_][a-zA-Z0-9_:+-]*\}")


def normalize_url(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    raw = url.strip()
    if not raw:
        return None

    # Strip unexpanded ValueTrack tokens before parsing.
    raw = _VALUETRACK_TOKEN_RE.sub("", raw)

    # Some ad URLs come in without a scheme; assume https.
    if "://" not in raw:
        raw = "https://" + raw

    # Force https — ads data inconsistently uses http:// for pages that
    # are actually served over https. canonical.normalize_url preserves the
    # scheme, so we override here before passing it on.
    if raw.startswith("http://"):
        raw = "https://" + raw[len("http://") :]

    # Dedupe query params before handing off to canonical. canonical's
    # check=b detection compares the parsed value to `['b']` exactly, so
    # a duplicated `?check=b&check=b` (which Google Ads occasionally
    # produces from config copy/paste) parses as `['b', 'b']` and falls
    # out entirely. We also strip query values like `b/` → `b`.
    try:
        parts = urlsplit(raw)
    except ValueError:
        return None
    if parts.query:
        seen: set = set()
        kept: list = []
        for k, v in parse_qsl(parts.query, keep_blank_values=True):
            v = v.rstrip("/")
            key = (k.lower(), v)
            if key in seen:
                continue
            seen.add(key)
            kept.append((k, v))
        raw = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(kept, doseq=True), ""))

    result = _canonical_normalize_url(raw)
    return result or None
