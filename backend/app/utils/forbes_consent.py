"""Forbes cookie-consent gateway helpers.

Forbes fronts pages with a consent gateway at ``/consent/ketch/?toURL=<real
page>``. A client without a consent cookie gets a 302 to the gate, and the gate
itself returns 200 — so a naive check mistakes the gate for the page, and a
naive fetcher records a live page as "redirected".

Whether the gate fires is not a property of the page: it depends on where the
request appears to come from. The same URL fetched through a US proxy returns
200 while an EU proxy is bounced to the gate, so treating the bounce as a real
redirect makes cataloguing outcomes a coin flip.

Shared by the crawler fetcher and the mentions status checker.
"""
from __future__ import annotations

from typing import Optional
from urllib.parse import parse_qs, unquote, urlparse


def consent_gate_target(url: str) -> Optional[str]:
    """Return the page a consent-gate URL wraps, or None if it isn't a gate."""
    try:
        parsed = urlparse(url or "")
        if "forbes.com" not in parsed.netloc or not parsed.path.startswith("/consent"):
            return None
        query = parse_qs(parsed.query)
        wrapped = query.get("toURL") or query.get("tourl")
        if wrapped:
            return unquote(wrapped[0])
    except Exception:  # noqa: BLE001
        pass
    return None


def _compare_key(url: str) -> str:
    """Scheme/host/path key for comparing a gate's target to a requested URL."""
    parsed = urlparse(url or "")
    host = (parsed.netloc or "").lower().removeprefix("www.")
    return f"{host}{(parsed.path or '/').rstrip('/')}"


def is_consent_gate_for(gate_url: str, requested_url: str) -> bool:
    """True when ``gate_url`` is the consent gate wrapping ``requested_url``.

    Deliberately strict: only a gate pointing back at the very page we asked for
    counts. A gate wrapping some *other* URL is a genuine redirect and must stay
    visible to callers.
    """
    target = consent_gate_target(gate_url)
    if not target:
        return False
    return _compare_key(target) == _compare_key(requested_url)
