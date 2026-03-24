"""Redact secrets from strings before logging (URLs, error messages)."""
from __future__ import annotations

import re


def redact_partner_hub_access_in_text(text: str) -> str:
    """
    Remove Partner Hub query token from URLs embedded in log text
    (?access=... or &access=...).
    """
    if not text or not isinstance(text, str):
        return text if text is None else str(text)
    return re.sub(r"([?&]access=)([^&\s'\"<>]+)", r"\1***", text, flags=re.IGNORECASE)


def redact_crawler_auth_in_text(text: str) -> str:
    """Redact Authorization / Bearer tokens if they appear in error strings."""
    if not text or not isinstance(text, str):
        return text if text is None else str(text)
    out = re.sub(
        r"(Authorization['\"]?\s*[:=]\s*['\"]?Bearer\s+)([^\s'\"]+)",
        r"\1***",
        text,
        flags=re.IGNORECASE,
    )
    out = re.sub(r"(Bearer\s+)([A-Za-z0-9._\-]{8,})", r"\1***", out)
    return out
