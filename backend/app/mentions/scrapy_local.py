"""Run the innovate-scrapy organic extraction engine in-process.

Why local: the hosted Scrapy staging endpoint sits behind the staging host's
basic-auth wall (see memory.md 2026-07-09), and the engine itself is pure
BeautifulSoup — no network, no DB. So for dev we import it straight from a
local clone and feed it HTML fetched via our own S3-first fetch_html stack.

The clone location is configurable via SCRAPY_LOCAL_PATH (defaults to
~/projects/innovate-scrapy/server). Swapping this module for an HTTP client
against POST /scrapy-api/public/v2/page-content is a drop-in change later —
both produce the same structured_content block list.
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
import types
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

_DEFAULT_PATH = os.path.expanduser("~/projects/innovate-scrapy/server")

_engine = None  # cached ContentExtractorEngine instance
_load_error: Optional[str] = None


def _stub_scrapingbee() -> None:
    """organic/__init__ imports S3ScraperService → scrapingbee, which isn't in
    our venv (we never use their fetch path). Stub it so the import succeeds."""
    try:
        import scrapingbee  # noqa: F401
        return
    except ImportError:
        pass
    stub = types.ModuleType("scrapingbee")

    class _StubClient:  # pragma: no cover - never instantiated
        def __init__(self, *a: Any, **k: Any) -> None:
            raise RuntimeError("scrapingbee stub — Scrapy's fetch path is not used; we fetch HTML ourselves")

    stub.ScrapingBeeClient = _StubClient
    sys.modules["scrapingbee"] = stub


def _load_engine():
    """Import ContentExtractorEngine from the local innovate-scrapy clone."""
    global _engine, _load_error
    if _engine is not None:
        return _engine
    if _load_error is not None:
        raise RuntimeError(_load_error)

    path = os.environ.get("SCRAPY_LOCAL_PATH", _DEFAULT_PATH)
    if not os.path.isdir(os.path.join(path, "organic")):
        _load_error = (
            f"innovate-scrapy clone not found at {path} (set SCRAPY_LOCAL_PATH). "
            "Clone with: gh repo clone forbesadvisor/innovate-scrapy -- -b staging"
        )
        raise RuntimeError(_load_error)

    # APPEND (not prepend) so our own packages always win name collisions.
    if path not in sys.path:
        sys.path.append(path)
    _stub_scrapingbee()

    try:
        from organic.content_extractor_engine import ContentExtractorEngine  # noqa: PLC0415
    except Exception as e:  # noqa: BLE001
        _load_error = f"Failed to import Scrapy engine from {path}: {e}"
        raise RuntimeError(_load_error) from e

    _engine = ContentExtractorEngine()
    logger.info(f"[mentions] Loaded Scrapy organic engine from {path}")
    return _engine


def _extract_sync(html: str) -> List[Dict[str, Any]]:
    engine = _load_engine()
    return engine.extract_content_from_html(html) or []


async def extract_structured_content(html: str) -> List[Dict[str, Any]]:
    """html → Scrapy structured_content blocks. CPU-bound parse, so off-thread."""
    return await asyncio.to_thread(_extract_sync, html)
