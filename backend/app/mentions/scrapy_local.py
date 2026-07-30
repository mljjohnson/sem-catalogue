"""Turn page HTML into innovate-scrapy structured content blocks.

Two public entry points, each with the same HTTP-preferred / local-fallback
split; the caller never sees which backend ran:

  * ``extract_resolved_page(html)`` — the CURRENT mentions path. Runs the
    deterministic-v2 pipeline (``POST {SCRAPY_API_URL}/v2/deterministic/extract``,
    or ``content_extraction.deterministic.pipeline.extract_from_html`` from a
    local clone) and returns a typed ``{"metadata": {...}, "blocks": [...]}``
    ResolvedPage. Universal (LLM structural classifier + verbatim DOM +
    fake-table→real-table synthesis), so it subsumes the accordion/fallback DOM
    supplements the v1 engine needed. See ``blocks.flatten_resolved_page``.

  * ``extract_structured_content(html)`` — the LEGACY v1 contract, retained for
    the trademark-drop diagnostic script. Details below describe this path.

Two backends, same output contract (``extract_structured_content(html) ->
List[block dict]``); the caller in ``extract_mentions`` never sees which ran:

  * HTTP (preferred on deploy): POST our already-fetched HTML to the hosted
    Scrapy service's v1 endpoint
    ``POST {SCRAPY_API_URL}/v1/extract-content-for-internal-linking`` with body
    ``{"html": ...}``. That route runs ``ContentExtractorEngine.
    extract_content_from_html(html)`` server-side and returns
    ``structured_content`` — the identical call the local engine makes, so the
    block list is byte-for-byte what the in-process path produced. No re-fetch
    (we pass our own S3-first HTML), no auth (v1 is unauthenticated; only the
    ``/public/v2`` routes gate on a token), and no version skew because
    sem-catalogue and innovate-scrapy both auto-deploy from ``staging``.

  * Local import (fallback for dev): import ``ContentExtractorEngine`` straight
    from a local clone and run it in-process. Used when ``SCRAPY_API_URL`` is
    unset — the deployed container has no clone, which is the whole reason the
    HTTP path exists.

Why the split: the hosted staging box historically sat behind a basic-auth wall
(memory.md 2026-07-09) and the deploy container has no innovate-scrapy checkout,
so in-process import fails there. Point ``SCRAPY_API_URL`` at the service
(internal cluster URL to skip the auth wall, or the public ``…/scrapy-api``
base) and mentions extraction stops depending on a local clone.
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
import types
from typing import Any, Dict, List, Optional

import httpx

logger = logging.getLogger(__name__)

_DEFAULT_PATH = os.path.expanduser("~/projects/innovate-scrapy/server")

# v1 route path (mounted with no prefix under the app's /scrapy-api root_path).
# Accepts {"html": ...} and returns {"structured_content": [...]}.
_EXTRACT_ROUTE = "/v1/extract-content-for-internal-linking"

# v2 deterministic route (LLM structural classifier + verbatim DOM extraction +
# fake-table→real-table synthesis). Accepts {"html": ..., "use_llm": true} and
# returns {"extracted": {"metadata": {...}, "blocks": [...]}, ...}. This is the
# universal extractor the mentions pipeline now consumes — it subsumes the
# per-template blind spots the v1 engine had (best-listing-v2 card widgets,
# standalone accordions) that we used to patch with DOM supplements.
_V2_EXTRACT_ROUTE = "/v2/deterministic/extract"

# Read timeout is generous: the engine is pure BeautifulSoup but a large page
# can take a few seconds, and this call is already off the request hot path.
_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=45.0, write=10.0, pool=None)

# The v2 deterministic pipeline runs an LLM structural classifier: 30-60s on a
# cache miss (~1s once cached per URL-content-hash). Point SCRAPY_API_URL at the
# INTERNAL container URL (not through the ALB) so this long non-streaming call
# isn't killed by the load balancer's ~60s idle timeout.
_V2_HTTP_TIMEOUT = httpx.Timeout(connect=5.0, read=120.0, write=10.0, pool=None)

_engine = None  # cached ContentExtractorEngine instance (local fallback only)
_load_error: Optional[str] = None


def _api_base() -> Optional[str]:
    """Base URL of the hosted Scrapy service, or None to use the local clone.

    The value should be a base to which we can append ``_EXTRACT_ROUTE`` —
    e.g. ``http://scrapy.internal:8086`` (hitting the container directly) or
    ``https://host/scrapy-api`` (through the proxy that strips the prefix)."""
    base = (os.environ.get("SCRAPY_API_URL") or "").strip()
    return base.rstrip("/") or None


# ── HTTP backend ──────────────────────────────────────────────────────────


async def _extract_http(base: str, html: str) -> List[Dict[str, Any]]:
    url = f"{base}{_EXTRACT_ROUTE}"
    headers = {"Content-Type": "application/json"}
    # Only sent if configured; the v1 route ignores it today, but this keeps us
    # working if the endpoint is later placed behind the public token gate.
    token = (os.environ.get("SCRAPY_API_TOKEN") or "").strip()
    if token:
        headers["x-api-token"] = token
    try:
        async with httpx.AsyncClient(timeout=_HTTP_TIMEOUT, headers=headers) as client:
            resp = await client.post(url, json={"html": html})
    except httpx.HTTPError as e:
        raise RuntimeError(f"Scrapy HTTP request failed ({url}): {e}") from e
    if resp.status_code != 200:
        body = (resp.text or "")[:300]
        raise RuntimeError(f"Scrapy HTTP {resp.status_code} from {url}: {body}")
    try:
        data = resp.json()
    except ValueError as e:
        raise RuntimeError(f"Scrapy HTTP returned non-JSON from {url}: {e}") from e
    return data.get("structured_content") or []


async def _extract_v2_http(base: str, html: str) -> Dict[str, Any]:
    """POST our HTML to the hosted deterministic pipeline; return the
    ResolvedPage ``{"metadata": {...}, "blocks": [...]}`` dict."""
    url = f"{base}{_V2_EXTRACT_ROUTE}"
    headers = {"Content-Type": "application/json"}
    token = (os.environ.get("SCRAPY_API_TOKEN") or "").strip()
    if token:
        headers["x-api-token"] = token
    try:
        async with httpx.AsyncClient(timeout=_V2_HTTP_TIMEOUT, headers=headers) as client:
            resp = await client.post(url, json={"html": html, "use_llm": True})
    except httpx.HTTPError as e:
        raise RuntimeError(f"Scrapy v2 HTTP request failed ({url}): {e}") from e
    if resp.status_code != 200:
        body = (resp.text or "")[:300]
        raise RuntimeError(f"Scrapy v2 HTTP {resp.status_code} from {url}: {body}")
    try:
        data = resp.json()
    except ValueError as e:
        raise RuntimeError(f"Scrapy v2 HTTP returned non-JSON from {url}: {e}") from e
    extracted = data.get("extracted") or {}
    return {
        "metadata": extracted.get("metadata") or {},
        "blocks": extracted.get("blocks") or [],
    }


# ── Local-clone backend (dev fallback) ────────────────────────────────────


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
            f"innovate-scrapy clone not found at {path} (set SCRAPY_LOCAL_PATH), "
            f"and no SCRAPY_API_URL configured to use the hosted service. "
            "Set SCRAPY_API_URL (preferred) or clone with: "
            "gh repo clone forbesadvisor/innovate-scrapy -- -b staging"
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


def _extract_local_sync(html: str) -> List[Dict[str, Any]]:
    engine = _load_engine()
    return engine.extract_content_from_html(html) or []


def _extract_v2_local_sync(html: str) -> Dict[str, Any]:
    """Run the deterministic pipeline in-process from a local clone and return
    the ResolvedPage as a plain ``{"metadata", "blocks"}`` dict (same shape the
    HTTP route emits under its ``extracted`` key)."""
    from dataclasses import asdict  # noqa: PLC0415

    path = os.environ.get("SCRAPY_LOCAL_PATH", _DEFAULT_PATH)
    if not os.path.isdir(os.path.join(path, "content_extraction")):
        raise RuntimeError(
            f"innovate-scrapy clone not found at {path} (set SCRAPY_LOCAL_PATH), "
            "and no SCRAPY_API_URL configured to use the hosted deterministic "
            "service. Set SCRAPY_API_URL (preferred) or clone with: "
            "gh repo clone forbesadvisor/innovate-scrapy -- -b staging"
        )
    if path not in sys.path:
        sys.path.append(path)  # APPEND so our own packages win name collisions
    _stub_scrapingbee()

    from content_extraction.deterministic.pipeline import extract_from_html  # noqa: PLC0415

    page = extract_from_html(html, use_llm=True)
    return {
        "metadata": asdict(page.metadata),
        "blocks": [asdict(b) for b in page.blocks],
    }


# ── Public API ────────────────────────────────────────────────────────────


async def extract_structured_content(html: str) -> List[Dict[str, Any]]:
    """html → Scrapy v1 structured_content blocks (legacy).

    Uses the hosted HTTP service when ``SCRAPY_API_URL`` is set; otherwise runs
    the local clone in-process (CPU-bound parse, so off-thread). Retained for
    any consumer still on the v1 contract; the mentions pipeline now uses
    ``extract_resolved_page`` instead."""
    base = _api_base()
    if base:
        return await _extract_http(base, html)
    return await asyncio.to_thread(_extract_local_sync, html)


async def extract_resolved_page(html: str) -> Dict[str, Any]:
    """html → deterministic-v2 ResolvedPage ``{"metadata": {...}, "blocks": [...]}``.

    Prefers the hosted ``/v2/deterministic/extract`` service when
    ``SCRAPY_API_URL`` is set; otherwise runs the deterministic pipeline from a
    local clone in-process (CPU + LLM-bound, so off-thread). Blocks are typed
    (heading / paragraph / list / table / image / container) — see
    ``blocks.flatten_resolved_page`` for the segment adapter."""
    base = _api_base()
    if base:
        return await _extract_v2_http(base, html)
    return await asyncio.to_thread(_extract_v2_local_sync, html)
