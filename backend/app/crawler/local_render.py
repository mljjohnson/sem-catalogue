"""Render archived HTML to a PNG screenshot locally (no ScrapingBee).

We feed Playwright the S3-archived HTML directly via `page.set_content()` and
let the browser fetch CSS/images/fonts from the original origin. JavaScript is
disabled — the archived HTML is already JS-rendered from the upstream crawler,
so running scripts again would only invite analytics calls, ad injection, and
hydration mismatches that we don't want in the screenshot.
"""
from __future__ import annotations

import asyncio
import re
from typing import Optional

from loguru import logger


# Module-level singletons so we only pay browser-launch cost once per worker.
_pw_lock = asyncio.Lock()
_pw_instance = None  # type: ignore[var-annotated]
_browser = None  # type: ignore[var-annotated]


async def _get_browser():
    """Lazily start Playwright + chromium and reuse for the worker lifetime."""
    global _pw_instance, _browser  # noqa: PLW0603

    if _browser is not None and _browser.is_connected():
        return _browser

    async with _pw_lock:
        if _browser is not None and _browser.is_connected():
            return _browser

        from playwright.async_api import async_playwright  # noqa: PLC0415

        _pw_instance = await async_playwright().start()
        _browser = await _pw_instance.chromium.launch(
            headless=True,
            args=[
                "--disable-dev-shm-usage",
                "--no-sandbox",
                "--disable-gpu",
            ],
        )
        logger.info("[local_render] Playwright chromium launched")
        return _browser


def _inject_base_tag(html: str, origin_url: str) -> str:
    base_tag = f'<base href="{origin_url}">'
    if re.search(r"<head[^>]*>", html, flags=re.IGNORECASE):
        return re.sub(
            r"(<head[^>]*>)",
            lambda m: m.group(1) + base_tag,
            html,
            count=1,
            flags=re.IGNORECASE,
        )
    return base_tag + html


_ALLOWED_RESOURCE_TYPES = {"document", "stylesheet", "image", "font"}


async def screenshot_from_html(
    html: str,
    origin_url: str,
    *,
    viewport_width: int = 1280,
    viewport_height: int = 2000,
    timeout_ms: int = 30_000,
) -> Optional[bytes]:
    """Render HTML in headless chromium and return a full-page PNG.

    - JavaScript is disabled (archived HTML is post-render).
    - Only CSS / images / fonts are fetched from the origin; JS/XHR/analytics
      requests are aborted so the page paints quickly and doesn't hang on
      tracker timeouts.
    - Returns None if the browser fails to render.
    """
    browser = await _get_browser()
    html_with_base = _inject_base_tag(html, origin_url)

    context = await browser.new_context(
        viewport={"width": viewport_width, "height": viewport_height},
        java_script_enabled=False,
    )
    try:
        page = await context.new_page()

        async def _gate(route, request):
            if request.resource_type in _ALLOWED_RESOURCE_TYPES:
                await route.continue_()
            else:
                await route.abort()

        await page.route("**/*", _gate)

        try:
            await page.set_content(
                html_with_base,
                wait_until="networkidle",
                timeout=timeout_ms,
            )
        except Exception as e:  # noqa: BLE001
            # Network-idle can time out on pages with long-tail asset fetches.
            # Take whatever we've got rather than failing the validation.
            logger.warning("[local_render] set_content soft-fail: {} — proceeding to screenshot anyway", e)

        png = await page.screenshot(full_page=True, type="png")
        return png
    except Exception as e:  # noqa: BLE001
        logger.error("[local_render] screenshot failed url={} err={}", origin_url, e)
        return None
    finally:
        await context.close()
