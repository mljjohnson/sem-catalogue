import asyncio
from typing import Optional

import httpx
from loguru import logger
from tenacity import AsyncRetrying, stop_after_attempt, wait_exponential, retry_if_exception_type

from app.core.config import settings
from app.utils.canonical import url_has_check_b
from app.utils.s3_utils import fetch_html_from_s3


SCRAPINGBEE_ENDPOINT = "https://app.scrapingbee.com/api/v1/"

# Anything shorter than this is treated as a partial/broken S3 archive and we
# fall back to ScrapingBee. Matches the legacy threshold.
MIN_S3_HTML_BYTES = 1000

# Resilience: ScrapingBee / network bursts (esp. under parallel jobs)
SCRAPINGBEE_HTML_MAX_ATTEMPTS = 5
SCRAPINGBEE_SCREENSHOT_MAX_ATTEMPTS = 6
SCRAPINGBEE_CONNECT_TIMEOUT_S = 20.0
# Milliseconds for ScrapingBee's "wait" (JS settle before content/screenshot)
SCRAPINGBEE_JS_WAIT_MS = "3000"
DEFAULT_HTML_READ_TIMEOUT_S = 30
DEFAULT_SCREENSHOT_READ_TIMEOUT_S = 30

# Retries for transient httpx transport failures (read/connect limits, proxy hiccups)
_RETRIABLE_HTTPX = (httpx.ReadTimeout, httpx.ConnectTimeout, httpx.ConnectError, httpx.RemoteProtocolError)


async def _fetch_html_scrapingbee(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = DEFAULT_HTML_READ_TIMEOUT_S,
) -> tuple[int, str, Optional[str]]:
    """Live fetch via ScrapingBee (standard proxy, then premium on 4xx/5xx)."""
    if not settings.scrapingbee_api_key:
        raise RuntimeError("SCRAPINGBEE_API_KEY not configured")

    params = {
        "api_key": settings.scrapingbee_api_key,
        "url": url,
        "render_js": "true" if render_js else "false",
        "block_resources": "true",
        "wait": SCRAPINGBEE_JS_WAIT_MS,
        "timeout": str(int(timeout_s * 1000)),
        "transparent_status_code": "true",
    }
    if country_code:
        params["country_code"] = country_code

    timeout = httpx.Timeout(
        connect=SCRAPINGBEE_CONNECT_TIMEOUT_S, read=timeout_s, write=10.0, pool=None
    )

    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(SCRAPINGBEE_HTML_MAX_ATTEMPTS),
                wait=wait_exponential(multiplier=1, min=2, max=25),
                retry=retry_if_exception_type(_RETRIABLE_HTTPX),
                reraise=True,
            ):
                with attempt:
                    resp = await client.get(SCRAPINGBEE_ENDPOINT, params=params)
                    status = resp.status_code
                    text = resp.text if resp.text else ""

                    initial_status = resp.headers.get("Spb-Initial-Status-Code")
                    resolved_url = resp.headers.get("Spb-Resolved-Url")
                    origin = resp.headers.get("X-Scrapingbee-Status") or resp.headers.get("X-Scrapingbee-Status-Code")

                    origin_code = None
                    try:
                        origin_code = int(origin) if origin is not None else None
                    except Exception:
                        origin_code = None

                    if initial_status:
                        try:
                            origin_code = int(initial_status)
                        except Exception:
                            pass

                    mode = "JS" if render_js else "HTML"
                    via = "standard"

                    # Short-circuit on 3xx origins. ScrapingBee may return its own 4xx
                    # (e.g. 403 from a block check) while still reporting `origin=301`
                    # in headers. That's a redirect, not an actual block — retrying
                    # with premium proxy won't help and we'd waste an API call.
                    if origin_code is not None and 300 <= origin_code < 400:
                        logger.info(
                            "Origin redirect detected url={} mode={} origin={} resolved={} — skipping retry",
                            url,
                            mode,
                            origin_code,
                            resolved_url or "?",
                        )
                        return origin_code, "", resolved_url

                    if status >= 400 or (origin_code is not None and origin_code >= 400):
                        reason = (text[:140] or "").replace("\n", " ")
                        logger.warning(
                            "Fetch FAIL (attempt will retry with premium proxy) url={} mode={} via=standard http={} origin={} reason={}",
                            url,
                            mode,
                            status,
                            origin_code,
                            reason,
                        )

                        if status != 404 and origin_code != 404:
                            params_pp = dict(params)
                            params_pp["premium_proxy"] = "true"
                            logger.info("Fetch RETRY (premium_proxy) url={} mode={}", url, mode)
                            resp = await client.get(SCRAPINGBEE_ENDPOINT, params=params_pp)
                            via = "premium"
                            status = resp.status_code
                            text = resp.text if resp.text else ""
                            origin = resp.headers.get("X-Scrapingbee-Status") or resp.headers.get("X-Scrapingbee-Status-Code")
                            try:
                                origin_code = int(origin) if origin is not None else None
                            except Exception:
                                origin_code = None
                        else:
                            logger.info("Skipping retry for 404 - page not found")

                    if status >= 400 or (origin_code is not None and origin_code >= 400):
                        reason = (text[:140] or "").replace("\n", " ")
                        error_code = origin_code or status

                        if error_code == 404:
                            error_type = "PAGE NOT FOUND (404)"
                        elif error_code == 403:
                            error_type = "ACCESS FORBIDDEN (403)"
                        elif error_code == 500:
                            error_type = "SERVER ERROR (500)"
                        elif error_code >= 500:
                            error_type = f"SERVER ERROR ({error_code})"
                        elif error_code >= 400:
                            error_type = f"CLIENT ERROR ({error_code})"
                        else:
                            error_type = f"HTTP ERROR ({error_code})"

                        logger.error(
                            "{} - Page fetch failed | url={} mode={} via={} scrapingbee_status={} origin_status={} reason={}",
                            error_type,
                            url,
                            mode,
                            via,
                            status,
                            origin_code,
                            reason,
                        )
                    else:
                        logger.info(
                            "Fetch OK url={} mode={} via={} http={} origin={} resolved={} bytes={}",
                            url,
                            mode,
                            via,
                            status,
                            origin_code,
                            resolved_url or url,
                            len(text),
                        )
                    # Use origin_code only for errors (4xx/5xx). ScrapingBee already
                    # follows 3xx redirects and returns 200 with the final content,
                    # so propagating origin_code=301 would incorrectly skip pages.
                    effective_status = (origin_code if origin_code and origin_code >= 400 else status)
                    return effective_status, text, resolved_url
        except httpx.ConnectTimeout:
            logger.error(
                "SCRAPINGBEE CONNECTION TIMEOUT (all {} attempts exhausted) | url={} mode={}",
                SCRAPINGBEE_HTML_MAX_ATTEMPTS,
                url,
                "JS" if render_js else "HTML",
            )
            return 599, "", None
        except httpx.ReadTimeout:
            logger.error(
                "SCRAPINGBEE READ TIMEOUT (all {} attempts exhausted) | url={} mode={}",
                SCRAPINGBEE_HTML_MAX_ATTEMPTS,
                url,
                "JS" if render_js else "HTML",
            )
            return 599, "", None
        except httpx.HTTPError as e:
            logger.error(
                "HTTP ERROR (all {} attempts exhausted) | url={} mode={} exception={}",
                SCRAPINGBEE_HTML_MAX_ATTEMPTS,
                url,
                "JS" if render_js else "HTML",
                repr(e),
            )
            return 599, "", None


async def scrapingbee_peek_redirect(url: str, timeout_s: int = 20) -> tuple[int, str | None]:
    """
    Cheap pre-check via ScrapingBee with `follow_redirect=false`. Costs ~1 credit.
    Returns (status_code, location_header). Status 0 = peek itself failed.
    Used to detect 301s up-front before the main JS-rendered fetch — Forbes
    sometimes blocks our subsequent attempts with 403 even when the origin's
    first response was a 301.
    """
    if not settings.scrapingbee_api_key:
        return 0, None

    params = {
        "api_key": settings.scrapingbee_api_key,
        "url": url,
        "render_js": "false",
        "block_resources": "true",
        "follow_redirect": "false",
        "transparent_status_code": "true",
        "timeout": str(int(timeout_s * 1000)),
    }
    timeout = httpx.Timeout(connect=SCRAPINGBEE_CONNECT_TIMEOUT_S, read=timeout_s, write=10.0, pool=None)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.get(SCRAPINGBEE_ENDPOINT, params=params)
            # When follow_redirect=false and the origin returns 3xx, ScrapingBee
            # surfaces that status and the Location header.
            origin = resp.headers.get("X-Scrapingbee-Status") or resp.headers.get("X-Scrapingbee-Status-Code")
            initial = resp.headers.get("Spb-Initial-Status-Code")
            origin_code = None
            try:
                if initial:
                    origin_code = int(initial)
                elif origin:
                    origin_code = int(origin)
            except Exception:
                origin_code = None
            status = origin_code if origin_code else resp.status_code
            location = resp.headers.get("Spb-Resolved-Url") or resp.headers.get("Location")
            logger.info("Peek url={} status={} location={}", url, status, location or "?")
            return status, location
    except Exception as e:
        logger.warning("Peek failed url={} err={}", url, e)
        return 0, None


async def fetch_html(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = DEFAULT_HTML_READ_TIMEOUT_S,
) -> tuple[int, str, Optional[str]]:
    """HTML for cataloguing and tools.

    - URLs with `?check=b`: ScrapingBee only (S3 archive rarely matches CMS variants).
    - Other URLs: read from the S3 archive first; fall back to ScrapingBee
      only if the archive is missing or smaller than MIN_S3_HTML_BYTES.

    The S3 path is what's protecting us from Forbes anti-bot blocks while ScrapingBee
    is being aggressively rate-limited.
    """
    if url_has_check_b(url):
        logger.info("fetch_html: check=b URL, ScrapingBee only | url={} render_js={}", url, render_js)
        return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)

    try:
        html_s3, s3_last_modified = await asyncio.to_thread(fetch_html_from_s3, url)
    except Exception as e:  # noqa: BLE001
        logger.warning("fetch_html: S3 read raised, falling back to ScrapingBee | url={} err={}", url, e)
        html_s3, s3_last_modified = None, None

    if html_s3 and len(html_s3) >= MIN_S3_HTML_BYTES:
        logger.info(
            "fetch_html: S3 hit | url={} bytes={} last_modified={} render_js={}",
            url,
            len(html_s3),
            s3_last_modified.isoformat() if s3_last_modified else None,
            render_js,
        )
        return 200, html_s3, url

    if html_s3:
        logger.info(
            "fetch_html: S3 too short ({} < {}), ScrapingBee | url={}",
            len(html_s3), MIN_S3_HTML_BYTES, url,
        )
    else:
        logger.info("fetch_html: S3 miss, ScrapingBee | url={}", url)

    return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)


async def _screenshot_from_s3(
    url: str,
    width: int,
    height: int,
    timeout_s: int,
) -> Optional[bytes]:
    """Render the S3-archived HTML locally and screenshot it. Returns None on miss/failure."""
    try:
        html_s3, s3_last_modified = await asyncio.to_thread(fetch_html_from_s3, url)
    except Exception as e:  # noqa: BLE001
        logger.warning("fetch_screenshot: S3 read raised, falling back | url={} err={}", url, e)
        return None

    if not html_s3 or len(html_s3) < MIN_S3_HTML_BYTES:
        return None

    try:
        from app.crawler.local_render import screenshot_from_html  # noqa: PLC0415
        png = await screenshot_from_html(
            html_s3,
            url,
            viewport_width=width,
            viewport_height=height,
            timeout_ms=int(timeout_s * 1000),
        )
    except ImportError as e:
        logger.warning("fetch_screenshot: Playwright not installed — install with `pip install playwright && python -m playwright install chromium`. err={}", e)
        return None
    except Exception as e:  # noqa: BLE001
        logger.warning("fetch_screenshot: local render failed, falling back to ScrapingBee | url={} err={}", url, e)
        return None
    if png:
        logger.info(
            "fetch_screenshot: S3+local-render hit | url={} bytes={} png_bytes={} s3_last_modified={}",
            url, len(html_s3), len(png),
            s3_last_modified.isoformat() if s3_last_modified else None,
        )
    return png


async def fetch_screenshot(
    url: str,
    render_js: bool = True,
    width: int = 1280,
    height: int = 2000,
    full_page: bool = True,
    timeout_s: int = DEFAULT_SCREENSHOT_READ_TIMEOUT_S,
) -> bytes:
    """Capture a full-page screenshot.

    - URLs with `?check=b`: ScrapingBee only (S3 archive rarely matches CMS variants).
    - Other URLs: try S3 archive + local Playwright render first; fall back to
      ScrapingBee if the archive is missing or the render fails.
    """
    if not url_has_check_b(url):
        png = await _screenshot_from_s3(url, width, height, timeout_s)
        if png:
            return png
        logger.info("fetch_screenshot: S3 path miss/failed, ScrapingBee | url={}", url)
    else:
        logger.info("fetch_screenshot: check=b URL, ScrapingBee only | url={}", url)

    if not settings.scrapingbee_api_key:
        raise RuntimeError("SCRAPINGBEE_API_KEY not configured")

    params = {
        "api_key": settings.scrapingbee_api_key,
        "url": url,
        "render_js": "true",
        "screenshot": "true",
        "screenshot_full_page": "true",
        "block_resources": "true",
        "wait": SCRAPINGBEE_JS_WAIT_MS,
        "timeout": str(int(timeout_s * 1000)),
        "window_width": str(width),
        "window_height": str(height),
    }

    timeout = httpx.Timeout(
        connect=SCRAPINGBEE_CONNECT_TIMEOUT_S, read=timeout_s, write=10.0, pool=None
    )
    async with httpx.AsyncClient(timeout=timeout) as client:
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(SCRAPINGBEE_SCREENSHOT_MAX_ATTEMPTS),
            wait=wait_exponential(multiplier=1, min=1, max=25),
            retry=retry_if_exception_type(_RETRIABLE_HTTPX),
            reraise=True,
        ):
            with attempt:
                resp = await client.get(SCRAPINGBEE_ENDPOINT, params=params)
                if resp.status_code >= 400:
                    logger.warning("Screenshot 4xx for {}: {}", url, (resp.text or "")[:180].replace("\n", " "))
                    return b""
                ctype = resp.headers.get("content-type", "")
                if not ctype.startswith("image/"):
                    logger.warning("Screenshot non-image content-type={} for {}", ctype, url)
                    return b""
                return resp.content or b""
