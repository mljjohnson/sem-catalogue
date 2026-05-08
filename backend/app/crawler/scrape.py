from typing import Optional

import httpx
from loguru import logger
from tenacity import AsyncRetrying, stop_after_attempt, wait_exponential, retry_if_exception_type

from app.core.config import settings
from app.utils.canonical import url_has_check_b


SCRAPINGBEE_ENDPOINT = "https://app.scrapingbee.com/api/v1/"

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


async def fetch_html(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = DEFAULT_HTML_READ_TIMEOUT_S,
) -> tuple[int, str, Optional[str]]:
    """
    HTML for cataloguing and tools.

    ScrapingBee-only fetch path for cataloguing and tools.
    """
    # NOTE: per request we are intentionally bypassing S3 archive reads.
    # Previous behavior:
    # - check=b -> ScrapingBee only
    # - others  -> try S3 first, then ScrapingBee fallback
    if url_has_check_b(url):
        logger.info("fetch_html: check=b URL, ScrapingBee only | url={} render_js={}", url, render_js)
    else:
        logger.info("fetch_html: S3 disabled, ScrapingBee only | url={} render_js={}", url, render_js)
    return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)


async def fetch_screenshot(
    url: str,
    render_js: bool = True,
    width: int = 1280,
    height: int = 2000,
    full_page: bool = True,
    timeout_s: int = DEFAULT_SCREENSHOT_READ_TIMEOUT_S,
) -> bytes:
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
