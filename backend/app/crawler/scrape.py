import asyncio
from typing import Optional

import httpx
from loguru import logger
from tenacity import AsyncRetrying, stop_after_attempt, wait_exponential, retry_if_exception_type

from app.core.config import settings
from app.utils.canonical import url_has_check_b
from app.utils.s3_utils import fetch_html_from_s3


SCRAPINGBEE_ENDPOINT = "https://app.scrapingbee.com/api/v1/"

# Match process_url: below this, HTML is treated as insufficient (retry / fallback).
MIN_S3_HTML_BYTES = 1000


async def _fetch_html_scrapingbee(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = 15,
) -> tuple[int, str, Optional[str]]:
    """Live fetch via ScrapingBee (standard proxy, then premium on 4xx/5xx)."""
    if not settings.scrapingbee_api_key:
        raise RuntimeError("SCRAPINGBEE_API_KEY not configured")

    params = {
        "api_key": settings.scrapingbee_api_key,
        "url": url,
        "render_js": "true" if render_js else "false",
        "block_resources": "true",
        "wait": "2000",
        "timeout": str(int(timeout_s * 1000)),
        "transparent_status_code": "true",
    }
    if country_code:
        params["country_code"] = country_code

    timeout = httpx.Timeout(connect=5.0, read=timeout_s, write=10.0, pool=None)

    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(3),
                wait=wait_exponential(multiplier=1, min=2, max=10),
                retry=retry_if_exception_type((httpx.ReadTimeout, httpx.ConnectError, httpx.RemoteProtocolError)),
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
                "SCRAPINGBEE CONNECTION TIMEOUT (all 3 retries exhausted) | url={} mode={}",
                url,
                "JS" if render_js else "HTML",
            )
            return 599, "", None
        except httpx.ReadTimeout:
            logger.error(
                "SCRAPINGBEE READ TIMEOUT (all 3 retries exhausted) | url={} mode={}",
                url,
                "JS" if render_js else "HTML",
            )
            return 599, "", None
        except httpx.HTTPError as e:
            logger.error(
                "HTTP ERROR (all 3 retries exhausted) | url={} mode={} exception={}",
                url,
                "JS" if render_js else "HTML",
                repr(e),
            )
            return 599, "", None


async def fetch_html(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = 15,
) -> tuple[int, str, Optional[str]]:
    """
    HTML for cataloguing and tools.

    - URLs with ``?check=b``: ScrapingBee only (S3 archive rarely matches CMS variants).
    - Other URLs: try S3 archive first; if missing or body shorter than
      ``MIN_S3_HTML_BYTES``, fall back to ScrapingBee.
    """
    if url_has_check_b(url):
        logger.info(
            "fetch_html: check=b URL, ScrapingBee only | url={} render_js={}",
            url,
            render_js,
        )
        return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)

    html_s3, s3_last_modified = await asyncio.to_thread(fetch_html_from_s3, url)
    if html_s3 and len(html_s3) >= MIN_S3_HTML_BYTES:
        logger.info(
            "fetch_html: S3 hit | url={} bytes={} last_modified={} render_js={} (S3 is static HTML)",
            url,
            len(html_s3),
            s3_last_modified.isoformat() if s3_last_modified else None,
            render_js,
        )
        return 200, html_s3, url

    if html_s3:
        logger.info(
            "fetch_html: S3 too short ({} < {}), ScrapingBee | url={}",
            len(html_s3),
            MIN_S3_HTML_BYTES,
            url,
        )
    else:
        logger.info("fetch_html: S3 miss, ScrapingBee | url={}", url)

    return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)


async def fetch_screenshot(
    url: str,
    render_js: bool = True,
    width: int = 1280,
    height: int = 2000,
    full_page: bool = True,
    timeout_s: int = 15,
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
        "wait": "2000",
        "timeout": str(int(timeout_s * 1000)),
        "window_width": str(width),
        "window_height": str(height),
    }

    timeout = httpx.Timeout(connect=5.0, read=timeout_s, write=10.0, pool=None)
    async with httpx.AsyncClient(timeout=timeout) as client:
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(5),
            wait=wait_exponential(multiplier=1, min=1, max=20),
            retry=retry_if_exception_type((httpx.ReadTimeout, httpx.ConnectError, httpx.RemoteProtocolError)),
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
