from typing import Optional
from urllib.parse import urlparse, parse_qs

import httpx
from loguru import logger
from tenacity import AsyncRetrying, stop_after_attempt, wait_exponential, retry_if_exception_type

from app.core.config import settings
from app.utils.s3_utils import fetch_html_from_s3


SCRAPINGBEE_ENDPOINT = "https://app.scrapingbee.com/api/v1/"


async def fetch_html(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = 15,
) -> tuple[int, str, Optional[str]]:
    # Check if URL has ?check=b query parameter
    # If it does, skip S3 lookup and go directly to ScrapingBee
    parsed_url = urlparse(url)
    query_params = parse_qs(parsed_url.query)
    has_check_b = 'check' in query_params and query_params['check'] == ['b']
    
    # 1) S3 archived copy, if present (skip for ?check=b URLs)
    if not has_check_b:
        try:
            archived_html = fetch_html_from_s3(url)
            if archived_html:
                logger.info("[WebFetch] ✅ Retrieved HTML from S3 archive for {} (bytes={})", url, len(archived_html))
                # Return 200 status for S3-fetched content (we assume it's valid)
                # resolved_url is None since we don't have redirect info from S3
                return 200, archived_html, None
        except Exception as e:
            logger.info("[WebFetch] ⚠️ S3 lookup failed, falling back to ScrapingBee: {}", e)
    else:
        logger.info("[WebFetch] ⏭️ Skipping S3 lookup for ?check=b URL, using ScrapingBee directly: {}", url)
    
    # 2) ScrapingBee fallback (or direct for ?check=b URLs)
    if not settings.scrapingbee_api_key:
        raise RuntimeError("SCRAPINGBEE_API_KEY not configured")

    params = {
        "api_key": settings.scrapingbee_api_key,
        "url": url,
        "render_js": "true" if render_js else "false",
        # reduce bandwidth and flakiness
        "block_resources": "true",
        # give JS a brief time to settle without blowing our timeout
        "wait": "2000",
        # ScrapingBee expects milliseconds for timeout
        "timeout": str(int(timeout_s * 1000)),
        # Return origin status/body instead of collapsing to 500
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
                    
                    # Get initial status code (before redirects) and resolved URL
                    initial_status = resp.headers.get("Spb-Initial-Status-Code")
                    resolved_url = resp.headers.get("Spb-Resolved-Url")
                    origin = resp.headers.get("X-Scrapingbee-Status") or resp.headers.get("X-Scrapingbee-Status-Code")
                    
                    origin_code = None
                    try:
                        origin_code = int(origin) if origin is not None else None
                    except Exception:
                        origin_code = None
                    
                    # Use initial status code if available (this is the actual status before redirects)
                    if initial_status:
                        try:
                            origin_code = int(initial_status)
                        except Exception:
                            pass

                    mode = "JS" if render_js else "HTML"
                    via = "standard"

                    # If non-success, retry once with premium proxy enabled
                    # BUT skip retry for 404s - those won't be fixed by premium proxy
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
                        
                        # Don't retry 404s - page doesn't exist
                        if status != 404 and origin_code != 404:
                            # Premium proxy fallback (single attempt)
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
                        
                        # Categorize the error type clearly
                        if error_code == 404:
                            error_type = "❌ PAGE NOT FOUND (404)"
                        elif error_code == 403:
                            error_type = "❌ ACCESS FORBIDDEN (403)"
                        elif error_code == 500:
                            error_type = "❌ SERVER ERROR (500)"
                        elif error_code >= 500:
                            error_type = f"❌ SERVER ERROR ({error_code})"
                        elif error_code >= 400:
                            error_type = f"❌ CLIENT ERROR ({error_code})"
                        else:
                            error_type = f"❌ HTTP ERROR ({error_code})"
                        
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
                    return origin_code or status, text, resolved_url
        except httpx.ConnectTimeout as e:
            logger.error(
                "❌ SCRAPINGBEE CONNECTION TIMEOUT (all 3 retries exhausted) - Cannot connect to ScrapingBee API | url={} mode={} | This is a network/ScrapingBee infrastructure issue, NOT a page issue",
                url,
                "JS" if render_js else "HTML"
            )
            return 599, "", None
        except httpx.ReadTimeout as e:
            logger.error(
                "❌ SCRAPINGBEE READ TIMEOUT (all 3 retries exhausted) - ScrapingBee took too long to fetch the page | url={} mode={} | Page may be very slow or ScrapingBee is overloaded",
                url,
                "JS" if render_js else "HTML"
            )
            return 599, "", None
        except (httpx.HTTPError) as e:
            logger.error(
                "❌ HTTP ERROR (all 3 retries exhausted) - Network/protocol error | url={} mode={} exception={} | This is a connection issue, NOT a page issue",
                url,
                "JS" if render_js else "HTML",
                repr(e)
            )
            return 599, "", None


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



