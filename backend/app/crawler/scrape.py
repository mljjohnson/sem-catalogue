import asyncio
from typing import Optional

import httpx
from loguru import logger
from tenacity import AsyncRetrying, stop_after_attempt, wait_exponential, retry_if_exception_type

from app.core.config import settings
from app.utils.canonical import url_has_check_b
from app.utils.forbes_consent import is_consent_gate_for
from app.utils.s3_utils import (
    ARCHIVE_ERROR,
    fetch_html_from_s3,
    fetch_html_from_s3_ex,
)


SCRAPINGBEE_ENDPOINT = "https://app.scrapingbee.com/api/v1/"

# Proxy country used to retry a fetch that Forbes' consent gate intercepted.
# The gate fires on non-US proxies; these are US pages, so this is also the
# geography we want the HTML from.
CONSENT_RETRY_COUNTRY = "us"

# Forbes whitelists this UA at their CDN — plain httpx requests with this UA
# bypass Cloudflare bot protection and return real HTTP status codes (301, 404,
# 200 etc.) with no ScrapingBee credits required.
FORBES_INTERNAL_UA = "ForbesInternalMarketplaceBotUA"
_FORBES_STATUS_HEADERS = {
    "User-Agent": FORBES_INTERNAL_UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

# Limits concurrent outbound GET requests for the redirect precheck. Firing
# many simultaneously (e.g. bulk catalogue of 10+ URLs) triggers Forbes CDN
# rate-limiting — requests return 0 (network failure) and fall through to
# ScrapingBee unnecessarily. 3 in-flight at once is enough to stay fast while
# keeping well under any per-IP burst threshold.
_STATUS_CHECK_SEM = asyncio.Semaphore(3)


async def forbes_status_check(url: str, timeout_s: int = 10) -> tuple[int, str | None]:
    """Free status pre-check for Forbes URLs using the internal whitelisted UA.

    Returns (status_code, redirect_location_or_None).
    - 200 → page is live at this URL
    - 301/302 → redirect; location is the destination
    - 404 → page gone
    - 0   → request failed (network error, timeout) — caller should fall through

    Does NOT follow redirects so we get the real first-hop status code.
    Costs zero ScrapingBee credits.
    """
    async with _STATUS_CHECK_SEM:
        try:
            async with httpx.AsyncClient(
                follow_redirects=False,
                timeout=httpx.Timeout(connect=5.0, read=timeout_s, write=5.0, pool=None),
                headers=_FORBES_STATUS_HEADERS,
            ) as client:
                resp = await client.get(url)
                location = resp.headers.get("location") or None
                logger.info(
                    "forbes_status_check url={} status={} location={}",
                    url, resp.status_code, location or "—",
                )
                return resp.status_code, location
        except Exception as e:
            logger.warning("forbes_status_check failed url={} err={}", url, e)
            return 0, None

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
    _consent_retry: bool = False,
) -> tuple[int, str, Optional[str]]:
    """Live fetch via ScrapingBee (standard proxy, then premium on 4xx/5xx).

    `_consent_retry` is set on the internal retry through a US proxy after
    Forbes' consent gate intercepted the first attempt; it stops us recursing.
    """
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
        # Forward the Forbes internal whitelisted UA so the CDN treats us as
        # a trusted internal bot rather than an unknown scraper.
        "forward_headers": "true",
    }
    if country_code:
        params["country_code"] = country_code

    timeout = httpx.Timeout(
        connect=SCRAPINGBEE_CONNECT_TIMEOUT_S, read=timeout_s, write=10.0, pool=None
    )
    # Spb-User-Agent is forwarded to the origin when forward_headers=true.
    sb_headers = {"Spb-User-Agent": FORBES_INTERNAL_UA}

    async with httpx.AsyncClient(timeout=timeout, headers=sb_headers) as client:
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
                        # A consent gate pointing back at this same page is not a
                        # redirect — the page is live, our proxy just looked
                        # non-US. Reporting it as 3xx makes callers write a dead
                        # status onto a live page, so retry via a US proxy first.
                        if is_consent_gate_for(resolved_url or "", url):
                            if not _consent_retry:
                                logger.info(
                                    "Consent gate for url={} mode={} (proxy looked non-US) — retrying via US proxy",
                                    url, mode,
                                )
                                return await _fetch_html_scrapingbee(
                                    url,
                                    render_js,
                                    CONSENT_RETRY_COUNTRY,
                                    timeout_s,
                                    _consent_retry=True,
                                )
                            logger.warning(
                                "Consent gate persisted for url={} mode={} even via {} proxy",
                                url, mode, CONSENT_RETRY_COUNTRY,
                            )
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
    Cheap status pre-check via ScrapingBee (render_js=false, ~1 credit).
    Returns (status_code, resolved_url_or_none).

    Status 0 = inconclusive (ScrapingBee API error, not an origin response — caller
    should fall through to the full fetch rather than treating the URL as unreachable).

    NOTE: `follow_redirect=false` is NOT supported on our ScrapingBee plan and returns
    a 400 "Unknown field" error. We use `Spb-Initial-Status-Code` instead — ScrapingBee
    follows redirects and lands on the final page, but this header preserves the
    first-hop status code (301/302/404/200/etc.) from the origin.

    Returns the raw first-hop status from the origin:
    - 200 → page is live at this URL
    - 301/302/3xx → redirected (resolved_url is the final destination)
    - 404 → page gone
    - 403 → blocked at CDN/WAF level (page may exist — full premium fetch may get through)
    """
    if not settings.scrapingbee_api_key:
        return 0, None

    params = {
        "api_key": settings.scrapingbee_api_key,
        "url": url,
        "render_js": "false",
        "block_resources": "true",
        "transparent_status_code": "true",
        "timeout": str(int(timeout_s * 1000)),
        "forward_headers": "true",
        # NOTE: follow_redirect=false is NOT supported on our plan — do not add it.
    }
    timeout = httpx.Timeout(connect=SCRAPINGBEE_CONNECT_TIMEOUT_S, read=timeout_s, write=10.0, pool=None)
    try:
        async with httpx.AsyncClient(timeout=timeout, headers={"Spb-User-Agent": FORBES_INTERNAL_UA}) as client:
            resp = await client.get(SCRAPINGBEE_ENDPOINT, params=params)
            # Spb-Initial-Status-Code = the first-hop HTTP status from the origin
            # before ScrapingBee followed any redirects. This is the most reliable
            # signal: 301/404 etc. even though ScrapingBee lands on the final page.
            initial = resp.headers.get("Spb-Initial-Status-Code")
            origin = resp.headers.get("X-Scrapingbee-Status") or resp.headers.get("X-Scrapingbee-Status-Code")
            resolved_url = resp.headers.get("Spb-Resolved-Url")
            origin_code = None
            try:
                if initial:
                    origin_code = int(initial)
                elif origin:
                    origin_code = int(origin)
            except Exception:
                origin_code = None

            if origin_code:
                logger.info(
                    "Peek url={} initial_status={} resolved={} sb_status={}",
                    url, origin_code, resolved_url or "—", resp.status_code,
                )
                return origin_code, resolved_url

            # No origin status surfaced. A 2xx from ScrapingBee means it reached
            # the page cleanly — treat as 200.
            if 200 <= resp.status_code < 300:
                logger.info("Peek url={} status=200 (sb_clean) resolved={}", url, resolved_url or "—")
                return resp.status_code, resolved_url

            # Any other ScrapingBee-level error (4xx, 5xx from SB itself) is
            # inconclusive — don't mark the URL as dead based on a proxy error.
            body_preview = (resp.text[:200] or "").replace("\n", " ")
            logger.warning(
                "Peek INCONCLUSIVE — ScrapingBee returned {} with no origin status. "
                "Falling back to full fetch. url={} body={}",
                resp.status_code, url, body_preview,
            )
            return 0, None
    except Exception as e:
        logger.warning("Peek failed url={} err={}", url, e)
        return 0, None


async def fetch_html(
    url: str,
    render_js: bool = True,
    country_code: Optional[str] = None,
    timeout_s: int = DEFAULT_HTML_READ_TIMEOUT_S,
    force_live: bool = False,
    meta: Optional[dict] = None,
    precheck_status: Optional[int] = None,
) -> tuple[int, str, Optional[str]]:
    """HTML for cataloguing and tools.

    - URLs with `?check=b`: ScrapingBee only (S3 archive rarely matches CMS variants).
    - force_live=True: skip S3 entirely and fetch live via ScrapingBee. Use when
      the S3 archive is stale (e.g. page was updated after the last crawl).
    - Other URLs: read from the S3 archive first; fall back to ScrapingBee
      only if the archive is missing or smaller than MIN_S3_HTML_BYTES.
    - precheck_status: if the caller already ran forbes_status_check for this
      URL, pass its result here (200 skips the redirect guard's duplicate
      request; 0/None means unknown → the guard checks itself).

    The S3 path is what's protecting us from Forbes anti-bot blocks while ScrapingBee
    is being aggressively rate-limited.

    `meta`: optional caller-supplied dict. When provided, it's populated with
    `archive_status` ("hit"/"miss"/"error"/"skipped") and, on error,
    `archive_error` (the S3 error code). This lets callers distinguish a genuine
    archive MISS from an S3 ACCESS error (expired creds / AccessDenied) instead of
    treating both as "no archive" — both still fall back to ScrapingBee, but the
    error case can now be surfaced (task #22). Existing callers that don't pass
    `meta` are unaffected.
    """
    if url_has_check_b(url):
        logger.info("fetch_html: check=b URL, ScrapingBee only | url={} render_js={}", url, render_js)
        if meta is not None:
            meta["archive_status"] = "skipped"
        return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)

    if force_live:
        logger.info("fetch_html: force_live=True, skipping S3 | url={}", url)
        if meta is not None:
            meta["archive_status"] = "skipped"
        return await _fetch_html_scrapingbee(url, render_js, country_code, timeout_s)

    archive_status = ARCHIVE_ERROR
    archive_detail: Optional[str] = None
    try:
        html_s3, s3_last_modified, archive_status, archive_detail = await asyncio.to_thread(
            fetch_html_from_s3_ex, url
        )
    except Exception as e:  # noqa: BLE001
        logger.warning("fetch_html: S3 read raised, falling back to ScrapingBee | url={} err={}", url, e)
        html_s3, s3_last_modified, archive_status, archive_detail = None, None, ARCHIVE_ERROR, type(e).__name__

    if meta is not None:
        meta["archive_status"] = archive_status
        if archive_detail:
            meta["archive_error"] = archive_detail

    # An S3 ACCESS error (not a miss) means our archive path is broken — log it
    # loudly and distinctly so it doesn't hide behind the routine "S3 miss" line
    # below. We still fall through to ScrapingBee so cataloguing isn't blocked,
    # but a sustained run of these means credentials/KMS need attention.
    if archive_status == ARCHIVE_ERROR:
        logger.warning(
            "fetch_html: S3 ACCESS ERROR (not a miss) | url={} detail={} — "
            "falling back to ScrapingBee (archive path is degraded)",
            url, archive_detail or "unknown",
        )

    if html_s3 and len(html_s3) >= MIN_S3_HTML_BYTES:
        # REDIRECT GUARD (hurricane-erin bug). The archive stores whatever HTML
        # the crawl landed on under the ORIGINAL URL key — when a URL 301s, the
        # archived HTML is the redirect TARGET's page. Serving that as a 200
        # catalogued a dead URL with another page's content. So never trust an
        # S3 hit without confirming the URL still resolves 200 on the first
        # hop. The check is free (whitelisted UA, no ScrapingBee credits).
        live_status = precheck_status or 0
        live_location: Optional[str] = None
        if not live_status:
            live_status, live_location = await forbes_status_check(url)
        if 300 <= live_status < 400:
            logger.warning(
                "fetch_html: S3 hit DISCARDED — URL redirects (first-hop {}) | url={} -> {}",
                live_status, url, live_location or "?",
            )
            if meta is not None:
                meta["archive_status"] = "redirected"
                meta["status_verified"] = True
            return live_status, "", live_location
        if live_status == 404:
            logger.warning("fetch_html: S3 hit DISCARDED — URL is 404 | url={}", url)
            if meta is not None:
                meta["status_verified"] = True
            return 404, "", None
        status_verified = 200 <= live_status < 300
        if meta is not None:
            meta["status_verified"] = status_verified
        if not status_verified:
            # Both the caller's pre-check and ours came back inconclusive
            # (0 = network failure / rate limit) or some odd status. Still
            # serve the archive so cataloguing isn't blocked, but flag it so
            # callers don't self-heal the page row to 200 on this evidence.
            logger.warning(
                "fetch_html: serving S3 archive with UNVERIFIED live status ({}) | url={}",
                live_status, url,
            )
        logger.info(
            "fetch_html: S3 hit | url={} bytes={} last_modified={} render_js={} live_status={}",
            url,
            len(html_s3),
            s3_last_modified.isoformat() if s3_last_modified else None,
            render_js,
            live_status,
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
    force_live: bool = False,
) -> bytes:
    """Capture a full-page screenshot.

    - URLs with `?check=b`: ScrapingBee only (S3 archive rarely matches CMS variants).
    - `force_live=True`: skip the S3 archive entirely and go straight to ScrapingBee
      (use when the archive may be stale and you want the truly-live page).
    - Other URLs: try S3 archive + local Playwright render first; fall back to
      ScrapingBee if the archive is missing or the render fails.
    """
    if force_live:
        logger.info("fetch_screenshot: force_live, ScrapingBee only | url={}", url)
    elif not url_has_check_b(url):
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
