"""S3 utilities for fetching archived HTML from S3 bucket."""
from datetime import datetime
from pathlib import Path
from typing import Optional, Tuple
from urllib.parse import urlparse
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from loguru import logger

from app.core.config import settings
from app.core.environment import env

# Where the local credential helper writes rotated STS creds. The script
# (scripts/aws/auto_refresh_aws_creds.sh) rewrites these three AWS_* lines in
# backend/.env every ~50 min. s3_utils.py lives at backend/app/utils/, so the
# backend dir (which holds .env) is two parents up.
_ENV_FILE = Path(__file__).resolve().parents[2] / ".env"


def _fresh_aws_creds() -> dict:
    """Read the latest AWS_* credentials from the .env file at call time.

    Why re-read instead of using `settings`: pydantic BaseSettings loads .env
    exactly once at startup. The local helper rotates short-lived STS creds into
    backend/.env every ~50 min, so a long-running dev server would keep using the
    creds it booted with and start failing the moment they expire. Re-reading the
    file each time we build an S3 client picks up the rotated values without a
    restart. Falls back to the startup `settings` values if the file is missing
    or unreadable. Dev/local only — ECS uses the task-role default chain.
    """
    creds = {
        "aws_access_key_id": settings.aws_access_key_id,
        "aws_secret_access_key": settings.aws_secret_access_key,
        "aws_session_token": settings.aws_session_token,
    }
    try:
        from dotenv import dotenv_values  # noqa: PLC0415

        vals = dotenv_values(_ENV_FILE)
        ak = vals.get("AWS_ACCESS_KEY_ID")
        sk = vals.get("AWS_SECRET_ACCESS_KEY")
        st = vals.get("AWS_SESSION_TOKEN")
        if ak and sk:
            creds["aws_access_key_id"] = ak
            creds["aws_secret_access_key"] = sk
            creds["aws_session_token"] = st or None
    except Exception as e:  # noqa: BLE001
        logger.debug(f"[S3] Could not re-read .env creds ({e}); using startup settings")
    return creds


def _create_s3_client(config=None):
    """
    Create S3 client with environment-aware credential resolution.
    - Local/dev: Uses explicit AWS credentials from env vars if available
    - ECS: Uses task role (default credential chain) automatically

    `config` is an optional botocore Config (e.g. short timeouts + few retries)
    for callers that need fast-fail behaviour instead of boto's default
    multi-retry backoff (which can hang for ~1 min on expired credentials).

    Note: This function is prefixed with _ but is used by test scripts.
    """
    region = settings.aws_region or "us-east-1"
    endpoint_url = settings.aws_s3_endpoint_url

    kwargs = {"region_name": region}
    if config is not None:
        kwargs["config"] = config
    if endpoint_url and endpoint_url.strip().lower() != "none":
        kwargs["endpoint_url"] = endpoint_url
    
    # Environment-aware credential resolution
    if env.is_development or env.is_local:
        logger.info("[S3] Local/Development mode detected. Using explicit AWS credentials from env if available.")
        # Re-read .env so rotated STS creds (refreshed ~every 50 min) are picked
        # up without restarting the server. See _fresh_aws_creds.
        fresh = _fresh_aws_creds()
        if fresh["aws_access_key_id"] and fresh["aws_secret_access_key"]:
            # Only log that credentials are set, never the actual values
            logger.debug(f"[S3] Using AWS_ACCESS_KEY_ID (set), AWS_SECRET_ACCESS_KEY (set), token_set={bool(fresh['aws_session_token'])}")
            kwargs["aws_access_key_id"] = fresh["aws_access_key_id"]
            kwargs["aws_secret_access_key"] = fresh["aws_secret_access_key"]
            if fresh["aws_session_token"]:
                kwargs["aws_session_token"] = fresh["aws_session_token"]
        else:
            logger.warning("[S3] Missing local AWS credentials; will use default credential chain.")
    else:
        logger.info("[S3] Non-dev environment detected (e.g., ECS). Using default credential chain (task role/IMDS).")
    
    logger.info(f"[S3] Creating S3 client | region={region} | endpoint_url={endpoint_url or 'default'}")
    return boto3.client("s3", **kwargs)


def possible_s3_keys_for_url(url: str) -> list[str]:
    """
    Generate S3 key candidates for a URL.
    Policy:
      - Normalize forbes.com host to 'www.'
      - Include query parameters in the key
      - If path ends with .html → use it as-is
      - Otherwise → use '<path>/index.html' only (no '.html' fallback)
      - Query parameters are included as '?param=value' in the key
    """
    p = urlparse(url)
    host = p.netloc or ""
    if "forbes.com" in host and not host.startswith("www."):
        host = "www." + host
    
    raw_path = (p.path or "/").strip("/")
    
    # Include query parameters if present
    # Try multiple formats since S3 key format may vary:
    # 1. Query as directory: path/?query/index.html
    # 2. Query as directory without index.html: path/?query
    # 3. Query after filename: path/index.html?query
    # 4. Query URL-encoded after filename: path/index.html%3Fquery
    keys = []
    
    if not raw_path:
        if p.query:
            # Try query as directory with '?' prefix: /?query/index.html
            keys.append(f"{host}/?{p.query}/index.html")
            # Try query as directory without index.html: /?query
            keys.append(f"{host}/?{p.query}")
            # Try with '?' character after filename
            keys.append(f"{host}/index.html?{p.query}")
            # Try with URL-encoded '?' (%3F)
            keys.append(f"{host}/index.html%3F{p.query}")
            # IMPORTANT: Also try WITHOUT query parameter (as API shows htmlPath doesn't include query)
            keys.append(f"{host}/index.html")
        else:
            keys.append(f"{host}/index.html")
        return keys
    
    base = f"{host}/{raw_path}"
    if raw_path.endswith(".html"):
        if p.query:
            # Try query as directory with '?' prefix: path/?query/index.html
            path_without_html = base.rsplit('.html', 1)[0]
            keys.append(f"{path_without_html}/?{p.query}/index.html")
            # Try query as directory without index.html: path/?query
            keys.append(f"{path_without_html}/?{p.query}")
            # Try with '?' character after filename
            keys.append(f"{base}?{p.query}")
            # Try with URL-encoded '?' (%3F)
            keys.append(f"{base}%3F{p.query}")
            # IMPORTANT: Also try WITHOUT query parameter (as API shows htmlPath doesn't include query)
            keys.append(base)
        else:
            keys.append(base)
    else:
        if p.query:
            # Try query as directory with '?' prefix (CORRECT FORMAT): path/?query/index.html
            keys.append(f"{base.rstrip('/')}/?{p.query}/index.html")
            # Try query as directory without index.html: path/?query
            keys.append(f"{base.rstrip('/')}/?{p.query}")
            # Try with '?' character after filename (fallback)
            keys.append(f"{base.rstrip('/')}/index.html?{p.query}")
            # Try with URL-encoded '?' (%3F) in case that's how it's stored
            keys.append(f"{base.rstrip('/')}/index.html%3F{p.query}")
            # IMPORTANT: Also try WITHOUT query parameter (as API shows htmlPath doesn't include query)
            # This matches the crawlMetadatum.htmlPath format from the API
            keys.append(f"{base.rstrip('/')}/index.html")
        else:
            keys.append(f"{base.rstrip('/')}/index.html")
    
    return keys


def fetch_html_from_s3_ex(
    url: str,
) -> Tuple[Optional[str], Optional[datetime], str, Optional[str]]:
    """Fetch archived HTML for `url`, distinguishing a genuine miss from an error.

    Returns ``(html, last_modified, status, detail)`` where ``status`` is one of
    ``ARCHIVE_HIT`` / ``ARCHIVE_MISS`` / ``ARCHIVE_ERROR`` and ``detail`` is the
    S3 error code (e.g. ``AccessDenied``, ``ExpiredToken``) when status is ERROR,
    else None.

    Why this exists (task #22): the plain ``fetch_html_from_s3`` returns
    ``(None, None)`` for BOTH "no snapshot archived for this URL" (a 404 miss,
    which is normal and expected) and "we couldn't read S3 at all" (access denied
    / expired STS creds / KMS error). Callers then silently fall back to
    ScrapingBee, so a broken S3 path looks identical to an ordinary cache miss —
    masking credential outages and the credit burn they cause. This variant lets
    the caller tell the two apart and surface the access failure distinctly.
    """
    bucket = settings.s3_archive_bucket
    if not bucket:
        logger.debug("[S3] ⏭️ S3_ARCHIVE_BUCKET not set; skipping S3 fetch")
        return None, None, ARCHIVE_ERROR, "S3_ARCHIVE_BUCKET not set"

    try:
        logger.info(f"[S3] 🔍 Attempting archived HTML fetch from bucket='{bucket}' for url='{url}'")
        # Bounded timeouts: this sync fetch runs inside async request handlers,
        # so boto3's defaults (60s connect/read x several retries) freeze the
        # whole event loop when a VPN socket stalls — observed as the dev
        # server going unresponsive for minutes. Normal fetch is ~1.5s.
        from botocore.config import Config  # noqa: PLC0415

        s3 = _create_s3_client(
            config=Config(connect_timeout=5, read_timeout=30, retries={"max_attempts": 2})
        )

        for key in possible_s3_keys_for_url(url):
            try:
                logger.info(f"[S3] 📥 Checking s3://{bucket}/{key} for archived HTML")
                obj = s3.get_object(Bucket=bucket, Key=key)
                body = obj["Body"].read()
                last_modified: Optional[datetime] = obj.get("LastModified")
                lm_str = last_modified.isoformat() if last_modified else "unknown"
                s3_metadata = obj.get("Metadata") or {}
                if s3_metadata:
                    logger.info("[S3] Object metadata keys: {}", list(s3_metadata.keys()))
                logger.info(
                    "[S3] ✅ Found archived HTML -> s3://{}/{} (bytes={} last_modified={} metadata_keys={})",
                    bucket,
                    key,
                    len(body),
                    lm_str,
                    list(s3_metadata.keys()) or "none",
                )
                return body.decode("utf-8", errors="ignore"), last_modified, ARCHIVE_HIT, None
            except ClientError as ce:
                err = ce.response.get("Error", {})
                code = err.get("Code")
                req_id = ce.response.get('ResponseMetadata', {}).get('RequestId')
                host_id = ce.response.get('ResponseMetadata', {}).get('HostId')
                msg = err.get('Message') or err.get('message')
                logger.info(f"[S3] ❌ ClientError code={code} message={msg} request_id={req_id} host_id={host_id}")
                if code in ("404", "NoSuchKey", "NotFound"):
                    # Key genuinely not archived — try the next candidate (if any).
                    logger.debug(f"[S3] Key not found (404), trying next candidate...")
                    continue
                # Access/credential/KMS errors won't improve for other keys → stop
                # and report ERROR (distinct from a miss) so the caller can surface it.
                logger.warning(
                    f"[S3] ⚠️ Access/credential error (code={code}) for {key}; "
                    f"treating as ARCHIVE_ERROR (not a miss), skipping remaining candidates"
                )
                return None, None, ARCHIVE_ERROR, str(code)
        # Every candidate key returned 404 → genuine miss, S3 is reachable.
        return None, None, ARCHIVE_MISS, None
    except (ClientError, NoCredentialsError) as e:
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if isinstance(e, ClientError) else type(e).__name__
        logger.warning(f"[S3] ⚠️ Error accessing bucket '{bucket}' (code={code}); ARCHIVE_ERROR")
        return None, None, ARCHIVE_ERROR, str(code)
    except Exception as e:
        logger.warning(f"[S3] ⚠️ Unexpected error fetching from S3: {e}")
        return None, None, ARCHIVE_ERROR, type(e).__name__


def fetch_html_from_s3(url: str) -> Tuple[Optional[str], Optional[datetime]]:
    """
    Try to fetch previously archived HTML for URL from S3.

    Returns (html, last_modified) where last_modified is the object's S3 LastModified
    timestamp when found, else (None, None).

    Back-compat shim over ``fetch_html_from_s3_ex`` for callers that don't need to
    distinguish a miss from an access error. New code that does should call the
    ``_ex`` variant directly.
    """
    html, last_modified, _status, _detail = fetch_html_from_s3_ex(url)
    return html, last_modified


def create_probe_client():
    """A fast-fail S3 client for existence probes.

    Short connect/read timeouts and a single attempt so a batch of probes can't
    hang for ~1 min apiece when credentials are expired — we want to surface the
    access problem quickly, not stall the campaign.
    """
    from botocore.config import Config  # noqa: PLC0415
    cfg = Config(connect_timeout=4, read_timeout=4, retries={"max_attempts": 1})
    return _create_s3_client(config=cfg)


# Probe outcomes.
ARCHIVE_HIT = "hit"      # an archived snapshot exists
ARCHIVE_MISS = "miss"    # bucket reachable, but no snapshot for this URL (404)
ARCHIVE_ERROR = "error"  # couldn't tell (no bucket / access denied / timeout)


def probe_archived_html(url: str, s3=None) -> str:
    """Probe S3 for an archived snapshot of `url`, distinguishing miss vs error.

    Returns ARCHIVE_HIT / ARCHIVE_MISS / ARCHIVE_ERROR. The error case matters:
    "no snapshot" (miss) and "S3 access is broken" (error, e.g. expired AWS
    credentials) need very different messaging to the user.
    """
    bucket = settings.s3_archive_bucket
    if not bucket:
        return ARCHIVE_ERROR
    try:
        client = s3 or create_probe_client()
        for key in possible_s3_keys_for_url(url):
            try:
                client.head_object(Bucket=bucket, Key=key)
                return ARCHIVE_HIT
            except ClientError as ce:
                code = ce.response.get("Error", {}).get("Code")
                if code in ("404", "NoSuchKey", "NotFound"):
                    continue
                # Access/credential errors won't improve for other keys → stop.
                return ARCHIVE_ERROR
        return ARCHIVE_MISS
    except (ClientError, NoCredentialsError):
        return ARCHIVE_ERROR
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[S3] ⚠️ Unexpected error in probe_archived_html({url}): {e}")
        return ARCHIVE_ERROR


def has_archived_html(url: str, s3=None) -> bool:
    """True iff an archived HTML snapshot exists for `url` (see probe_archived_html)."""
    return probe_archived_html(url, s3=s3) == ARCHIVE_HIT


def s3_last_modified_for_url(url: str, s3=None) -> dict:
    """When was the S3 archive last written with a scrape for `url`?

    Uses head_object (no body download) across the candidate keys and returns the
    first match's LastModified timestamp. Distinguishes the three outcomes that
    matter to a human looking this up:

      {"status": "hit",   "bucket", "key", "last_modified" (ISO), "size"}
      {"status": "miss",  "bucket"}                 # bucket reachable, no snapshot
      {"status": "error", "bucket", "detail"}       # no bucket / access denied / timeout

    `last_modified` is the S3 object's own LastModified — i.e. when the scraper
    last overwrote the archived HTML for this page.
    """
    bucket = settings.s3_archive_bucket
    if not bucket:
        return {"status": ARCHIVE_ERROR, "bucket": None, "detail": "S3_ARCHIVE_BUCKET not set"}
    try:
        client = s3 or create_probe_client()
        for key in possible_s3_keys_for_url(url):
            try:
                head = client.head_object(Bucket=bucket, Key=key)
                lm: Optional[datetime] = head.get("LastModified")
                return {
                    "status": ARCHIVE_HIT,
                    "bucket": bucket,
                    "key": key,
                    "last_modified": lm.isoformat() if lm else None,
                    "size": head.get("ContentLength"),
                }
            except ClientError as ce:
                code = ce.response.get("Error", {}).get("Code")
                if code in ("404", "NoSuchKey", "NotFound"):
                    continue
                # Access/credential errors won't improve for other keys → stop.
                return {"status": ARCHIVE_ERROR, "bucket": bucket, "detail": str(code)}
        return {"status": ARCHIVE_MISS, "bucket": bucket}
    except (ClientError, NoCredentialsError) as e:
        detail = type(e).__name__
        if isinstance(e, ClientError):
            detail = str(e.response.get("Error", {}).get("Code") or detail)
        return {"status": ARCHIVE_ERROR, "bucket": bucket, "detail": detail}
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[S3] ⚠️ Unexpected error in s3_last_modified_for_url({url}): {e}")
        return {"status": ARCHIVE_ERROR, "bucket": bucket, "detail": str(e)}

