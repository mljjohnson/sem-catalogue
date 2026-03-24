"""S3 utilities for fetching archived HTML from S3 bucket."""
from datetime import datetime
from typing import Optional, Tuple
from urllib.parse import urlparse
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from loguru import logger

from app.core.config import settings
from app.core.environment import env


def _create_s3_client():
    """
    Create S3 client with environment-aware credential resolution.
    - Local/dev: Uses explicit AWS credentials from env vars if available
    - ECS: Uses task role (default credential chain) automatically
    
    Note: This function is prefixed with _ but is used by test scripts.
    """
    region = settings.aws_region or "us-east-1"
    endpoint_url = settings.aws_s3_endpoint_url
    
    kwargs = {"region_name": region}
    if endpoint_url and endpoint_url.strip().lower() != "none":
        kwargs["endpoint_url"] = endpoint_url
    
    # Environment-aware credential resolution
    if env.is_development or env.is_local:
        logger.info("[S3] Local/Development mode detected. Using explicit AWS credentials from env if available.")
        if settings.aws_access_key_id and settings.aws_secret_access_key:
            # Only log that credentials are set, never the actual values
            logger.debug(f"[S3] Using AWS_ACCESS_KEY_ID (set), AWS_SECRET_ACCESS_KEY (set), token_set={bool(settings.aws_session_token)}")
            kwargs["aws_access_key_id"] = settings.aws_access_key_id
            kwargs["aws_secret_access_key"] = settings.aws_secret_access_key
            if settings.aws_session_token:
                kwargs["aws_session_token"] = settings.aws_session_token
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


def fetch_html_from_s3(url: str) -> Tuple[Optional[str], Optional[datetime]]:
    """
    Try to fetch previously archived HTML for URL from S3.

    Returns (html, last_modified) where last_modified is the object's S3 LastModified
    timestamp when found, else (None, None).
    """
    bucket = settings.s3_archive_bucket
    if not bucket:
        logger.debug("[S3] ⏭️ S3_ARCHIVE_BUCKET not set; skipping S3 fetch")
        return None, None

    try:
        logger.info(f"[S3] 🔍 Attempting archived HTML fetch from bucket='{bucket}' for url='{url}'")
        s3 = _create_s3_client()

        for key in possible_s3_keys_for_url(url):
            try:
                logger.info(f"[S3] 📥 Checking s3://{bucket}/{key} for archived HTML")
                obj = s3.get_object(Bucket=bucket, Key=key)
                body = obj["Body"].read()
                last_modified: Optional[datetime] = obj.get("LastModified")
                lm_str = last_modified.isoformat() if last_modified else "unknown"
                logger.info(
                    "[S3] ✅ Found archived HTML -> s3://{}/{} (bytes={} last_modified={})",
                    bucket,
                    key,
                    len(body),
                    lm_str,
                )
                return body.decode("utf-8", errors="ignore"), last_modified
            except ClientError as ce:
                err = ce.response.get("Error", {})
                code = err.get("Code")
                req_id = ce.response.get('ResponseMetadata', {}).get('RequestId')
                host_id = ce.response.get('ResponseMetadata', {}).get('HostId')
                msg = err.get('Message') or err.get('message')
                logger.info(f"[S3] ❌ ClientError code={code} message={msg} request_id={req_id} host_id={host_id}")
                if code in ("404", "NoSuchKey"):
                    # Try next candidate (if any)
                    logger.debug(f"[S3] Key not found (404), trying next candidate...")
                    continue
                # On access/credential related errors, stop further attempts
                if code in ("AccessDenied", "InvalidToken", "KMS.AccessDeniedException"):
                    logger.warning(f"[S3] ⚠️ Access denied or invalid token for {key}; skipping remaining candidates")
                    return None, None
                # Other errors: do not loop excessively
                logger.warning(f"[S3] ⚠️ Error accessing key {key} (code={code}); stopping S3 lookup")
                return None, None
    except (ClientError, NoCredentialsError) as e:
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if isinstance(e, ClientError) else type(e).__name__
        logger.info(f"[S3] ⚠️ Error accessing bucket '{bucket}' (code={code}); falling back to live fetch")
        return None, None
    except Exception as e:
        logger.warning(f"[S3] ⚠️ Unexpected error fetching from S3: {e}")
        return None, None

    return None, None

