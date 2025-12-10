"""
S3-First Scraper Service Implementation
======================================

Integrates S3 archive lookup with ScrapingBee fallback for web scraping.
Based on the provided sample code, adapted for our internal linking tool architecture.
"""

import os
import logging
from urllib.parse import urlparse
from typing import Optional, List, Dict, Any
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from scrapingbee import ScrapingBeeClient
from bs4 import BeautifulSoup
import time

from app.models.schemas import PageContent
from app.services.scraper_service_interface import ScraperServiceInterface
from app.services.content_scraper import WebScraper


def _get_env_var(name: str, required: bool = True) -> Optional[str]:
    """Get environment variable with optional requirement."""
    value = os.getenv(name)
    if required and not value:
        raise ValueError(f"Required environment variable {name} is not set")
    return value


def _is_development() -> bool:
    """Check if running in development mode."""
    return os.getenv("ENVIRONMENT", "").lower() in ["dev", "development", "local"]


def _s3_client():
    """Create S3 client with environment-aware credentials."""
    # Hardcoded values for S3 configuration
    region = "eu-west-2"
    endpoint_url = _get_env_var("AWS_S3_ENDPOINT_URL", required=False)
    
    kwargs = {"region_name": region}
    if endpoint_url and endpoint_url.strip().lower() != "none":
        kwargs["endpoint_url"] = endpoint_url
    
    # Environment-aware credential resolution
    if _is_development():
        logging.info("[S3] Development mode detected. Using explicit AWS credentials from env if available.")
        access_key_id = _get_env_var("AWS_ACCESS_KEY_ID", required=False)
        secret_access_key = _get_env_var("AWS_SECRET_ACCESS_KEY", required=False)
        session_token = _get_env_var("AWS_SESSION_TOKEN", required=False)
        
        if access_key_id and secret_access_key:
            key_display = access_key_id[:4] + "***" + access_key_id[-2:]
            logging.debug(f"[S3] Using AWS_ACCESS_KEY_ID={key_display}, token_set={bool(session_token)}")
            kwargs["aws_access_key_id"] = access_key_id
            kwargs["aws_secret_access_key"] = secret_access_key
            if session_token:
                kwargs["aws_session_token"] = session_token
        else:
            logging.warning("[S3] Missing local AWS credentials; using default credential chain.")
    else:
        logging.info("[S3] Production mode detected. Using default credential chain (task role/IMDS).")
    
    logging.info(f"[S3] Creating S3 client | region={region} | endpoint_url={endpoint_url or 'default'}")
    
    # Log credential source method
    try:
        session = boto3.Session()
        creds = session.get_credentials()
        method = getattr(creds, 'method', 'unknown') if creds else 'none'
        logging.info(f"[S3] Credential source method={method}")
    except Exception as e:
        logging.info(f"[S3] Could not inspect credential source: {e}")
    
    return boto3.client("s3", **kwargs)


def possible_s3_keys_for_url(url: str) -> List[str]:
    """Generate S3 key candidates for a URL.
    
    Policy:
    - Normalize forbes.com host to 'www.'
    - If path ends with .html → use it as-is
    - Otherwise → use '<path>/index.html' only
    """
    p = urlparse(url)
    host = p.netloc or ""
    if "forbes.com" in host and not host.startswith("www."):
        host = "www." + host

    raw_path = (p.path or "/").strip("/")

    if not raw_path:
        return [f"{host}/index.html"]

    base = f"{host}/{raw_path}"
    if raw_path.endswith(".html"):
        return [base]
    return [base.rstrip("/") + "/index.html"]


def fetch_html_from_s3(url: str) -> Optional[str]:
    """Try to fetch previously archived HTML for URL from S3. Returns string or None."""
    # Hardcoded S3 bucket name
    bucket = "prod-fa-crawler"
    
    try:
        logging.info(f"[S3] Attempting archived HTML fetch from bucket='{bucket}' for url='{url}'")
        s3 = _s3_client()

        for key in possible_s3_keys_for_url(url):
            try:
                logging.info(f"[S3] Checking s3://{bucket}/{key} for archived HTML")
                obj = s3.get_object(Bucket=bucket, Key=key)
                body = obj["Body"].read()
                logging.info(f"[S3] Found archived HTML -> s3://{bucket}/{key} (bytes={len(body)})")
                return body.decode("utf-8", errors="ignore")
            except ClientError as ce:
                err = ce.response.get("Error", {})
                code = err.get("Code")
                req_id = ce.response.get('ResponseMetadata', {}).get('RequestId')
                host_id = ce.response.get('ResponseMetadata', {}).get('HostId')
                msg = err.get('Message') or err.get('message')
                logging.info(f"[S3] ClientError code={code} message={msg} request_id={req_id} host_id={host_id}")
                
                if code in ("404", "NoSuchKey"):
                    # Try next candidate (if any)
                    continue
                # On access/credential related errors, stop further attempts
                if code in ("AccessDenied", "InvalidToken", "KMS.AccessDeniedException"):
                    logging.info(f"[S3] Access denied or invalid token for {key}; skipping remaining candidates")
                    return None
                # Other errors: do not loop excessively
                return None
    except (ClientError, NoCredentialsError) as e:
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if isinstance(e, ClientError) else type(e).__name__
        logging.info(f"[S3] Error accessing bucket '{bucket}' (code={code}); falling back to live fetch")
        return None
    return None


def _get_scrapingbee_client() -> Optional[ScrapingBeeClient]:
    """Get ScrapingBee client."""
    try:
        api_key = _get_env_var("SCRAPINGBEE_API_KEY")
        return ScrapingBeeClient(api_key)
    except ValueError:
        logging.error("[ScrapingBee] SCRAPINGBEE_API_KEY not set")
        return None


def fetch_html_with_s3_first(url: str, *, configs: Optional[List[Dict[str, Any]]] = None, s3_only: bool = False) -> Optional[str]:
    """
    Fetch HTML by first attempting to read from S3 archive, then falling back to ScrapingBee.
    
    Args:
        url: The URL to fetch
        configs: Optional list of ScrapingBee configurations to try (uses defaults if None)
        s3_only: If True, only try S3 and skip ScrapingBee fallback
    
    Returns:
        HTML string or None if all strategies fail
    """
    # 1) S3 archived copy, if present
    try:
        archived_html = fetch_html_from_s3(url)
        if archived_html:
            logging.info("[WebFetch] Using archived HTML from S3 for %s", url)
            return archived_html
    except Exception as e:
        logging.info("[WebFetch] S3 lookup failed: %s", e)

    # If S3-only mode, stop here
    if s3_only:
        logging.info("[WebFetch] S3-only mode enabled, skipping ScrapingBee fallback for %s", url)
        return None

    # 2) ScrapingBee fallback
    client = _get_scrapingbee_client()
    if client is None:
        return None

    use_configs = configs or [
        {
            "render_js": "false",
            "wait": "500",
            "timeout": "3000",
            "premium_proxy": "false",
        },
        {
            "render_js": "true",
            "wait": "1000",
            "timeout": "5000",
            "premium_proxy": "false",
            "block_resources": "false",
        },
        {
            "render_js": "true",
            "wait": "1500",
            "timeout": "8000",
            "premium_proxy": "true",
            "block_resources": "false",
        },
    ]

    last_status = None
    for idx, params in enumerate(use_configs):
        try:
            logging.info("[WebFetch] ScrapingBee try %s/%s for %s", idx + 1, len(use_configs), url)
            resp = client.get(url, params=params)
            last_status = resp.status_code
            
            # Only accept 200 OK
            if resp.status_code == 200:
                return resp.content.decode("utf-8", errors="ignore")
            
            # Stop retrying on client errors (404, 301, 403, etc) - these won't change
            if resp.status_code in (301, 302, 404, 403, 410):
                logging.warning("[WebFetch] ScrapingBee status=%s (not retrying) for %s", resp.status_code, url)
                break
            
            # Retry on server errors (500, 502, 503)
            logging.warning("[WebFetch] ScrapingBee status=%s on try %s", resp.status_code, idx + 1)
            if resp.status_code >= 500:
                continue
        except Exception as se:
            logging.warning("[WebFetch] ScrapingBee error on try %s: %s", idx + 1, se)
            continue

    logging.error("[WebFetch] All strategies failed. last_status=%s for %s", last_status, url)
    return None


class S3ScraperService(ScraperServiceInterface):
    """S3-first scraper service using archived HTML with ScrapingBee fallback"""
    
    def __init__(self, s3_only: bool = False):
        # Initialize the content scraper for content extraction
        self.content_scraper = WebScraper()
        
        # Store the last scrape result to avoid duplicate scraping
        self.last_scrape_result = None
        
        # S3-only mode (skip ScrapingBee fallback)
        self.s3_only = s3_only
    
    async def scrape_content(self, url: str) -> PageContent:
        """
        Scrape content from a single URL using S3-first approach
        """
        try:
            # Use S3-first HTML fetching (with optional s3_only mode)
            html_content = fetch_html_with_s3_first(url, s3_only=self.s3_only)
            
            if not html_content:
                return PageContent(
                    url=url,
                    title="",
                    content="",
                    status="error",
                    error="Failed to fetch HTML from both S3 and ScrapingBee"
                )
            
            # Parse HTML with BeautifulSoup
            soup = BeautifulSoup(html_content, 'html.parser')
            
            # Store the soup for later use
            self.content_scraper.last_html = soup
            
            # Extract structured content using NEW ContentExtractorEngine (with all skip rules)
            from app.services.content_extractor_engine import ContentExtractorEngine
            engine = ContentExtractorEngine()
            structured_data = engine.extract_content_from_html(str(soup))
            
            if not structured_data:
                return PageContent(
                    url=url,
                    title="",
                    content="",
                    status="error",
                    error="Failed to extract structured content"
                )
            
            # Store the result for reuse
            self.last_scrape_result = {
                "url": url,
                "extracted_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "content": structured_data
            }
            
            # Extract title and content from the structured data
            title = "Unknown Title"
            content_text = ""
            meta_description = None
            
            # Get full HTML
            full_html = str(soup)
            
            for item in structured_data:
                if item.get('type') == 'metadata':
                    title = item.get('title', title)
                elif item.get('type') == 'heading':
                    content_text += f"\n\n{item.get('content', '')}\n"
                elif item.get('type') == 'paragraph':
                    # Extract text from paragraph content
                    paragraph_text = self._extract_paragraph_text(item.get('content', []))
                    if paragraph_text:
                        content_text += f"{paragraph_text}\n\n"
                elif item.get('type') == 'list':
                    # Extract text from list items
                    for list_item in item.get('items', []):
                        item_text = self._extract_paragraph_text(list_item)
                        if item_text:
                            content_text += f"• {item_text}\n"
                    content_text += "\n"
            
            return PageContent(
                url=url,
                title=title.strip(),
                content=content_text.strip(),
                meta_description=meta_description,
                status="success",
                full_html=full_html
            )
            
        except Exception as e:
            logging.error(f"Error scraping {url}: {str(e)}")
            return PageContent(
                url=url,
                title="",
                content="",
                status="error",
                error=str(e)
            )
    
    def _extract_paragraph_text(self, content_items: List) -> str:
        """Extract plain text from paragraph content items"""
        text_parts = []
        for item in content_items:
            if item.get('type') == 'text':
                text_parts.append(item.get('content', ''))
            elif item.get('type') == 'link':
                text_parts.append(item.get('text', ''))
        return ' '.join(text_parts).strip()
    
    async def scrape_multiple(self, urls: List[str]) -> List[PageContent]:
        """
        Scrape content from multiple URLs concurrently
        """
        if not urls:
            return []
        
        # Use asyncio to run multiple scraping tasks concurrently
        import asyncio
        tasks = [self.scrape_content(url) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Handle any exceptions that occurred
        page_contents = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logging.error(f"Error scraping {urls[i]}: {str(result)}")
                page_contents.append(PageContent(
                    url=urls[i],
                    title="",
                    content="",
                    status="error",
                    error=str(result)
                ))
            else:
                page_contents.append(result)
        
        return page_contents
