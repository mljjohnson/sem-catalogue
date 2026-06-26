"""
GraphQL service for the crawler endpoint to get updated URLs
"""
import os
import requests
import logging
from typing import List, Dict, Optional
from datetime import datetime, timedelta
from ..core.config import settings

logger = logging.getLogger(__name__)

class CrawlerGraphQLService:
    """Service to interact with the GraphQL crawler endpoint"""
    
    def __init__(self):
        self.base_url = "http://sandbox-crawler-alb-567754458.us-east-1.elb.amazonaws.com/graphql"
        self.api_token = settings.crawler_api_token
        if not self.api_token:
            logger.warning("CRAWLER_API_TOKEN not set - GraphQL calls will fail")
    
    def _make_graphql_request(self, query: str, variables: dict) -> Optional[dict]:
        """
        Make a GraphQL request to the crawler endpoint
        
        Args:
            query: GraphQL query string
            variables: Query variables
            
        Returns:
            Response data or None if failed
        """
        headers = {
            "Content-Type": "application/json",
            "Authorization": self.api_token  # Raw token based on Postman working
        }
        
        payload = {
            "query": query,
            "variables": variables
        }
        
        try:
            logger.info(f"Making GraphQL request to {self.base_url}")
            response = requests.post(
                self.base_url, 
                json=payload, 
                headers=headers,
                timeout=30
            )
            
            logger.info(f"GraphQL response status: {response.status_code}")
            
            if response.status_code == 200:
                data = response.json()
                if "errors" in data:
                    logger.error(f"GraphQL errors: {data['errors']}")
                    return None
                return data.get("data")
            else:
                logger.error(f"GraphQL request failed: {response.status_code} - {response.text}")
                return None
                
        except Exception as e:
            logger.error(f"GraphQL request exception: {e}")
            return None
    
    def get_updated_pages(self, date: str, site_name: str = "health", post_type: Optional[str] = None) -> List[Dict]:
        """
        Get pages updated on a specific date

        Args:
            date: Date in YYYY-MM-DD format
            site_name: Site name to filter by (default: "health")
            post_type: Post type to filter by (e.g. "SEM", "SEO"). None = all
                types. NOTE: a hardcoded "SEM" filter silently hides SEO pages
                (e.g. /advisor/banking/best-credit-unions is postType SEO), so
                the default is None to return everything.

        Returns:
            List of updated page dictionaries
        """
        # postType is only included in the condition (and the variable list) when
        # the caller asks for one — otherwise an unused $postType variable would
        # trip GraphQL validation, and a null condition would match IS NULL.
        pt_decl = ", $postType: String" if post_type else ""
        cond = "siteName: $siteName" + (", postType: $postType" if post_type else "")
        query = f"""
        query GetPosts($siteName: String{pt_decl}, $postUrlContains: String, $lastModifiedPrefix: String, $first: Int!, $offset: Int!) {{
            postsConnection(
                condition: {{{cond}}},
                first: $first,
                offset: $offset,
                filter: {{
                    postUrl: {{ includesInsensitive: $postUrlContains }},
                    lastModifiedDate: {{ includesInsensitive: $lastModifiedPrefix }}
                }},
                orderBy: LAST_MODIFIED_DATE_DESC
            ) {{
                nodes {{
                    postUrl
                    postType
                    publishedDate
                    lastModifiedDate
                    annotationsConnection {{
                        totalCount
                    }}
                    crawlMetadatum {{
                        htmlPath
                        crawlDate
                    }}
                }}
            }}
        }}
        """

        variables = {
            "siteName": site_name,
            "postUrlContains": None,  # No URL filtering
            "lastModifiedPrefix": date,  # Filter by date
            "first": 100,  # Get up to 100 results per request
            "offset": 0
        }
        if post_type:
            variables["postType"] = post_type
        
        all_pages = []
        
        # Paginate through results
        while True:
            logger.info(f"Fetching pages for {date}, offset: {variables['offset']}")
            
            data = self._make_graphql_request(query, variables)
            if not data:
                logger.error("Failed to get GraphQL data")
                break
            
            posts_connection = data.get("postsConnection")
            if not posts_connection:
                logger.error("No postsConnection in response")
                break
            
            nodes = posts_connection.get("nodes", [])
            if not nodes:
                logger.info(f"No more pages found, stopping pagination")
                break
            
            # Process nodes and add to results
            for node in nodes:
                page_data = {
                    "url": node.get("postUrl"),
                    "post_type": node.get("postType"),
                    "published_date": node.get("publishedDate"),
                    "last_modified_date": node.get("lastModifiedDate"),
                    "annotations_count": node.get("annotationsConnection", {}).get("totalCount", 0),
                    "crawl_data": node.get("crawlMetadatum")
                }
                all_pages.append(page_data)
            
            # Update offset for next iteration
            variables["offset"] += len(nodes)
            
            # Break if we got fewer results than requested (end of data)
            if len(nodes) < variables["first"]:
                break
        
        logger.info(f"Found {len(all_pages)} updated pages for {date}")
        return all_pages
    
    def get_all_updated_pages(self, target_date: str = None) -> List[Dict]:
        """
        Get all pages updated on the target date (defaults to yesterday)
        
        Args:
            target_date: Date in YYYY-MM-DD format (defaults to yesterday)
            
        Returns:
            List of updated page dictionaries
        """
        if not target_date:
            target_date = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
        
        logger.info(f"Getting all updated pages for {target_date}")
        return self.get_updated_pages(target_date)
    
    def get_updated_pages_last_n_days(self, days: int = 1) -> List[Dict]:
        """
        Get all pages updated in the last N days
        
        Args:
            days: Number of days to look back
            
        Returns:
            List of updated page dictionaries
        """
        all_pages = []
        for i in range(days):
            date = (datetime.now() - timedelta(days=i+1)).strftime("%Y-%m-%d")
            pages = self.get_updated_pages(date)
            all_pages.extend(pages)
        
        logger.info(f"Found {len(all_pages)} pages updated in last {days} day(s)")
        return all_pages
    
    # Sites we sweep when the caller doesn't pin a specific one. The crawler
    # filters by siteName, so "all updated pages" means querying each site.
    DEFAULT_SITE_NAMES = ("advisor", "health", "home", "betting")
    # Guardrail: a wide date range * many sites = a lot of paginated GraphQL
    # calls. Cap the span so a fat-fingered range can't hammer the endpoint.
    MAX_RANGE_DAYS = 92

    def get_updated_pages_in_range(
        self,
        start_date: str,
        end_date: str,
        site_names: Optional[List[str]] = None,
        post_type: Optional[str] = None,
    ) -> List[Dict]:
        """Get pages whose lastModifiedDate falls in [start_date, end_date] (inclusive).

        Dates are YYYY-MM-DD. Sweeps each day x each site, dedupes by URL keeping
        the most recent lastModifiedDate, and returns newest-first. If site_names
        is omitted, DEFAULT_SITE_NAMES are swept.
        """
        sites = [s for s in (site_names or self.DEFAULT_SITE_NAMES) if s]
        try:
            sd = datetime.strptime(start_date, "%Y-%m-%d").date()
            ed = datetime.strptime(end_date, "%Y-%m-%d").date()
        except (TypeError, ValueError):
            logger.error(f"Bad date range: start={start_date} end={end_date}")
            return []
        if ed < sd:
            sd, ed = ed, sd
        if (ed - sd).days > self.MAX_RANGE_DAYS:
            logger.warning(
                f"Range {sd}..{ed} exceeds {self.MAX_RANGE_DAYS} days; clamping start."
            )
            sd = ed - timedelta(days=self.MAX_RANGE_DAYS)

        merged: Dict[str, Dict] = {}
        cursor = sd
        while cursor <= ed:
            ds = cursor.strftime("%Y-%m-%d")
            for site in sites:
                for page in self.get_updated_pages(ds, site_name=site, post_type=post_type):
                    url = page.get("url")
                    if not url:
                        continue
                    page = {**page, "site_name": site}
                    prev = merged.get(url)
                    if prev is None or (page.get("last_modified_date") or "") > (prev.get("last_modified_date") or ""):
                        merged[url] = page
            cursor += timedelta(days=1)

        pages = sorted(
            merged.values(),
            key=lambda p: p.get("last_modified_date") or "",
            reverse=True,
        )
        logger.info(f"Found {len(pages)} unique pages updated {sd}..{ed} across sites {sites}")
        return pages

    def get_posts_by_url(
        self,
        site_name: str,
        post_url_contains: str,
        limit: int = 1,
        post_type: Optional[str] = None,
    ) -> List[Dict]:
        """
        Get posts by URL pattern

        Args:
            site_name: Site name to filter by
            post_url_contains: URL pattern to search for
            limit: Maximum number of results
            post_type: Post type to filter by (e.g. "SEM", "SEO"). None = all
                types. A hardcoded "SEM" filter silently hides SEO pages (e.g.
                /advisor/banking/best-credit-unions is postType SEO), so the
                default is None to return everything.

        Returns:
            List of matching page dictionaries
        """
        # Only declare/condition $postType when the caller pins one — an unused
        # variable trips GraphQL validation and a null condition matches IS NULL.
        pt_decl = ", $postType: String" if post_type else ""
        cond = "siteName: $siteName" + (", postType: $postType" if post_type else "")
        query = f"""
        query GetPosts($siteName: String{pt_decl}, $postUrlContains: String, $first: Int!, $offset: Int!) {{
            postsConnection(
                condition: {{{cond}}},
                first: $first,
                offset: $offset,
                filter: {{
                    postUrl: {{ includesInsensitive: $postUrlContains }}
                }},
                orderBy: LAST_MODIFIED_DATE_DESC
            ) {{
                nodes {{
                    postUrl
                    postType
                    publishedDate
                    lastModifiedDate
                    annotationsConnection {{
                        totalCount
                    }}
                    crawlMetadatum {{
                        htmlPath
                        crawlDate
                    }}
                }}
            }}
        }}
        """

        variables = {
            "siteName": site_name,
            "postUrlContains": post_url_contains,
            "first": limit,
            "offset": 0
        }
        if post_type:
            variables["postType"] = post_type

        data = self._make_graphql_request(query, variables)
        if not data:
            return []

        posts_connection = data.get("postsConnection")
        if not posts_connection:
            return []

        nodes = posts_connection.get("nodes", [])

        results = []
        for node in nodes:
            page_data = {
                "url": node.get("postUrl"),
                "post_type": node.get("postType"),
                "published_date": node.get("publishedDate"),
                "last_modified_date": node.get("lastModifiedDate"),
                "annotations_count": node.get("annotationsConnection", {}).get("totalCount", 0),
                "crawl_data": node.get("crawlMetadatum")
            }
            results.append(page_data)

        return results

    def _infer_site_name_from_url(self, url: str) -> str:
        """Infer crawler siteName from URL. Returns one of: advisor, health, home, betting, expertise, etc."""
        url_lower = (url or "").lower()
        if "forbes.com/advisor" in url_lower:
            return "advisor"
        if "forbes.com/health" in url_lower:
            return "health"
        if "forbes.com/home" in url_lower:
            return "home"
        if "forbes.com/betting" in url_lower:
            return "betting"
        if "expertise.com" in url_lower:
            return "expertise"
        if "dream-advisor" in url_lower or "dreamadvisor" in url_lower:
            return "dream-advisor"
        # Default for Forbes URLs
        if "forbes.com" in url_lower:
            return "health"
        return "health"

    @staticmethod
    def _normalize_path(url: str) -> str:
        """Reduce a URL to a comparable path: drop scheme/host, querystring,
        fragment and any trailing slash, lowercased. Both our input and the
        crawler's stored postUrl run through this so exact matching is robust to
        trailing-slash / case differences.
        """
        u = (url or "").strip()
        path = u.split(".com", 1)[-1] if ".com" in u else u
        return path.split("?", 1)[0].split("#", 1)[0].rstrip("/").lower()

    def get_url_last_updated(self, url: str, site_name: Optional[str] = None) -> Optional[Dict]:
        """
        Get last updated date/time for a URL from the crawler (Method 2: by URL).

        Args:
            url: Full URL (e.g. https://www.forbes.com/health/l/best-anti-aging-treatments)
            site_name: Optional. If not provided, inferred from URL (health, advisor, etc.)

        Returns:
            Dict with post_url, published_date, last_modified_date, crawl_date, html_path, etc.
            None if URL not found in crawler.
        """
        if not url or not url.strip():
            return None
        url = url.strip()
        site = site_name or self._infer_site_name_from_url(url)
        # Use path portion for search - crawler stores full URLs, includesInsensitive matches substring.
        # Strip any querystring/fragment and the trailing slash: the crawler stores
        # canonical URLs WITHOUT a trailing slash, so "/best-credit-unions/" would
        # never match "/best-credit-unions".
        target_path = self._normalize_path(url)
        # includesInsensitive is a loose SUBSTRING match, so "/banking/best-banks"
        # also matches "/banking/best-banks-in-ohio" et al. Ordered by
        # last-modified-desc, the wrong (more recently changed) sibling floats to
        # the top. So fetch a batch and pick the row whose path matches EXACTLY.
        candidates = self.get_posts_by_url(site, target_path, limit=100)
        if not candidates:
            return None
        p = next(
            (c for c in candidates if self._normalize_path(c.get("url") or "") == target_path),
            None,
        )
        if p is None:
            # No exact match (only looser siblings). Don't return a different
            # page — that's worse than admitting we didn't find it.
            return None
        crawl_data = p.get("crawl_data") or {}
        return {
            "url": p.get("url"),
            "post_type": p.get("post_type"),
            "published_date": p.get("published_date"),
            "last_modified_date": p.get("last_modified_date"),
            "crawl_date": crawl_data.get("crawlDate"),
            "html_path": crawl_data.get("htmlPath"),
            "annotations_count": p.get("annotations_count", 0),
        }
    
    def test_connection(self) -> bool:
        """
        Test the GraphQL connection with a simple query
        
        Returns:
            True if connection successful, False otherwise
        """
        logger.info("Testing GraphQL connection...")
        
        # Simple query to test connectivity
        query = """
        query TestConnection {
            postsConnection(first: 1, offset: 0) {
                nodes {
                    postUrl
                }
            }
        }
        """
        
        variables = {}
        
        data = self._make_graphql_request(query, variables)
        success = data is not None
        
        if success:
            logger.info("✅ GraphQL connection test successful")
        else:
            logger.error("❌ GraphQL connection test failed")
        
        return success

# Global service instance
crawler_graphql_service = CrawlerGraphQLService()




