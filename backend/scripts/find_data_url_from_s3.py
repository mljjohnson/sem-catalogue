#!/usr/bin/env python3
"""
Script to check Airtable URLs for <a> tags with data-url attributes using S3 cached HTML.
This identifies pages that use the data-url pattern for affiliate tracking.
"""
import sys
import os
import csv
import asyncio
import boto3
from typing import List, Dict, Any
from bs4 import BeautifulSoup
from datetime import datetime

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.airtable import AirtableService
from app.services.crawler_graphql import CrawlerGraphQLService


def _is_development() -> bool:
    """Check if running in development mode."""
    return os.getenv("ENVIRONMENT", "").lower() in ["dev", "development", "local", ""]


def _get_s3_client():
    """Create S3 client with environment-aware credentials (from s3_scraper_service.py)"""
    # Hardcoded values for S3 configuration
    region = "eu-west-2"
    
    kwargs = {"region_name": region}
    
    # Environment-aware credential resolution
    if _is_development():
        print("[S3] Development mode detected. Using explicit AWS credentials from env.")
        access_key_id = os.getenv("AWS_ACCESS_KEY_ID")
        secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
        session_token = os.getenv("AWS_SESSION_TOKEN")
        
        if access_key_id and secret_access_key:
            key_display = access_key_id[:4] + "***" + access_key_id[-2:]
            print(f"[S3] Using AWS_ACCESS_KEY_ID={key_display}, has_session_token={bool(session_token)}")
            kwargs["aws_access_key_id"] = access_key_id
            kwargs["aws_secret_access_key"] = secret_access_key
            if session_token:
                kwargs["aws_session_token"] = session_token
        else:
            print("[S3] Missing local AWS credentials; using default credential chain.")
    else:
        print("[S3] Production mode detected. Using default credential chain (task role/IMDS).")
    
    return boto3.client("s3", **kwargs)


class S3HTMLFetcher:
    """Fetches HTML from S3 bucket (prod-fa-crawler)"""
    
    def __init__(self, bucket_name: str = "prod-fa-crawler"):
        self.s3_client = _get_s3_client()
        self.bucket_name = bucket_name
        print(f"[S3] Initialized with bucket: {bucket_name}, region: eu-west-2")
    
    def fetch_html_from_s3(self, html_path: str) -> str | None:
        """
        Fetch HTML content from S3
        
        Args:
            html_path: S3 object key/path
            
        Returns:
            HTML string or None if failed
        """
        try:
            response = self.s3_client.get_object(Bucket=self.bucket_name, Key=html_path)
            html_content = response['Body'].read().decode('utf-8', errors='ignore')
            return html_content
        except Exception as e:
            print(f"  ⚠️  S3 error: {str(e)[:80]}")
            return None


def check_html_for_data_url(html: str, url: str) -> Dict[str, Any]:
    """
    Parse HTML and check for <a> tags with data-url attribute
    
    Returns:
        dict with url, has_data_url, data_urls_found
    """
    try:
        soup = BeautifulSoup(html, 'html.parser')
        
        # Find all <a> tags with data-url attribute
        links_with_data_url = soup.find_all('a', attrs={'data-url': True})
        
        # Extract the data-url values
        data_urls = []
        for link in links_with_data_url:
            data_url_value = link.get('data-url', '')
            link_text = link.get_text(strip=True)
            data_product_name = link.get('data-product-name', '')
            data_cta_text = link.get('data-cta-text', '')
            
            data_urls.append({
                'data_url': data_url_value,
                'link_text': link_text or data_cta_text,
                'product_name': data_product_name,
                'full_href': link.get('href', ''),
            })
        
        return {
            'url': url,
            'has_data_url': len(data_urls) > 0,
            'data_urls': data_urls,
            'count': len(data_urls),
            'error': None
        }
        
    except Exception as e:
        return {
            'url': url,
            'has_data_url': False,
            'data_urls': [],
            'error': str(e)
        }


def save_results_to_csv(results: List[Dict], output_path: str):
    """Save results to CSV"""
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['URL', 'Has data-url', 'Count', 'Data URLs', 'Product Names', 'Link Texts', 'Error'])
        
        for result in results:
            url = result['url']
            has_data_url = result['has_data_url']
            count = result.get('count', 0)
            error = result.get('error', '')
            
            # Concatenate all data-url values
            data_urls_str = '; '.join([du['data_url'] for du in result.get('data_urls', [])])
            product_names = '; '.join([du['product_name'] for du in result.get('data_urls', []) if du['product_name']])
            link_texts = '; '.join([du['link_text'] for du in result.get('data_urls', []) if du['link_text']])
            
            writer.writerow([url, has_data_url, count, data_urls_str, product_names, link_texts, error])


def main():
    import argparse
    
    parser = argparse.ArgumentParser(description='Check Airtable URLs for data-url attributes using S3 HTML')
    parser.add_argument('--limit', type=int, help='Limit number of URLs to check', default=None)
    parser.add_argument('--output', help='Output CSV path', default='data_url_check_results.csv')
    parser.add_argument('--url', help='Check a single URL instead of all Airtable', default=None)
    parser.add_argument('--save-html', help='Save HTML to file for debugging', action='store_true')
    args = parser.parse_args()
    
    print("=" * 100)
    print("🔍 CHECKING AIRTABLE URLS FOR data-url ATTRIBUTES (using S3 HTML)")
    print("=" * 100)
    print()
    
    # Initialize services
    s3_fetcher = S3HTMLFetcher()  # Uses prod-fa-crawler by default
    crawler_service = CrawlerGraphQLService()
    
    if args.url:
        # Check single URL
        urls = [args.url]
        print(f"\n📌 Checking single URL: {args.url}\n")
    else:
        # Load URLs from Airtable
        print(f"\n📂 Fetching URLs from Airtable...")
        airtable_service = AirtableService()
        airtable_records = airtable_service.fetch_all_records()
        urls = [r.get('landing_page') for r in airtable_records if r.get('landing_page')]
        
        if not urls:
            print("❌ No URLs found in Airtable")
            return
        
        print(f"✅ Loaded {len(urls)} URLs from Airtable")
        
        if args.limit:
            urls = urls[:args.limit]
            print(f"   Limiting to first {args.limit} URLs")
    
    print(f"\n🚀 Starting checks...\n")
    
    results = []
    total = len(urls)
    
    # Progress tracking
    start_time = datetime.now()
    
    for idx, url in enumerate(urls, 1):
        # Progress display
        percent = (idx / total) * 100
        elapsed = (datetime.now() - start_time).total_seconds()
        rate = idx / elapsed if elapsed > 0 else 0
        eta_seconds = (total - idx) / rate if rate > 0 else 0
        eta_minutes = eta_seconds / 60
        
        print(f"[{idx:4d}/{total}] ({percent:5.1f}%) | ETA: {eta_minutes:5.1f}m | {url[:70]}", flush=True)
        
        try:
            # Get HTML path from crawler GraphQL
            # Extract site name from URL
            site_name = "health"
            if "forbes.com/advisor" in url:
                site_name = "advisor"
            elif "forbes.com/home" in url:
                site_name = "home"
            elif "forbes.com/betting" in url:
                site_name = "betting"
            elif "expertise.com" in url:
                site_name = "expertise"
            elif "dollargeek.com" in url:
                site_name = "dollargeek"
            
            # Get posts by URL - extract path portion for search
            url_path = url.split(".com", 1)[-1] if ".com" in url else url
            posts = crawler_service.get_posts_by_url(site_name, url_path, limit=1)
            
            if not posts:
                results.append({
                    'url': url,
                    'has_data_url': False,
                    'data_urls': [],
                    'error': 'Not found in crawler'
                })
                print(f"  ⚠️  Not found in crawler")
                continue
            
            crawl_data = posts[0].get('crawl_data')
            if not crawl_data or not crawl_data.get('htmlPath'):
                results.append({
                    'url': url,
                    'has_data_url': False,
                    'data_urls': [],
                    'error': 'No HTML path in crawler'
                })
                print(f"  ⚠️  No HTML path")
                continue
            
            html_path = crawl_data['htmlPath']
            
            # Fetch HTML from S3
            html = s3_fetcher.fetch_html_from_s3(html_path)
            
            if not html:
                results.append({
                    'url': url,
                    'has_data_url': False,
                    'data_urls': [],
                    'error': 'Failed to fetch from S3'
                })
                print(f"  ⚠️  S3 fetch failed")
                continue
            
            print(f"  📄 Fetched HTML: {len(html):,} bytes from s3://{html_path}")
            
            # Save HTML if requested
            if args.save_html:
                import re
                safe_filename = re.sub(r'[^\w\-]', '_', url.split('/')[-2] or 'index') + '.html'
                with open(safe_filename, 'w', encoding='utf-8') as f:
                    f.write(html)
                print(f"  💾 Saved HTML to: {safe_filename}")
            
            # Check for data-url
            result = check_html_for_data_url(html, url)
            results.append(result)
            
            # Debug: show what we found
            if not result['has_data_url']:
                # Count total <a> tags for comparison
                from bs4 import BeautifulSoup
                soup = BeautifulSoup(html, 'html.parser')
                all_links = soup.find_all('a')
                links_with_href = [a for a in all_links if a.get('href')]
                links_with_class = [a for a in all_links if a.get('class')]
                print(f"  🔍 Debug: {len(all_links)} <a> tags | {len(links_with_href)} with href | {len(links_with_class)} with class | 0 with data-url")
            
            if result['has_data_url']:
                print(f"  ✅ Found {result['count']} data-url elements")
            else:
                print(f"  ❌ No data-url")
            
        except Exception as e:
            results.append({
                'url': url,
                'has_data_url': False,
                'data_urls': [],
                'error': str(e)
            })
            print(f"  ⚠️  Error: {str(e)[:50]}")
    
    # Summarize results
    total_time = (datetime.now() - start_time).total_seconds()
    
    print("\n" + "=" * 100)
    print("📊 RESULTS SUMMARY")
    print("=" * 100)
    
    total_checked = len(results)
    with_data_url = sum(1 for r in results if r['has_data_url'])
    errors = sum(1 for r in results if r.get('error'))
    
    print(f"Total URLs checked:         {total_checked}")
    print(f"URLs with data-url:         {with_data_url} ({with_data_url/total_checked*100:.1f}%)")
    print(f"URLs without data-url:      {total_checked - with_data_url} ({(total_checked-with_data_url)/total_checked*100:.1f}%)")
    print(f"Errors:                     {errors}")
    print(f"Total time:                 {total_time/60:.1f} minutes")
    print(f"Average per URL:            {total_time/total_checked:.2f} seconds")
    
    # Show URLs with data-url
    if with_data_url > 0:
        print("\n" + "=" * 100)
        print("✅ URLS WITH data-url ATTRIBUTES:")
        print("=" * 100)
        
        for result in results:
            if result['has_data_url']:
                print(f"\n🔗 {result['url']}")
                print(f"   Count: {result['count']} data-url elements found")
                for du in result['data_urls'][:5]:  # Show first 5
                    print(f"   • {du['link_text'][:30]:30s} → {du['data_url'][:60]}")
                    if du['product_name']:
                        print(f"     Product: {du['product_name']}")
                if len(result['data_urls']) > 5:
                    print(f"   ... and {len(result['data_urls']) - 5} more")
    
    # Save to CSV
    print("\n" + "=" * 100)
    print(f"💾 Saving results to: {args.output}")
    save_results_to_csv(results, args.output)
    print(f"✅ Results saved")
    print("=" * 100)


if __name__ == "__main__":
    main()

