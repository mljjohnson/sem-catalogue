#!/usr/bin/env python3
"""
Script to check Airtable URLs for <a> tags with data-url attributes.
This identifies pages that use the data-url pattern for affiliate tracking.
"""
import sys
import os
import csv
import asyncio
from typing import List, Dict, Any
from bs4 import BeautifulSoup
from collections import defaultdict

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.crawler.scrape import fetch_html


async def check_url_for_data_url(url: str, semaphore: asyncio.Semaphore) -> Dict[str, Any]:
    """
    Fetch HTML for a URL and check for <a> tags with data-url attribute
    
    Returns:
        dict with url, has_data_url, data_urls_found, and error info
    """
    async with semaphore:
        try:
            print(f"  Fetching: {url}", flush=True)
            status_code, html, _ = await fetch_html(url, render_js=True)
            
            if status_code >= 400 or not html:
                return {
                    'url': url,
                    'has_data_url': False,
                    'data_urls': [],
                    'error': f'HTTP {status_code}',
                    'status_code': status_code
                }
            
            # Parse HTML
            soup = BeautifulSoup(html, 'html.parser')
            
            # Find all <a> tags with data-url attribute
            links_with_data_url = soup.find_all('a', attrs={'data-url': True})
            
            # Extract the data-url values
            data_urls = []
            for link in links_with_data_url:
                data_url_value = link.get('data-url', '')
                link_text = link.get_text(strip=True)
                data_product_name = link.get('data-product-name', '')
                
                data_urls.append({
                    'data_url': data_url_value,
                    'link_text': link_text,
                    'product_name': data_product_name,
                    'full_href': link.get('href', ''),
                })
            
            return {
                'url': url,
                'has_data_url': len(data_urls) > 0,
                'data_urls': data_urls,
                'count': len(data_urls),
                'error': None,
                'status_code': status_code
            }
            
        except Exception as e:
            return {
                'url': url,
                'has_data_url': False,
                'data_urls': [],
                'error': str(e),
                'status_code': None
            }


async def check_urls_batch(urls: List[str], max_concurrent: int = 5):
    """Check multiple URLs concurrently"""
    semaphore = asyncio.Semaphore(max_concurrent)
    tasks = [check_url_for_data_url(url, semaphore) for url in urls]
    results = await asyncio.gather(*tasks)
    return results


def load_airtable_urls(csv_path: str = None) -> List[str]:
    """Load URLs from Airtable CSV export"""
    if not csv_path:
        # Try to find the latest export
        csv_path = os.path.join(backend_dir, 'airtable_urls_export_20251112_133420.csv')
    
    if not os.path.exists(csv_path):
        print(f"❌ CSV file not found: {csv_path}")
        return []
    
    urls = []
    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            url = row.get('URL', '').strip()
            if url:
                urls.append(url)
    
    return urls


def save_results_to_csv(results: List[Dict], output_path: str):
    """Save results to CSV"""
    with open(output_path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['URL', 'Has data-url', 'Count', 'Data URLs', 'Product Names', 'Status Code', 'Error'])
        
        for result in results:
            url = result['url']
            has_data_url = result['has_data_url']
            count = result.get('count', 0)
            status_code = result.get('status_code', '')
            error = result.get('error', '')
            
            # Concatenate all data-url values
            data_urls_str = '; '.join([du['data_url'] for du in result.get('data_urls', [])])
            product_names = '; '.join([du['product_name'] for du in result.get('data_urls', []) if du['product_name']])
            
            writer.writerow([url, has_data_url, count, data_urls_str, product_names, status_code, error])


async def main():
    import argparse
    
    parser = argparse.ArgumentParser(description='Check Airtable URLs for data-url attributes')
    parser.add_argument('--csv', help='Path to Airtable CSV export', default=None)
    parser.add_argument('--limit', type=int, help='Limit number of URLs to check', default=None)
    parser.add_argument('--concurrent', type=int, help='Max concurrent requests', default=5)
    parser.add_argument('--output', help='Output CSV path', default='data_url_check_results.csv')
    parser.add_argument('--url', help='Check a single URL instead of CSV', default=None)
    args = parser.parse_args()
    
    print("=" * 100)
    print("🔍 CHECKING URLS FOR data-url ATTRIBUTES")
    print("=" * 100)
    
    if args.url:
        # Check single URL
        urls = [args.url]
        print(f"\n📌 Checking single URL: {args.url}\n")
    else:
        # Load URLs from CSV
        print(f"\n📂 Loading URLs from CSV...")
        urls = load_airtable_urls(args.csv)
        
        if not urls:
            print("❌ No URLs found")
            return
        
        print(f"✅ Loaded {len(urls)} URLs")
        
        if args.limit:
            urls = urls[:args.limit]
            print(f"   Limiting to first {args.limit} URLs")
    
    print(f"\n🚀 Starting checks (max {args.concurrent} concurrent)...\n")
    
    # Check all URLs
    results = await check_urls_batch(urls, max_concurrent=args.concurrent)
    
    # Summarize results
    print("\n" + "=" * 100)
    print("📊 RESULTS SUMMARY")
    print("=" * 100)
    
    total = len(results)
    with_data_url = sum(1 for r in results if r['has_data_url'])
    errors = sum(1 for r in results if r['error'])
    
    print(f"Total URLs checked:         {total}")
    print(f"URLs with data-url:         {with_data_url} ({with_data_url/total*100:.1f}%)")
    print(f"URLs without data-url:      {total - with_data_url} ({(total-with_data_url)/total*100:.1f}%)")
    print(f"Errors:                     {errors}")
    
    # Show URLs with data-url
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
    
    # Show errors
    if errors > 0:
        print("\n" + "=" * 100)
        print("⚠️  ERRORS:")
        print("=" * 100)
        for result in results:
            if result['error']:
                print(f"  {result['url']} - {result['error']}")
    
    # Save to CSV
    print("\n" + "=" * 100)
    print(f"💾 Saving results to: {args.output}")
    save_results_to_csv(results, args.output)
    print(f"✅ Results saved")
    print("=" * 100)


if __name__ == "__main__":
    asyncio.run(main())

