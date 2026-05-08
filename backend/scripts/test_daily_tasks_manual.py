#!/usr/bin/env python3
"""
Test script that runs the EXACT same LLM extraction process as daily tasks, but with manually provided URLs.
Shows detailed LLM extraction results and compares differences between URLs.

This mimics the cataloguing step of daily tasks (TASK 5) - uses OpenAI LLM extraction, not regex.
Shows what the LLM extracts from HTML and screenshots, exactly as daily tasks do.

Usage:
    python scripts/test_daily_tasks_manual.py "https://url1.com" "https://url2.com"
    python scripts/test_daily_tasks_manual.py --urls "url1,url2,url3"
    python scripts/test_daily_tasks_manual.py --json-file "scripts/daily_tasks/data/content_urls_test.json"
"""

import sys
import os
import asyncio
import json
import re
from pathlib import Path
from typing import List, Dict, Any
from datetime import datetime
from urllib.parse import urlparse

# Add backend to path
backend_dir = Path(__file__).parent.parent
sys.path.insert(0, str(backend_dir))

from app.ai.process import process_url
from app.models.db import get_session
from app.models.tables import PageSEMInventory, PageAIExtract
from app.utils.canonical import normalize_url
from sqlalchemy import select

# Known placeholders
PLACEHOLDERS = [
    'PARTNER_TID_VALUE',
    'PAGE_URL_VALUE',
    'PARTNER_ADID_VALUE',
    'PARTNER_CREATIVE_VALUE',
    'PARTNER_ADPLACEMENT_VALUE'
]


def print_section(title: str, char: str = "="):
    """Print a formatted section header."""
    print("\n" + char * 80)
    print(f" {title}")
    print(char * 80)


def analyze_affiliate_links(listings: List[Dict], other_promos: List[Dict]) -> Dict[str, Any]:
    """Analyze affiliate links for placeholders and issues."""
    total_links = 0
    placeholder_count = 0
    full_url_count = 0
    links_with_issues = []
    
    for listing in listings:
        affiliate = listing.get("affiliate_link", "")
        if affiliate:
            total_links += 1
            has_placeholder = any(p in affiliate for p in PLACEHOLDERS)
            if has_placeholder:
                placeholder_count += 1
                placeholders_found = [p for p in PLACEHOLDERS if p in affiliate]
                links_with_issues.append({
                    'type': 'listing',
                    'brand': listing.get("brand_name", "N/A"),
                    'product': listing.get("product_name", "N/A"),
                    'link': affiliate,
                    'placeholders': placeholders_found
                })
            else:
                full_url_count += 1
    
    for promo in other_promos:
        affiliate = promo.get("affiliate_link", "")
        if affiliate:
            total_links += 1
            has_placeholder = any(p in affiliate for p in PLACEHOLDERS)
            if has_placeholder:
                placeholder_count += 1
                placeholders_found = [p for p in PLACEHOLDERS if p in affiliate]
                links_with_issues.append({
                    'type': 'promotion',
                    'description': promo.get("description", "N/A"),
                    'link': affiliate,
                    'placeholders': placeholders_found
                })
            else:
                full_url_count += 1
    
    return {
        'total_links': total_links,
        'placeholder_count': placeholder_count,
        'full_url_count': full_url_count,
        'links_with_issues': links_with_issues
    }


def compare_extracted_data(data1: Dict, data2: Dict, url1: str, url2: str):
    """Compare LLM-extracted data between two URLs to find differences."""
    print_section("LLM EXTRACTION COMPARISON - DETAILED DIFFERENCES", "=")
    
    listings1 = data1.get("listings", [])
    listings2 = data2.get("listings", [])
    other_promos1 = data1.get("other_promotions", [])
    other_promos2 = data2.get("other_promotions", [])
    
    # Overall stats
    print(f"\n📊 OVERALL STATISTICS:")
    print(f"   URL 1: {len(listings1)} listings, {len(other_promos1)} other promotions")
    print(f"   URL 2: {len(listings2)} listings, {len(other_promos2)} other promotions")
    if len(listings1) != len(listings2):
        print(f"   ⚠️  MISMATCH: Different number of listings ({len(listings1)} vs {len(listings2)})")
    
    # Compare affiliate links
    print(f"\n🔗 AFFILIATE LINK COMPARISON:")
    links1 = [l.get("affiliate_link", "") for l in listings1 + other_promos1 if l.get("affiliate_link")]
    links2 = [l.get("affiliate_link", "") for l in listings2 + other_promos2 if l.get("affiliate_link")]
    
    placeholder_links1 = [l for l in links1 if any(p in l for p in PLACEHOLDERS)]
    placeholder_links2 = [l for l in links2 if any(p in l for p in PLACEHOLDERS)]
    full_links1 = [l for l in links1 if not any(p in l for p in PLACEHOLDERS)]
    full_links2 = [l for l in links2 if not any(p in l for p in PLACEHOLDERS)]
    
    print(f"   URL 1: {len(links1)} total links")
    print(f"          {len(placeholder_links1)} with placeholders, {len(full_links1)} full URLs")
    print(f"   URL 2: {len(links2)} total links")
    print(f"          {len(placeholder_links2)} with placeholders, {len(full_links2)} full URLs")
    
    if len(placeholder_links1) != len(placeholder_links2):
        print(f"   ⚠️  MISMATCH: Different number of placeholder links")
    
    # Side-by-side listing comparison
    print(f"\n📋 SIDE-BY-SIDE LISTING COMPARISON:")
    
    # Create maps by position for easier comparison
    listings_by_pos1 = {l.get("position", ""): l for l in listings1}
    listings_by_pos2 = {l.get("position", ""): l for l in listings2}
    
    all_positions = sorted(set(list(listings_by_pos1.keys()) + list(listings_by_pos2.keys())))
    
    for pos in all_positions[:10]:  # Show first 10 positions
        listing1 = listings_by_pos1.get(pos)
        listing2 = listings_by_pos2.get(pos)
        
        if listing1 and listing2:
            # Both exist - compare
            brand1 = listing1.get("brand_name", "")
            brand2 = listing2.get("brand_name", "")
            product1 = listing1.get("product_name", "")
            product2 = listing2.get("product_name", "")
            link1 = listing1.get("affiliate_link", "")
            link2 = listing2.get("affiliate_link", "")
            
            has_ph1 = any(p in link1 for p in PLACEHOLDERS) if link1 else False
            has_ph2 = any(p in link2 for p in PLACEHOLDERS) if link2 else False
            
            differences = []
            if brand1 != brand2:
                differences.append(f"Brand: '{brand1}' vs '{brand2}'")
            if product1 != product2:
                differences.append(f"Product: '{product1}' vs '{product2}'")
            if has_ph1 != has_ph2:
                differences.append(f"Link type: {'PLACEHOLDER' if has_ph1 else 'FULL'} vs {'PLACEHOLDER' if has_ph2 else 'FULL'}")
            if link1 != link2 and not (has_ph1 and has_ph2):
                differences.append("Different links")
            
            if differences:
                print(f"\n   Position {pos}:")
                print(f"      URL 1: {brand1} | {product1}")
                print(f"             Link: {link1[:80]}{'...' if len(link1) > 80 else ''} {'⚠️ PLACEHOLDER' if has_ph1 else '✓'}")
                print(f"      URL 2: {brand2} | {product2}")
                print(f"             Link: {link2[:80]}{'...' if len(link2) > 80 else ''} {'⚠️ PLACEHOLDER' if has_ph2 else '✓'}")
                print(f"      ⚠️  DIFFERENCES: {', '.join(differences)}")
        elif listing1:
            print(f"\n   Position {pos}:")
            print(f"      ⚠️  Only in URL 1: {listing1.get('brand_name', '')} | {listing1.get('product_name', '')}")
        elif listing2:
            print(f"\n   Position {pos}:")
            print(f"      ⚠️  Only in URL 2: {listing2.get('brand_name', '')} | {listing2.get('product_name', '')}")
    
    # Compare product names
    print(f"\n📝 PRODUCT NAME COMPARISON:")
    products1 = {listing.get("product_name", "") for listing in listings1 if listing.get("product_name")}
    products2 = {listing.get("product_name", "") for listing in listings2 if listing.get("product_name")}
    
    only_in_1 = products1 - products2
    only_in_2 = products2 - products1
    common = products1 & products2
    
    if only_in_1:
        print(f"   ⚠️  Only in URL 1 ({len(only_in_1)}): {list(only_in_1)[:5]}")
    if only_in_2:
        print(f"   ⚠️  Only in URL 2 ({len(only_in_2)}): {list(only_in_2)[:5]}")
    if common:
        print(f"   ✅ Common products: {len(common)}")
    
    # Compare brand names
    print(f"\n🏷️  BRAND NAME COMPARISON:")
    brands1 = {listing.get("brand_name", "") for listing in listings1 if listing.get("brand_name")}
    brands2 = {listing.get("brand_name", "") for listing in listings2 if listing.get("brand_name")}
    
    only_brands_1 = brands1 - brands2
    only_brands_2 = brands2 - brands1
    common_brands = brands1 & brands2
    
    if only_brands_1:
        print(f"   ⚠️  Only in URL 1 ({len(only_brands_1)}): {list(only_brands_1)[:5]}")
    if only_brands_2:
        print(f"   ⚠️  Only in URL 2 ({len(only_brands_2)}): {list(only_brands_2)[:5]}")
    if common_brands:
        print(f"   ✅ Common brands: {len(common_brands)}")
    
    # Compare affiliate links in detail
    print(f"\n🔗 AFFILIATE LINK DETAILED COMPARISON:")
    print(f"   Links with placeholders:")
    print(f"      URL 1: {len(placeholder_links1)}")
    if placeholder_links1:
        for idx, link in enumerate(placeholder_links1[:3], 1):
            ph_found = [p for p in PLACEHOLDERS if p in link]
            print(f"         [{idx}] {link[:100]}{'...' if len(link) > 100 else ''}")
            print(f"             Placeholders: {', '.join(ph_found)}")
    
    print(f"      URL 2: {len(placeholder_links2)}")
    if placeholder_links2:
        for idx, link in enumerate(placeholder_links2[:3], 1):
            ph_found = [p for p in PLACEHOLDERS if p in link]
            print(f"         [{idx}] {link[:100]}{'...' if len(link) > 100 else ''}")
            print(f"             Placeholders: {', '.join(ph_found)}")
    
    # Compare has_promotions
    print(f"\n🎁 PROMOTIONS FLAG COMPARISON:")
    has_promo1 = data1.get("has_promotions", False)
    has_promo2 = data2.get("has_promotions", False)
    print(f"   URL 1: {has_promo1}")
    print(f"   URL 2: {has_promo2}")
    if has_promo1 != has_promo2:
        print(f"   ⚠️  MISMATCH: Different promotion flags")
    
    # Summary
    print(f"\n📊 SUMMARY OF DIFFERENCES:")
    differences_count = 0
    if len(listings1) != len(listings2):
        differences_count += 1
        print(f"   • Listings count: {len(listings1)} vs {len(listings2)}")
    if len(placeholder_links1) != len(placeholder_links2):
        differences_count += 1
        print(f"   • Placeholder links: {len(placeholder_links1)} vs {len(placeholder_links2)}")
    if only_in_1 or only_in_2:
        differences_count += 1
        print(f"   • Unique products: {len(only_in_1)} in URL 1, {len(only_in_2)} in URL 2")
    if only_brands_1 or only_brands_2:
        differences_count += 1
        print(f"   • Unique brands: {len(only_brands_1)} in URL 1, {len(only_brands_2)} in URL 2")
    if has_promo1 != has_promo2:
        differences_count += 1
        print(f"   • Promotion flags differ")
    
    if differences_count == 0:
        print(f"   ✅ No significant differences found")
    else:
        print(f"\n   ⚠️  Found {differences_count} type(s) of differences")


def extract_affiliate_links_from_html(html: str, url: str) -> List[Dict[str, Any]]:
    """Extract affiliate links directly from HTML source with context."""
    links_found = []
    
    # Known affiliate domains
    affiliate_domains = [
        'pxf.io', 'jdoqocy.com', 'bn5x.net', 'fubo.tv', 'imp.i305175.net',
        'linksynergy.com', 'apple.com', 'sjv.io', 'qflm.net'
    ]
    
    for domain in affiliate_domains:
        # Pattern 1: href attributes
        pattern1 = rf'href=["\']([^"\']*{re.escape(domain)}[^"\']*)["\']'
        matches1 = re.finditer(pattern1, html, re.IGNORECASE)
        for match in matches1:
            link = match.group(1).replace('&amp;', '&').replace('&#x27;', "'").replace('\\u0026', '&')
            if link not in [l['link'] for l in links_found]:
                start = max(0, match.start() - 50)
                end = min(len(html), match.end() + 50)
                context = html[start:end]
                line_num = html[:match.start()].count('\n') + 1
                has_placeholder = any(p in link for p in PLACEHOLDERS)
                placeholders_found = [p for p in PLACEHOLDERS if p in link]
                links_found.append({
                    'link': link,
                    'context': context,
                    'line_num': line_num,
                    'has_placeholder': has_placeholder,
                    'placeholders': placeholders_found,
                    'domain': domain,
                    'source': 'href'
                })
        
        # Pattern 2: data-href or data-url attributes
        pattern2 = rf'data-(?:href|url)=["\']([^"\']*{re.escape(domain)}[^"\']*)["\']'
        matches2 = re.finditer(pattern2, html, re.IGNORECASE)
        for match in matches2:
            link = match.group(1).replace('&amp;', '&').replace('&#x27;', "'").replace('\\u0026', '&')
            if link not in [l['link'] for l in links_found]:
                start = max(0, match.start() - 50)
                end = min(len(html), match.end() + 50)
                context = html[start:end]
                line_num = html[:match.start()].count('\n') + 1
                has_placeholder = any(p in link for p in PLACEHOLDERS)
                placeholders_found = [p for p in PLACEHOLDERS if p in link]
                links_found.append({
                    'link': link,
                    'context': context,
                    'line_num': line_num,
                    'has_placeholder': has_placeholder,
                    'placeholders': placeholders_found,
                    'domain': domain,
                    'source': 'data-attr'
                })
        
        # Pattern 3: In JavaScript strings (look for https://domain)
        pattern3 = rf'https?://[^"\']*{re.escape(domain)}[^"\']*'
        matches3 = re.finditer(pattern3, html, re.IGNORECASE)
        for match in matches3:
            link = match.group(0).replace('\\/', '/').replace('\\u0026', '&')
            # Only include if it looks like a full URL and not already found
            if link.startswith('http') and link not in [l['link'] for l in links_found]:
                start = max(0, match.start() - 50)
                end = min(len(html), match.end() + 50)
                context = html[start:end]
                line_num = html[:match.start()].count('\n') + 1
                has_placeholder = any(p in link for p in PLACEHOLDERS)
                placeholders_found = [p for p in PLACEHOLDERS if p in link]
                links_found.append({
                    'link': link,
                    'context': context,
                    'line_num': line_num,
                    'has_placeholder': has_placeholder,
                    'placeholders': placeholders_found,
                    'domain': domain,
                    'source': 'javascript'
                })
        
        # Pattern 4: Search for placeholders directly (even if domain not found)
        for placeholder in PLACEHOLDERS:
            if placeholder in html:
                # Find context around placeholder
                pattern4 = rf'[^"\']*{re.escape(placeholder)}[^"\']*'
                matches4 = re.finditer(pattern4, html, re.IGNORECASE)
                for match in matches4:
                    snippet = match.group(0)
                    # Check if this snippet contains a URL with our domain
                    if domain in snippet:
                        # Try to extract the full URL
                        url_pattern = rf'https?://[^"\'\s]*{re.escape(domain)}[^"\'\s]*'
                        url_match = re.search(url_pattern, snippet, re.IGNORECASE)
                        if url_match:
                            link = url_match.group(0).replace('\\/', '/').replace('\\u0026', '&')
                            if link not in [l['link'] for l in links_found]:
                                start = max(0, match.start() - 100)
                                end = min(len(html), match.end() + 100)
                                context = html[start:end]
                                line_num = html[:match.start()].count('\n') + 1
                                placeholders_found = [p for p in PLACEHOLDERS if p in link]
                                links_found.append({
                                    'link': link,
                                    'context': context,
                                    'line_num': line_num,
                                    'has_placeholder': True,
                                    'placeholders': placeholders_found,
                                    'domain': domain,
                                    'source': 'placeholder-search'
                                })
                                break  # Found one, move to next domain
    
    # Remove duplicates based on normalized link
    seen_links = set()
    unique_links = []
    for link_data in links_found:
        # Normalize link for comparison (remove trailing slashes, etc.)
        normalized = link_data['link'].rstrip('/')
        if normalized not in seen_links:
            seen_links.add(normalized)
            unique_links.append(link_data)
    
    return unique_links


def save_html_for_inspection(html: str, url: str, output_dir: Path):
    """Save HTML to file for manual inspection."""
    # Create safe filename from URL
    parsed = urlparse(url)
    path_parts = parsed.path.strip('/').split('/')
    filename = '_'.join(path_parts[-2:]) if len(path_parts) >= 2 else path_parts[-1] if path_parts else 'index'
    
    # Add query params if present
    if parsed.query:
        query_safe = parsed.query.replace('=', '_').replace('&', '_')
        filename += f"_{query_safe}"
    
    filename = filename.replace('/', '_').replace('?', '_')[:100]  # Limit length
    filename += ".html"
    
    filepath = output_dir / filename
    
    # Save HTML
    with open(filepath, 'w', encoding='utf-8') as f:
        f.write(html)
    
    return filepath


async def process_url_detailed(
    url: str,
    url_num: int,
    output_dir: Path = None,
    write_sem: bool = False,
) -> Dict[str, Any]:
    """Process a URL for debugging extraction; SEM writes are opt-in via write_sem."""
    print_section(f"PROCESSING URL {url_num}: {url}", "=")
    
    result = {
        'url': url,
        'success': False,
        'error': None,
        'page_id': None,
        'extracted_data': None,
        'database_extract': None,
        'affiliate_analysis': None,
        'html_source': None,
        'html_file': None,
        'llm_raw_data': None  # Raw LLM extraction before reconcile
    }
    
    # Fetch HTML first to save it (for inspection, but not for extraction)
    html_content = None
    try:
        from app.crawler.scrape import fetch_html
        html_status, html_content, resolved_url = await fetch_html(url, render_js=True)
        
        if html_content and output_dir:
            html_file = save_html_for_inspection(html_content, url, output_dir)
            result['html_file'] = str(html_file)
            result['html_source'] = html_content
            print(f"\n  💾 HTML SAVED: {html_file}")
            print(f"     HTML Size: {len(html_content):,} bytes")
    except Exception as e:
        print(f"  ⚠️  Could not save HTML: {e}")
    
    try:
        # Step 1: Fetch HTML and Screenshot (same as daily tasks)
        print(f"\n  📥 STEP 1: Fetching HTML and Screenshot...")
        from app.crawler.scrape import fetch_html, fetch_screenshot
        
        html_status, html, resolved_url = await fetch_html(url, render_js=True)
        if html_status >= 400 or len(html or "") < 1000:
            html_status2, html2, resolved_url2 = await fetch_html(url, render_js=False)
            if html_status2 < 400 and len(html2 or "") > len(html or ""):
                html_status, html, resolved_url = html_status2, html2, resolved_url2
        
        screenshot = b""
        try:
            screenshot = await fetch_screenshot(url, render_js=True)
        except Exception:
            screenshot = b""
        
        print(f"     HTML Status: {html_status}, Size: {len(html or ''):,} bytes")
        print(f"     Screenshot: {len(screenshot):,} bytes")
        
        # Step 2: LLM Extraction (same as daily tasks)
        print(f"\n  🤖 STEP 2: LLM Extraction (OpenAI)...")
        from app.ai.extract import extract_with_openai
        import time
        
        t_ai_start = time.perf_counter()
        try:
            llm_data = await extract_with_openai(url, html or "", screenshot or None)
            t_ai_end = time.perf_counter()
            print(f"     ✅ LLM Extraction completed in {t_ai_end - t_ai_start:.2f}s")
            result['llm_raw_data'] = llm_data
        except Exception as e:
            t_ai_end = time.perf_counter()
            print(f"     ❌ LLM Extraction failed after {t_ai_end - t_ai_start:.2f}s: {e}")
            raise
        
        # Step 3: Reconcile
        print(f"\n  🔄 STEP 3: Reconcile...")
        from app.ai.reconcile import reconcile_one
        
        merged = reconcile_one(llm_data if isinstance(llm_data, dict) else {})
        print(f"     Merged: {len(merged.get('brand_list', []))} brands, {len(merged.get('product_list', []))} products")
        
        if write_sem:
            # Step 4: Save to SEM database (same as daily tasks)
            print(f"\n  💾 STEP 4: Save to SEM Database...")
            process_result = await process_url(url, skip_if_exists=False)

            result['success'] = True
            result['page_id'] = process_result.get('page_id')
            result['has_promotions'] = process_result.get('has_promotions', False)
            result['brands'] = process_result.get('brands', [])
            result['products'] = process_result.get('products', [])

            print(f"\n  ✅ Processing Successful")
            print(f"     Page ID: {result['page_id']}")
            print(f"     Has Promotions: {result['has_promotions']}")
            print(f"     Brands: {len(result['brands'])}")
            print(f"     Products: {len(result['products'])}")

            # Get extracted data from database (this is what LLM extracted)
            if result['page_id']:
                with get_session() as session:
                    latest_extract = session.execute(
                        select(PageAIExtract)
                        .where(PageAIExtract.page_id == result['page_id'])
                        .order_by(PageAIExtract.id.desc())
                        .limit(1)
                    ).scalars().first()

                    if latest_extract:
                        extract_data = latest_extract.data
                        if isinstance(extract_data, str):
                            extract_data = json.loads(extract_data)
                        result['extracted_data'] = extract_data
                        result['database_extract'] = extract_data
        else:
            # Default safe mode: do not write anything to SEM tables.
            result['success'] = True
            result['page_id'] = None
            result['has_promotions'] = bool(merged.get('has_promotions'))
            result['brands'] = merged.get('brand_list', [])
            result['products'] = merged.get('product_list', [])
            result['extracted_data'] = llm_data if isinstance(llm_data, dict) else {}
            print(f"\n  ✅ Extraction Successful (NO DB WRITE)")
            print(f"     Has Promotions: {result['has_promotions']}")
            print(f"     Brands: {len(result['brands'])}")
            print(f"     Products: {len(result['products'])}")
            print(f"     Mode: Safe test mode (use --write-sem to persist)")

        # Show extracted content from whichever source we have available
        extract_data = result.get('extracted_data') or {}
        if isinstance(extract_data, dict):
            listings = extract_data.get("listings", [])
            other_promos = extract_data.get("other_promotions", [])

            print(f"\n  📋 LLM EXTRACTED DATA:")
            print(f"     Listings: {len(listings)}")
            print(f"     Other Promotions: {len(other_promos)}")

            # Analyze affiliate links from extraction
            affiliate_analysis = analyze_affiliate_links(listings, other_promos)
            result['affiliate_analysis'] = affiliate_analysis

            print(f"\n  🔗 AFFILIATE LINKS (EXTRACTED BY LLM):")
            print(f"     Total Links: {affiliate_analysis['total_links']}")
            print(f"     Full URLs: {affiliate_analysis['full_url_count']}")
            print(f"     With Placeholders: {affiliate_analysis['placeholder_count']}")

            if affiliate_analysis['links_with_issues']:
                print(f"\n     ⚠️  LINKS WITH PLACEHOLDERS (from LLM extraction):")
                for idx, issue in enumerate(affiliate_analysis['links_with_issues'][:5], 1):
                    if issue['type'] == 'listing':
                        print(f"     [{idx}] {issue['brand']} | {issue['product']}")
                    else:
                        print(f"     [{idx}] {issue['description']}")
                    print(f"         Link: {issue['link'][:100]}{'...' if len(issue['link']) > 100 else ''}")
                    print(f"         Placeholders: {', '.join(issue['placeholders'])}")

            # Show ALL listings with their affiliate links
            print(f"\n  📋 ALL LISTINGS (LLM EXTRACTION):")
            for idx, listing in enumerate(listings, 1):
                brand = listing.get("brand_name", "N/A")
                product = listing.get("product_name", "N/A")
                affiliate = listing.get("affiliate_link", "")
                description = listing.get("description", "")
                position = listing.get("position", "")
                has_ph = any(p in affiliate for p in PLACEHOLDERS) if affiliate else False
                status = "⚠️  PLACEHOLDER" if has_ph else "✓ Full URL" if affiliate else "❌ No Link"
                print(f"     [{idx}] P{position} | {brand} | {product} - {status}")
                if affiliate:
                    print(f"         Link: {affiliate[:120]}{'...' if len(affiliate) > 120 else ''}")
                if description:
                    print(f"         Description: {description[:80]}{'...' if len(description) > 80 else ''}")
        
    except Exception as e:
        result['error'] = str(e)
        print(f"\n  ❌ Processing Failed: {e}")
        print(f"  💡 Note: This is the same error that would occur in daily tasks")
        print(f"  💡 Checking database for existing data from previous runs...")
        import traceback
        traceback.print_exc()
    
    # Even if processing failed, check SEM database for existing data (write mode only)
    if write_sem and not result.get('extracted_data'):
        normalized = normalize_url(url)
        with get_session() as session:
            # Find page record
            page_record = session.execute(
                select(PageSEMInventory)
                .where(PageSEMInventory.url == normalized)
                .order_by(PageSEMInventory.last_seen.desc())
                .limit(1)
            ).scalars().first()
            
            if page_record:
                result['page_id'] = page_record.page_id
                print(f"\n  ✅ Found existing page record in database")
                print(f"     Page ID: {page_record.page_id}")
                print(f"     Catalogued: {page_record.catalogued}")
                
                # Get latest extract
                latest_extract = session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.page_id == page_record.page_id)
                    .order_by(PageAIExtract.id.desc())
                    .limit(1)
                ).scalars().first()
                
                if latest_extract:
                    extract_data = latest_extract.data
                    if isinstance(extract_data, str):
                        extract_data = json.loads(extract_data)
                    result['extracted_data'] = extract_data
                    result['database_extract'] = extract_data
                    
                    listings = extract_data.get("listings", [])
                    other_promos = extract_data.get("other_promotions", [])
                    
                    print(f"\n  📋 EXISTING DATA FROM DATABASE (LLM EXTRACTION):")
                    print(f"     Listings: {len(listings)}")
                    print(f"     Other Promotions: {len(other_promos)}")
                    
                    # Analyze affiliate links
                    affiliate_analysis = analyze_affiliate_links(listings, other_promos)
                    result['affiliate_analysis'] = affiliate_analysis
                    
                    print(f"\n  🔗 AFFILIATE LINKS (EXTRACTED BY LLM):")
                    print(f"     Total Links: {affiliate_analysis['total_links']}")
                    print(f"     Full URLs: {affiliate_analysis['full_url_count']}")
                    print(f"     With Placeholders: {affiliate_analysis['placeholder_count']}")
                    
                    if affiliate_analysis['links_with_issues']:
                        print(f"\n     ⚠️  LINKS WITH PLACEHOLDERS (from LLM extraction):")
                        for idx, issue in enumerate(affiliate_analysis['links_with_issues'][:5], 1):
                            if issue['type'] == 'listing':
                                print(f"     [{idx}] {issue['brand']} | {issue['product']}")
                            else:
                                print(f"     [{idx}] {issue['description']}")
                            print(f"         Link: {issue['link'][:100]}{'...' if len(issue['link']) > 100 else ''}")
                            print(f"         Placeholders: {', '.join(issue['placeholders'])}")
                    
                    # Show ALL listings
                    print(f"\n  📋 ALL LISTINGS (LLM EXTRACTION):")
                    for idx, listing in enumerate(listings, 1):
                        brand = listing.get("brand_name", "N/A")
                        product = listing.get("product_name", "N/A")
                        affiliate = listing.get("affiliate_link", "")
                        description = listing.get("description", "")
                        position = listing.get("position", "")
                        has_ph = any(p in affiliate for p in PLACEHOLDERS) if affiliate else False
                        status = "⚠️  PLACEHOLDER" if has_ph else "✓ Full URL" if affiliate else "❌ No Link"
                        print(f"     [{idx}] P{position} | {brand} | {product} - {status}")
                        if affiliate:
                            print(f"         Link: {affiliate[:120]}{'...' if len(affiliate) > 120 else ''}")
                        if description:
                            print(f"         Description: {description[:80]}{'...' if len(description) > 80 else ''}")
    
    return result


def _load_urls_from_json_file(path: str) -> List[str]:
    """Load URLs from JSON payload like {\"urls\": [...]} or raw URL list."""
    with open(path, "r", encoding="utf-8") as f:
        payload = json.load(f)

    if isinstance(payload, dict):
        raw_urls = payload.get("urls", [])
    elif isinstance(payload, list):
        raw_urls = payload
    else:
        raise ValueError(f"Unsupported JSON format in {path}. Use {{\"urls\":[...]}} or [...].")

    urls: List[str] = []
    for u in raw_urls:
        if isinstance(u, str) and u.strip():
            urls.append(u.strip())
    return urls


async def main():
    """Main entry point."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description="Test daily tasks process with manual URLs",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Process two URLs
  python scripts/test_daily_tasks_manual.py "https://url1.com" "https://url2.com"
  
  # Process URLs from comma-separated list
  python scripts/test_daily_tasks_manual.py --urls "url1,url2,url3"

  # Process URLs from JSON file
  python scripts/test_daily_tasks_manual.py --json-file "scripts/daily_tasks/data/content_urls_test.json"
        """
    )
    
    parser.add_argument(
        "urls_positional",
        nargs="*",
        help="URLs to process (space-separated)"
    )
    
    parser.add_argument(
        "--urls",
        type=str,
        help="Comma-separated list of URLs"
    )
    parser.add_argument(
        "--json-file",
        type=str,
        help="Path to JSON with URLs (supports {'urls': [...]} or [...])",
    )
    parser.add_argument(
        "--write-sem",
        action="store_true",
        help="Persist results to SEM tables (pages_sem_inventory/page_ai_extracts). Default is NO DB WRITE."
    )
    
    args = parser.parse_args()
    
    # Collect URLs
    urls = []
    if args.json_file:
        try:
            urls.extend(_load_urls_from_json_file(args.json_file))
        except Exception as e:
            print(f"\n❌ Error loading JSON file: {e}")
            sys.exit(1)
    if args.urls:
        urls.extend([u.strip() for u in args.urls.split(",") if u.strip()])
    if args.urls_positional:
        urls.extend([u for u in args.urls_positional if u])
    
    if not urls:
        parser.print_help()
        print("\n❌ Error: No URLs provided")
        sys.exit(1)
    
    # Remove duplicates
    seen = set()
    unique_urls = []
    for url in urls:
        if url not in seen:
            seen.add(url)
            unique_urls.append(url)
    
    # Create output directory for HTML files
    output_dir = Path("data/html_inspection") / datetime.now().strftime("%Y%m%d_%H%M%S")
    output_dir.mkdir(parents=True, exist_ok=True)
    
    print_section("DAILY TASKS PROCESS - LLM EXTRACTION TEST", "=")
    print(f"\n  This script runs the same LLM extraction logic as daily tasks (TASK 5)")
    print(f"  Uses OpenAI to extract data from HTML and screenshots (NOT regex)")
    print(f"  Shows what the LLM extracts: listings, brands, products, affiliate links")
    print(f"  Compares differences between URLs side-by-side")
    print(f"  Saves HTML files for manual inspection (optional)")
    print(f"  SEM DB Write Mode: {'ON (--write-sem)' if args.write_sem else 'OFF (safe default)'}")
    print(f"\n  URLs to process ({len(unique_urls)}):")
    for idx, url in enumerate(unique_urls, 1):
        print(f"    {idx}. {url}")
    print(f"\n  HTML files will be saved to: {output_dir}")
    print(f"  Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    results = []
    
    # Process each URL
    for idx, url in enumerate(unique_urls, 1):
        result = await process_url_detailed(url, idx, output_dir, write_sem=args.write_sem)
        results.append(result)
    
    # Compare LLM extraction results if we have 2 URLs
    if len(results) == 2 and results[0]['extracted_data'] and results[1]['extracted_data']:
        compare_extracted_data(
            results[0]['extracted_data'],
            results[1]['extracted_data'],
            results[0]['url'],
            results[1]['url']
        )
    elif len(results) == 2:
        print_section("LLM EXTRACTION COMPARISON", "=")
        print(f"\n⚠️  Cannot compare - missing extracted data:")
        if not results[0]['extracted_data']:
            print(f"   URL 1: No LLM extraction data available")
        if not results[1]['extracted_data']:
            print(f"   URL 2: No LLM extraction data available")
    
    # Summary
    print_section("SUMMARY", "=")
    processed_count = len([r for r in results if r['success']])
    has_data_count = len([r for r in results if r.get('extracted_data')])
    
    print(f"\n  Processing Status:")
    print(f"    Successfully Processed: {processed_count}/{len(results)}")
    print(f"    Has Data (from DB or new): {has_data_count}/{len(results)}")
    print(f"    Failed (no data): {len(results) - has_data_count}")
    
    for idx, result in enumerate(results, 1):
        print(f"\n  URL {idx}: {result['url']}")
        if result['success']:
            print(f"    ✅ Successfully Processed")
        elif result.get('extracted_data'):
            print(f"    ⚠️  Processing Failed, but found existing data in database")
        else:
            print(f"    ❌ Failed: {result['error']}")
        
        if result.get('page_id'):
            print(f"    Page ID: {result['page_id']}")
        if result.get('affiliate_analysis'):
            print(f"    Affiliate Links: {result['affiliate_analysis']['total_links']}")
            print(f"    With Placeholders: {result['affiliate_analysis']['placeholder_count']}")
            print(f"    Full URLs: {result['affiliate_analysis']['full_url_count']}")
    
    print_section("TEST COMPLETE", "=")
    print(f"  Finished: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"\n  📊 Results show LLM extraction (OpenAI) results, exactly as daily tasks do")
    print(f"  💾 HTML files saved to: {output_dir} (for manual inspection if needed)")
    
    # Exit with error if any failed
    if any(not r['success'] and not r.get('extracted_data') for r in results):
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())

