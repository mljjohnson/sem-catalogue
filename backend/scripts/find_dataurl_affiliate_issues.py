#!/usr/bin/env python3
"""
Script to identify pages where affiliate links were extracted from data-url instead of href.

This script:
1. Gets URLs from Airtable where new_cms_variant is NOT True
2. Fetches their HTML and checks for affiliate links with data-url attributes
3. Compares with extracted data to identify pages that need re-cataloguing
4. Exports a list of URLs that should be re-catalogued
"""

import sys
from pathlib import Path
from typing import List, Dict, Any, Optional, Tuple
from urllib.parse import urlparse

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from bs4 import BeautifulSoup
from loguru import logger
import pandas as pd

from app.services.airtable import AirtableService
from app.models.db import get_session
from app.models.tables import PageSEMInventory, PageAIExtract
from sqlalchemy import select, func, and_
from app.utils.canonical import normalize_url
import json


def find_affiliate_links_in_html(html: str) -> List[Dict[str, Any]]:
    """
    Find all affiliate links in HTML and check if they have data-url attributes.
    Returns list of dicts with href, data-url, and other info.
    """
    soup = BeautifulSoup(html, "lxml")
    affiliate_links = []
    
    # Common affiliate network domains
    affiliate_domains = [
        "impact.com", "cj.com", "awin.com", "partnerize.com",
        "linksynergy.com", "shareasale.com", "rakuten.com"
    ]
    
    # Find all links
    for link in soup.find_all("a", href=True):
        href = link.get("href", "")
        data_url = link.get("data-url", "")
        
        # Check if this looks like an affiliate link
        is_affiliate = False
        if href:
            href_lower = href.lower()
            is_affiliate = any(domain in href_lower for domain in affiliate_domains)
        
        if is_affiliate or data_url:
            affiliate_links.append({
                "href": href,
                "data_url": data_url,
                "has_data_url": bool(data_url),
                "has_href": bool(href),
                "text": link.get_text(strip=True)[:100],  # First 100 chars
                "selector": _get_selector(link),
            })
    
    return affiliate_links


def _get_selector(element) -> str:
    """Generate a simple CSS selector for an element."""
    if element.get("id"):
        return f"#{element.get('id')}"
    if element.get("class"):
        classes = " ".join(element.get("class", []))
        return f".{classes.split()[0]}" if classes else ""
    return element.name or ""


def get_extracted_affiliate_links(page_id: str, session) -> List[str]:
    """
    Get affiliate links extracted by LLM for a page_id.
    Returns list of affiliate_link values from listings and other_promotions.
    """
    # Get latest extraction for this page_id
    latest_extract = (
        session.query(PageAIExtract)
        .filter(PageAIExtract.page_id == page_id)
        .order_by(PageAIExtract.id.desc())
        .first()
    )
    
    if not latest_extract or not latest_extract.data:
        return []
    
    affiliate_links = []
    data = latest_extract.data
    
    # Get affiliate links from listings
    listings = data.get("listings", [])
    for listing in listings:
        aff_link = listing.get("affiliate_link", "")
        if aff_link:
            affiliate_links.append(aff_link)
    
    # Get affiliate links from other_promotions
    other_promotions = data.get("other_promotions", [])
    for promo in other_promotions:
        aff_link = promo.get("affiliate_link", "")
        if aff_link:
            affiliate_links.append(aff_link)
    
    return affiliate_links


def check_if_dataurl_issue(
    html: str,
    extracted_links: List[str],
    url: str
) -> Tuple[bool, Dict[str, Any]]:
    """
    Check if the extracted affiliate links match data-url instead of href.
    Returns (has_issue, details_dict).
    """
    html_links = find_affiliate_links_in_html(html)
    
    if not html_links:
        return False, {"reason": "No affiliate links found in HTML"}
    
    if not extracted_links:
        return False, {"reason": "No affiliate links in extracted data"}
    
    # Check each extracted link
    issues = []
    for extracted_link in extracted_links:
        if not extracted_link:
            continue
        
        # Find matching HTML link
        for html_link in html_links:
            href = html_link.get("href", "")
            data_url = html_link.get("data_url", "")
            
            # Check if extracted link matches data-url but not href
            matches_data_url = data_url and extracted_link in data_url
            matches_href = href and extracted_link in href
            
            if matches_data_url and not matches_href:
                issues.append({
                    "extracted_link": extracted_link,
                    "html_href": href,
                    "html_data_url": data_url,
                    "selector": html_link.get("selector", ""),
                })
            elif data_url and href and data_url != href:
                # Both exist and are different - check which one matches
                if extracted_link in data_url and extracted_link not in href:
                    issues.append({
                        "extracted_link": extracted_link,
                        "html_href": href,
                        "html_data_url": data_url,
                        "selector": html_link.get("selector", ""),
                        "note": "Extracted matches data-url, but href exists and is different"
                    })
    
    if issues:
        return True, {
            "has_issue": True,
            "issues": issues,
            "total_html_links": len(html_links),
            "total_extracted_links": len(extracted_links),
        }
    
    return False, {"reason": "No data-url issues found"}


def check_url_for_dataurl_issue(
    url: str,
    page_id: str,
    html_filepath: Path,
    session
) -> Optional[Dict[str, Any]]:
    """
    Check a single URL for data-url issues using local HTML file.
    Returns dict with issue details if found, None otherwise.
    """
    # Get extracted affiliate links
    extracted_links = get_extracted_affiliate_links(page_id, session)
    if not extracted_links:
        return None
    
    # Read HTML from local file
    if not html_filepath.exists():
        logger.warning(f"HTML file not found: {html_filepath}; skipping {url}")
        return None
    
    try:
        html = html_filepath.read_text(encoding="utf-8")
    except Exception as e:
        logger.error(f"Error reading HTML file {html_filepath}: {e}")
        return None
    
    # Check for data-url issues
    has_issue, details = check_if_dataurl_issue(html, extracted_links, url)
    
    if has_issue:
        return {
            "url": url,
            "page_id": page_id,
            "extracted_links": extracted_links,
            "issue_details": details,
        }
    
    return None


def main():
    """Main function to find pages with data-url issues using local HTML files."""
    print("=" * 80)
    print(" Finding Pages with data-url Affiliate Link Issues (from local HTML files)")
    print("=" * 80)
    
    # 1. Load HTML files mapping
    html_dir = backend_dir / "data" / "html_downloads"
    mapping_file = html_dir / "url_to_filename.json"
    
    if not mapping_file.exists():
        print(f"\n❌ ERROR: Mapping file not found: {mapping_file}")
        print("   Please run download_html_from_s3.py first to download HTML files.")
        return
    
    print(f"\n📋 Step 1: Loading HTML file mapping...")
    with open(mapping_file, "r", encoding="utf-8") as f:
        url_to_filename = json.load(f)
    
    print(f"   ✅ Loaded mapping for {len(url_to_filename)} URLs")
    print(f"   📁 HTML directory: {html_dir}")
    
    # 2. Get page_ids for these URLs from database, using normalized URL comparison
    print("\n📋 Step 2: Getting page_ids from database...")
    target_urls = list(url_to_filename.keys())
    
    # Normalize mapping URLs for comparison
    normalized_target_urls = [normalize_url(u) for u in target_urls if u]
    
    with get_session() as session:
        # Get all pages with Airtable IDs (these are the catalogue entries we care about)
        all_pages = (
            session.query(PageSEMInventory.page_id, PageSEMInventory.url)
            .filter(PageSEMInventory.airtable_id.isnot(None))
            .all()
        )
    
    # Build lookup: normalized DB URL -> list of (db_url, page_id)
    db_normalized_to_info = {}
    for page_id, db_url in all_pages:
        normalized_db_url = normalize_url(db_url)
        db_normalized_to_info.setdefault(normalized_db_url, []).append((db_url, page_id))
    
    # Match mapping URLs (original) to page_ids via normalized URL
    url_to_page_id = {}
    matched_count = 0
    for original_url in target_urls:
        normalized = normalize_url(original_url)
        if normalized in db_normalized_to_info:
            db_url, page_id = db_normalized_to_info[normalized][0]
            url_to_page_id[original_url] = page_id
            matched_count += 1
    
    print(f"   ✅ Found {matched_count} URLs in database (matched by normalized URL)")
    print(f"   📊 Total URLs in DB with airtable_id: {len(all_pages)}")
    
    # 3. Check each URL for data-url issues using local HTML files
    print("\n📋 Step 3: Checking URLs for data-url issues...")
    print(f"   This may take a while for {len(url_to_page_id)} URLs...")
    
    issues_found = []
    checked = 0
    skipped = 0
    
    with get_session() as session:
        for url, page_id in url_to_page_id.items():
            # Get HTML filename for this URL
            html_filename = url_to_filename.get(url)
            if not html_filename:
                skipped += 1
                continue
            
            html_filepath = html_dir / html_filename
            checked += 1
            
            if checked % 50 == 0:
                print(f"   Progress: {checked}/{len(url_to_page_id)} (issues found: {len(issues_found)})...")
            
            issue = check_url_for_dataurl_issue(url, page_id, html_filepath, session)
            if issue:
                issues_found.append(issue)
                print(f"   ⚠️  Found issue: {url}")
    
    # 4. Export results
    print("\n📋 Step 4: Exporting results...")
    
    if issues_found:
        # Create DataFrame
        export_data = []
        for issue in issues_found:
            export_data.append({
                "url": issue["url"],
                "page_id": issue["page_id"],
                "extracted_affiliate_links": ", ".join(issue["extracted_links"]),
                "total_issues": len(issue["issue_details"].get("issues", [])),
                "issue_summary": str(issue["issue_details"]),
            })
        
        df = pd.DataFrame(export_data)
        
        # Save to Excel
        output_dir = backend_dir / "data" / "exports"
        output_dir.mkdir(parents=True, exist_ok=True)
        
        from datetime import datetime
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_file = output_dir / f"dataurl_affiliate_issues_{timestamp}.xlsx"
        
        df.to_excel(output_file, index=False, engine="openpyxl")
        print(f"   ✅ Exported {len(issues_found)} URLs with issues to: {output_file}")
        
        # Also save as CSV
        csv_file = output_dir / f"dataurl_affiliate_issues_{timestamp}.csv"
        df.to_csv(csv_file, index=False)
        print(f"   ✅ Also saved as CSV: {csv_file}")

        # Also print a concise list to the console for quick review / marking
        print("\n📋 URLs with data-url affiliate issues (for recataloguing):")
        for row in export_data:
            print(f" - {row['url']}  (page_id={row['page_id']}, issues={row['total_issues']})")
        
        print(f"\n📊 Summary:")
        print(f"   • Total URLs checked: {checked}")
        print(f"   • URLs with data-url issues: {len(issues_found)}")
        print(f"   • Percentage: {len(issues_found) / checked * 100:.1f}%")
    else:
        print("   ✅ No data-url issues found in checked URLs")
    
    print("\n" + "=" * 80)
    print(" DONE")
    print("=" * 80)


if __name__ == "__main__":
    main()

