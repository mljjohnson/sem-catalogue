#!/usr/bin/env python3
"""
Script to download HTML files from S3 for URLs matching our criteria.

This script:
1. Gets URLs from Airtable where new_cms_variant is NOT True
2. Downloads HTML from S3 for each URL
3. Saves HTML files locally with a mapping file (url -> filename)
"""

import sys
import json
from pathlib import Path
from typing import Dict, List
from urllib.parse import urlparse

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from loguru import logger

from app.services.airtable import AirtableService
from app.utils.s3_utils import fetch_html_from_s3, possible_s3_keys_for_url
from app.models.db import get_session
from app.models.tables import PageSEMInventory
from app.core.config import settings
from app.utils.canonical import normalize_url


def make_safe_filename(url: str) -> str:
    """
    Create a safe filename from a URL.
    Example: https://www.forbes.com/advisor/l/best-term-life-insurance/
    -> www_forbes_com_advisor_l_best-term-life-insurance.html
    """
    parsed = urlparse(url)
    # Get domain and path
    domain = parsed.netloc.replace(".", "_")
    path = parsed.path.strip("/").replace("/", "_") or "root"
    
    # Handle query params
    query = parsed.query
    if query:
        safe_query = query.replace("=", "_").replace("&", "_").replace(":", "_")
        filename = f"{domain}_{path}_{safe_query}.html"
    else:
        filename = f"{domain}_{path}.html"
    
    # Ensure it's not too long (max 255 chars for most filesystems)
    if len(filename) > 200:
        filename = filename[:200] + ".html"
    
    return filename


def download_html_for_url(url: str, output_dir: Path) -> Dict[str, any]:
    """
    Download HTML from S3 for a URL and save it locally.
    Returns dict with status, filename, and size.
    """
    # Try to fetch from S3
    html, s3_last_modified = fetch_html_from_s3(url)
    
    if not html:
        return {
            "url": url,
            "status": "not_found",
            "filename": None,
            "size_bytes": 0,
            "s3_last_modified": None,
            "error": "HTML not found in S3"
        }
    
    # Create safe filename
    filename = make_safe_filename(url)
    filepath = output_dir / filename
    
    # Save HTML to file
    try:
        filepath.write_text(html, encoding="utf-8")
        return {
            "url": url,
            "status": "downloaded",
            "filename": filename,
            "size_bytes": len(html),
            "filepath": str(filepath),
            "s3_last_modified": s3_last_modified.isoformat() if s3_last_modified else None,
        }
    except Exception as e:
        return {
            "url": url,
            "status": "error",
            "filename": filename,
            "size_bytes": 0,
            "s3_last_modified": s3_last_modified.isoformat() if s3_last_modified else None,
            "error": str(e)
        }


def main():
    """Main function to download HTML files from S3."""
    print("=" * 80)
    print(" Downloading HTML Files from S3")
    print("=" * 80)
    
    # 1. Get URLs from Airtable where new_cms_variant is NOT True
    print("\n📋 Step 1: Fetching Airtable records where new_cms_variant is NOT True...")
    airtable_service = AirtableService()
    all_records = airtable_service.fetch_all_records()
    
    # Filter for records where new_cms_variant is NOT True (includes False, None, missing)
    target_records = [
        r for r in all_records
        if r.get("new_cms_variant") is not True  # Explicitly not True (includes False, None, missing)
    ]
    
    print(f"   ✅ Found {len(target_records)} records where new_cms_variant is NOT True")
    print(f"   📊 Total Airtable records: {len(all_records)}")
    
    # Get URLs from these records
    target_urls = [r.get("landing_page") for r in target_records if r.get("landing_page")]
    print(f"   🔗 URLs to download: {len(target_urls)}")
    
    # 2. Get page_ids for these URLs from database (to verify they exist)
    # Normalize URLs for comparison (database URLs are normalized)
    print("\n📋 Step 2: Verifying URLs exist in database...")
    normalized_target_urls = [normalize_url(url) for url in target_urls if url]
    
    with get_session() as session:
        # Get all pages with airtable_id (normalized URLs)
        all_pages = (
            session.query(PageSEMInventory.page_id, PageSEMInventory.url)
            .filter(PageSEMInventory.airtable_id.isnot(None))
            .all()
        )
    
    # Build lookup: normalized_url -> (original_url, page_id)
    # We need to match normalized Airtable URLs with normalized DB URLs
    db_normalized_to_info = {}
    for page_id, db_url in all_pages:
        normalized_db_url = normalize_url(db_url)
        if normalized_db_url not in db_normalized_to_info:
            db_normalized_to_info[normalized_db_url] = []
        db_normalized_to_info[normalized_db_url].append((db_url, page_id))
    
    # Match Airtable URLs (normalized) with database URLs
    url_to_page_id = {}
    matched_count = 0
    for original_url in target_urls:
        normalized = normalize_url(original_url)
        if normalized in db_normalized_to_info:
            # Use the first match (should only be one per normalized URL)
            db_url, page_id = db_normalized_to_info[normalized][0]
            url_to_page_id[original_url] = page_id
            matched_count += 1
    
    print(f"   ✅ Found {matched_count} URLs in database (matched by normalized URL)")
    print(f"   📊 Total URLs in DB with airtable_id: {len(all_pages)}")
    
    # 3. Create output directory
    output_dir = backend_dir / "data" / "html_downloads"
    output_dir.mkdir(parents=True, exist_ok=True)
    print(f"\n📁 Output directory: {output_dir}")
    
    # 4. Download HTML for each URL
    total_urls = len(url_to_page_id)
    print("\n📋 Step 3: Downloading HTML from S3...")
    print(f"   📊 Total URLs to download: {total_urls}")
    print(f"   This may take a while...")
    print()
    
    results = []
    url_to_filename = {}
    downloaded = 0
    not_found = 0
    errors = 0
    
    for idx, (url, page_id) in enumerate(url_to_page_id.items(), 1):
        result = download_html_for_url(url, output_dir)
        results.append(result)
        
        if result["status"] == "downloaded":
            downloaded += 1
            url_to_filename[url] = result["filename"]
        elif result["status"] == "not_found":
            not_found += 1
        else:
            errors += 1
        
        # Show progress every 10 URLs, or at the end
        if idx % 10 == 0 or idx == total_urls:
            percentage = (idx / total_urls * 100) if total_urls > 0 else 0
            print(f"   Progress: {idx}/{total_urls} ({percentage:.1f}%) | ✅ Downloaded: {downloaded} | ❌ Not found: {not_found} | ⚠️  Errors: {errors}")
    
    # 5. Save mapping file (url -> filename)
    mapping_file = output_dir / "url_to_filename.json"
    with open(mapping_file, "w", encoding="utf-8") as f:
        json.dump(url_to_filename, f, indent=2)
    print(f"\n   💾 Saved URL mapping to: {mapping_file}")
    
    # 6. Save summary
    summary_file = output_dir / "download_summary.json"
    summary = {
        "total_urls": len(url_to_page_id),
        "downloaded": downloaded,
        "not_found": not_found,
        "errors": errors,
        "output_directory": str(output_dir),
        "mapping_file": str(mapping_file),
    }
    with open(summary_file, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print(f"   💾 Saved summary to: {summary_file}")
    
    # 7. Print summary
    print("\n" + "=" * 80)
    print(" Download Summary")
    print("=" * 80)
    print(f"   • Total URLs: {len(url_to_page_id)}")
    print(f"   • ✅ Downloaded: {downloaded}")
    print(f"   • ❌ Not found in S3: {not_found}")
    print(f"   • ⚠️  Errors: {errors}")
    print(f"   • 📁 HTML files saved to: {output_dir}")
    print(f"   • 📋 URL mapping: {mapping_file}")
    print("\n" + "=" * 80)
    print(" DONE")
    print("=" * 80)


if __name__ == "__main__":
    main()

