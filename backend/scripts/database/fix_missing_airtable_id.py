#!/usr/bin/env python3
"""
Check for or add URL to Airtable, then sync the airtable_id to database
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
import sqlalchemy as sa
from app.services.airtable import airtable_service
from loguru import logger

def normalize_url(url: str) -> str:
    """Normalize URL for comparison."""
    if not url:
        return ""
    url = url.lower().strip()
    url = url.replace('https://', 'http://')
    url = url.rstrip('/')
    if url.startswith('http://forbes.com'):
        url = url.replace('http://forbes.com', 'http://www.forbes.com')
    return url

def fix_missing_airtable_id(url: str):
    """
    Check if URL is in Airtable and update the database with its airtable_id
    """
    print("\n" + "="*80)
    print(f"🔍 CHECKING AIRTABLE FOR: {url}")
    print("="*80 + "\n")
    
    normalized = normalize_url(url)
    url_clean = url.rstrip('/')
    
    # Check Airtable
    print("📡 Fetching Airtable records...")
    airtable_records = airtable_service.fetch_all_records()
    
    matching_record = None
    for record in airtable_records:
        at_url = record.get('landing_page', '')
        if at_url:
            at_normalized = normalize_url(at_url)
            if at_normalized == normalized or at_url.rstrip('/') == url_clean:
                matching_record = record
                break
    
    if not matching_record:
        print("❌ URL NOT found in Airtable")
        print("\n💡 This URL needs to be added to Airtable first")
        print("   OR you can remove the airtable_id filter from the UI query")
        return {"found_in_airtable": False}
    
    # Found in Airtable!
    print("✅ Found in Airtable!")
    print(f"\n   URL: {matching_record.get('landing_page')}")
    print(f"   Airtable ID: {matching_record.get('airtable_record_id')}")
    print(f"   Page Status: {matching_record.get('page_status')}")
    print(f"   Vertical: {matching_record.get('vertical')}")
    print(f"   Category: {matching_record.get('primary_category')}")
    
    # Update database
    airtable_id = matching_record.get('airtable_record_id')
    
    print(f"\n🔄 Updating database with airtable_id: {airtable_id}")
    
    with get_session() as session:
        result = session.execute(sa.text("""
            UPDATE pages_sem_inventory
            SET airtable_id = :airtable_id,
                page_status = :page_status,
                vertical = :vertical,
                primary_category = :category
            WHERE url = :url OR url = :url_with_slash
        """), {
            "airtable_id": airtable_id,
            "page_status": matching_record.get('page_status'),
            "vertical": matching_record.get('vertical'),
            "category": matching_record.get('primary_category'),
            "url": url_clean,
            "url_with_slash": url_clean + '/'
        })
        
        session.commit()
        
        print(f"✅ Updated {result.rowcount} record(s) in database")
        print("\n🎉 This page should now appear in the UI!")
        
        return {
            "found_in_airtable": True,
            "airtable_id": airtable_id,
            "updated_records": result.rowcount
        }

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python fix_missing_airtable_id.py <url>")
        sys.exit(1)
    
    url = sys.argv[1]
    fix_missing_airtable_id(url)






