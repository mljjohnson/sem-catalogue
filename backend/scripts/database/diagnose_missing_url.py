#!/usr/bin/env python3
"""
Diagnose why a URL is missing from the database or not catalogued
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

def diagnose_url(url: str):
    """
    Comprehensive diagnosis of why a URL might be missing or not catalogued
    """
    print("\n" + "="*80)
    print(f"🔍 DIAGNOSING URL: {url}")
    print("="*80 + "\n")
    
    normalized = normalize_url(url)
    url_clean = url.rstrip('/')
    
    # STEP 1: Check if it's in the database at all
    print("📊 STEP 1: Checking database...")
    print("-" * 80)
    
    with get_session() as session:
        db_records = session.execute(sa.text("""
            SELECT id, page_id, url, catalogued, status_code, page_status, 
                   airtable_id, last_seen, first_seen
            FROM pages_sem_inventory
            WHERE url = :url OR url = :url_with_slash
            ORDER BY last_seen DESC
        """), {"url": url_clean, "url_with_slash": url_clean + '/'}).fetchall()
        
        if db_records:
            print(f"✅ Found {len(db_records)} record(s) in database:\n")
            for i, (rec_id, page_id, db_url, catalogued, status_code, page_status, 
                    airtable_id, last_seen, first_seen) in enumerate(db_records, 1):
                print(f"   Record {i}:")
                print(f"   - ID: {rec_id}")
                print(f"   - Page ID: {page_id}")
                print(f"   - URL: {db_url}")
                print(f"   - Catalogued: {'✅ YES' if catalogued else '❌ NO'}")
                print(f"   - Status Code: {status_code}")
                print(f"   - Page Status: {page_status or 'NULL'}")
                print(f"   - Airtable ID: {airtable_id or 'NULL'}")
                print(f"   - First Seen: {first_seen}")
                print(f"   - Last Seen: {last_seen}")
                print()
            
            latest = db_records[0]
            if latest[3]:  # catalogued
                print("✨ Latest record IS catalogued - should show in UI!")
                print(f"   👉 Check UI with filter: Status Code = {latest[4]}, Page Status = {latest[5] or 'Active'}")
            else:
                print("⏳ Latest record is NOT catalogued yet")
                print("   Reason: Will be picked up by next cataloguer run")
        else:
            print("❌ URL NOT found in database\n")
    
    # STEP 2: Check if it's in Airtable
    print("\n📊 STEP 2: Checking Airtable...")
    print("-" * 80)
    
    try:
        airtable_records = airtable_service.fetch_all_records()
        
        # Look for this URL in Airtable
        matching_at_records = []
        for record in airtable_records:
            at_url = record.get('landing_page', '')
            if at_url:
                at_normalized = normalize_url(at_url)
                if at_normalized == normalized or at_url.rstrip('/') == url_clean:
                    matching_at_records.append(record)
        
        if matching_at_records:
            print(f"✅ Found {len(matching_at_records)} matching record(s) in Airtable:\n")
            for i, record in enumerate(matching_at_records, 1):
                print(f"   Record {i}:")
                print(f"   - URL: {record.get('landing_page')}")
                print(f"   - Airtable ID: {record.get('airtable_record_id')}")
                print(f"   - Page Status: {record.get('page_status')}")
                print(f"   - Vertical: {record.get('vertical')}")
                print(f"   - Category: {record.get('primary_category')}")
                print()
        else:
            print("❌ URL NOT found in Airtable")
            print("\n🔎 Searching for similar URLs in Airtable...")
            
            # Search for similar URLs (partial match)
            similar = []
            search_term = url.split('/')[-1] if '/' in url else url
            for record in airtable_records:
                at_url = record.get('landing_page', '')
                if search_term in at_url.lower():
                    similar.append(record)
            
            if similar:
                print(f"\n💡 Found {len(similar)} similar URL(s):")
                for record in similar[:5]:  # Show max 5
                    print(f"   - {record.get('landing_page')}")
            else:
                print("   No similar URLs found")
    
    except Exception as e:
        print(f"⚠️  Error checking Airtable: {e}")
    
    # STEP 3: Analysis and recommendations
    print("\n" + "="*80)
    print("📋 DIAGNOSIS & RECOMMENDATIONS")
    print("="*80 + "\n")
    
    if db_records and db_records[0][3]:  # In DB and catalogued
        print("✅ STATUS: URL is in database and catalogued")
        print("\n💡 WHY IT MIGHT NOT SHOW IN UI:")
        print("   1. Page Status filter - try toggling to 'All' or 'Paused'")
        print(f"   2. Status Code filter - it has status_code={db_records[0][4]}")
        print("   3. Excluded domain filter - check if domain is in excluded list")
        print("   4. Frontend not refreshed - try hard refresh (Ctrl+Shift+R)")
        
    elif db_records and not db_records[0][3]:  # In DB but not catalogued
        print("⏳ STATUS: URL is in database but NOT catalogued yet")
        print("\n💡 TO CATALOGUE IT:")
        print("   python -m app.tools.process_uncatalogued --count 10 --concurrency 5")
        
    elif matching_at_records:  # In Airtable but not in DB
        print("🔄 STATUS: URL is in Airtable but NOT in database")
        print("\n💡 POSSIBLE REASONS:")
        print("   1. Last Airtable sync hasn't run yet")
        print("   2. URL is being filtered out during sync (check excluded_domains)")
        print("   3. Sync error occurred")
        print("\n💡 TO FIX:")
        print("   Run Airtable sync:")
        print("   python scripts/daily_tasks/scheduled_airtable_sync_optimized.py")
        
    else:  # Not in DB or Airtable
        print("❌ STATUS: URL is NOT in database or Airtable")
        print("\n💡 TO ADD IT:")
        print(f"   python scripts/database/add_url.py \"{url}\"")
        print("\n   OR add it to Airtable first, then run Airtable sync")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python diagnose_missing_url.py <url>")
        sys.exit(1)
    
    url = sys.argv[1]
    diagnose_url(url)






