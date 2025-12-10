#!/usr/bin/env python3
"""
Find all pages that are catalogued but missing airtable_id
(likely affected by the cataloguer bug that wipes airtable_id)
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

def find_catalogued_missing_airtable_id():
    """
    Find all pages that are:
    - catalogued = 1 (successfully processed)
    - airtable_id IS NULL (missing link to Airtable)
    - Exist in Airtable (can be fixed)
    """
    print("\n" + "="*80)
    print("🔍 FINDING PAGES WITH CATALOGUED=1 BUT MISSING AIRTABLE_ID")
    print("="*80 + "\n")
    
    # Get all catalogued pages without airtable_id
    print("🗄️  Fetching catalogued pages without airtable_id from database...")
    with get_session() as session:
        db_records = session.execute(sa.text("""
            SELECT DISTINCT url, page_id, status_code, page_status, last_seen
            FROM pages_sem_inventory
            WHERE catalogued = 1 
            AND airtable_id IS NULL
            ORDER BY last_seen DESC
        """)).fetchall()
    
    print(f"✅ Found {len(db_records)} catalogued pages without airtable_id\n")
    
    if not db_records:
        print("🎉 No pages are missing airtable_id - everything is synced correctly!")
        return {"total_affected": 0, "in_airtable": 0, "not_in_airtable": 0}
    
    # Fetch Airtable records
    print("📡 Fetching Airtable records...")
    airtable_records = airtable_service.fetch_all_records()
    
    # Build Airtable lookup
    airtable_by_url = {}
    for record in airtable_records:
        url = record.get('landing_page')
        if url:
            normalized = normalize_url(url)
            airtable_by_url[normalized] = {
                'original_url': url,
                'airtable_id': record.get('airtable_record_id'),
                'page_status': record.get('page_status'),
                'vertical': record.get('vertical'),
                'category': record.get('primary_category')
            }
    
    print(f"✅ Built lookup for {len(airtable_by_url)} Airtable URLs\n")
    
    # Check which ones exist in Airtable
    print("🔍 Checking which catalogued pages exist in Airtable...\n")
    
    in_airtable = []
    not_in_airtable = []
    
    for url, page_id, status_code, page_status, last_seen in db_records:
        normalized = normalize_url(url)
        
        if normalized in airtable_by_url:
            in_airtable.append({
                'url': url,
                'page_id': page_id,
                'status_code': status_code,
                'page_status': page_status,
                'last_seen': last_seen,
                'airtable_data': airtable_by_url[normalized]
            })
        else:
            not_in_airtable.append({
                'url': url,
                'page_id': page_id,
                'status_code': status_code,
                'page_status': page_status,
                'last_seen': last_seen
            })
    
    # Summary
    print("="*80)
    print("📊 SUMMARY")
    print("="*80 + "\n")
    
    print(f"Total catalogued pages missing airtable_id: {len(db_records)}")
    print(f"  ✅ Found in Airtable (CAN BE FIXED): {len(in_airtable)}")
    print(f"  ❌ NOT in Airtable (orphaned): {len(not_in_airtable)}")
    print()
    
    # Show examples
    if in_airtable:
        print("\n" + "="*80)
        print(f"✅ PAGES THAT CAN BE FIXED ({len(in_airtable)} total)")
        print("="*80)
        print("\nShowing first 20:")
        for i, page in enumerate(in_airtable[:20], 1):
            print(f"\n{i}. {page['url']}")
            print(f"   Page ID: {page['page_id']}")
            print(f"   Status Code: {page['status_code']}")
            print(f"   DB Page Status: {page['page_status'] or 'NULL'}")
            print(f"   Last Seen: {page['last_seen']}")
            print(f"   → Airtable ID: {page['airtable_data']['airtable_id']}")
            print(f"   → Airtable Status: {page['airtable_data']['page_status']}")
    
    if not_in_airtable:
        print("\n" + "="*80)
        print(f"❌ ORPHANED PAGES ({len(not_in_airtable)} total)")
        print("   (These pages are catalogued but not in Airtable)")
        print("="*80)
        print("\nShowing first 10:")
        for i, page in enumerate(not_in_airtable[:10], 1):
            print(f"\n{i}. {page['url']}")
            print(f"   Page ID: {page['page_id']}")
            print(f"   Last Seen: {page['last_seen']}")
    
    # Recommendation
    print("\n" + "="*80)
    print("💡 RECOMMENDATIONS")
    print("="*80 + "\n")
    
    if in_airtable:
        print(f"✅ {len(in_airtable)} pages can be fixed by linking them to Airtable")
        print("\nTo fix ALL of them, run:")
        print("   python scripts/database/fix_all_missing_airtable_ids.py")
    
    if not_in_airtable:
        print(f"\n⚠️  {len(not_in_airtable)} orphaned pages should be investigated")
        print("   These might be:")
        print("   - Test pages")
        print("   - Deleted from Airtable")
        print("   - Pages that should be removed from database")
    
    return {
        "total_affected": len(db_records),
        "in_airtable": len(in_airtable),
        "not_in_airtable": len(not_in_airtable),
        "fixable_pages": in_airtable
    }

if __name__ == "__main__":
    result = find_catalogued_missing_airtable_id()
    
    # Export to CSV if requested
    if "--export" in sys.argv and result.get("fixable_pages"):
        import csv
        filename = "catalogued_missing_airtable_id.csv"
        with open(filename, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(['URL', 'Page ID', 'Status Code', 'DB Page Status', 'Last Seen', 
                           'Airtable ID', 'Airtable Status', 'Vertical', 'Category'])
            
            for page in result['fixable_pages']:
                writer.writerow([
                    page['url'],
                    page['page_id'],
                    page['status_code'],
                    page['page_status'] or '',
                    page['last_seen'],
                    page['airtable_data']['airtable_id'],
                    page['airtable_data']['page_status'],
                    page['airtable_data']['vertical'],
                    page['airtable_data']['category']
                ])
        
        print(f"\n✅ Exported to {filename}")






