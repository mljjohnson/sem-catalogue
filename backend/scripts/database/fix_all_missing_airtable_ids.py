#!/usr/bin/env python3
"""
Fix ALL pages that are catalogued but missing airtable_id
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

def fix_all_missing_airtable_ids(dry_run=True):
    """
    Fix all catalogued pages that are missing airtable_id
    """
    print("\n" + "="*80)
    print("🔧 FIXING ALL CATALOGUED PAGES MISSING AIRTABLE_ID")
    print("="*80 + "\n")
    
    if dry_run:
        print("🔍 DRY RUN MODE - No changes will be made\n")
    else:
        print("⚠️  LIVE MODE - Changes will be applied\n")
    
    # Get all catalogued pages without airtable_id
    print("🗄️  Fetching catalogued pages without airtable_id...")
    with get_session() as session:
        db_records = session.execute(sa.text("""
            SELECT url, page_id
            FROM pages_sem_inventory
            WHERE catalogued = 1 
            AND airtable_id IS NULL
        """)).fetchall()
    
    print(f"✅ Found {len(db_records)} catalogued pages without airtable_id\n")
    
    if not db_records:
        print("🎉 No pages need fixing!")
        return {"fixed": 0, "not_in_airtable": 0}
    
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
    
    # Process each page
    print("🔄 Processing pages...\n")
    
    fixed = 0
    not_in_airtable = 0
    
    with get_session() as session:
        for i, (url, page_id) in enumerate(db_records, 1):
            normalized = normalize_url(url)
            
            if normalized in airtable_by_url:
                at_data = airtable_by_url[normalized]
                
                if not dry_run:
                    # Update the database
                    url_clean = url.rstrip('/')
                    result = session.execute(sa.text("""
                        UPDATE pages_sem_inventory
                        SET airtable_id = :airtable_id,
                            page_status = :page_status,
                            vertical = :vertical,
                            primary_category = :category
                        WHERE url = :url OR url = :url_with_slash
                    """), {
                        "airtable_id": at_data['airtable_id'],
                        "page_status": at_data['page_status'],
                        "vertical": at_data['vertical'],
                        "category": at_data['category'],
                        "url": url_clean,
                        "url_with_slash": url_clean + '/'
                    })
                    
                    if result.rowcount > 0:
                        fixed += 1
                        if fixed % 100 == 0:
                            session.commit()
                            print(f"   ✓ Fixed {fixed}/{len(db_records)}")
                else:
                    # Dry run - just count
                    fixed += 1
                    if fixed % 100 == 0:
                        print(f"   [DRY RUN] Would fix {fixed}/{len(db_records)}")
            else:
                not_in_airtable += 1
                if not_in_airtable <= 5:
                    print(f"   ⚠️  Not in Airtable: {url}")
        
        if not dry_run:
            session.commit()
    
    # Summary
    print("\n" + "="*80)
    print("📊 RESULTS")
    print("="*80 + "\n")
    
    if dry_run:
        print(f"[DRY RUN] Would fix {fixed} pages")
    else:
        print(f"✅ Fixed {fixed} pages")
    
    print(f"⚠️  {not_in_airtable} pages not in Airtable (skipped)")
    print()
    
    if dry_run and fixed > 0:
        print("To apply these fixes, run:")
        print("   python scripts/database/fix_all_missing_airtable_ids.py --fix")
    elif not dry_run:
        print("🎉 All catalogued pages now have correct airtable_id!")
        print("   They should all appear in the UI now")
    
    return {"fixed": fixed, "not_in_airtable": not_in_airtable}

if __name__ == "__main__":
    dry_run = "--fix" not in sys.argv
    fix_all_missing_airtable_ids(dry_run=dry_run)






