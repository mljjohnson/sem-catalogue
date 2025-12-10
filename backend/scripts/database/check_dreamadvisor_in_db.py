#!/usr/bin/env python3
"""
Check if dreamadvisor pages exist in the database and their status
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
import sqlalchemy as sa
from loguru import logger

def check_dreamadvisor_in_db():
    """
    Check for dreamadvisor pages in the database
    """
    logger.info("Checking database for dreamadvisor pages...")
    
    with get_session() as session:
        # Check if any dreamadvisor pages exist
        result = session.execute(sa.text("""
            SELECT url, page_id, airtable_id, catalogued, page_status, 
                   status_code, last_seen
            FROM pages_sem_inventory
            WHERE url LIKE '%dreamadvisor%'
            ORDER BY last_seen DESC
        """)).fetchall()
        
        print("\n" + "="*80)
        print(f"DREAMADVISOR PAGES IN DATABASE: {len(result)}")
        print("="*80 + "\n")
        
        if result:
            for i, row in enumerate(result, 1):
                url, page_id, airtable_id, catalogued, page_status, status_code, last_seen = row
                print(f"{i}. {url}")
                print(f"   Page ID: {page_id}")
                print(f"   Airtable ID: {airtable_id}")
                print(f"   Catalogued: {'✅ YES' if catalogued else '❌ NO'}")
                print(f"   Page Status: {page_status or 'NULL'}")
                print(f"   Status Code: {status_code}")
                print(f"   Last Seen: {last_seen}")
                print()
        else:
            print("❌ No dreamadvisor pages found in database")
            print("\nPossible reasons:")
            print("1. They haven't been synced from Airtable yet")
            print("2. They were filtered out during sync (check excluded_domains)")
            print("3. They're all marked as 'Paused' so they weren't included in the initial sync")
        
        # Also check if there are any uncatalogued dreamadvisor pages
        uncatalogued = session.execute(sa.text("""
            SELECT COUNT(*) 
            FROM pages_sem_inventory
            WHERE url LIKE '%dreamadvisor%'
            AND catalogued = 0
        """)).scalar()
        
        if uncatalogued:
            print(f"\n⚠️  Found {uncatalogued} uncatalogued dreamadvisor page(s) (catalogued=0)")
            print("   These pages are in the database but haven't been processed yet")

if __name__ == "__main__":
    check_dreamadvisor_in_db()






