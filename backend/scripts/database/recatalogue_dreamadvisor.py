#!/usr/bin/env python3
"""
Mark dreamadvisor pages for recataloguing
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

def recatalogue_dreamadvisor():
    """
    Mark dreamadvisor pages for recataloguing by setting catalogued=0 and status_code=0
    """
    logger.info("Checking dreamadvisor pages in database...")
    
    with get_session() as session:
        # First, show current status
        current = session.execute(sa.text("""
            SELECT url, catalogued, status_code, page_status
            FROM pages_sem_inventory
            WHERE url LIKE '%dreamadvisor%'
            ORDER BY last_seen DESC
        """)).fetchall()
        
        print("\n" + "="*80)
        print(f"CURRENT STATUS OF DREAMADVISOR PAGES: {len(current)}")
        print("="*80 + "\n")
        
        if not current:
            print("❌ No dreamadvisor pages found in database")
            print("   They may need to be synced from Airtable first")
            return
        
        for i, (url, catalogued, status_code, page_status) in enumerate(current, 1):
            print(f"{i}. {url}")
            print(f"   Catalogued: {'✅ YES' if catalogued else '❌ NO'}")
            print(f"   Status Code: {status_code}")
            print(f"   Page Status: {page_status}")
            print()
        
        # Ask for confirmation
        print("\n" + "="*80)
        print("This will reset catalogued=0 and status_code=0 for all dreamadvisor pages")
        print("so they will be picked up by the cataloguer on the next run.")
        print("="*80)
        
        response = input("\nProceed? (yes/no): ").strip().lower()
        
        if response != 'yes':
            print("❌ Aborted")
            return
        
        # Reset catalogued and status_code
        result = session.execute(sa.text("""
            UPDATE pages_sem_inventory
            SET catalogued = 0, status_code = 0
            WHERE url LIKE '%dreamadvisor%'
        """))
        
        session.commit()
        
        print(f"\n✅ Updated {result.rowcount} records")
        print("   These pages will be recatalogued on the next cataloguer run")
        
        return {"updated": result.rowcount}

if __name__ == "__main__":
    recatalogue_dreamadvisor()






