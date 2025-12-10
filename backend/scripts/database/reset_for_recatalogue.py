#!/usr/bin/env python3
"""
Reset a specific URL to be recatalogued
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

def reset_for_recatalogue(url: str):
    """
    Reset a URL to catalogued=0, status_code=0 so it gets recatalogued
    """
    print("\n" + "="*80)
    print(f"🔄 RESETTING FOR RECATALOGUE: {url}")
    print("="*80 + "\n")
    
    url_clean = url.rstrip('/')
    
    with get_session() as session:
        # Show current status
        current = session.execute(sa.text("""
            SELECT id, page_id, catalogued, status_code, page_status, airtable_id
            FROM pages_sem_inventory
            WHERE url = :url OR url = :url_with_slash
        """), {"url": url_clean, "url_with_slash": url_clean + '/'}).fetchall()
        
        if not current:
            print("❌ URL not found in database")
            return
        
        print(f"📊 Current status ({len(current)} record(s)):\n")
        for rec in current:
            rec_id, page_id, catalogued, status_code, page_status, airtable_id = rec
            print(f"  ID {rec_id}: catalogued={catalogued}, status_code={status_code}")
        
        # Reset
        print(f"\n🔄 Resetting catalogued=0, status_code=0...")
        result = session.execute(sa.text("""
            UPDATE pages_sem_inventory
            SET catalogued = 0, status_code = 0
            WHERE url = :url OR url = :url_with_slash
        """), {"url": url_clean, "url_with_slash": url_clean + '/'})
        
        session.commit()
        
        print(f"✅ Reset {result.rowcount} record(s)")
        print("\n🎯 This page will be recatalogued on the next cataloguer run:")
        print("   python -m app.tools.process_uncatalogued --count 10 --concurrency 5")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python reset_for_recatalogue.py <url>")
        sys.exit(1)
    
    url = sys.argv[1]
    reset_for_recatalogue(url)






