#!/usr/bin/env python3
"""
Debug why a specific page isn't showing in UI
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
import sqlalchemy as sa

def debug_page(url: str):
    """
    Show ALL records for a URL and what the UI query would pick
    """
    print("\n" + "="*80)
    print(f"🔍 DEBUGGING: {url}")
    print("="*80 + "\n")
    
    url_clean = url.rstrip('/')
    
    with get_session() as session:
        # Get ALL records for this URL
        all_records = session.execute(sa.text("""
            SELECT id, page_id, url, catalogued, status_code, page_status, 
                   airtable_id, last_seen, first_seen
            FROM pages_sem_inventory
            WHERE url = :url OR url = :url_with_slash
            ORDER BY id DESC
        """), {"url": url_clean, "url_with_slash": url_clean + '/'}).fetchall()
        
        if not all_records:
            print("❌ No records found")
            return
        
        print(f"📊 FOUND {len(all_records)} RECORD(S) FOR THIS URL:\n")
        print("="*80)
        
        for rec in all_records:
            rec_id, page_id, db_url, catalogued, status_code, page_status, airtable_id, last_seen, first_seen = rec
            print(f"\nRecord ID: {rec_id}")
            print(f"  Page ID: {page_id}")
            print(f"  URL: {db_url}")
            print(f"  Catalogued: {'✅ YES' if catalogued else '❌ NO'}")
            print(f"  Status Code: {status_code}")
            print(f"  Page Status: {page_status or 'NULL'}")
            print(f"  Airtable ID: {airtable_id or '❌ NULL'}")
            print(f"  Last Seen: {last_seen}")
            print(f"  First Seen: {first_seen}")
        
        # Now check what the UI query would select
        print("\n" + "="*80)
        print("🔍 WHAT THE UI QUERY WOULD SELECT:")
        print("="*80 + "\n")
        
        # Get the page_id
        page_id = all_records[0][1]
        
        # Simulate the UI query's subquery
        ui_query_result = session.execute(sa.text("""
            SELECT 
                psi.id, psi.page_id, psi.url, psi.catalogued, psi.status_code, 
                psi.page_status, psi.airtable_id, psi.last_seen
            FROM pages_sem_inventory psi
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM pages_sem_inventory
                WHERE catalogued = 1 
                AND airtable_id IS NOT NULL
                GROUP BY page_id
            ) latest ON psi.page_id = latest.page_id AND psi.id = latest.max_id
            WHERE psi.page_id = :page_id
        """), {"page_id": page_id}).fetchone()
        
        if ui_query_result:
            rec_id, page_id, db_url, catalogued, status_code, page_status, airtable_id, last_seen = ui_query_result
            print("✅ UI QUERY WOULD SELECT:")
            print(f"  Record ID: {rec_id}")
            print(f"  Page ID: {page_id}")
            print(f"  Catalogued: {'✅ YES' if catalogued else '❌ NO'}")
            print(f"  Status Code: {status_code}")
            print(f"  Page Status: {page_status or 'NULL'}")
            print(f"  Airtable ID: {airtable_id or '❌ NULL'}")
            print(f"  Last Seen: {last_seen}")
            
            print("\n✅ THIS SHOULD SHOW IN UI!")
        else:
            print("❌ UI QUERY WOULD SELECT NOTHING!")
            print("\nREASON: No record found where:")
            print("  - catalogued = 1")
            print("  - airtable_id IS NOT NULL")
            
            # Check what's wrong
            has_catalogued = any(rec[3] for rec in all_records)
            has_airtable_id = any(rec[6] for rec in all_records)
            
            if not has_catalogued:
                print("\n❌ PROBLEM: No record is catalogued")
            if not has_airtable_id:
                print("\n❌ PROBLEM: No record has an airtable_id")
            
            if has_catalogued and has_airtable_id:
                print("\n❌ PROBLEM: catalogued and airtable_id are on DIFFERENT records!")
                print("   Need to update the catalogued=1 record to have the airtable_id")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python debug_specific_page.py <url>")
        sys.exit(1)
    
    url = sys.argv[1]
    debug_page(url)






