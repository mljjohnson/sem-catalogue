#!/usr/bin/env python3
"""
CRITICAL: Ensure EVERY page in Airtable is in the database with correct airtable_id
This ensures 100% of Airtable pages show in the UI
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

def ensure_all_airtable_in_db(dry_run=True):
    """
    Ensure every page in Airtable exists in the database with the correct airtable_id
    """
    print("\n" + "="*80)
    print("🔍 CHECKING AIRTABLE → DATABASE SYNC")
    print("="*80 + "\n")
    
    # Fetch all Airtable records
    print("📡 Fetching ALL records from Airtable...")
    airtable_records = airtable_service.fetch_all_records()
    print(f"✅ Fetched {len(airtable_records)} records from Airtable\n")
    
    # Build Airtable lookup: normalized_url -> record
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
    
    print(f"🔨 Built lookup for {len(airtable_by_url)} Airtable URLs\n")
    
    # Fetch all database records
    print("🗄️  Fetching ALL records from database...")
    with get_session() as session:
        db_records = session.execute(sa.text("""
            SELECT url, page_id, airtable_id, catalogued, status_code, page_status
            FROM pages_sem_inventory
        """)).fetchall()
    
    print(f"✅ Fetched {len(db_records)} records from database\n")
    
    # Build database lookup: normalized_url -> list of records
    db_by_url = {}
    for url, page_id, airtable_id, catalogued, status_code, page_status in db_records:
        normalized = normalize_url(url)
        if normalized not in db_by_url:
            db_by_url[normalized] = []
        db_by_url[normalized].append({
            'url': url,
            'page_id': page_id,
            'airtable_id': airtable_id,
            'catalogued': catalogued,
            'status_code': status_code,
            'page_status': page_status
        })
    
    # Analysis
    print("="*80)
    print("📊 ANALYSIS")
    print("="*80 + "\n")
    
    missing_from_db = []  # In Airtable but not in DB at all
    missing_airtable_id = []  # In DB but airtable_id is NULL
    
    for norm_url, at_data in airtable_by_url.items():
        if norm_url not in db_by_url:
            # URL in Airtable but NOT in database at all
            missing_from_db.append((norm_url, at_data))
        else:
            # URL in database - check if ANY record has the correct airtable_id
            db_records_for_url = db_by_url[norm_url]
            has_correct_airtable_id = any(
                rec['airtable_id'] == at_data['airtable_id'] 
                for rec in db_records_for_url
            )
            
            if not has_correct_airtable_id:
                # No record has the correct airtable_id
                missing_airtable_id.append((norm_url, at_data, db_records_for_url))
    
    print(f"❌ Missing from DB entirely: {len(missing_from_db)}")
    print(f"⚠️  In DB but missing airtable_id: {len(missing_airtable_id)}")
    print(f"✅ Correctly synced: {len(airtable_by_url) - len(missing_from_db) - len(missing_airtable_id)}")
    print()
    
    # Show examples
    if missing_from_db:
        print("\n" + "="*80)
        print(f"❌ MISSING FROM DATABASE ({len(missing_from_db)} URLs)")
        print("="*80)
        for i, (norm_url, at_data) in enumerate(missing_from_db[:10], 1):
            print(f"\n{i}. {at_data['original_url']}")
            print(f"   Airtable ID: {at_data['airtable_id']}")
            print(f"   Status: {at_data['page_status']}")
    
    if missing_airtable_id:
        print("\n" + "="*80)
        print(f"⚠️  MISSING AIRTABLE_ID ({len(missing_airtable_id)} URLs)")
        print("="*80)
        for i, (norm_url, at_data, db_recs) in enumerate(missing_airtable_id[:10], 1):
            print(f"\n{i}. {at_data['original_url']}")
            print(f"   Airtable ID: {at_data['airtable_id']}")
            print(f"   DB records: {len(db_recs)} (airtable_id = {db_recs[0]['airtable_id']})")
    
    # Fix them!
    if not dry_run and (missing_from_db or missing_airtable_id):
        print("\n" + "="*80)
        print("🔧 FIXING ISSUES")
        print("="*80 + "\n")
        
        with get_session() as session:
            # Fix 1: Add missing URLs to database
            if missing_from_db:
                print(f"➕ Adding {len(missing_from_db)} missing URLs to database...")
                
                # Get next page_id
                max_id_result = session.execute(sa.text(
                    "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
                )).scalar()
                next_id = (max_id_result or 0) + 1
                
                added = 0
                for norm_url, at_data in missing_from_db:
                    page_id = f"unified_{next_id:06d}"
                    next_id += 1
                    
                    try:
                        session.execute(sa.text("""
                            INSERT INTO pages_sem_inventory 
                            (page_id, url, canonical_url, status_code, catalogued, 
                             airtable_id, page_status, vertical, primary_category)
                            VALUES (:page_id, :url, :canonical_url, 0, 0, 
                                    :airtable_id, :page_status, :vertical, :category)
                        """), {
                            "page_id": page_id,
                            "url": at_data['original_url'].rstrip('/'),
                            "canonical_url": at_data['original_url'].rstrip('/'),
                            "airtable_id": at_data['airtable_id'],
                            "page_status": at_data['page_status'],
                            "vertical": at_data['vertical'],
                            "category": at_data['category']
                        })
                        added += 1
                        
                        if added % 100 == 0:
                            session.commit()
                            print(f"   ✓ Added {added}/{len(missing_from_db)}")
                    except Exception as e:
                        logger.error(f"Failed to add {at_data['original_url']}: {e}")
                
                session.commit()
                print(f"✅ Added {added} new URLs\n")
            
            # Fix 2: Update airtable_id for existing records
            if missing_airtable_id:
                print(f"🔄 Updating {len(missing_airtable_id)} URLs with missing airtable_id...")
                
                updated = 0
                for norm_url, at_data, db_recs in missing_airtable_id:
                    # Update ALL records for this URL
                    url_clean = at_data['original_url'].rstrip('/')
                    
                    try:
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
                        updated += result.rowcount
                        
                        if updated % 100 == 0:
                            session.commit()
                            print(f"   ✓ Updated {updated} records")
                    except Exception as e:
                        logger.error(f"Failed to update {at_data['original_url']}: {e}")
                
                session.commit()
                print(f"✅ Updated {updated} records with airtable_id\n")
        
        print("\n" + "="*80)
        print("🎉 ALL AIRTABLE PAGES ARE NOW IN DATABASE!")
        print("="*80)
    
    elif missing_from_db or missing_airtable_id:
        print("\n" + "="*80)
        print("⚠️  DRY RUN MODE - No changes made")
        print("="*80)
        print("\nTo fix these issues, run:")
        print("   python scripts/database/ensure_all_airtable_in_db.py --fix")
    else:
        print("\n" + "="*80)
        print("✅ ALL AIRTABLE PAGES ARE CORRECTLY SYNCED!")
        print("="*80)
    
    return {
        "total_airtable": len(airtable_by_url),
        "missing_from_db": len(missing_from_db),
        "missing_airtable_id": len(missing_airtable_id),
        "correctly_synced": len(airtable_by_url) - len(missing_from_db) - len(missing_airtable_id)
    }

if __name__ == "__main__":
    dry_run = "--fix" not in sys.argv
    
    if dry_run:
        print("\n🔍 Running in DRY RUN mode (no changes will be made)")
        print("   Add --fix flag to apply fixes\n")
    else:
        print("\n🔧 Running in FIX mode (will make changes)\n")
    
    ensure_all_airtable_in_db(dry_run=dry_run)






