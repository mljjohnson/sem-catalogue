#!/usr/bin/env python3
"""
One-time script to sync page_status from Airtable to database.
Fetches all records from Airtable and updates the page_status field in the database.
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.airtable import airtable_service
from app.models.db import get_session
import sqlalchemy as sa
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


def sync_page_status_from_airtable():
    """Sync page_status from Airtable to database."""
    logger.info("🚀 Starting page_status sync from Airtable to database...")
    
    # Fetch all records from Airtable
    logger.info("📡 Fetching records from Airtable...")
    airtable_records = airtable_service.fetch_all_records()
    logger.info(f"✅ Fetched {len(airtable_records)} records from Airtable")
    
    # Build lookup: normalized_url -> page_status
    airtable_status_map = {}
    for record in airtable_records:
        url = record.get("landing_page")
        status = record.get("page_status")
        if url and status:
            normalized = normalize_url(url)
            airtable_status_map[normalized] = status
    
    logger.info(f"✅ Built status map for {len(airtable_status_map)} URLs")
    
    # Count statuses
    status_counts = {}
    for status in airtable_status_map.values():
        status_counts[status] = status_counts.get(status, 0) + 1
    
    logger.info(f"📊 Status breakdown in Airtable:")
    for status, count in sorted(status_counts.items()):
        logger.info(f"   - {status}: {count}")
    
    # Get all URLs from database that have airtable_id
    logger.info("\n🗄️  Fetching URLs from database...")
    with get_session() as session:
        db_results = session.execute(sa.text(
            """SELECT DISTINCT url, page_status 
               FROM pages_sem_inventory 
               WHERE airtable_id IS NOT NULL"""
        )).fetchall()
    
    logger.info(f"✅ Found {len(db_results)} URLs in database with Airtable IDs")
    
    # Check which ones need updating
    urls_to_update = {
        "Active": [],
        "Paused": [],
    }
    
    for row in db_results:
        url, current_status = row
        normalized = normalize_url(url)
        airtable_status = airtable_status_map.get(normalized)
        
        if airtable_status and airtable_status != current_status:
            urls_to_update[airtable_status].append(normalized)
    
    total_to_update = sum(len(urls) for urls in urls_to_update.values())
    
    logger.info(f"\n📊 Updates needed:")
    logger.info(f"   - Set to Active: {len(urls_to_update['Active'])}")
    logger.info(f"   - Set to Paused: {len(urls_to_update['Paused'])}")
    logger.info(f"   - Total: {total_to_update}")
    
    if total_to_update == 0:
        logger.info("\n✅ No updates needed! Database is already in sync.")
        return {
            "total_checked": len(db_results),
            "active_updated": 0,
            "paused_updated": 0,
            "total_updated": 0
        }
    
    # Show some examples
    if urls_to_update['Active']:
        logger.info(f"\nFirst 5 URLs to set to Active:")
        for url in list(urls_to_update['Active'])[:5]:
            logger.info(f"   - {url}")
    
    if urls_to_update['Paused']:
        logger.info(f"\nFirst 5 URLs to set to Paused:")
        for url in list(urls_to_update['Paused'])[:5]:
            logger.info(f"   - {url}")
    
    # Ask for confirmation
    response = input(f"\n❓ Update {total_to_update} URLs in database? (y/n): ")
    if response.lower() != 'y':
        logger.info("❌ Aborted")
        return {
            "total_checked": len(db_results),
            "active_updated": 0,
            "paused_updated": 0,
            "total_updated": 0
        }
    
    # Update database
    logger.info(f"\n🔄 Updating database...")
    
    active_updated = 0
    paused_updated = 0
    
    with get_session() as session:
        # Update Active status
        if urls_to_update['Active']:
            logger.info(f"Setting {len(urls_to_update['Active'])} URLs to Active...")
            batch_size = 100
            for i in range(0, len(urls_to_update['Active']), batch_size):
                batch = urls_to_update['Active'][i:i + batch_size]
                result = session.execute(
                    sa.text("""
                        UPDATE pages_sem_inventory 
                        SET page_status = 'Active'
                        WHERE LOWER(REPLACE(REPLACE(TRIM(TRAILING '/' FROM REPLACE(url, 'https://', 'http://')), 'http://forbes.com', 'http://www.forbes.com'), 'https://', 'http://')) IN :urls
                    """),
                    {"urls": tuple(batch)}
                )
                active_updated += result.rowcount
            logger.info(f"   ✅ {active_updated} rows updated to Active")
        
        # Update Paused status
        if urls_to_update['Paused']:
            logger.info(f"Setting {len(urls_to_update['Paused'])} URLs to Paused...")
            batch_size = 100
            for i in range(0, len(urls_to_update['Paused']), batch_size):
                batch = urls_to_update['Paused'][i:i + batch_size]
                result = session.execute(
                    sa.text("""
                        UPDATE pages_sem_inventory 
                        SET page_status = 'Paused'
                        WHERE LOWER(REPLACE(REPLACE(TRIM(TRAILING '/' FROM REPLACE(url, 'https://', 'http://')), 'http://forbes.com', 'http://www.forbes.com'), 'https://', 'http://')) IN :urls
                    """),
                    {"urls": tuple(batch)}
                )
                paused_updated += result.rowcount
            logger.info(f"   ✅ {paused_updated} rows updated to Paused")
        
        session.commit()
    
    total_updated = active_updated + paused_updated
    logger.info(f"\n✅ Sync complete!")
    logger.info(f"   - Active: {active_updated}")
    logger.info(f"   - Paused: {paused_updated}")
    logger.info(f"   - Total: {total_updated}")
    
    return {
        "total_checked": len(db_results),
        "active_updated": active_updated,
        "paused_updated": paused_updated,
        "total_updated": total_updated
    }


if __name__ == "__main__":
    try:
        stats = sync_page_status_from_airtable()
        logger.info(f"\n📊 Final stats: {stats}")
    except Exception as e:
        logger.error(f"❌ Error: {e}", exc_info=True)
        sys.exit(1)

