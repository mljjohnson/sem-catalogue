"""
Fix URLs that are in the database but missing their airtable_id.
Match them to Airtable records and update.
"""

import sys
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


def fix_missing_airtable_ids():
    """Find and fix URLs missing their airtable_id."""
    
    logger.info("Fetching URLs from Airtable...")
    airtable_records = airtable_service.fetch_all_records()
    logger.info(f"Found {len(airtable_records)} records in Airtable")
    
    # Build Airtable lookup: normalized_url -> airtable_data
    airtable_by_url = {}
    for record in airtable_records:
        url = record.get("landing_page")
        if url:
            normalized = normalize_url(url)
            airtable_by_url[normalized] = {
                "original_url": url,
                "airtable_id": record.get("airtable_record_id"),
                "page_status": record.get("page_status"),
                "category": record.get("primary_category"),
                "vertical": record.get("vertical")
            }
    
    logger.info("Fetching URLs from database with NULL airtable_id...")
    with get_session() as session:
        result = session.execute(sa.text("""
            SELECT DISTINCT url, page_status
            FROM pages_sem_inventory
            WHERE airtable_id IS NULL
        """)).fetchall()
    
    logger.info(f"Found {len(result)} URLs with NULL airtable_id")
    
    # Find matches
    matches = []
    for row in result:
        db_url = row[0]
        normalized = normalize_url(db_url)
        
        if normalized in airtable_by_url:
            at_data = airtable_by_url[normalized]
            matches.append({
                "db_url": db_url,
                "normalized": normalized,
                "airtable_id": at_data["airtable_id"],
                "airtable_url": at_data["original_url"],
                "page_status": at_data["page_status"],
                "category": at_data["category"],
                "vertical": at_data["vertical"]
            })
    
    print("\n" + "=" * 80)
    print("URLS TO FIX")
    print("=" * 80)
    print(f"\nFound {len(matches)} URLs that need airtable_id added")
    
    if not matches:
        print("✅ No URLs to fix!")
        return
    
    # Show first 10 examples
    print("\nFirst 10 examples:")
    for idx, match in enumerate(matches[:10], 1):
        print(f"\n{idx}. DB URL: {match['db_url'][:100]}...")
        print(f"   AT URL: {match['airtable_url'][:100]}...")
        print(f"   Match: {match['db_url'] == match['airtable_url']}")
        print(f"   Airtable ID: {match['airtable_id']}")
        print(f"   Category: {match['category']}")
    
    # Ask for confirmation
    response = input(f"\n❓ Update {len(matches)} URLs with their airtable_id? (yes/no): ")
    if response.lower() != 'yes':
        print("❌ Aborted")
        return
    
    # Update in database
    print(f"\n🔄 Updating {len(matches)} URLs...")
    updated_count = 0
    
    with get_session() as session:
        for idx, match in enumerate(matches):
            try:
                # Update ALL versions of this URL (since they may have different trailing slashes)
                result = session.execute(sa.text("""
                    UPDATE pages_sem_inventory
                    SET airtable_id = :airtable_id,
                        page_status = :page_status,
                        primary_category = :category,
                        vertical = :vertical
                    WHERE url = :url
                """), {
                    "airtable_id": match["airtable_id"],
                    "page_status": match["page_status"],
                    "category": match["category"],
                    "vertical": match["vertical"],
                    "url": match["db_url"]
                })
                
                updated_count += result.rowcount
                
                if (idx + 1) % 50 == 0:
                    session.commit()
                    print(f"   ✓ Processed {idx + 1}/{len(matches)}")
                    
            except Exception as e:
                logger.error(f"Failed to update {match['db_url']}: {e}")
        
        session.commit()
    
    print(f"\n✅ Updated {updated_count} database records")
    print("\n" + "=" * 80 + "\n")


if __name__ == "__main__":
    fix_missing_airtable_ids()

