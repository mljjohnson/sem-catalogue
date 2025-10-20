"""
Test script to sync page groups from Airtable to database.
"""

import sys
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.page_groups import page_groups_service
from app.models.db import get_session
import sqlalchemy as sa
from loguru import logger


def test_sync():
    """Test syncing page groups."""
    
    if not page_groups_service:
        logger.error("Page Groups service not initialized - check AIRTABLE_PAT and AIRTABLE_PG_TABLE_ID")
        return
    
    print("\n" + "=" * 80)
    print("SYNCING PAGE GROUPS")
    print("=" * 80)
    
    # Sync page groups
    stats = page_groups_service.sync_page_groups_to_db(clear_existing=True)
    
    print("\n" + "=" * 80)
    print("SYNC RESULTS")
    print("=" * 80)
    print(f"Groups processed: {stats['groups_processed']}")
    print(f"Links created: {stats['links_created']}")
    print(f"Pages not found: {stats['pages_not_found']}")
    
    # Show sample links
    print("\n" + "=" * 80)
    print("SAMPLE PAGE GROUP LINKS (first 10)")
    print("=" * 80)
    
    with get_session() as session:
        result = session.execute(sa.text("""
            SELECT pgl.page_id, pgl.group_id, pgl.group_name, p.url
            FROM page_group_links pgl
            LEFT JOIN pages_sem_inventory p ON pgl.page_id = p.page_id
            LIMIT 10
        """))
        
        for idx, row in enumerate(result, 1):
            print(f"\n{idx}. Page ID: {row[0]}")
            print(f"   Group: {row[2]} ({row[1]})")
            print(f"   URL: {row[3]}")
    
    # Show group counts
    print("\n" + "=" * 80)
    print("PAGES PER GROUP (top 10)")
    print("=" * 80)
    
    with get_session() as session:
        result = session.execute(sa.text("""
            SELECT group_name, COUNT(DISTINCT page_id) as page_count
            FROM page_group_links
            GROUP BY group_name
            ORDER BY page_count DESC
            LIMIT 10
        """))
        
        for idx, row in enumerate(result, 1):
            print(f"{idx:2d}. {row[0]:50s} ({row[1]} pages)")
    
    print("\n" + "=" * 80 + "\n")


if __name__ == "__main__":
    test_sync()

