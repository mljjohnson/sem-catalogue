#!/usr/bin/env python3
"""
One-time script to sync all page groups from Airtable to the database.
This should be run once to populate page_group_links for all existing pages.
"""
import logging
import sys
import os

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

def main():
    """Run one-time full sync of page groups."""
    print("=" * 80)
    print("🔄 ONE-TIME PAGE GROUPS SYNC")
    print("=" * 80)
    print()
    
    try:
        from app.services.page_groups import page_groups_service
        
        if not page_groups_service:
            print("❌ Page groups service not available")
            print("   Make sure AIRTABLE_PAT and AIRTABLE_PG_TABLE_ID are set in your environment")
            return 1
        
        print("📋 Starting full page groups sync...")
        print("   This will sync all page groups from Airtable to the database.")
        print()
        
        # Run full sync (clears existing and rebuilds)
        stats = page_groups_service.sync_page_groups_to_db(clear_existing=True)
        
        print()
        print("=" * 80)
        print("✅ SYNC COMPLETE")
        print("=" * 80)
        print(f"📊 Results:")
        print(f"   • Groups processed: {stats.get('groups_processed', 0)}")
        print(f"   • Links created: {stats.get('links_created', 0)}")
        print(f"   • Pages not found: {stats.get('pages_not_found', 0)}")
        print("=" * 80)
        
        return 0
        
    except Exception as e:
        logger.error(f"❌ Failed to sync page groups: {e}", exc_info=True)
        print(f"\n❌ Error: {e}")
        return 1

if __name__ == "__main__":
    exit_code = main()
    sys.exit(exit_code)

