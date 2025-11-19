#!/usr/bin/env python3
"""
Version 1.3.0 - TEST MODE

Master orchestrator for daily tasks TEST MODE - uses mock data instead of real APIs.

Runs in sequence:
1. Airtable sync (TEST) - Uses mock Airtable data
2. Crawler check (TEST) - Uses mock crawler data
3. Cataloguing - Processes uncatalogued URLs through LLM (REAL - processes actual URLs)

This allows testing the full flow without hitting external APIs.
"""
import logging
import sys
import os
from datetime import datetime

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.task_logger import log_task_execution

# Import the TEST versions of task scripts (using mock data)
from scripts.daily_tasks.scheduled_airtable_sync_test import sync_airtable_data
from scripts.daily_tasks.check_updated_urls_test import check_updated_urls

# Import real cataloguing (this processes actual URLs)
from app.tools.process_uncatalogued import process_uncatalogued

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

async def main():
    """Main entry point for daily tasks TEST MODE orchestration"""
    print("=" * 80)
    print("🚀 STARTING DAILY TASKS - TEST MODE (using mock data)")
    print("=" * 80)
    print("⚠️  NOTE: Airtable and Crawler use MOCK DATA")
    print("⚠️  NOTE: Cataloguing uses REAL processing (will process URLs)")
    print("=" * 80)
    
    with log_task_execution("daily_tasks_orchestrator_test") as task_log:
        all_stats = {}
        
        # TASK 1: Sync Airtable (TEST MODE - mock data)
        print("\n" + "=" * 80)
        print("📊 TASK 1/3: AIRTABLE SYNC (TEST MODE - MOCK DATA)")
        print("=" * 80)
        try:
            airtable_stats = sync_airtable_data()
            print(f"✅ Airtable sync completed: {airtable_stats}")
            all_stats["airtable"] = airtable_stats
            task_log.update_stats({"airtable": airtable_stats})
        except Exception as e:
            logger.error(f"❌ Airtable sync failed: {e}", exc_info=True)
            all_stats["airtable"] = {"error": str(e)}
        
        # TASK 2: Check for updated URLs (TEST MODE - mock data)
        print("\n" + "=" * 80)
        print("🔄 TASK 2/3: CRAWLER UPDATE CHECK (TEST MODE - MOCK DATA)")
        print("=" * 80)
        try:
            crawler_stats = check_updated_urls(days=1)
            print(f"✅ Crawler check completed: {crawler_stats}")
            all_stats["crawler"] = crawler_stats
            task_log.update_stats({"crawler": crawler_stats})
        except Exception as e:
            logger.error(f"❌ Crawler check failed: {e}", exc_info=True)
            all_stats["crawler"] = {"error": str(e)}
        
        # TASK 3: Catalogue uncatalogued URLs (REAL - processes actual URLs)
        print("\n" + "=" * 80)
        print("🤖 TASK 3/3: LLM CATALOGUING (REAL - processes URLs)")
        print("=" * 80)
        print("⚠️  WARNING: This will process URLs through OpenAI API")
        print("⚠️  Set CATALOGUER_CONCURRENCY environment variable to control concurrency")
        print("=" * 80)
        
        # Ask for confirmation if running interactively
        if sys.stdin.isatty():
            response = input("\nContinue with cataloguing? (yes/no): ").strip().lower()
            if response not in ['yes', 'y']:
                print("⏭️  Skipping cataloguing (user cancelled)")
                all_stats["cataloguer"] = {"skipped": True, "message": "User cancelled"}
            else:
                try:
                    # Get concurrency from environment variable, default to 1 for testing
                    concurrency = int(os.environ.get('CATALOGUER_CONCURRENCY', '1'))
                    print(f"Using concurrency: {concurrency}")
                    cataloguer_stats = await process_uncatalogued(count=None, concurrency=concurrency, enable_logging=True)
                    print(f"✅ Cataloguing completed: {cataloguer_stats}")
                    all_stats["cataloguer"] = cataloguer_stats
                    task_log.update_stats({"cataloguer": cataloguer_stats})
                except Exception as e:
                    logger.error(f"❌ Cataloguing failed: {e}", exc_info=True)
                    all_stats["cataloguer"] = {"error": str(e)}
        else:
            # Non-interactive mode - run cataloguing
            try:
                concurrency = int(os.environ.get('CATALOGUER_CONCURRENCY', '1'))
                print(f"Using concurrency: {concurrency}")
                cataloguer_stats = await process_uncatalogued(count=None, concurrency=concurrency, enable_logging=True)
                print(f"✅ Cataloguing completed: {cataloguer_stats}")
                all_stats["cataloguer"] = cataloguer_stats
                task_log.update_stats({"cataloguer": cataloguer_stats})
            except Exception as e:
                logger.error(f"❌ Cataloguing failed: {e}", exc_info=True)
                all_stats["cataloguer"] = {"error": str(e)}
        
        # Final summary
        print("\n" + "=" * 80)
        print("✅ DAILY TASKS COMPLETED (TEST MODE)")
        print("=" * 80)
        print(f"📊 Airtable (MOCK): {all_stats.get('airtable', {})}")
        print(f"🔄 Crawler (MOCK): {all_stats.get('crawler', {})}")
        print(f"🤖 Cataloguer (REAL): {all_stats.get('cataloguer', {})}")
        print("=" * 80)
        
        return {
            "success": True,
            "test_mode": True,
            "timestamp": datetime.utcnow().isoformat(),
            "stats": all_stats
        }

if __name__ == "__main__":
    import asyncio
    result = asyncio.run(main())
    
    # Exit with non-zero code if any task had errors
    if not result.get("success"):
        sys.exit(1)
    else:
        sys.exit(0)

