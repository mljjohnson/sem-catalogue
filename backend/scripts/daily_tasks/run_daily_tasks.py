#!/usr/bin/env python3
"""
Version 2.6.0

Master orchestrator for daily tasks v 1.2.0
Runs in sequence:
1. Airtable sync - Check for new URLs in Airtable
2. Crawler + Partner Hubs - Updated URLs from both APIs (deduped), mark for recatalogue
3. Cataloguing - Process all uncatalogued URLs through LLM


HTML fetch (cataloguing): normal URLs try S3 archive first, then ScrapingBee if missing or too short.
URLs with ?check=b use ScrapingBee only. See app/crawler/scrape.py fetch_html.
"""
import logging
import sys
import os
from datetime import datetime

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.task_logger import log_task_execution

# Import the individual task scripts
from scripts.daily_tasks.scheduled_airtable_sync_optimized import sync_airtable_data
from scripts.daily_tasks.check_updated_urls import check_updated_urls
from scripts.database.sync_sessions_from_bigquery import sync_sessions  # ENABLED
from scripts.check_and_sync_check_b_sessions import check_and_sync_check_b_sessions  # ENABLED
from scripts.daily_tasks.check_low_sessions_db import check_and_update_low_sessions_db  # DB-only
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
    """Main entry point for daily tasks orchestration"""
    print("=" * 80)
    print("🚀 STARTING DAILY TASKS")
    print("=" * 80)
    
    # Diagnostics suppressed to avoid exposing environment details in logs
    
    with log_task_execution("daily_tasks_orchestrator") as task_log:
        all_stats = {}
        
        # TASK 1: Sync Airtable
        print("\n" + "=" * 80)
        print("📊 TASK 1/4: AIRTABLE SYNC")
        print("=" * 80)
        try:
            airtable_stats = sync_airtable_data()
            print(f"✅ Airtable sync completed: {airtable_stats}")
            all_stats["airtable"] = airtable_stats
            task_log.update_stats({"airtable": airtable_stats})
        except Exception as e:
            logger.error(f"❌ Airtable sync failed: {e}", exc_info=True)
            all_stats["airtable"] = {"error": str(e)}
        
        # TASK 2: Check for updated URLs (Crawler + Partner Hubs, deduped)
        print("\n" + "=" * 80)
        print("🔄 TASK 2/4: CRAWLER + PARTNER HUBS UPDATE CHECK")
        print("=" * 80)
        try:
            crawler_stats = check_updated_urls(days=1)
            print(f"✅ Update check completed: {crawler_stats}")
            all_stats["crawler"] = crawler_stats
            task_log.update_stats({"crawler": crawler_stats, "updates_check": crawler_stats})
        except Exception as e:
            logger.error(f"❌ Crawler + Partner Hubs update check failed: {e}", exc_info=True)
            all_stats["crawler"] = {"error": str(e)}
        
        # TASK 3: Sync sessions from BigQuery
        print("\n" + "=" * 80)
        print("📊 TASK 3/6: SESSIONS SYNC FROM BIGQUERY")
        print("=" * 80)
        try:
            sessions_stats = sync_sessions(use_cache=False)
            print(f"✅ Sessions sync completed: {sessions_stats}")
            all_stats["sessions_sync"] = sessions_stats
            task_log.update_stats({"sessions_sync": sessions_stats})
        except Exception as e:
            logger.error(f"❌ Sessions sync failed: {e}", exc_info=True)
            all_stats["sessions_sync"] = {"error": str(e)}
        
        # TASK 4: Sync check=b URLs sessions from base URLs
        print("\n" + "=" * 80)
        print("🔄 TASK 4/6: CHECK=B SESSIONS SYNC")
        print("=" * 80)
        try:
            check_b_stats = check_and_sync_check_b_sessions(use_cache=True, dry_run=False)
            print(f"✅ check=b sync completed: {check_b_stats}")
            all_stats["check_b_sync"] = check_b_stats
            task_log.update_stats({"check_b_sync": check_b_stats})
        except Exception as e:
            logger.error(f"❌ check=b sync failed: {e}", exc_info=True)
            all_stats["check_b_sync"] = {"error": str(e)}
        
        # TASK 5: Low sessions / NA (DB). Reads Airtable for NA rows when LOW_SESSIONS_NA_USE_AIRTABLE_STATUS=true (default);
        # no Airtable writes. Fallback: pause Active on NULL if LOW_SESSIONS_PAUSE_ON_NULL=true.
        print("\n" + "=" * 80)
        print("📊 TASK 5/6: LOW SESSIONS CHECK (DB)")
        print("=" * 80)
        try:
            low_sessions_stats = check_and_update_low_sessions_db(threshold=60)
            print(f"✅ Low sessions check completed: {low_sessions_stats}")
            all_stats["low_sessions"] = low_sessions_stats
            task_log.update_stats({"low_sessions": low_sessions_stats})
        except Exception as e:
            logger.error(f"❌ Low sessions check failed: {e}", exc_info=True)
            all_stats["low_sessions"] = {"error": str(e)}
        # TASK 6: Catalogue uncatalogued URLs
        print("\n" + "=" * 80)
        print("🤖 TASK 6/6: LLM CATALOGUING")
        print("=" * 80)
        try:
            # Get concurrency from environment variable, default to 50
            concurrency = int(os.environ.get('CATALOGUER_CONCURRENCY', '10'))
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
        print("✅ DAILY TASKS COMPLETED")
        print("=" * 80)
        print(f"📊 Airtable: {all_stats.get('airtable', {})}")
        print(f"🔄 Crawler + Partner Hubs: {all_stats.get('crawler', {})}")
        # print(f"📊 Sessions Sync: {all_stats.get('sessions_sync', {})}")  # DISABLED
        print(f"📉 Low Sessions: {all_stats.get('low_sessions', {})}")
        print(f"🤖 Cataloguer: {all_stats.get('cataloguer', {})}")
        print("=" * 80)
        
        return {
            "success": True,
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
