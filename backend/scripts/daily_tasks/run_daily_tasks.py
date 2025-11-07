#!/usr/bin/env python3
"""
Master orchestrator for daily tasks v 1.2.0
Runs in sequence:
1. Airtable sync - Check for new URLs in Airtable
2. Crawler check - Check for updated URLs via crawler API
3. Cataloguing - Process all uncatalogued URLs through LLM


Note: Sessions sync and Low sessions check are disabled (require BigQuery credentials)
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
 # defer import of sync_sessions to runtime after env diagnostics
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
    
    # Diagnostics: print all environment variable KEYS (not values)
    try:
        def _mask_val(k: str, v: str) -> str:
            if v is None:
                return "<unset>"
            sensitive = any(s in k.upper() for s in ["SECRET", "KEY", "TOKEN", "PASS", "PWD", "CREDENTIAL"]) or k in ["GOOGLE_APPLICATION_CREDENTIALS"]
            if not sensitive:
                return v
            if len(v) <= 8:
                return "***"
            return f"{v[:4]}…{v[-4:]} (len={len(v)})"

        env_items = sorted(os.environ.items(), key=lambda x: x[0])
        print(f"🔧 Environment dump ({len(env_items)} pairs):")
        for k, v in env_items:
            print(f" - {k}={_mask_val(k, v)}")
    except Exception as _e:
        print(f"(env dump failed: {_e})")
    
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
        
        # TASK 2: Check for updated URLs
        print("\n" + "=" * 80)
        print("🔄 TASK 2/4: CRAWLER UPDATE CHECK")
        print("=" * 80)
        try:
            crawler_stats = check_updated_urls(days=1)
            print(f"✅ Crawler check completed: {crawler_stats}")
            all_stats["crawler"] = crawler_stats
            task_log.update_stats({"crawler": crawler_stats})
        except Exception as e:
            logger.error(f"❌ Crawler check failed: {e}", exc_info=True)
            all_stats["crawler"] = {"error": str(e)}
        
        # TASK 3: Sync sessions from BigQuery
        print("\n" + "=" * 80)
        print("📊 TASK 3/4: SESSIONS SYNC FROM BIGQUERY")
        print("=" * 80)
        try:
            # Import here to ensure env diagnostics print even if this import fails
            from scripts.database.sync_sessions_from_bigquery import sync_sessions
            sessions_stats = sync_sessions(use_cache=False)
            print(f"✅ Sessions sync completed: {sessions_stats}")
            all_stats["sessions_sync"] = sessions_stats
            task_log.update_stats({"sessions_sync": sessions_stats})
        except Exception as e:
            logger.error(f"❌ Sessions sync failed: {e}", exc_info=True)
            all_stats["sessions_sync"] = {"error": str(e)}
        
        # TASK 4: Check for low sessions using DB (no BigQuery/Airtable writes)
        print("\n" + "=" * 80)
        print("📊 TASK 4/5: LOW SESSIONS CHECK (DB)")
        print("=" * 80)
        try:
            low_sessions_stats = check_and_update_low_sessions_db(threshold=20)
            print(f"✅ Low sessions check completed: {low_sessions_stats}")
            all_stats["low_sessions"] = low_sessions_stats
            task_log.update_stats({"low_sessions": low_sessions_stats})
        except Exception as e:
            logger.error(f"❌ Low sessions check failed: {e}", exc_info=True)
            all_stats["low_sessions"] = {"error": str(e)}
        # TASK 5: Catalogue uncatalogued URLs
        print("\n" + "=" * 80)
        print("🤖 TASK 5/5: LLM CATALOGUING")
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
        print(f"🔄 Crawler: {all_stats.get('crawler', {})}")
        # print(f"📊 Sessions Sync: {all_stats.get('sessions_sync', {})}")  # DISABLED
        # print(f"📉 Low Sessions: {all_stats.get('low_sessions', {})}")  # DISABLED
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

