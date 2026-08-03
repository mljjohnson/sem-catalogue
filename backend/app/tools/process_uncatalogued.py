#!/usr/bin/env python3
"""
Simple script to process uncatalogued URLs (status_code=0)
Uses the existing batch processor logic but queries the database instead of reading CSV
"""

import asyncio
import sys
import os
from typing import Callable, List, Optional
from pathlib import Path
import tempfile

# Add backend directory to Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from sqlalchemy import select
import sqlalchemy as sa
from app.models.db import get_session
from app.models.tables import PageSEMInventory
from app.ai.run_batch import main as run_batch_main
from app.services.task_logger import log_task_execution


def get_uncatalogued_urls(limit: int = None) -> List[tuple]:
    """Get URLs that need cataloguing (catalogued=0 and status_code in 0, 200)
    Returns list of (id, url, first_seen, airtable_id) tuples"""
    
    with get_session() as session:
        query = (
            select(PageSEMInventory.id, PageSEMInventory.url, PageSEMInventory.first_seen, PageSEMInventory.airtable_id)
            .where(PageSEMInventory.catalogued == 0)
            .where(PageSEMInventory.status_code.in_([0, 200]))
        )
        
        if limit:
            query = query.limit(limit)
            
        result = session.execute(query)
        return result.fetchall()


async def process_uncatalogued(
    count: int = None,
    concurrency: int = 2,
    enable_logging: bool = False,
    engine: Optional[str] = None,
    stop_check: Optional[Callable[[], bool]] = None,
):
    """Process uncatalogued URLs using the existing batch processor

    Args:
        count: Number of URLs to process (None = all)
        concurrency: Number of concurrent workers
        enable_logging: If True, log to task_logs table
        engine: Extraction engine: "llm" | "deterministic" | "auto"
                (None = SEM_EXTRACT_ENGINE env default, "llm")
        stop_check: Polled before each URL; return True to drain the queue
                without processing. The daily orchestrator relies on the
                daily_tasks_control commit hook instead and leaves this None;
                it's here for callers outside that kill context, e.g. the
                admin catalogue-pending endpoint.
    """

    if enable_logging:
        # Use task logging
        with log_task_execution("llm_cataloguing") as task_log:
            return await _process_uncatalogued_inner(
                count, concurrency, task_log, engine, stop_check
            )
    else:
        # No logging (for manual runs)
        return await _process_uncatalogued_inner(
            count, concurrency, None, engine, stop_check
        )


async def _process_uncatalogued_inner(
    count: int,
    concurrency: int,
    task_log=None,
    engine: Optional[str] = None,
    stop_check: Optional[Callable[[], bool]] = None,
):
    """Inner function that does the actual processing"""
    from datetime import date
    
    records = get_uncatalogued_urls(limit=count)
    
    if not records:
        print("No uncatalogued URLs found!")
        stats = {
            "total_urls": 0,
            "processed": 0,
            "skipped": 0,
            "failed": 0,
            "from_airtable": 0,
            "from_crawler": 0,
            "from_direct_add": 0,
            "from_direct_add_urls": [],
            "from_backlog": 0,
        }
        if task_log:
            task_log.update_stats(stats)
        return stats
    
    # Categorize URLs by source
    # We need to distinguish between:
    # 1. URLs from Airtable (new URLs added in THIS run by Airtable sync)
    # 2. URLs from crawler (marked for recataloguing today by crawler check)
    # 3. URLs from backlog (first_seen < today OR first_seen=today but added in previous run)
    #
    # The challenge: URLs added in a previous run today will also have first_seen=today.
    # We can't reliably distinguish "added in THIS run" vs "added in previous run today" from the database alone.
    #
    # Solution: Be conservative - only count as "from Airtable" if:
    # - first_seen=today AND no other records exist (truly new)
    # - AND it has an airtable_id (was added by Airtable sync, not crawler)
    #
    # Everything else with first_seen=today that doesn't meet the above → treat as backlog
    # (since we can't prove it was added in THIS run)
    
    today = date.today()
    from_airtable = 0  # New URLs added in THIS run by Airtable sync
    from_crawler = 0   # Airtable-linked URLs marked for recataloguing today by crawler check
    from_direct_add = 0  # Direct-add URLs (no airtable_id) marked for recataloguing today
    from_direct_add_urls: list[str] = []
    from_backlog = 0   # URLs from before today or from previous runs today
    
    # Build lookups to identify URLs with existing records
    existing_catalogued_urls = set()  # URLs with catalogued records (definitely from crawler if first_seen=today)
    urls_with_earlier_records = set()  # URLs with records having earlier first_seen (backlog)
    url_uncatalogued_counts = {}  # Count of uncatalogued records per URL
    
    if records:
        with get_session() as session:
            urls_list = [url for _, url, _, _ in records]
            current_record_ids = {record_id for record_id, _, _, _ in records}
            
            # Get all records for these URLs (will include current ones, but we'll filter)
            all_records = session.execute(
                select(PageSEMInventory.id, PageSEMInventory.url, PageSEMInventory.catalogued, PageSEMInventory.first_seen)
                .where(PageSEMInventory.url.in_(urls_list))
            ).fetchall()
            
            # Process records to build lookups
            for rec_id, url, catalogued, first_seen_val in all_records:
                # Skip the current records we're processing
                if rec_id in current_record_ids:
                    continue
                
                # Track catalogued records
                if catalogued == 1:
                    existing_catalogued_urls.add(url)
                
                # Track if there's a record with earlier first_seen
                # Handle both date objects and string dates from database
                if first_seen_val:
                    if isinstance(first_seen_val, str):
                        # Convert string to date if needed
                        from datetime import datetime
                        try:
                            first_seen_date = datetime.strptime(first_seen_val, '%Y-%m-%d').date()
                        except (ValueError, TypeError):
                            first_seen_date = None
                    else:
                        first_seen_date = first_seen_val
                    
                    if first_seen_date and first_seen_date < today:
                        urls_with_earlier_records.add(url)
                
                # Count uncatalogued records per URL (excluding current ones)
                if catalogued == 0:
                    url_uncatalogued_counts[url] = url_uncatalogued_counts.get(url, 0) + 1
    
    for record_id, url, first_seen, airtable_id in records:
        # Handle first_seen - it might be a date object or string depending on database
        first_seen_date = None
        if first_seen:
            if isinstance(first_seen, str):
                # Convert string to date if needed
                from datetime import datetime
                try:
                    first_seen_date = datetime.strptime(first_seen, '%Y-%m-%d').date()
                except (ValueError, TypeError):
                    first_seen_date = None
            else:
                first_seen_date = first_seen
        
        if first_seen_date and first_seen_date == today:
            # URL was added/marked today
            # Check if there are other records for this URL
            if url in existing_catalogued_urls:
                # Has existing catalogued record -> from crawler refresh
                if airtable_id:
                    from_crawler += 1
                else:
                    from_direct_add += 1
                    from_direct_add_urls.append(url)
            elif url in urls_with_earlier_records:
                # Has records with earlier first_seen → from backlog
                from_backlog += 1
            elif url_uncatalogued_counts.get(url, 0) > 0:
                # Has other uncatalogued records (from previous runs today) → backlog
                from_backlog += 1
            elif airtable_id:
                # Truly new URL with no other records AND has airtable_id → from Airtable (this run)
                # Note: This is still an approximation - we can't be 100% sure it was added in THIS run
                # But if it has airtable_id and no other records, it's likely from this run
                from_airtable += 1
            else:
                # first_seen=today but no airtable_id and no other records → treat as backlog to be safe
                # (could be from a previous run or edge case)
                from_backlog += 1
        else:
            # first_seen < today → definitely from backlog
            from_backlog += 1
    
    print(f"Found {len(records)} uncatalogued URLs to process")
    print(f"  • From Airtable (new today): {from_airtable}")
    print(f"  • From crawler (marked today): {from_crawler}")
    print(f"  • From direct add (marked today): {from_direct_add}")
    print(f"  • From backlog (previous): {from_backlog}")
    if task_log:
        task_log.update_stats({
            "total_urls": len(records), 
            "from_airtable": from_airtable, 
            "from_crawler": from_crawler,
            "from_direct_add": from_direct_add,
            "from_direct_add_urls": from_direct_add_urls,
            "from_backlog": from_backlog
        })
    
    # Create a temporary file with the record IDs and URLs (format: id|url)
    with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
        for record_id, url, _, _ in records:
            f.write(f"{record_id}|{url}\n")
        temp_file = Path(f.name)
    
    try:
        # Use the existing batch processor
        out_file = Path("data/latest/uncatalogued_batch_results.csv")
        await run_batch_main(
            seed=temp_file,
            count=len(records),
            concurrency=concurrency,
            out_csv=out_file,
            quiet=False,  # Show INFO logs (AI timing, etc.) when running via daily task
            force=True,  # Reprocess even if exists
            stop_check=stop_check,
            engine=engine,
        )
        # Don't show CSV save message - internal detail
        
        # Count results
        stats = {
            "total_urls": len(records),
            "from_airtable": from_airtable,
            "from_crawler": from_crawler,
            "from_direct_add": from_direct_add,
            "from_direct_add_urls": from_direct_add_urls,
            "from_backlog": from_backlog,
            "concurrency": concurrency,
            "output_file": str(out_file)
        }
        if task_log:
            task_log.update_stats(stats)
        
        return stats
        
    finally:
        # Clean up temp file
        temp_file.unlink(missing_ok=True)


if __name__ == "__main__":
    import argparse
    
    p = argparse.ArgumentParser(description="Process uncatalogued URLs (catalogued=0)")
    p.add_argument("--count", type=int, default=None, help="Max URLs to process (default: all uncatalogued)")
    p.add_argument("--concurrency", type=int, default=2, help="Concurrent workers")
    p.add_argument("--log", action="store_true", help="Enable task logging to database")
    p.add_argument(
        "--engine",
        default=None,
        choices=["llm", "deterministic", "auto"],
        help="Extraction engine (default: SEM_EXTRACT_ENGINE env / 'llm')",
    )
    args = p.parse_args()

    asyncio.run(process_uncatalogued(args.count, args.concurrency, args.log, args.engine))
