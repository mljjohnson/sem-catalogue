#!/usr/bin/env python3
"""
Process a list of URLs through the cataloguing pipeline.

This script:
1. Takes a list of URLs (from file or command-line)
2. Marks them for recataloguing (inserts uncatalogued rows)
3. Processes them through the LLM cataloguing pipeline
4. Shows detailed results

SKIPS:
- Airtable sync
- Crawler sync

FOLLOWS:
- All other daily task steps (sessions sync, low sessions check, LLM cataloguing)
"""

import sys
import os
import asyncio
import json
import argparse
from pathlib import Path
from datetime import date
from typing import List

# Add backend to path
backend_dir = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa
from loguru import logger
from app.models.db import get_session
from app.models.tables import PageSEMInventory
from app.utils.canonical import normalize_url
from app.tools.process_uncatalogued import process_uncatalogued
from app.services.task_logger import log_task_execution


def load_urls_from_file(filepath: Path) -> List[str]:
    """Load URLs from a file (JSON or text)"""
    if not filepath.exists():
        raise FileNotFoundError(f"URL file not found: {filepath}")
    
    urls = []
    
    # Try JSON first (format: {"urls": ["https://...", ...]})
    try:
        data = json.loads(filepath.read_text(encoding="utf-8"))
        if isinstance(data, dict) and "urls" in data:
            urls = data["urls"]
        elif isinstance(data, list):
            urls = data
    except json.JSONDecodeError:
        # Not JSON, try as text file (one URL per line)
        urls = [line.strip() for line in filepath.read_text(encoding="utf-8").splitlines() if line.strip()]
    
    # Filter out empty strings and normalize
    urls = [u.strip() for u in urls if isinstance(u, str) and u.strip()]
    return urls


def mark_urls_for_recatalogue(urls: List[str]) -> dict:
    """
    Mark URLs for recataloguing by inserting new uncatalogued rows.
    Similar to /utils/recataloguer-ondemand-list endpoint logic.
    """
    today = date.today()
    marked_count = 0
    marked_normal = 0
    marked_cms = 0
    not_in_db = 0
    errors = []
    
    print(f"\n📝 Marking {len(urls)} URLs for recataloguing...")
    
    with get_session() as session:
        for original_url in urls:
            try:
                # Normalize URL
                norm = normalize_url(original_url)
                
                # Get the latest record for this normalized URL
                latest = session.execute(
                    sa.text("""
                        SELECT page_id, url, canonical_url, primary_category, vertical,
                               template_type, airtable_id, channel, team, brand, page_status
                        FROM pages_sem_inventory
                        WHERE url = :norm_url
                        ORDER BY last_seen DESC
                        LIMIT 1
                    """),
                    {"norm_url": norm},
                ).fetchone()
                
                if not latest:
                    not_in_db += 1
                    logger.warning(f"URL not found in database: {original_url}")
                    continue
                
                (
                    page_id,
                    db_url,
                    canonical_url,
                    primary_category,
                    vertical,
                    template_type,
                    airtable_id,
                    channel,
                    team,
                    brand,
                    page_status,
                ) = latest
                
                # Insert a new uncatalogued record for this URL
                session.execute(
                    sa.text("""
                        INSERT INTO pages_sem_inventory 
                        (page_id, url, canonical_url, status_code, primary_category, vertical,
                         template_type, has_coupons, has_promotions, brand_list, brand_positions,
                         product_list, product_positions, first_seen, last_seen, sessions,
                         airtable_id, channel, team, brand, catalogued, page_status)
                        VALUES
                        (:page_id, :url, :canonical_url, 0, :primary_category, :vertical,
                         :template_type, 0, 0, '[]', NULL,
                         '[]', NULL, :today, :today, NULL,
                         :airtable_id, :channel, :team, :brand, 0, :page_status)
                    """),
                    {
                        "page_id": page_id,
                        "url": norm,
                        "canonical_url": canonical_url or norm,
                        "primary_category": primary_category,
                        "vertical": vertical,
                        "template_type": template_type,
                        "airtable_id": airtable_id,
                        "channel": channel,
                        "team": team,
                        "brand": brand,
                        "page_status": page_status,
                        "today": today,
                    },
                )
                
                marked_count += 1
                if "?check=b" in norm:
                    marked_cms += 1
                else:
                    marked_normal += 1
                
            except Exception as e:
                error_msg = f"Failed to mark URL ({original_url} -> {norm}): {e}"
                errors.append(error_msg)
                logger.error(error_msg)
        
        session.commit()
    
    result = {
        "input_urls": len(urls),
        "marked": marked_count,
        "marked_normal": marked_normal,
        "marked_cms_variant": marked_cms,
        "not_found_in_db": not_in_db,
        "errors": len(errors),
    }
    
    print(f"✅ Marked {marked_count} URLs for recataloguing")
    print(f"   • Normal URLs: {marked_normal}")
    print(f"   • CMS variants (?check=b): {marked_cms}")
    print(f"   • Not found in DB: {not_in_db}")
    if errors:
        print(f"   • Errors: {len(errors)}")
        for err in errors[:5]:  # Show first 5 errors
            print(f"     - {err}")
        if len(errors) > 5:
            print(f"     ... and {len(errors) - 5} more errors")
    
    return result


async def main():
    parser = argparse.ArgumentParser(
        description="Process a list of URLs through the cataloguing pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # From JSON file
  python scripts/testing/process_url_list.py --file urls.json
  
  # From text file (one URL per line)
  python scripts/testing/process_url_list.py --file urls.txt
  
  # From command-line
  python scripts/testing/process_url_list.py --urls "https://example.com/page1" "https://example.com/page2"
  
  # With custom concurrency
  python scripts/testing/process_url_list.py --file urls.json --concurrency 5
        """
    )
    
    parser.add_argument(
        "--file",
        type=Path,
        help="Path to file containing URLs (JSON: {\"urls\": [...]} or text: one URL per line)"
    )
    parser.add_argument(
        "--urls",
        nargs="+",
        help="URLs to process (space-separated)"
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=2,
        help="Number of concurrent workers (default: 2)"
    )
    parser.add_argument(
        "--skip-marking",
        action="store_true",
        help="Skip marking URLs (assume they're already marked as uncatalogued)"
    )
    parser.add_argument(
        "--skip-sessions",
        action="store_true",
        help="Skip sessions sync and low sessions check"
    )
    
    args = parser.parse_args()
    
    # Load URLs
    urls = []
    if args.file:
        urls = load_urls_from_file(args.file)
        print(f"📄 Loaded {len(urls)} URLs from file: {args.file}")
    elif args.urls:
        urls = [u.strip() for u in args.urls if u.strip()]
        print(f"📝 Processing {len(urls)} URLs from command-line")
    else:
        parser.error("Either --file or --urls must be provided")
    
    if not urls:
        print("❌ No URLs to process!")
        return
    
    print("=" * 80)
    print("🚀 PROCESSING URL LIST")
    print("=" * 80)
    print(f"Total URLs: {len(urls)}")
    print(f"Concurrency: {args.concurrency}")
    print(f"Skip marking: {args.skip_marking}")
    print(f"Skip sessions: {args.skip_sessions}")
    print("=" * 80)
    
    # Step 1: Mark URLs for recataloguing (unless skipped)
    if not args.skip_marking:
        marking_result = mark_urls_for_recatalogue(urls)
        if marking_result["marked"] == 0:
            print("\n⚠️  No URLs were marked. Exiting.")
            return
    else:
        print("\n⏭️  Skipping URL marking (assuming already marked)")
    
    # Step 2: Optional - Sessions sync (if not skipped)
    if not args.skip_sessions:
        print("\n" + "=" * 80)
        print("📊 SESSIONS SYNC FROM BIGQUERY")
        print("=" * 80)
        try:
            from scripts.database.sync_sessions_from_bigquery import sync_sessions
            sessions_stats = sync_sessions(use_cache=False)
            print(f"✅ Sessions sync completed: {sessions_stats}")
        except Exception as e:
            logger.error(f"❌ Sessions sync failed: {e}", exc_info=True)
        
        print("\n" + "=" * 80)
        print("🔄 CHECK=B SESSIONS SYNC")
        print("=" * 80)
        try:
            from scripts.check_and_sync_check_b_sessions import check_and_sync_check_b_sessions
            check_b_stats = check_and_sync_check_b_sessions(use_cache=True, dry_run=False)
            print(f"✅ check=b sync completed: {check_b_stats}")
        except Exception as e:
            logger.error(f"❌ check=b sync failed: {e}", exc_info=True)
        
        print("\n" + "=" * 80)
        print("📊 LOW SESSIONS CHECK (DB)")
        print("=" * 80)
        try:
            from scripts.daily_tasks.check_low_sessions_db import check_and_update_low_sessions_db
            low_sessions_stats = check_and_update_low_sessions_db(threshold=20)
            print(f"✅ Low sessions check completed: {low_sessions_stats}")
        except Exception as e:
            logger.error(f"❌ Low sessions check failed: {e}", exc_info=True)
    else:
        print("\n⏭️  Skipping sessions sync and low sessions check")
    
    # Step 3: Process uncatalogued URLs (this will pick up the URLs we just marked)
    print("\n" + "=" * 80)
    print("🤖 LLM CATALOGUING")
    print("=" * 80)
    
    with log_task_execution("test_url_list_cataloguing") as task_log:
        try:
            cataloguer_stats = await process_uncatalogued(
                count=None,  # Process all uncatalogued URLs
                concurrency=args.concurrency,
                enable_logging=True
            )
            print(f"\n✅ Cataloguing completed!")
            print(f"   • Total URLs: {cataloguer_stats.get('total_urls', 0)}")
            print(f"   • From Airtable: {cataloguer_stats.get('from_airtable', 0)}")
            print(f"   • From crawler: {cataloguer_stats.get('from_crawler', 0)}")
            print(f"   • From backlog: {cataloguer_stats.get('from_backlog', 0)}")
            print(f"   • Output file: {cataloguer_stats.get('output_file', 'N/A')}")
            
            task_log.update_stats(cataloguer_stats)
        except Exception as e:
            logger.error(f"❌ Cataloguing failed: {e}", exc_info=True)
            raise
    
    print("\n" + "=" * 80)
    print("✅ PROCESSING COMPLETED")
    print("=" * 80)


if __name__ == "__main__":
    asyncio.run(main())

