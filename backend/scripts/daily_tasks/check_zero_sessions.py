#!/usr/bin/env python3
"""
Check for URLs with zero sessions and update their status in Airtable
"""
import sys
import os
from datetime import datetime

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.airtable import airtable_service
from app.models.db import get_session
import sqlalchemy as sa
from app.services.task_logger import log_task_execution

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


def check_and_update_low_sessions(use_cache=False, auto_update=False, export_csv=None, export_only=False, session_threshold=60):
    """
    Check for URLs with fewer than threshold sessions (over 30 days) and update their status in Airtable.
    
    Args:
        use_cache: If True, use cached BigQuery data instead of fresh query
        auto_update: If True, skip confirmation prompt (for automated runs)
        export_csv: If provided, export low session URLs to this CSV path
        export_only: If True, only export to CSV without updating Airtable
        session_threshold: Session count threshold (default: 60)
    """
    print(f"🔍 Checking for URLs with < {session_threshold} sessions (30-day window)...")
    
    # Get BigQuery session data
    if use_cache:
        print("📖 Loading BigQuery data from cache...")
        import json
        cache_file = os.path.join(backend_dir, "bigquery_cache.json")
        with open(cache_file, 'r') as f:
            bq_data = json.load(f)
        print(f"✅ Loaded {len(bq_data)} records from cache")
    else:
        print("📡 Fetching BigQuery session data...")
        from app.services.bigquery_integration import BigQueryIntegrationService
        bigquery_service = BigQueryIntegrationService()
        df = bigquery_service.get_page_sessions_data(force_refresh=True, use_disk_cache=False)
        bq_data = df.to_dict('records')
        print(f"✅ Fetched {len(bq_data)} records from BigQuery")
    
    # Build lookup: normalized_url -> sessions
    bq_sessions = {}
    for record in bq_data:
        url = record.get("visit_page") or record.get("page_path")
        if url:
            # Construct full URL if it's just a path
            if url.startswith('/'):
                property_name = record.get("property", "")
                if "expertise" in property_name.lower():
                    url = f"https://www.expertise.com{url}"
                else:
                    url = f"https://www.forbes.com{url}"
            
            normalized = normalize_url(url)
            sessions = record.get("sessions", 0)
            bq_sessions[normalized] = sessions
    
    print(f"✅ Built session lookup for {len(bq_sessions)} URLs")
    
    # Get database URLs with Airtable IDs (both Active and Paused)
    print("🗄️  Fetching URLs from database...")
    from app.services.exclusions import dead_status_sql_tuple

    dead_csv = ",".join(str(c) for c in dead_status_sql_tuple())
    with get_session() as session:
        db_results = session.execute(sa.text(
            f"""SELECT DISTINCT url, airtable_id, page_status 
               FROM pages_sem_inventory 
               WHERE airtable_id IS NOT NULL 
               AND (page_status = 'Active' OR page_status = 'Paused')
               AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))"""
        )).fetchall()
    
    total_checked = len(db_results)
    print(f"✅ Found {total_checked} Active/Paused URLs with Airtable IDs")
    
    # Check which ones need status changes
    urls_to_pause = []  # Active pages with < threshold sessions
    urls_to_activate = []  # Paused pages with >= threshold sessions
    
    for row in db_results:
        url, airtable_id, page_status = row
        normalized = normalize_url(url)
        if normalized not in bq_sessions:
            # No row in BigQuery aggregate for this path: unknown (not the same as 0)
            continue
        sessions = bq_sessions[normalized]

        if page_status == 'Active' and sessions < session_threshold:
            urls_to_pause.append({
                "url": url,
                "airtable_id": airtable_id,
                "sessions": sessions,
                "current_status": page_status
            })
        elif page_status == 'Paused' and sessions >= session_threshold:
            urls_to_activate.append({
                "url": url,
                "airtable_id": airtable_id,
                "sessions": sessions,
                "current_status": page_status
            })
    
    print(f"\n📊 Found {len(urls_to_pause)} Active URLs with < {session_threshold} sessions (to pause)")
    print(f"📊 Found {len(urls_to_activate)} Paused URLs with >= {session_threshold} sessions (to activate)")
    
    # Verify status transitions
    active_count = sum(1 for item in urls_to_pause if item.get('current_status') == 'Active')
    paused_count = sum(1 for item in urls_to_activate if item.get('current_status') == 'Paused')
    print(f"\n✅ Status verification:")
    print(f"   - {active_count}/{len(urls_to_pause)} URLs to pause are currently Active ✓")
    print(f"   - {paused_count}/{len(urls_to_activate)} URLs to activate are currently Paused ✓")
    
    # Combine for legacy variable name
    low_session_urls = urls_to_pause
    
    # Export to CSV if requested
    if export_csv and low_session_urls:
        import csv
        with open(export_csv, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=['url', 'airtable_id', 'sessions'])
            writer.writeheader()
            writer.writerows(low_session_urls)
        print(f"📄 Exported {len(low_session_urls)} URLs to {export_csv}")
    
    if not low_session_urls and not urls_to_activate:
        print("✅ No updates needed!")
        return {
            "total_checked": total_checked,
            "urls_to_pause": 0,
            "urls_to_activate": 0,
            "updated": 0,
            "failed": 0
        }
    
    # Show first few examples with session counts
    if low_session_urls:
        print(f"\nFirst 10 examples to PAUSE (currently Active → will be Paused):")
        for item in sorted(low_session_urls, key=lambda x: x['sessions'])[:10]:
            print(f"  - {item['sessions']:3d} sessions (Active→Paused): {item['url'][:70]}")
    
    if urls_to_activate:
        print(f"\nFirst 10 examples to ACTIVATE (currently Paused → will be Active):")
        for item in sorted(urls_to_activate, key=lambda x: x['sessions'], reverse=True)[:10]:
            print(f"  - {item['sessions']:3d} sessions (Paused→Active): {item['url'][:70]}")
    
    # If export_only mode, skip update
    if export_only:
        print(f"\n✅ Export-only mode - No Airtable updates performed")
        print(f"   Summary:")
        print(f"   - Would PAUSE {len(low_session_urls)} Active URLs (< {session_threshold} sessions)")
        print(f"   - Would ACTIVATE {len(urls_to_activate)} Paused URLs (>= {session_threshold} sessions)")
        print(f"   - Total status changes: {len(low_session_urls) + len(urls_to_activate)}")
        return {
            "total_checked": total_checked,
            "urls_to_pause": len(low_session_urls),
            "urls_to_activate": len(urls_to_activate),
            "updated": 0,
            "failed": 0
        }
    
    # Ask for confirmation (unless auto_update is True)
    if not auto_update:
        total_changes = len(low_session_urls) + len(urls_to_activate)
        response = input(f"\n❓ Update {len(low_session_urls)} URLs to 'Paused' and {len(urls_to_activate)} URLs to 'Active' in Airtable? (y/n): ")
        if response.lower() != 'y':
            print("❌ Aborted")
            return {
                "total_checked": total_checked,
                "urls_to_pause": len(low_session_urls),
                "urls_to_activate": len(urls_to_activate),
                "updated": 0,
                "failed": 0
            }
    else:
        total_changes = len(low_session_urls) + len(urls_to_activate)
        print(f"\n✅ Auto-update enabled, proceeding with {total_changes} updates ({len(low_session_urls)} to pause, {len(urls_to_activate)} to activate)...")
    
    # Update in Airtable - PAUSE low session URLs
    updated_count = 0
    failed_count = 0
    successfully_paused_urls = []
    successfully_activated_urls = []
    
    if low_session_urls:
        print(f"\n🔄 Pausing {len(low_session_urls)} URLs in Airtable...")
        for idx, item in enumerate(low_session_urls):
            success = airtable_service.update_page_status(item["airtable_id"], "Paused")
            if success:
                updated_count += 1
                successfully_paused_urls.append(normalize_url(item["url"]))
            else:
                failed_count += 1
            
            if (idx + 1) % 10 == 0:
                print(f"   Progress: {idx + 1}/{len(low_session_urls)}")
        
        print(f"✅ Paused {updated_count} URLs, {failed_count} failed")
    
    # Update in Airtable - ACTIVATE high session URLs
    if urls_to_activate:
        print(f"\n🔄 Activating {len(urls_to_activate)} URLs in Airtable...")
        activated_count = 0
        activate_failed = 0
        
        for idx, item in enumerate(urls_to_activate):
            success = airtable_service.update_page_status(item["airtable_id"], "Active")
            if success:
                activated_count += 1
                updated_count += 1
                successfully_activated_urls.append(normalize_url(item["url"]))
            else:
                activate_failed += 1
                failed_count += 1
            
            if (idx + 1) % 10 == 0:
                print(f"   Progress: {idx + 1}/{len(urls_to_activate)}")
        
        print(f"✅ Activated {activated_count} URLs, {activate_failed} failed")
    
    print(f"\n✅ Airtable update complete: {updated_count} total updated, {failed_count} total failed")
    
    # Update page_status in database for successfully updated URLs
    db_updated_total = 0
    
    # Update paused URLs in database
    if successfully_paused_urls:
        print(f"\n🗄️  Updating page_status to 'Paused' in database for {len(successfully_paused_urls)} URLs...")
        with get_session() as session:
            # Update in batches for efficiency
            batch_size = 100
            for i in range(0, len(successfully_paused_urls), batch_size):
                batch = successfully_paused_urls[i:i + batch_size]
                result = session.execute(
                    sa.text("""
                        UPDATE pages_sem_inventory 
                        SET page_status = 'Paused'
                        WHERE LOWER(REPLACE(REPLACE(TRIM(TRAILING '/' FROM REPLACE(url, 'https://', 'http://')), 'http://forbes.com', 'http://www.forbes.com'), 'https://', 'http://')) IN :urls
                    """),
                    {"urls": tuple(batch)}
                )
                db_updated_total += result.rowcount
            session.commit()
            print(f"✅ Database update complete: {db_updated_total} rows set to 'Paused'")
    
    # Update activated URLs in database
    if successfully_activated_urls:
        print(f"\n🗄️  Updating page_status to 'Active' in database for {len(successfully_activated_urls)} URLs...")
        with get_session() as session:
            # Update in batches for efficiency
            batch_size = 100
            db_activated = 0
            for i in range(0, len(successfully_activated_urls), batch_size):
                batch = successfully_activated_urls[i:i + batch_size]
                result = session.execute(
                    sa.text("""
                        UPDATE pages_sem_inventory 
                        SET page_status = 'Active'
                        WHERE LOWER(REPLACE(REPLACE(TRIM(TRAILING '/' FROM REPLACE(url, 'https://', 'http://')), 'http://forbes.com', 'http://www.forbes.com'), 'https://', 'http://')) IN :urls
                    """),
                    {"urls": tuple(batch)}
                )
                db_activated += result.rowcount
                db_updated_total += db_activated
            session.commit()
            print(f"✅ Database update complete: {db_activated} rows set to 'Active'")
    
    print(f"\n✅ All updates complete: {updated_count} URLs updated in Airtable and database")
    print(f"   - Paused: {len(successfully_paused_urls)} URLs")
    print(f"   - Activated: {len(successfully_activated_urls)} URLs")
    
    return {
        "total_checked": total_checked,
        "urls_to_pause": len(low_session_urls),
        "urls_to_activate": len(urls_to_activate),
        "paused": len(successfully_paused_urls),
        "activated": len(successfully_activated_urls),
        "updated": updated_count,
        "failed": failed_count
    }


def main(use_cache=False, enable_logging=False, export_csv=None, export_only=False, session_threshold=60):
    """Main entry point with optional task logging"""
    print(f"🚀 Starting low sessions check (threshold: {session_threshold})...")
    
    if enable_logging:
        with log_task_execution("check_low_sessions") as task_log:
            stats = check_and_update_low_sessions(
                use_cache=use_cache, 
                export_csv=export_csv, 
                export_only=export_only,
                session_threshold=session_threshold
            )
            task_log.update_stats(stats)
            return stats
    else:
        return check_and_update_low_sessions(
            use_cache=use_cache, 
            export_csv=export_csv, 
            export_only=export_only,
            session_threshold=session_threshold
        )


if __name__ == "__main__":
    import argparse
    
    p = argparse.ArgumentParser(description="Check for URLs with low sessions (<60 over 30 days) and update Airtable")
    p.add_argument("--cache", action="store_true", help="Use cached BigQuery data")
    p.add_argument("--log", action="store_true", help="Enable task logging to database")
    p.add_argument("--export", type=str, help="Export low session URLs to CSV file")
    p.add_argument("--export-only", action="store_true", help="Only export to CSV, don't update Airtable")
    p.add_argument("--threshold", type=int, default=60, help="Session threshold (default: 60)")
    args = p.parse_args()
    
    main(
        use_cache=args.cache, 
        enable_logging=args.log, 
        export_csv=args.export,
        export_only=args.export_only,
        session_threshold=args.threshold
    )

