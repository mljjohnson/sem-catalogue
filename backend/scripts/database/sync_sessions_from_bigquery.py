#!/usr/bin/env python3
"""
Sync sessions data from BigQuery to the database
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.bigquery_integration import BigQueryIntegrationService
from app.models.db import get_session
import sqlalchemy as sa
from loguru import logger


def sync_sessions(use_cache: bool = False):
    """
    Fetch sessions data from BigQuery and update the database
    
    Args:
        use_cache: If True, use cached BigQuery data
    """
    logger.info("🔄 Starting sessions sync from BigQuery...")
    
    # Get BigQuery session data
    bigquery_service = BigQueryIntegrationService()
    df = bigquery_service.get_page_sessions_data(force_refresh=not use_cache, use_disk_cache=use_cache)
    
    logger.info(f"✅ Fetched {len(df)} records from BigQuery")
    
    # Build URL -> sessions lookup (and capture property for breakdown)
    url_sessions = {}
    url_property: dict[str, str] = {}
    for _, row in df.iterrows():
        page_path = row.get("visit_page") or row.get("page_path")
        if not page_path:
            continue

        # Construct full URL if it's just a path
        if page_path.startswith('/'):
            property_name = row.get("property", "")
            if "expertise" in property_name.lower():
                full_url = f"https://www.expertise.com{page_path}"
            else:
                full_url = f"https://www.forbes.com{page_path}"
        else:
            full_url = page_path

        # Normalize URL
        normalized_url = full_url.lower().strip().replace('https://', 'http://').rstrip('/')
        if normalized_url.startswith('http://forbes.com'):
            normalized_url = normalized_url.replace('http://forbes.com', 'http://www.forbes.com')

        sessions_val = int(row.get("sessions", 0) or 0)

        # Keep max sessions across duplicate rows
        if normalized_url in url_sessions:
            if sessions_val > url_sessions[normalized_url]:
                url_sessions[normalized_url] = sessions_val
                # Keep the most recent seen property label
                url_property[normalized_url] = str(row.get("property", "")).lower()
        else:
            url_sessions[normalized_url] = sessions_val
            url_property[normalized_url] = str(row.get("property", "")).lower()

    logger.info(f"✅ Built session lookup for {len(url_sessions)} unique URLs")
    
    # Update database
    logger.info("💾 Updating sessions in database...")
    
    updated_count = 0
    matched_in_bigquery = 0
    with_sessions_gt0 = 0
    with_sessions_eq0 = 0
    changed_count = 0
    unchanged_count = 0

    # Build current DB sessions lookup to detect changed vs unchanged
    current_sessions_lookup = {}
    with get_session() as session:
        # Get all URLs from database (with current sessions)
        db_urls = session.execute(sa.text("""
            SELECT url, sessions FROM pages_sem_inventory WHERE airtable_id IS NOT NULL
        """)).fetchall()
        for url, sess in db_urls:
            normalized_url = url.lower().strip().replace('https://', 'http://').rstrip('/')
            if normalized_url.startswith('http://forbes.com'):
                normalized_url = normalized_url.replace('http://forbes.com', 'http://www.forbes.com')
            current_sessions_lookup[normalized_url] = sess
        
        logger.info(f"✅ Found {len(db_urls)} URLs in database with Airtable IDs")
        
        # Update sessions for matching URLs
        for (url, _) in db_urls:
            normalized_url = url.lower().strip().replace('https://', 'http://').rstrip('/')
            if normalized_url.startswith('http://forbes.com'):
                normalized_url = normalized_url.replace('http://forbes.com', 'http://www.forbes.com')
            
            if normalized_url in url_sessions:
                matched_in_bigquery += 1
                sessions_val = url_sessions[normalized_url]
                if sessions_val > 0:
                    with_sessions_gt0 += 1
                else:
                    with_sessions_eq0 += 1

                # Only update if changed
                if current_sessions_lookup.get(normalized_url) != sessions_val:
                    session.execute(sa.text("""
                        UPDATE pages_sem_inventory 
                        SET sessions = :sessions 
                        WHERE url = :url
                    """), {"sessions": sessions_val, "url": url})
                    updated_count += 1
                    changed_count += 1
                else:
                    unchanged_count += 1
                
                if updated_count % 100 == 0:
                    logger.info(f"   Progress: {updated_count} URLs updated...")
        
        session.commit()

    # Remaining NULL sessions in DB (post-sync)
    with get_session() as session:
        remaining_null = session.execute(sa.text("""
            SELECT COUNT(*) FROM pages_sem_inventory 
            WHERE airtable_id IS NOT NULL AND sessions IS NULL
        """)).scalar() or 0

    # Property breakdown for matched and >0 sessions
    property_breakdown = {}
    # For each matched URL, attribute to its BQ property
    for norm_url, sessions_val in url_sessions.items():
        # Only count those that matched DB
        if norm_url in current_sessions_lookup:
            prop = url_property.get(norm_url, "unknown")
            b = property_breakdown.setdefault(prop, {"matched": 0, "with_sessions_gt0": 0})
            b["matched"] += 1
            if sessions_val > 0:
                b["with_sessions_gt0"] += 1

    not_in_bigquery = len(db_urls) - matched_in_bigquery

    logger.info(f"✅ Sessions sync complete: {updated_count} URLs updated | matched={matched_in_bigquery} not_in_bq={not_in_bigquery}")

    return {
        "bigquery_records": len(df),
        "unique_urls": len(url_sessions),
        "database_urls": len(db_urls),
        "matched_in_bigquery": matched_in_bigquery,
        "not_in_bigquery": not_in_bigquery,
        "with_sessions_gt0": with_sessions_gt0,
        "with_sessions_eq0": with_sessions_eq0,
        "remaining_null_sessions_in_db": remaining_null,
        "changed": changed_count,
        "unchanged": unchanged_count,
        "updated": updated_count,
        "property_breakdown": property_breakdown,
    }


if __name__ == "__main__":
    import argparse
    
    p = argparse.ArgumentParser(description="Sync sessions data from BigQuery to database")
    p.add_argument("--cache", action="store_true", help="Use cached BigQuery data")
    args = p.parse_args()
    
    stats = sync_sessions(use_cache=args.cache)
    print(f"\n✅ Complete: {stats}")



