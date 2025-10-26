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
    
    # Build URL -> sessions lookup
    url_sessions = {}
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
        
        sessions = row.get("sessions", 0)
        
        # If URL appears multiple times, take the max sessions
        if normalized_url in url_sessions:
            url_sessions[normalized_url] = max(url_sessions[normalized_url], sessions)
        else:
            url_sessions[normalized_url] = sessions
    
    logger.info(f"✅ Built session lookup for {len(url_sessions)} unique URLs")
    
    # Update database
    logger.info("💾 Updating sessions in database...")
    
    updated_count = 0
    with get_session() as session:
        # Get all URLs from database
        db_urls = session.execute(sa.text("""
            SELECT url FROM pages_sem_inventory WHERE airtable_id IS NOT NULL
        """)).fetchall()
        
        logger.info(f"✅ Found {len(db_urls)} URLs in database with Airtable IDs")
        
        # Update sessions for matching URLs
        for (url,) in db_urls:
            normalized_url = url.lower().strip().replace('https://', 'http://').rstrip('/')
            if normalized_url.startswith('http://forbes.com'):
                normalized_url = normalized_url.replace('http://forbes.com', 'http://www.forbes.com')
            
            if normalized_url in url_sessions:
                sessions = url_sessions[normalized_url]
                session.execute(sa.text("""
                    UPDATE pages_sem_inventory 
                    SET sessions = :sessions 
                    WHERE url = :url
                """), {"sessions": sessions, "url": url})
                updated_count += 1
                
                if updated_count % 100 == 0:
                    logger.info(f"   Progress: {updated_count} URLs updated...")
        
        session.commit()
    
    logger.info(f"✅ Sessions sync complete: {updated_count} URLs updated")
    
    return {
        "bigquery_records": len(df),
        "unique_urls": len(url_sessions),
        "database_urls": len(db_urls),
        "updated": updated_count
    }


if __name__ == "__main__":
    import argparse
    
    p = argparse.ArgumentParser(description="Sync sessions data from BigQuery to database")
    p.add_argument("--cache", action="store_true", help="Use cached BigQuery data")
    args = p.parse_args()
    
    stats = sync_sessions(use_cache=args.cache)
    print(f"\n✅ Complete: {stats}")



