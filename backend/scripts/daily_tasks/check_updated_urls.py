#!/usr/bin/env python3
"""
Check for updated URLs from crawler and mark them for recataloguing
"""
import sys
import os
from pathlib import Path
from datetime import datetime, timedelta

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.crawler_graphql import crawler_graphql_service
from app.models.db import get_session
from app.models.tables import PageSEMInventory
from app.services.task_logger import log_task_execution
import sqlalchemy as sa
from loguru import logger
from urllib.parse import urlparse, urlunparse, parse_qs

def normalize_url(url: str) -> str:
    """
    Normalize URL for comparison.
    Preserves ?check=b query parameter but strips all other query parameters.
    Same logic as scheduled_airtable_sync_optimized.py
    """
    if not url:
        return ""
    
    # Parse URL
    parsed = urlparse(url)
    
    # Check if ?check=b is present
    has_check_b = False
    query_params = parse_qs(parsed.query)
    if 'check' in query_params and query_params['check'] == ['b']:
        has_check_b = True
    
    # Rebuild URL with only ?check=b if it was present
    if has_check_b:
        new_query = 'check=b'
    else:
        new_query = ''
    
    # Reconstruct URL with normalized components
    normalized = urlunparse((
        'http',  # Always use http for comparison
        parsed.netloc.lower(),
        parsed.path.rstrip('/'),
        '',  # params
        new_query,  # query (only ?check=b if present)
        ''  # fragment
    ))
    
    # Ensure www. prefix for forbes.com
    if normalized.startswith('http://forbes.com'):
        normalized = normalized.replace('http://forbes.com', 'http://www.forbes.com')
    
    return normalized

def check_updated_urls(days: int = 1):
    """
    Check crawler for URLs updated in the last N days
    Mark them for recataloguing by creating new uncatalogued records
    """
    logger.info(f"Checking for URLs updated in last {days} day(s)...")
    
    # Get updated pages from crawler across multiple hardcoded sites
    site_names = [
        "health",
        "advisor",
        "home",
        "usat",
        "ca",
        "au",
        "it",
        "india",
        "de",
        "uk",
        "betting",
        "expertise",
        "casino",
        "rba",
        "dream-advisor",
    ]
    updated_pages = []
    for i in range(days):
        date = (datetime.now() - timedelta(days=i+1)).strftime("%Y-%m-%d")
        for site in site_names:
            try:
                pages = crawler_graphql_service.get_updated_pages(date=date, site_name=site)
                updated_pages.extend(pages)
            except Exception as e:
                logger.error(f"Failed fetching updates for site={site} date={date}: {e}")
    logger.info(f"Found {len(updated_pages)} updated pages from crawler")
    
    if not updated_pages:
        return {"checked": 0, "marked_for_recatalogue": 0}
    
    # Get URLs that exist in our database
    with get_session() as session:
        # Get all URLs from database
        db_urls_result = session.execute(sa.text("""
            SELECT DISTINCT url 
            FROM pages_sem_inventory 
            WHERE airtable_id IS NOT NULL
        """)).fetchall()
        
        # Normalize URLs for comparison (preserves ?check=b)
        db_urls = {normalize_url(row[0]) for row in db_urls_result}
    
    logger.info(f"Found {len(db_urls)} unique URLs in database (normalized)")
    
    # Find which updated URLs are in our database vs not in DB
    urls_to_recatalogue = []  # in DB and will be considered for recatalogue
    urls_not_in_db = []       # updated by crawler but not present in DB
    for page in updated_pages:
        url = page.get("url", "")
        normalized_url = normalize_url(url)
        if normalized_url in db_urls:
            urls_to_recatalogue.append(url)
        else:
            urls_not_in_db.append(url)
    
    # Separate normal and CMS variant URLs
    normal_urls_to_recatalogue = [u for u in urls_to_recatalogue if '?check=b' not in u]
    cms_variant_urls_to_recatalogue = [u for u in urls_to_recatalogue if '?check=b' in u]
    
    normal_urls_not_in_db = [u for u in urls_not_in_db if '?check=b' not in u]
    cms_variant_urls_not_in_db = [u for u in urls_not_in_db if '?check=b' in u]
    
    logger.info(f"Found {len(urls_to_recatalogue)} updated URLs that exist in database (checking if they need recataloguing...)")
    logger.info(f"   📊 Breakdown: {len(normal_urls_to_recatalogue)} normal URLs, {len(cms_variant_urls_to_recatalogue)} CMS variant URLs")
    logger.info(f"Found {len(urls_not_in_db)} updated URLs NOT present in database")
    logger.info(f"   📊 Breakdown: {len(normal_urls_not_in_db)} normal URLs, {len(cms_variant_urls_not_in_db)} CMS variant URLs")
    
    if urls_to_recatalogue:
        print(f"\n📋 Updated URLs from crawler to recatalogue ({len(urls_to_recatalogue)}):")
        if normal_urls_to_recatalogue:
            print(f"   📄 Normal URLs ({len(normal_urls_to_recatalogue)}):")
            for u in normal_urls_to_recatalogue[:5]:  # Show first 5
                print(f"      - {u}")
            if len(normal_urls_to_recatalogue) > 5:
                print(f"      ... and {len(normal_urls_to_recatalogue) - 5} more")
        
        if cms_variant_urls_to_recatalogue:
            print(f"   🆕 CMS Variant URLs ({len(cms_variant_urls_to_recatalogue)}):")
            for u in cms_variant_urls_to_recatalogue[:5]:  # Show first 5
                print(f"      - {u}")
            if len(cms_variant_urls_to_recatalogue) > 5:
                print(f"      ... and {len(cms_variant_urls_to_recatalogue) - 5} more")
    
    if not urls_to_recatalogue:
        return {"checked": len(updated_pages), "marked_for_recatalogue": 0}
    
    # Create new uncatalogued records for these URLs
    marked_count = 0
    marked_normal_urls = []
    marked_cms_variant_urls = []
    skipped_recently_catalogued = 0
    skipped_already_pending = 0
    with get_session() as session:
        for url in urls_to_recatalogue:
            try:
                # Get the latest record for this URL
                latest = session.execute(sa.text("""
                    SELECT page_id, canonical_url, primary_category, vertical, 
                           airtable_id, page_status
                    FROM pages_sem_inventory
                    WHERE url = :url
                    ORDER BY last_seen DESC
                    LIMIT 1
                """), {"url": url}).fetchone()
                
                if not latest:
                    continue
                
                page_id, canonical_url, category, vertical, airtable_id, page_status = latest
                
                # Check if this URL has been SUCCESSFULLY catalogued TODAY
                # The crawler check window can be 2+ days, but we should NOT recatalogue
                # pages that were successfully catalogued today, even if we re-run the script
                today = datetime.now().date()
                catalogued_today = session.execute(sa.text("""
                    SELECT id FROM pages_sem_inventory
                    WHERE url = :url 
                    AND catalogued = 1 
                    AND DATE(last_seen) = :today
                """), {"url": url, "today": today}).fetchone()
                
                if catalogued_today:
                    # Already successfully catalogued today, skip (don't recatalogue on re-runs)
                    skipped_recently_catalogued += 1
                    continue
                
                # Also check if already marked as uncatalogued today
                already_pending = session.execute(sa.text("""
                    SELECT id FROM pages_sem_inventory
                    WHERE url = :url 
                    AND catalogued = 0 
                    AND DATE(first_seen) = :today
                """), {"url": url, "today": today}).fetchone()
                
                if already_pending:
                    # Already marked for recataloguing today, skip
                    skipped_already_pending += 1
                    continue
                
                # Create new uncatalogued record
                session.execute(sa.text("""
                    INSERT INTO pages_sem_inventory 
                    (page_id, url, canonical_url, status_code, catalogued, 
                     primary_category, vertical, airtable_id, page_status,
                     first_seen, last_seen, has_coupons, has_promotions, brand_list, product_list)
                    VALUES (:page_id, :url, :canonical_url, 0, 0,
                            :category, :vertical, :airtable_id, :page_status,
                            :today, :today, 0, 0, '[]', '[]')
                """), {
                    "page_id": page_id,
                    "url": url,
                    "canonical_url": canonical_url or url,
                    "category": category,
                    "vertical": vertical,
                    "airtable_id": airtable_id,
                    "page_status": page_status,
                    "today": today
                })
                marked_count += 1
                # Track which type of URL was marked
                if '?check=b' in url:
                    marked_cms_variant_urls.append(url)
                else:
                    marked_normal_urls.append(url)
                
            except Exception as e:
                logger.error(f"Failed to mark {url} for recatalogue: {e}")
        
        session.commit()
    
    print(f"\n{'='*80}")
    print(f"✅ CRAWLER CHECK COMPLETE")
    print(f"{'='*80}")
    print(f"📊 Summary:")
    print(f"   • Total pages checked from crawler: {len(updated_pages)}")
    print(f"   • URLs found in database: {len(urls_to_recatalogue)}")
    print(f"      - Normal URLs: {len(normal_urls_to_recatalogue)}")
    print(f"      - CMS Variant URLs: {len(cms_variant_urls_to_recatalogue)}")
    print(f"   • URLs NOT in database: {len(urls_not_in_db)}")
    print(f"      - Normal URLs: {len(normal_urls_not_in_db)}")
    print(f"      - CMS Variant URLs: {len(cms_variant_urls_not_in_db)}")
    print(f"   • URLs marked for recataloguing: {marked_count}")
    print(f"      - Normal URLs: {len(marked_normal_urls)}")
    print(f"      - CMS Variant URLs: {len(marked_cms_variant_urls)}")
    print(f"   • Skipped (already catalogued today): {skipped_recently_catalogued}")
    print(f"   • Skipped (already pending): {skipped_already_pending}")
    print(f"{'='*80}\n")
    
    logger.info(f"✅ Marked {marked_count} URLs for recataloguing ({len(marked_normal_urls)} normal, {len(marked_cms_variant_urls)} CMS variant)")
    logger.info(f"⏭️  Skipped {skipped_recently_catalogued} URLs (already catalogued today)")
    logger.info(f"⏭️  Skipped {skipped_already_pending} URLs (already pending recatalogue)")
    
    return {
        "checked": len(updated_pages),
        "found_in_db": len(urls_to_recatalogue),
        "found_in_db_normal": len(normal_urls_to_recatalogue),
        "found_in_db_cms_variant": len(cms_variant_urls_to_recatalogue),
        "not_found_in_db": len(urls_not_in_db),
        "not_found_in_db_normal": len(normal_urls_not_in_db),
        "not_found_in_db_cms_variant": len(cms_variant_urls_not_in_db),
        "marked_for_recatalogue": marked_count,
        "marked_normal": len(marked_normal_urls),
        "marked_cms_variant": len(marked_cms_variant_urls),
        "skipped_recently_catalogued": skipped_recently_catalogued,
        "skipped_already_pending": skipped_already_pending,
        "updated_urls": urls_to_recatalogue,  # kept for backward-compatibility
        "updated_urls_found_in_db": urls_to_recatalogue,
        "updated_urls_not_in_db": urls_not_in_db,
    }

async def main():
    """Main entry point"""
    with log_task_execution("check_updated_urls") as task_log:
        result = check_updated_urls(days=7)  # Check last 7 days (temporary for initial run)
        task_log.update_stats(result)
        logger.info(f"✅ Check complete: {result}")
        return result

if __name__ == "__main__":
    import asyncio
    asyncio.run(main())

