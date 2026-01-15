#!/usr/bin/env python3
"""
Optimized scheduled Airtable sync entry point for ECS
Runs daily to sync new pages from Airtable and process them through the LLM cataloguer
"""
import logging
import sys
import os
from datetime import datetime
from typing import List

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..', '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.models.db import get_session
import sqlalchemy as sa
from app.services.task_logger import log_task_execution

# Configure logging for AWS CloudWatch
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

def normalize_url(url: str) -> str:
    """
    Normalize URL for comparison.
    Preserves ?check=b query parameter but strips all other query parameters.
    Handles URLs without scheme (e.g., from Airtable: www.forbes.com/...)
    """
    if not url:
        return ""
    
    from urllib.parse import urlparse, urlunparse, parse_qs, urlencode
    
    # If URL doesn't have a scheme (https:// or http://), add https://
    # This handles Airtable URLs that come without the scheme
    url = url.strip()
    if not url.startswith(('http://', 'https://')):
        url = 'https://' + url
    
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

def sync_airtable_data(use_cache=False):
    """Optimized Airtable sync using bulk operations"""
    print("🔄 Starting Airtable sync...")
    
    if use_cache:
        # Load from cache
        import json
        cache_file = os.path.join(backend_dir, "airtable_cache.json")
        print(f"📖 Loading Airtable records from cache...")
        with open(cache_file, 'r') as f:
            airtable_records = json.load(f)
        print(f"✅ Loaded {len(airtable_records)} records from Airtable cache")
    else:
        # Fetch from Airtable API
        from app.services.airtable import airtable_service
        print(f"📡 Fetching records from Airtable API...")
        airtable_records = airtable_service.fetch_all_records()
        print(f"✅ Fetched {len(airtable_records)} records from Airtable API")
    
    # Build Airtable lookup: normalized_url -> record_data
    # Handle both normal URLs and CMS variant URLs
    print("🔨 Building Airtable URL lookup...")
    airtable_by_url = {}
    cms_variant_count = 0
    normal_urls = []
    cms_variant_urls = []
    
    for record in airtable_records:
        # Always process normal URL from "DE: Landing Page"
        original_url = record.get("landing_page")
        if original_url:
            normalized = normalize_url(original_url)
            airtable_by_url[normalized] = {
                "original_url": original_url,
                "category": record.get("primary_category"),
                "vertical": record.get("vertical"),
                "page_status": record.get("page_status"),
                "airtable_id": record.get("airtable_record_id"),
                "is_cms_variant": False
            }
            normal_urls.append(original_url)
        
        # Also process CMS variant URL if new_cms_variant is True
        new_cms_variant = record.get("new_cms_variant", False)
        if new_cms_variant:
            cms_variant_count += 1
            cms_url = record.get("new_cms_url")
            if cms_url:
                normalized_cms = normalize_url(cms_url)
                airtable_by_url[normalized_cms] = {
                    "original_url": cms_url,
                    "category": record.get("primary_category"),
                    "vertical": record.get("vertical"),
                    "page_status": "Active",  # Active variant
                    "airtable_id": record.get("airtable_record_id"),
                    "is_cms_variant": True
                }
                cms_variant_urls.append(cms_url)
    
    print(f"✅ Built lookup for {len(airtable_by_url)} Airtable URLs")
    print(f"   📊 Breakdown: {len(normal_urls)} normal URLs, {len(cms_variant_urls)} CMS variant URLs")
    print(f"   📋 Airtable records with new_cms_variant=True: {cms_variant_count}")
    
    # Get all existing URLs from database
    print("🗄️  Fetching all database URLs...")
    with get_session() as session:
        result = session.execute(sa.text(
            "SELECT DISTINCT url FROM pages_sem_inventory"
        )).fetchall()
        
        # Build set of normalized URLs
        existing_db_urls = {normalize_url(row[0]) for row in result}
    
    print(f"✅ Found {len(existing_db_urls)} unique URLs in database")
    
    # Determine what needs to be added
    # NOTE: We do NOT update page_status for existing URLs - that's handled by the low sessions check task
    # The low sessions check is the authoritative source for page_status based on performance data
    urls_to_add = set(airtable_by_url.keys()) - existing_db_urls
    new_urls_list: List[str] = []
    new_normal_urls = []
    new_cms_variant_urls = []
    
    # Separate normal and CMS variant URLs to add
    for norm_url in urls_to_add:
        at_data = airtable_by_url.get(norm_url)
        if at_data and at_data.get("original_url"):
            if at_data.get("is_cms_variant", False):
                new_cms_variant_urls.append(at_data["original_url"])
            else:
                new_normal_urls.append(at_data["original_url"])
    
    print(f"📝 Need to add {len(urls_to_add)} new URLs")
    print(f"   📊 Breakdown: {len(new_normal_urls)} normal URLs, {len(new_cms_variant_urls)} CMS variant URLs")
    
    if new_normal_urls:
        print(f"\n📄 New Normal URLs ({len(new_normal_urls)}):")
        for url in sorted(new_normal_urls)[:10]:  # Show first 10
            print(f"   - {url}")
        if len(new_normal_urls) > 10:
            print(f"   ... and {len(new_normal_urls) - 10} more")
    
    if new_cms_variant_urls:
        print(f"\n🆕 New CMS Variant URLs ({len(new_cms_variant_urls)}):")
        for url in sorted(new_cms_variant_urls)[:10]:  # Show first 10
            print(f"   - {url}")
        if len(new_cms_variant_urls) > 10:
            print(f"   ... and {len(new_cms_variant_urls) - 10} more")
    
    # Add new URLs in batches
    new_count = 0
    new_normal_count = 0
    new_cms_variant_count = 0
    new_airtable_ids = []  # Track airtable_ids for page group sync
    if urls_to_add:
        print(f"\n➕ Adding {len(urls_to_add)} new URLs...")
        print(f"   📊 Breakdown: {len(new_normal_urls)} normal URLs, {len(new_cms_variant_urls)} CMS variant URLs")
        with get_session() as session:
            # Get next page_id once
            max_id_result = session.execute(sa.text(
                "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
            )).scalar()
            next_id = (max_id_result or 0) + 1
            
            # Insert in batches
            for idx, norm_url in enumerate(urls_to_add):
                at_data = airtable_by_url[norm_url]
                if at_data and at_data.get("original_url"):
                    new_urls_list.append(at_data["original_url"])  # capture for metrics
                page_id = f"unified_{next_id:06d}"
                next_id += 1
                
                is_cms_variant = at_data.get("is_cms_variant", False)
                
                try:
                    session.execute(sa.text("""
                        INSERT INTO pages_sem_inventory 
                        (page_id, url, canonical_url, status_code, catalogued, primary_category, vertical, page_status, airtable_id,
                         has_coupons, has_promotions, brand_list, product_list, first_seen, last_seen)
                        VALUES (:page_id, :url, :canonical_url, 0, 0, :category, :vertical, :page_status, :airtable_id,
                                0, 0, '[]', '[]', CURDATE(), CURDATE())
                    """), {
                        "page_id": page_id,
                        "url": at_data["original_url"],
                        "canonical_url": at_data["original_url"],
                        "category": at_data["category"],
                        "vertical": at_data["vertical"],
                        "page_status": at_data["page_status"],
                        "airtable_id": at_data["airtable_id"]
                    })
                    new_count += 1
                    if is_cms_variant:
                        new_cms_variant_count += 1
                    else:
                        new_normal_count += 1
                    
                    # Track airtable_id for page group sync
                    if at_data.get("airtable_id"):
                        new_airtable_ids.append(at_data["airtable_id"])
                    
                    # Commit every 100 inserts
                    if (idx + 1) % 100 == 0:
                        session.commit()
                        print(f"   ✓ Inserted {idx + 1}/{len(urls_to_add)} (normal: {new_normal_count}, CMS variant: {new_cms_variant_count})")
                except Exception as e:
                    logger.error(f"❌ Failed to add URL {at_data['original_url']}: {e}")
                    
            # Final commit
            session.commit()
            print(f"✅ Added {new_count} new URLs (normal: {new_normal_count}, CMS variant: {new_cms_variant_count})")
    
    # Update page_status for existing check=b URLs based on new_cms_variant flag
    print(f"\n🔄 Updating page_status for existing check=b URLs...")
    
    # Find all check=b URLs in database
    with get_session() as session:
        existing_check_b_urls = session.execute(sa.text("""
            SELECT url, page_status
            FROM pages_sem_inventory
            WHERE (url LIKE '%?check=b%' OR url LIKE '%check=b%')
            AND airtable_id IS NOT NULL
        """)).fetchall()
        
        print(f"   Found {len(existing_check_b_urls)} existing check=b URLs in database")
        
        paused_count = 0
        activated_count = 0
        
        for db_url, current_status in existing_check_b_urls:
            # Check if this URL is in airtable_by_url (which means new_cms_variant=true)
            normalized_db_url = normalize_url(db_url)
            
            if normalized_db_url in airtable_by_url:
                # Active variant - should be Active
                if current_status != "Active":
                    try:
                        session.execute(sa.text("""
                            UPDATE pages_sem_inventory 
                            SET page_status = 'Active'
                            WHERE url = :url
                        """), {"url": db_url})
                        activated_count += 1
                    except Exception as e:
                        logger.error(f"❌ Failed to activate {db_url}: {e}")
            else:
                # Retired variant - should be Paused
                if current_status != "Paused":
                    try:
                        session.execute(sa.text("""
                            UPDATE pages_sem_inventory 
                            SET page_status = 'Paused'
                            WHERE url = :url
                        """), {"url": db_url})
                        paused_count += 1
                    except Exception as e:
                        logger.error(f"❌ Failed to pause {db_url}: {e}")
        
        session.commit()
    
    print(f"✅ Updated check=b URLs: {activated_count} activated, {paused_count} paused")
    
    # Sync page groups for newly added pages (incremental sync)
    if new_count > 0 and new_airtable_ids:
        print(f"\n📋 Syncing page groups for {len(new_airtable_ids)} new pages...")
        try:
            from app.services.page_groups import page_groups_service
            if page_groups_service:
                # Remove duplicates from airtable_ids list
                unique_airtable_ids = list(set(new_airtable_ids))
                pg_stats = page_groups_service.sync_page_groups_for_airtable_ids(unique_airtable_ids)
                print(f"✅ Page groups synced: {pg_stats.get('links_created', 0)} links created for {pg_stats.get('groups_found', 0)} groups")
            else:
                print("⚠️  Page groups service not available (missing AIRTABLE_PAT or AIRTABLE_PG_TABLE_ID)")
        except Exception as e:
            logger.error(f"❌ Failed to sync page groups: {e}", exc_info=True)
            print(f"⚠️  Page groups sync failed (non-critical): {e}")
    
    print(f"\n{'='*80}")
    print(f"✅ AIRTABLE SYNC COMPLETE")
    print(f"{'='*80}")
    print(f"📊 Summary:")
    print(f"   • Total Airtable records processed: {len(airtable_records)}")
    print(f"   • Records with new_cms_variant=True: {cms_variant_count}")
    print(f"   • Total URLs in Airtable: {len(airtable_by_url)} ({len(normal_urls)} normal + {len(cms_variant_urls)} CMS variant)")
    print(f"   • New URLs added: {new_count}")
    print(f"      - Normal URLs: {new_normal_count}")
    print(f"      - CMS Variant URLs: {new_cms_variant_count}")
    print(f"   • URLs already in database: {len(existing_db_urls) - len(urls_to_add)}")
    print(f"   (Note: page_status updates are handled by the low sessions check task)")
    print(f"{'='*80}\n")
    
    return {
        "new_urls": new_count,
        "new_urls_normal": new_normal_count,
        "new_urls_cms_variant": new_cms_variant_count,
        "total_airtable": len(airtable_records),
        "cms_variant_records": cms_variant_count,
        "total_airtable_urls": len(airtable_by_url),
        "normal_urls_count": len(normal_urls),
        "cms_variant_urls_count": len(cms_variant_urls),
        "new_urls_list": new_urls_list,
        "new_normal_urls_list": new_normal_urls,
        "new_cms_variant_urls_list": new_cms_variant_urls,
    }

def main(use_cache=False):
    """Main entry point for Airtable sync - ONLY syncs new URLs (page_status updates handled by low sessions check)"""
    print("🚀 Starting Airtable sync...")
    
    with log_task_execution("airtable_sync") as task_log:
        # Sync Airtable data (adds new URLs only - page_status updates handled by low sessions check)
        airtable_stats = sync_airtable_data(use_cache=use_cache)
        print(f"✅ Airtable sync completed: {airtable_stats}")
        task_log.update_stats(airtable_stats)
        
        return {
            "success": True,
            "timestamp": datetime.utcnow().isoformat(),
            "stats": airtable_stats
        }

if __name__ == "__main__":
    result = main()
    
    # Exit with non-zero code if failed (for ECS task monitoring)
    if not result.get("success"):
        sys.exit(1)
    else:
        sys.exit(0)

