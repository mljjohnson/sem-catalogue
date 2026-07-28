#!/usr/bin/env python3
"""
Check if ?check=b URLs exist in BigQuery, and if not, copy sessions from base URLs.

This script:
1. Fetches all URLs from BigQuery
2. Identifies which ?check=b URLs are NOT in BigQuery
3. For those missing, copies sessions from the base URL (without ?check=b)
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.bigquery_integration import BigQueryIntegrationService
from app.models.db import get_session
import sqlalchemy as sa
from loguru import logger
from urllib.parse import urlparse, urlunparse, parse_qs


def normalize_url_for_bigquery(url: str) -> str:
    """
    Normalize URL for BigQuery comparison.
    Strips all query parameters including ?check=b.
    """
    if not url:
        return ""
    
    parsed = urlparse(url.lower().strip())
    # Rebuild without query and fragment
    normalized = urlunparse((
        parsed.scheme.replace('https', 'http'),  # Normalize to http
        parsed.netloc.replace('forbes.com', 'www.forbes.com'),  # Normalize domain
        parsed.path.rstrip('/'),  # Remove trailing slash
        '',  # params
        '',  # query (stripped)
        ''   # fragment
    ))
    
    return normalized


def get_base_url_from_cms_variant(cms_url: str) -> str:
    """
    Get the base URL (without ?check=b) from a CMS variant URL.
    """
    parsed = urlparse(cms_url)
    # Remove ?check=b from query
    query_params = parse_qs(parsed.query)
    if 'check' in query_params:
        del query_params['check']
    
    # Rebuild query without check=b
    new_query = '&'.join([f"{k}={v[0]}" for k, v in query_params.items()]) if query_params else ''
    
    base_url = urlunparse((
        parsed.scheme,
        parsed.netloc,
        parsed.path,
        parsed.params,
        new_query,
        parsed.fragment
    ))
    
    return base_url


def check_and_sync_check_b_sessions(use_cache: bool = False, dry_run: bool = False):
    """
    Check if ?check=b URLs exist in BigQuery, and sync sessions from base URLs if missing.
    
    Args:
        use_cache: If True, use cached BigQuery data
        dry_run: If True, only report what would be done without making changes
    """
    logger.info("🔄 Checking ?check=b URLs in BigQuery...")
    
    # Get BigQuery session data
    bigquery_service = BigQueryIntegrationService()
    df = bigquery_service.get_page_sessions_data(force_refresh=not use_cache, use_disk_cache=use_cache)
    
    logger.info(f"✅ Fetched {len(df)} records from BigQuery")
    
    # Build lookup of URLs in BigQuery (both with and without ?check=b)
    # We need to check both the normalized form (without query params) and the original form
    bigquery_urls_normalized = set()  # Normalized URLs (without query params)
    bigquery_urls_with_check_b = set()  # URLs that actually have ?check=b in BigQuery
    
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
        
        # Normalize for comparison (strips query params)
        normalized = normalize_url_for_bigquery(full_url)
        bigquery_urls_normalized.add(normalized)
        
        # Check if this URL actually has ?check=b in BigQuery
        if '?check=b' in full_url.lower() or 'check=b' in full_url.lower():
            # Also normalize the check=b version for exact matching
            bigquery_urls_with_check_b.add(normalize_url_for_bigquery(full_url))
    
    logger.info(f"✅ Found {len(bigquery_urls_normalized)} unique normalized URLs in BigQuery")
    logger.info(f"   • URLs with ?check=b in BigQuery: {len(bigquery_urls_with_check_b)}")

    from app.services.exclusions import dead_status_sql_tuple

    dead_csv = ",".join(str(c) for c in dead_status_sql_tuple())
    
    # Get all CMS variant URLs from database
    with get_session() as session:
        # Get all ?check=b URLs from database (skip retired/dead status)
        cms_variant_records = session.execute(sa.text(f"""
            SELECT url, sessions, airtable_id, page_status
            FROM pages_sem_inventory
            WHERE (url LIKE '%?check=b%' OR url LIKE '%check=b%')
            AND airtable_id IS NOT NULL
            AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
        """)).fetchall()
        
        logger.info(f"✅ Found {len(cms_variant_records)} CMS variant URLs in database")
        
        # Separate URLs by page_status
        active_cms_variants = []  # page_status = Active, should sync sessions
        missing_in_bigquery = []
        present_in_bigquery = []
        
        for cms_url, current_sessions, airtable_id, current_status in cms_variant_records:
            normalized_cms = normalize_url_for_bigquery(cms_url)
            
            # Only process Active check=b URLs
            # (Paused ones are retired variants, handled by Airtable sync)
            if current_status == 'Active':
                # Active CMS variant - should sync sessions
                # Check if this exact ?check=b URL exists in BigQuery
                if normalized_cms in bigquery_urls_with_check_b:
                    present_in_bigquery.append((cms_url, current_sessions))
                else:
                    # Not in BigQuery, will copy from base URL
                    missing_in_bigquery.append((cms_url, current_sessions, airtable_id))
                    active_cms_variants.append((cms_url, current_sessions, airtable_id))
        
        logger.info(f"📊 Analysis:")
        logger.info(f"   • Active CMS variants (page_status=Active): {len(active_cms_variants)}")
        logger.info(f"   • CMS variant URLs present in BigQuery: {len(present_in_bigquery)}")
        logger.info(f"   • CMS variant URLs missing in BigQuery: {len(missing_in_bigquery)}")
        
        if not missing_in_bigquery:
            logger.info("✅ All active CMS variant URLs are in BigQuery - no action needed")
            return {
                "total_cms_variants": len(cms_variant_records),
                "active_variants": len(active_cms_variants),
                "present_in_bigquery": len(present_in_bigquery),
                "missing_in_bigquery": 0,
                "sessions_copied": 0
            }
        
        # For missing URLs, get base URL and copy sessions
        logger.info(f"\n📋 Processing {len(missing_in_bigquery)} CMS variant URLs missing in BigQuery...")
        
        # Build lookup of base URLs and their sessions from database
        base_url_sessions = {}
        base_url_records = session.execute(sa.text("""
            SELECT url, sessions
            FROM pages_sem_inventory
            WHERE airtable_id IS NOT NULL
            AND url NOT LIKE '%?check=b%'
            AND url NOT LIKE '%check=b%'
        """)).fetchall()
        
        for base_url, base_sessions in base_url_records:
            normalized_base = normalize_url_for_bigquery(base_url)
            base_url_sessions[normalized_base] = (base_url, base_sessions)
        
        logger.info(f"✅ Found {len(base_url_sessions)} base URLs in database")
        
        # Copy sessions from base URLs to CMS variants
        copied_count = 0
        not_found_base_count = 0
        
        for cms_url, current_cms_sessions, airtable_id in missing_in_bigquery:
            # Get base URL (without ?check=b)
            base_url = get_base_url_from_cms_variant(cms_url)
            normalized_base = normalize_url_for_bigquery(base_url)
            
            # Find base URL in database
            if normalized_base in base_url_sessions:
                base_url_actual, base_sessions = base_url_sessions[normalized_base]
                
                # ALWAYS copy sessions from base URL (removed NULL/0 condition)
                if not dry_run:
                    session.execute(sa.text("""
                        UPDATE pages_sem_inventory
                        SET sessions = :sessions
                        WHERE url = :cms_url
                    """), {
                        "sessions": base_sessions if base_sessions else 0,
                        "cms_url": cms_url
                    })
                
                copied_count += 1
                logger.debug(f"   Copied {base_sessions} sessions from {base_url_actual} to {cms_url}")
            else:
                not_found_base_count += 1
                logger.debug(f"   Base URL not found for CMS variant: {cms_url}")
        
        if not dry_run:
            session.commit()
        
        logger.info(f"\n✅ Sync complete:")
        logger.info(f"   • Sessions copied: {copied_count}")
        logger.info(f"   • Base URL not found: {not_found_base_count}")
        
        if dry_run:
            logger.info("   (DRY RUN - no changes made)")
        
        return {
            "total_cms_variants": len(cms_variant_records),
            "active_variants": len(active_cms_variants),
            "present_in_bigquery": len(present_in_bigquery),
            "missing_in_bigquery": len(missing_in_bigquery),
            "sessions_copied": copied_count,
            "base_url_not_found": not_found_base_count
        }


if __name__ == "__main__":
    import argparse
    
    p = argparse.ArgumentParser(description="Check ?check=b URLs in BigQuery and sync sessions from base URLs")
    p.add_argument("--cache", action="store_true", help="Use cached BigQuery data")
    p.add_argument("--dry-run", action="store_true", help="Only report what would be done without making changes")
    args = p.parse_args()
    
    print("=" * 80)
    print("🔍 CHECK AND SYNC ?check=b SESSIONS")
    print("=" * 80)
    print()
    
    if args.dry_run:
        print("⚠️  DRY RUN MODE - No changes will be made")
        print()
    
    stats = check_and_sync_check_b_sessions(use_cache=args.cache, dry_run=args.dry_run)
    
    print()
    print("=" * 80)
    print("📊 SUMMARY")
    print("=" * 80)
    print(f"   • Total CMS variant URLs: {stats['total_cms_variants']}")
    print(f"   • Active variants (page_status=Active): {stats.get('active_variants', 0)}")
    print(f"   • Present in BigQuery: {stats['present_in_bigquery']}")
    print(f"   • Missing in BigQuery: {stats['missing_in_bigquery']}")
    print(f"   • Sessions copied from base URLs: {stats['sessions_copied']}")
    if stats.get('base_url_not_found', 0) > 0:
        print(f"   • Base URL not found: {stats['base_url_not_found']}")
    print("=" * 80)

