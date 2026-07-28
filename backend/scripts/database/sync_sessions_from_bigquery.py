#!/usr/bin/env python3
"""
Sync sessions data from BigQuery to the database.

Sessions column semantics:
  - Integer >= 0: path was found in the BigQuery aggregate for the configured window (0 = matched, zero distinct sessions).
  - NULL: path was not present in the BigQuery result set for that run (unknown / not matched), not the same as 0.
"""
import sys
import os
from pathlib import Path
from urllib.parse import urlparse, urlunparse, parse_qs

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.bigquery_integration import BigQueryIntegrationService
from app.models.db import get_session
import sqlalchemy as sa
from loguru import logger


def sync_sessions(use_cache: bool = False, df=None):
    """
    Fetch sessions data from BigQuery and update the database
    
    Args:
        use_cache: If True, use cached BigQuery data
        df: Optional pre-fetched BigQuery dataframe. When provided, skips
            ``get_page_sessions_data`` (used by the shared all-paths pull).
    """
    logger.info("🔄 Starting sessions sync from BigQuery...")
    
    # Get BigQuery session data
    if df is None:
        bigquery_service = BigQueryIntegrationService()
        df = bigquery_service.get_page_sessions_data(force_refresh=not use_cache, use_disk_cache=use_cache)
    
    logger.info(f"✅ Fetched {len(df)} records from BigQuery")

    from app.services.exclusions import dead_status_sql_tuple

    dead_csv = ",".join(str(c) for c in dead_status_sql_tuple())
    
    # Build URL -> sessions lookup (and capture property for breakdown)
    url_sessions = {}
    url_property: dict[str, str] = {}
    for _, row in df.iterrows():
        page_path = row.get("visit_page") or row.get("page_path")
        if not page_path:
            continue

        # Construct full URL if it's just a path
        if page_path.startswith('/'):
            property_name = (row.get("property") or "").lower()
            if "expertise" in property_name:
                full_url = f"https://www.expertise.com{page_path}"
            elif "dollargeek" in property_name:
                full_url = f"https://www.dollargeek.com{page_path}"
            else:
                # advisor, home, health, betting, casino - all forbes.com
                full_url = f"https://www.forbes.com{page_path}"
        else:
            full_url = page_path

        # Normalize URL (strips all query params including ?check=b for BigQuery matching)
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
    cleared_to_null = 0
    changed_count = 0
    unchanged_count = 0
    processed_count = 0

    # Build current DB sessions lookup to detect changed vs unchanged
    # Also track base URLs and CMS variant URLs separately
    current_sessions_lookup = {}
    url_to_normalized = {}  # Map original URL to normalized URL (without query params)
    url_current_sessions = {}  # Per-row url -> last sessions value from DB (for NULL updates)
    base_url_sessions = {}  # Map base URL (normalized, without ?check=b) to sessions value from BigQuery
    cms_variant_urls = []   # List of (original_url, normalized_url) for CMS variants
    
    with get_session() as session:
        # Get all URLs from database (with current sessions)
        db_urls = session.execute(sa.text(f"""
            SELECT url, sessions FROM pages_sem_inventory
            WHERE airtable_id IS NOT NULL
              AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
        """)).fetchall()
        
        for url, sess in db_urls:
            url_current_sessions[url] = sess
            # Normalize URL by stripping all query params (including ?check=b) for BigQuery matching
            normalized_url = url.lower().strip().replace('https://', 'http://').rstrip('/')
            if normalized_url.startswith('http://forbes.com'):
                normalized_url = normalized_url.replace('http://forbes.com', 'http://www.forbes.com')
            
            url_to_normalized[url] = normalized_url
            current_sessions_lookup[normalized_url] = sess
            
            # Track if this is a CMS variant URL (original URL has ?check=b)
            if '?check=b' in url.lower():
                cms_variant_urls.append((url, normalized_url))
            else:
                # This is a base URL - track it for potential copying to CMS variants
                base_url_sessions[normalized_url] = sess
        
        logger.info(f"✅ Found {len(db_urls)} URLs in database with Airtable IDs")
        logger.info(f"   • Base URLs (without ?check=b): {len(base_url_sessions)}")
        logger.info(f"   • CMS variant URLs (with ?check=b): {len(cms_variant_urls)}")
        
        # Update sessions for matching URLs from BigQuery
        for (url, _) in db_urls:
            processed_count += 1
            normalized_url = url_to_normalized[url]
            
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
                    
                    # Update base_url_sessions lookup if this is a base URL
                    if '?check=b' not in url.lower():
                        base_url_sessions[normalized_url] = sessions_val
                else:
                    unchanged_count += 1
            else:
                # Not in BigQuery aggregate: store NULL (unknown), not 0
                prev = url_current_sessions.get(url)
                if prev is not None:
                    session.execute(sa.text("""
                        UPDATE pages_sem_inventory 
                        SET sessions = NULL 
                        WHERE url = :url
                    """), {"url": url})
                    updated_count += 1
                    changed_count += 1
                    cleared_to_null += 1
                    if '?check=b' not in url.lower():
                        base_url_sessions[normalized_url] = None
                else:
                    unchanged_count += 1
            
            # Log progress every 500 URLs processed (not every update)
            if processed_count % 500 == 0:
                logger.info(f"   Progress: {processed_count}/{len(db_urls)} URLs processed, {updated_count} updated...")
        
        # Copy sessions from base URLs to CMS variant URLs
        # Strategy: For each CMS variant URL, copy sessions from its base URL (from database, not just BigQuery)
        # This ensures CMS variants get sessions even if BigQuery doesn't have them
        copied_to_cms_count = 0
        page_status_updates = []  # Track URLs that need page_status update
        
        for cms_url, cms_normalized in cms_variant_urls:
            # Get current CMS variant sessions
            cms_record = session.execute(sa.text("""
                SELECT sessions, page_status FROM pages_sem_inventory WHERE url = :url
            """), {"url": cms_url}).fetchone()
            
            if not cms_record:
                continue
                
            current_cms_sessions = cms_record[0]
            current_cms_status = cms_record[1]
            
            # Find base URL (without ?check=b) - try to find it in database
            # The normalized form is the same, so we can find base URL by removing ?check=b
            parsed = urlparse(cms_url)
            query_params = parse_qs(parsed.query)
            if 'check' in query_params:
                del query_params['check']
            new_query = '&'.join([f"{k}={v[0]}" for k, v in query_params.items()]) if query_params else ''
            base_url = urlunparse((parsed.scheme, parsed.netloc, parsed.path, parsed.params, new_query, parsed.fragment))
            
            # Get base URL sessions from database
            base_record = session.execute(sa.text("""
                SELECT sessions FROM pages_sem_inventory 
                WHERE url = :base_url AND airtable_id IS NOT NULL
                ORDER BY id DESC LIMIT 1
            """), {"base_url": base_url}).fetchone()
            
            if base_record:
                base_sessions = base_record[0]
                
                # Copy positive sessions from base when CMS row has no usable count (0 or unknown)
                if current_cms_sessions is None or current_cms_sessions == 0:
                    if base_sessions is not None and base_sessions > 0:
                        session.execute(sa.text("""
                            UPDATE pages_sem_inventory 
                            SET sessions = :sessions 
                            WHERE url = :url
                        """), {"sessions": base_sessions, "url": cms_url})
                        copied_to_cms_count += 1
                        updated_count += 1
                        changed_count += 1
                        
                        # Track for page_status update
                        page_status_updates.append((cms_url, base_sessions, current_cms_status))
        
        if copied_to_cms_count > 0:
            logger.info(f"✅ Copied sessions from base URLs to {copied_to_cms_count} CMS variant URLs")
        
        # Update page_status for CMS variants based on copied sessions
        # Use same threshold logic as check_low_sessions_db (default 20)
        threshold = 20
        status_updated_count = 0
        
        for cms_url, sessions_val, current_status in page_status_updates:
            # sessions_val here is always >0 from copy block
            s = int(sessions_val) if sessions_val is not None else 0
            new_status = None
            
            # Determine new status based on sessions
            if current_status == 'Active' and s < threshold:
                new_status = 'Paused'
            elif (current_status == 'Paused' or current_status is None) and s >= threshold:
                new_status = 'Active'
            
            if new_status:
                session.execute(sa.text("""
                    UPDATE pages_sem_inventory 
                    SET page_status = :status 
                    WHERE url = :url
                """), {"status": new_status, "url": cms_url})
                status_updated_count += 1
        
        if status_updated_count > 0:
            logger.info(f"✅ Updated page_status for {status_updated_count} CMS variant URLs based on sessions")
        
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

    logger.info(
        f"✅ Sessions sync complete: {updated_count} URLs updated | "
        f"matched={matched_in_bigquery} not_in_bq={not_in_bigquery} cleared_to_null={cleared_to_null}"
    )

    return {
        "bigquery_records": len(df),
        "unique_urls": len(url_sessions),
        "database_urls": len(db_urls),
        "matched_in_bigquery": matched_in_bigquery,
        "not_in_bigquery": not_in_bigquery,
        "cleared_to_null": cleared_to_null,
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



