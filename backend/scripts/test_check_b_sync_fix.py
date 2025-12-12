"""
Test script to show what would happen to check=b URL sessions with the proposed fix
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.models.db import get_session
from app.services.bigquery_integration import BigQueryIntegrationService
import sqlalchemy as sa
from urllib.parse import urlparse, urlunparse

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

def main():
    test_urls = [
        "https://www.forbes.com/advisor/l/best-vpn-services",
        "https://www.forbes.com/advisor/l/best-vpn-services?check=b"
    ]
    
    print("=" * 80)
    print("TEST: check=b URL SESSION SYNC")
    print("=" * 80)
    
    # 1. Get current database state
    print("\n1. CURRENT DATABASE STATE")
    print("-" * 80)
    
    with get_session() as session:
        for url in test_urls:
            result = session.execute(sa.text("""
                SELECT url, sessions, last_seen, page_status, airtable_id
                FROM pages_sem_inventory
                WHERE url = :url
            """), {"url": url}).fetchone()
            
            if result:
                db_url, sessions, last_seen, status, airtable_id = result
                print(f"\nURL: {db_url}")
                print(f"  Sessions: {sessions if sessions is not None else 'NULL'}")
                print(f"  Last seen: {last_seen}")
                print(f"  Status: {status}")
                print(f"  Airtable ID: {airtable_id}")
            else:
                print(f"\n❌ Not found in database: {url}")
    
    # 2. Get BigQuery data
    print("\n" + "=" * 80)
    print("2. BIGQUERY DATA")
    print("-" * 80)
    
    print("\nFetching BigQuery data...")
    bigquery_service = BigQueryIntegrationService()
    df = bigquery_service.get_page_sessions_data(use_disk_cache=True)
    
    # Build lookup
    url_sessions_map = {}
    for _, row in df.iterrows():
        page_path = row.get("visit_page")
        if page_path and page_path.startswith('/'):
            full_url = f"https://www.forbes.com{page_path}"
            normalized = normalize_url_for_bigquery(full_url)
            sessions = row.get("sessions", 0)
            url_sessions_map[normalized] = (full_url, sessions)
    
    print(f"✓ Loaded {len(url_sessions_map)} URLs from BigQuery\n")
    
    # Check what BigQuery has for these URLs
    for url in test_urls:
        normalized = normalize_url_for_bigquery(url)
        print(f"URL: {url}")
        print(f"  Normalized: {normalized}")
        if normalized in url_sessions_map:
            bq_url, bq_sessions = url_sessions_map[normalized]
            print(f"  BigQuery match: {bq_url}")
            print(f"  BigQuery sessions: {bq_sessions:,}")
        else:
            print(f"  ❌ Not found in BigQuery")
        print()
    
    # 3. Show what CURRENT script does
    print("=" * 80)
    print("3. CURRENT SCRIPT BEHAVIOR (check_and_sync_check_b_sessions.py)")
    print("-" * 80)
    
    print("\nCurrent logic (line 192):")
    print("  if current_cms_sessions is None or current_cms_sessions == 0:")
    print("      # Copy sessions from base URL")
    print()
    
    with get_session() as session:
        check_b_url = "https://www.forbes.com/advisor/l/best-vpn-services?check=b"
        regular_url = "https://www.forbes.com/advisor/l/best-vpn-services"
        
        check_b_record = session.execute(sa.text("""
            SELECT sessions FROM pages_sem_inventory WHERE url = :url
        """), {"url": check_b_url}).fetchone()
        
        regular_record = session.execute(sa.text("""
            SELECT sessions FROM pages_sem_inventory WHERE url = :url
        """), {"url": regular_url}).fetchone()
        
        if check_b_record and regular_record:
            check_b_sessions = check_b_record[0]
            regular_sessions = regular_record[0]
            
            print(f"check=b URL sessions: {check_b_sessions if check_b_sessions is not None else 'NULL'}")
            print(f"Regular URL sessions: {regular_sessions if regular_sessions is not None else 'NULL'}")
            print()
            
            if check_b_sessions is None or check_b_sessions == 0:
                print("✓ CURRENT SCRIPT WOULD: Copy sessions from regular URL")
                print(f"  {check_b_sessions if check_b_sessions is not None else 'NULL'} → {regular_sessions}")
            else:
                print(f"❌ CURRENT SCRIPT WOULD: Do NOTHING")
                print(f"  Reason: check=b URL has {check_b_sessions} sessions (not NULL or 0)")
                print(f"  Result: check=b URL stays at {check_b_sessions}, regular URL at {regular_sessions}")
                print(f"  Drift: {abs(check_b_sessions - regular_sessions):,} sessions")
    
    # 4. Show what FIXED script would do
    print("\n" + "=" * 80)
    print("4. PROPOSED FIX")
    print("-" * 80)
    
    print("\nProposed logic:")
    print("  # Remove the condition - ALWAYS copy sessions from base URL")
    print("  session.execute('UPDATE pages_sem_inventory SET sessions = :sessions ...')")
    print()
    
    with get_session() as session:
        check_b_url = "https://www.forbes.com/advisor/l/best-vpn-services?check=b"
        regular_url = "https://www.forbes.com/advisor/l/best-vpn-services"
        
        check_b_record = session.execute(sa.text("""
            SELECT sessions FROM pages_sem_inventory WHERE url = :url
        """), {"url": check_b_url}).fetchone()
        
        regular_record = session.execute(sa.text("""
            SELECT sessions FROM pages_sem_inventory WHERE url = :url
        """), {"url": regular_url}).fetchone()
        
        if check_b_record and regular_record:
            check_b_sessions = check_b_record[0]
            regular_sessions = regular_record[0]
            
            print(f"check=b URL sessions: {check_b_sessions if check_b_sessions is not None else 'NULL'}")
            print(f"Regular URL sessions: {regular_sessions if regular_sessions is not None else 'NULL'}")
            print()
            
            print("✓ FIXED SCRIPT WOULD: ALWAYS copy sessions from regular URL")
            print(f"  {check_b_sessions if check_b_sessions is not None else 'NULL'} → {regular_sessions}")
            print(f"  Result: Both URLs would have {regular_sessions:,} sessions")
            print(f"  Change: {regular_sessions - (check_b_sessions or 0):+,} sessions")
    
    # 5. Summary
    print("\n" + "=" * 80)
    print("5. SUMMARY")
    print("=" * 80)
    
    print("\n📊 FINDINGS:")
    print("  1. BigQuery strips query params → both URLs map to same data")
    print("  2. Regular URL gets updated daily from BigQuery")
    print("  3. check=b URL ONLY gets updated if sessions = NULL or 0")
    print("  4. Once check=b URL has sessions > 0, it NEVER updates again")
    print("  5. This causes the session counts to drift apart over time")
    print()
    print("💡 PROPOSED FIX:")
    print("  - Remove the 'if sessions is None or 0' condition")
    print("  - ALWAYS copy sessions from regular URL to check=b URL")
    print("  - This keeps them in sync")
    print()
    print("⚠️  IMPACT:")
    print("  - check=b URLs will show same sessions as regular URLs")
    print("  - More accurate representation of actual traffic")
    print("  - Both URLs represent the same page in BigQuery")

if __name__ == "__main__":
    main()

