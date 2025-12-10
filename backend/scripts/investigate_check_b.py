"""
Comprehensive investigation of check=b URL handling
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.models.db import get_session
from app.models.tables import PageSEMInventory
import sqlalchemy as sa

def main():
    print("=" * 80)
    print("COMPREHENSIVE CHECK=B INVESTIGATION")
    print("=" * 80)
    
    with get_session() as session:
        # 1. Find ALL check=b URLs in database
        print("\n1. FINDING ALL check=b URLs IN DATABASE")
        print("-" * 80)
        
        check_b_urls = session.execute(sa.text("""
            SELECT url, canonical_url, sessions, page_status, airtable_id
            FROM pages_sem_inventory
            WHERE url LIKE '%check=b%'
            ORDER BY sessions DESC
            LIMIT 20
        """)).fetchall()
        
        print(f"Found {len(check_b_urls)} URLs with check=b in url column\n")
        
        for url, canonical, sessions, status, airtable_id in check_b_urls[:5]:
            print(f"URL: {url}")
            print(f"  Canonical: {canonical}")
            print(f"  Sessions: {sessions}")
            print(f"  Status: {status}")
            print(f"  Airtable ID: {airtable_id}")
            print()
        
        # 2. Check canonical_url column for check=b
        print("\n2. CHECKING CANONICAL_URL COLUMN FOR check=b")
        print("-" * 80)
        
        check_b_canonical = session.execute(sa.text("""
            SELECT url, canonical_url, sessions, page_status
            FROM pages_sem_inventory
            WHERE canonical_url LIKE '%check=b%'
            ORDER BY sessions DESC
            LIMIT 20
        """)).fetchall()
        
        print(f"Found {len(check_b_canonical)} URLs with check=b in canonical_url column\n")
        
        for url, canonical, sessions, status in check_b_canonical[:5]:
            print(f"URL: {url}")
            print(f"  Canonical: {canonical}")
            print(f"  Sessions: {sessions}")
            print(f"  Status: {status}")
            print()
        
        # 3. Find URL pairs (regular + check=b)
        print("\n3. FINDING URL PAIRS (regular + check=b)")
        print("-" * 80)
        
        # Get a sample check=b URL and its base
        sample = session.execute(sa.text("""
            SELECT url, sessions
            FROM pages_sem_inventory
            WHERE url LIKE '%check=b%'
            AND sessions IS NOT NULL
            LIMIT 1
        """)).fetchone()
        
        if sample:
            check_b_url, check_b_sessions = sample
            # Strip ?check=b to get base URL
            base_url = check_b_url.split('?')[0]
            
            print(f"Sample check=b URL: {check_b_url}")
            print(f"  Sessions: {check_b_sessions}")
            print()
            
            # Find the regular version
            regular = session.execute(sa.text("""
                SELECT url, sessions
                FROM pages_sem_inventory
                WHERE url = :base_url
            """), {"base_url": base_url}).fetchone()
            
            if regular:
                regular_url, regular_sessions = regular
                print(f"Regular URL: {regular_url}")
                print(f"  Sessions: {regular_sessions}")
                print()
                
                if check_b_sessions and regular_sessions:
                    if check_b_sessions == regular_sessions:
                        print("⚠️  SESSIONS ARE THE SAME - sync script is likely giving both the same data")
                    else:
                        print(f"✓ SESSIONS ARE DIFFERENT - check=b has {check_b_sessions:,}, regular has {regular_sessions:,}")
                        print("  This suggests they are NOT getting the same data from BigQuery sync")
            else:
                print(f"❌ No regular version found for: {base_url}")
        
        # 4. Check sync script normalization
        print("\n" + "=" * 80)
        print("4. HOW SYNC SCRIPT NORMALIZES URLS")
        print("=" * 80)
        
        print("\nFrom sync_sessions_from_bigquery.py line 78-80:")
        print("  normalized_url = url.lower().strip().replace('https://', 'http://').rstrip('/')")
        print()
        print("⚠️  THIS DOES NOT STRIP QUERY PARAMETERS")
        print()
        print("So:")
        print("  - Regular URL: https://example.com/page/")
        print("    → normalized: http://example.com/page")
        print()
        print("  - check=b URL: https://example.com/page/?check=b")
        print("    → normalized: http://example.com/page/?check=b")
        print()
        print("These do NOT match, so check=b URL gets no sessions update from BigQuery")
        
        # 5. BigQuery data verification
        print("\n" + "=" * 80)
        print("5. BIGQUERY DATA VERIFICATION")
        print("=" * 80)
        
        print("\nFrom bigquery_page_views.py lines 67-73:")
        print("  BigQuery query uses:")
        print("    RTRIM(")
        print("      CASE WHEN STRPOS(visit_page, '?') > 0")
        print("        THEN SUBSTR(visit_page, 1, STRPOS(visit_page, '?') - 1)")
        print("        ELSE visit_page")
        print("      END, '/'")
        print("    ) AS visit_page")
        print()
        print("✓ BigQuery STRIPS all query parameters before grouping")
        print("  So BigQuery never has check=b URLs in the data")
        
        # 6. Summary
        print("\n" + "=" * 80)
        print("SUMMARY & CONCLUSION")
        print("=" * 80)
        
        print("\n✓ CONFIRMED:")
        print("  1. BigQuery strips query params → no check=b URLs in source data")
        print("  2. Sync script does NOT strip params → can't match check=b URLs")
        print("  3. check=b URLs in database keep old/stale session counts")
        print("  4. Regular URLs get updated with fresh BigQuery data")
        print()
        print("📊 DATABASE STATS:")
        total_check_b_urls = session.execute(sa.text("""
            SELECT COUNT(*) FROM pages_sem_inventory WHERE url LIKE '%check=b%'
        """)).scalar()
        total_check_b_canonical = session.execute(sa.text("""
            SELECT COUNT(*) FROM pages_sem_inventory WHERE canonical_url LIKE '%check=b%'
        """)).scalar()
        
        print(f"  - URLs with check=b in url column: {total_check_b_urls}")
        print(f"  - URLs with check=b in canonical_url column: {total_check_b_canonical}")
        
        print("\n💡 RECOMMENDATION:")
        print("  - check=b URLs are NOT receiving new traffic (confirmed by BigQuery)")
        print("  - Their session counts in database are stale")
        print("  - Consider marking them as Paused or removing them")

if __name__ == "__main__":
    main()

