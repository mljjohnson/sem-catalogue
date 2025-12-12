"""
Check when check=b URLs were last updated and find ALL session update mechanisms
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.models.db import get_session
import sqlalchemy as sa
from datetime import datetime

def main():
    print("=" * 80)
    print("check=b URL TIMELINE INVESTIGATION")
    print("=" * 80)
    
    with get_session() as session:
        # 1. Check last_seen dates
        print("\n1. LAST_SEEN DATES FOR check=b URLs")
        print("-" * 80)
        
        result = session.execute(sa.text("""
            SELECT 
                url,
                sessions,
                first_seen,
                last_seen,
                DATEDIFF(CURRENT_DATE, last_seen) as days_since_update
            FROM pages_sem_inventory
            WHERE url LIKE '%check=b%'
            ORDER BY last_seen DESC
            LIMIT 10
        """)).fetchall()
        
        print("\nMost recently updated check=b URLs:")
        for url, sessions, first_seen, last_seen, days_ago in result:
            print(f"\n  {url}")
            print(f"    Sessions: {sessions}")
            print(f"    First seen: {first_seen}")
            print(f"    Last seen: {last_seen} ({days_ago} days ago)")
        
        # 2. Check oldest last_seen
        print("\n" + "-" * 80)
        oldest = session.execute(sa.text("""
            SELECT 
                url,
                sessions,
                last_seen,
                DATEDIFF(CURRENT_DATE, last_seen) as days_since_update
            FROM pages_sem_inventory
            WHERE url LIKE '%check=b%'
            ORDER BY last_seen ASC
            LIMIT 5
        """)).fetchall()
        
        print("\nOldest check=b URLs (least recently updated):")
        for url, sessions, last_seen, days_ago in oldest:
            print(f"\n  {url}")
            print(f"    Sessions: {sessions}")
            print(f"    Last seen: {last_seen} ({days_ago} days ago)")
        
        # 3. Compare with regular URLs
        print("\n" + "=" * 80)
        print("2. COMPARING WITH REGULAR URLs")
        print("-" * 80)
        
        # Get a sample pair
        pair = session.execute(sa.text("""
            SELECT 
                p1.url as check_b_url,
                p1.sessions as check_b_sessions,
                p1.last_seen as check_b_last_seen,
                p2.url as regular_url,
                p2.sessions as regular_sessions,
                p2.last_seen as regular_last_seen
            FROM pages_sem_inventory p1
            JOIN pages_sem_inventory p2 
                ON REPLACE(p1.url, '?check=b', '') = p2.url
            WHERE p1.url LIKE '%check=b%'
                AND p1.sessions IS NOT NULL
                AND p2.sessions IS NOT NULL
            LIMIT 1
        """)).fetchone()
        
        if pair:
            (check_b_url, check_b_sessions, check_b_last, 
             regular_url, regular_sessions, regular_last) = pair
            
            print(f"\ncheck=b URL: {check_b_url}")
            print(f"  Sessions: {check_b_sessions:,}")
            print(f"  Last seen: {check_b_last}")
            print()
            print(f"Regular URL: {regular_url}")
            print(f"  Sessions: {regular_sessions:,}")
            print(f"  Last seen: {regular_last}")
            print()
            
            if check_b_last == regular_last:
                print("✓ Both updated on SAME date")
            else:
                print(f"⚠️  Updated on DIFFERENT dates (diff: {abs((check_b_last - regular_last).days)} days)")
        
        # 4. Check for NULL sessions
        print("\n" + "=" * 80)
        print("3. NULL SESSIONS CHECK")
        print("-" * 80)
        
        null_sessions = session.execute(sa.text("""
            SELECT COUNT(*) 
            FROM pages_sem_inventory 
            WHERE url LIKE '%check=b%' AND sessions IS NULL
        """)).scalar()
        
        total_check_b = session.execute(sa.text("""
            SELECT COUNT(*) 
            FROM pages_sem_inventory 
            WHERE url LIKE '%check=b%'
        """)).scalar()
        
        print(f"\ncheck=b URLs with NULL sessions: {null_sessions} / {total_check_b}")
        print(f"check=b URLs with sessions data: {total_check_b - null_sessions} / {total_check_b}")
        
        # 5. Session distribution
        print("\n" + "=" * 80)
        print("4. SESSION DISTRIBUTION")
        print("-" * 80)
        
        distribution = session.execute(sa.text("""
            SELECT 
                CASE 
                    WHEN sessions IS NULL THEN 'NULL'
                    WHEN sessions = 0 THEN '0'
                    WHEN sessions < 100 THEN '1-99'
                    WHEN sessions < 1000 THEN '100-999'
                    WHEN sessions < 10000 THEN '1K-9K'
                    WHEN sessions < 100000 THEN '10K-99K'
                    ELSE '100K+'
                END as range,
                COUNT(*) as count
            FROM pages_sem_inventory
            WHERE url LIKE '%check=b%'
            GROUP BY range
            ORDER BY 
                CASE 
                    WHEN range = 'NULL' THEN 0
                    WHEN range = '0' THEN 1
                    WHEN range = '1-99' THEN 2
                    WHEN range = '100-999' THEN 3
                    WHEN range = '1K-9K' THEN 4
                    WHEN range = '10K-99K' THEN 5
                    ELSE 6
                END
        """)).fetchall()
        
        print("\nSession count distribution for check=b URLs:")
        for range_label, count in distribution:
            print(f"  {range_label:12s}: {count:4d} URLs")

if __name__ == "__main__":
    main()

