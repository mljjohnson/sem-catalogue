"""
Find all variations of best-vpn-services URLs in database
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.models.db import get_session, engine
import sqlalchemy as sa

def main():
    print("=" * 80)
    print("FINDING ALL best-vpn-services URL VARIATIONS")
    print("=" * 80)
    
    # Show which database we're connected to
    print(f"\nConnected to: {engine.url}")
    print(f"Database type: {engine.dialect.name}")
    print()
    
    with get_session() as session:
        # Find all variations
        results = session.execute(sa.text("""
            SELECT url, sessions, last_seen, page_status, airtable_id
            FROM pages_sem_inventory
            WHERE url LIKE '%best-vpn-services%'
            ORDER BY url
        """)).fetchall()
        
        print(f"Found {len(results)} URLs containing 'best-vpn-services'\n")
        print("-" * 80)
        
        for url, sessions, last_seen, status, airtable_id in results:
            print(f"\nURL: {url}")
            print(f"  Sessions: {sessions if sessions is not None else 'NULL'}")
            print(f"  Last seen: {last_seen}")
            print(f"  Status: {status}")
            print(f"  Airtable ID: {airtable_id}")
        
        # Specifically look for check=b variations
        print("\n" + "=" * 80)
        print("check=b VARIATIONS ONLY")
        print("=" * 80)
        
        check_b_results = session.execute(sa.text("""
            SELECT url, sessions, last_seen
            FROM pages_sem_inventory
            WHERE url LIKE '%best-vpn-services%'
            AND url LIKE '%check=b%'
        """)).fetchall()
        
        print(f"\nFound {len(check_b_results)} check=b variations:\n")
        for url, sessions, last_seen in check_b_results:
            print(f"  {url}")
            print(f"    Sessions: {sessions if sessions is not None else 'NULL'}")
            print(f"    Last seen: {last_seen}")

if __name__ == "__main__":
    main()

