"""
Quick check of page group sync results.
"""

import sys
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
import sqlalchemy as sa
from loguru import logger


def check_sync():
    """Check page group sync results."""
    
    print("\n" + "=" * 80)
    print("PAGE GROUP SYNC VERIFICATION")
    print("=" * 80)
    
    with get_session() as session:
        # Total links
        total = session.execute(sa.text("""
            SELECT COUNT(*) FROM page_group_links
        """)).scalar()
        
        print(f"\nTotal page-group links: {total}")
        
        # Unique pages
        unique_pages = session.execute(sa.text("""
            SELECT COUNT(DISTINCT page_id) FROM page_group_links
        """)).scalar()
        
        print(f"Unique pages with groups: {unique_pages}")
        
        # Unique groups
        unique_groups = session.execute(sa.text("""
            SELECT COUNT(DISTINCT group_name) FROM page_group_links
        """)).scalar()
        
        print(f"Unique group names: {unique_groups}")
        
        # Top 15 groups by page count
        print("\n" + "=" * 80)
        print("TOP 15 GROUPS BY PAGE COUNT")
        print("=" * 80)
        
        result = session.execute(sa.text("""
            SELECT group_name, COUNT(DISTINCT page_id) as page_count
            FROM page_group_links
            GROUP BY group_name
            ORDER BY page_count DESC
            LIMIT 15
        """))
        
        for idx, row in enumerate(result, 1):
            print(f"{idx:2d}. {row[0]:60s} ({row[1]} pages)")
        
        # Sample links
        print("\n" + "=" * 80)
        print("SAMPLE PAGE GROUP LINKS (first 10)")
        print("=" * 80)
        
        result = session.execute(sa.text("""
            SELECT page_id, group_name, group_id
            FROM page_group_links
            LIMIT 10
        """))
        
        for idx, row in enumerate(result, 1):
            print(f"\n{idx}. Page ID: {row[0]}")
            print(f"   Group: {row[1]}")
            print(f"   Group ID: {row[2]}")
        
        print("\n" + "=" * 80 + "\n")


if __name__ == "__main__":
    check_sync()

