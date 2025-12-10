#!/usr/bin/env python3
"""
Test script for affiliate link search functionality
"""
import sys
import os

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.models.db import get_session
from sqlalchemy import text


def test_affiliate_search(search_term: str = "impact.com"):
    """Test searching for affiliate links"""
    print(f"🔍 Searching for affiliate links containing: {search_term}")
    print("=" * 80)
    
    with get_session() as session:
        # Test the JSON_SEARCH query
        query = text("""
            SELECT DISTINCT
                e.page_id,
                e.url,
                i.primary_category,
                i.sessions
            FROM page_ai_extracts e
            LEFT JOIN pages_sem_inventory i ON e.page_id = i.page_id
            WHERE 
                JSON_SEARCH(e.data, 'one', :search_pattern, NULL, '$.listings[*].affiliate_link') IS NOT NULL
                OR
                JSON_SEARCH(e.data, 'one', :search_pattern, NULL, '$.other_promotions[*].affiliate_link') IS NOT NULL
            ORDER BY i.sessions DESC
            LIMIT 20
        """)
        
        search_pattern = f"%{search_term}%"
        results = session.execute(query, {"search_pattern": search_pattern}).fetchall()
        
        if not results:
            print(f"❌ No pages found containing '{search_term}'")
            print("\n💡 Try searching for common affiliate networks:")
            print("   - impact.com")
            print("   - cj.com")
            print("   - awin.com")
            print("   - partnerize.com")
            return
        
        print(f"✅ Found {len(results)} pages with '{search_term}'\n")
        
        for i, row in enumerate(results, 1):
            page_id, url, category, sessions = row
            print(f"{i:2d}. {url}")
            print(f"    Category: {category or 'N/A'} | Sessions: {sessions or 0}")
            print(f"    Page ID: {page_id[:16]}...")
            
            # Show which specific listings have the link
            detail_query = text("""
                SELECT data 
                FROM page_ai_extracts 
                WHERE page_id = :page_id 
                ORDER BY id DESC 
                LIMIT 1
            """)
            extract_data = session.execute(detail_query, {"page_id": page_id}).fetchone()
            
            if extract_data and extract_data[0]:
                data = extract_data[0]
                matching_count = 0
                
                for listing in data.get("listings", []):
                    if search_term.lower() in (listing.get("affiliate_link", "")).lower():
                        matching_count += 1
                        print(f"    └─ {listing.get('position', '?')}: {listing.get('brand_name', 'Unknown')} - {listing.get('product_name', 'Unknown')}")
                
                for promo in data.get("other_promotions", []):
                    if search_term.lower() in (promo.get("affiliate_link", "")).lower():
                        matching_count += 1
                        print(f"    └─ Promotion: {promo.get('description', 'N/A')[:60]}")
                
                print(f"    Total matches: {matching_count}")
            
            print()
        
        print("=" * 80)


def get_stats():
    """Get overall statistics about affiliate links"""
    print("📊 Affiliate Link Statistics")
    print("=" * 80)
    
    with get_session() as session:
        query = text("""
            SELECT 
                COUNT(DISTINCT e.page_id) as total_pages,
                SUM(JSON_LENGTH(e.data, '$.listings')) as total_listings,
                SUM(JSON_LENGTH(e.data, '$.other_promotions')) as total_promotions
            FROM page_ai_extracts e
            WHERE e.data IS NOT NULL
        """)
        
        result = session.execute(query).fetchone()
        
        print(f"Total pages catalogued: {result[0]:,}")
        print(f"Total listings: {result[1]:,}")
        print(f"Total promotions: {result[2]:,}")
        print("=" * 80)


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Search for affiliate links in catalogued pages")
    parser.add_argument("search_term", nargs="?", default="impact.com", help="Search term (default: impact.com)")
    parser.add_argument("--stats", action="store_true", help="Show overall statistics")
    args = parser.parse_args()
    
    if args.stats:
        get_stats()
    else:
        test_affiliate_search(args.search_term)



