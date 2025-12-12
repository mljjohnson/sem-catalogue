"""
API endpoint for searching pages by affiliate link
"""
from typing import List, Dict, Any
from fastapi import APIRouter, Query
from sqlalchemy import text

from app.models.db import get_session


router = APIRouter(prefix="/affiliate")


@router.get("/search")
async def search_by_affiliate_link(
    link: str = Query(..., description="Affiliate link to search for (partial match supported)")
) -> Dict[str, Any]:
    """
    Search for pages containing a specific affiliate link.
    
    Searches within the page_ai_extracts JSON data for matching affiliate links.
    Supports partial matching (e.g., searching for 'impact.com' finds all Impact affiliate links).
    """
    if not link:
        return {"error": "Link parameter is required"}
    
    with get_session() as session:
        # MySQL JSON search query
        # Searches both listings[].affiliate_link and other_promotions[].affiliate_link
        query = text("""
            SELECT DISTINCT
                e.page_id,
                e.url,
                e.created_at,
                i.primary_category,
                i.vertical,
                i.brand_list,
                i.product_list,
                i.sessions,
                i.page_status,
                i.last_seen
            FROM page_ai_extracts e
            LEFT JOIN pages_sem_inventory i ON e.page_id = i.page_id
            WHERE 
                -- Search in listings array
                JSON_SEARCH(e.data, 'one', :search_pattern, NULL, '$.listings[*].affiliate_link') IS NOT NULL
                OR
                -- Search in other_promotions array
                JSON_SEARCH(e.data, 'one', :search_pattern, NULL, '$.other_promotions[*].affiliate_link') IS NOT NULL
            ORDER BY i.last_seen DESC
            LIMIT 100
        """)
        
        # Use % wildcards for partial matching
        search_pattern = f"%{link}%"
        
        results = session.execute(query, {"search_pattern": search_pattern}).fetchall()
        
        pages = []
        for row in results:
            # Fetch the full extract data to show which listings have the link
            extract_query = text("""
                SELECT data 
                FROM page_ai_extracts 
                WHERE page_id = :page_id 
                ORDER BY id DESC 
                LIMIT 1
            """)
            extract_data = session.execute(extract_query, {"page_id": row[0]}).fetchone()
            
            # Filter listings/promotions that contain the search link
            matching_listings = []
            matching_promotions = []
            
            if extract_data and extract_data[0]:
                data = extract_data[0]
                
                # Check listings
                for listing in data.get("listings", []):
                    if link.lower() in (listing.get("affiliate_link", "")).lower():
                        matching_listings.append({
                            "brand_name": listing.get("brand_name"),
                            "product_name": listing.get("product_name"),
                            "affiliate_link": listing.get("affiliate_link"),
                            "position": listing.get("position"),
                            "location": listing.get("location"),
                        })
                
                # Check other_promotions
                for promo in data.get("other_promotions", []):
                    if link.lower() in (promo.get("affiliate_link", "")).lower():
                        matching_promotions.append({
                            "description": promo.get("description"),
                            "affiliate_link": promo.get("affiliate_link"),
                            "code": promo.get("code"),
                        })
            
            pages.append({
                "page_id": row[0],
                "url": row[1],
                "primary_category": row[3],
                "vertical": row[4],
                "brand_list": row[5],
                "product_list": row[6],
                "sessions": row[7],
                "page_status": row[8],
                "last_seen": row[9].isoformat() if row[9] else None,
                "matching_listings": matching_listings,
                "matching_promotions": matching_promotions,
                "total_matches": len(matching_listings) + len(matching_promotions),
            })
        
        return {
            "search_query": link,
            "total_pages": len(pages),
            "pages": pages,
        }


@router.get("/stats")
async def get_affiliate_stats() -> Dict[str, Any]:
    """
    Get statistics about affiliate links across all catalogued pages.
    Returns top domains and counts.
    """
    with get_session() as session:
        # This query extracts all affiliate links and counts them
        query = text("""
            SELECT 
                COUNT(DISTINCT e.page_id) as total_pages,
                SUM(JSON_LENGTH(e.data, '$.listings')) as total_listings,
                SUM(JSON_LENGTH(e.data, '$.other_promotions')) as total_promotions
            FROM page_ai_extracts e
            WHERE e.data IS NOT NULL
        """)
        
        result = session.execute(query).fetchone()
        
        return {
            "total_pages_catalogued": result[0] or 0,
            "total_listings": result[1] or 0,
            "total_promotions": result[2] or 0,
        }



