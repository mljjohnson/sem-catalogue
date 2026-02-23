"""
API for product-centric queries.

- Search pages by product item_id: GET /products/pages-by-item-id?item_id=XXX
"""
import json
from typing import Any, Dict, List

from fastapi import APIRouter, Query
from sqlalchemy import text

from app.models.db import get_session


def _parse_data(raw: Any) -> dict:
    """Parse data from DB - may be dict or JSON string."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return {}
    return {}


def _safe_get_item_id(obj: Any) -> str:
    """Get item_id from a listing/promo - only if obj is a dict."""
    if not isinstance(obj, dict):
        return ""
    return str(obj.get("item_id") or "").strip()

router = APIRouter(prefix="/products", tags=["products"])


@router.get("/pages-by-item-id")
async def get_pages_by_product_item_id(
    item_id: str = Query(..., description="Product item_id (e.g. WTL2XFQGQ, 1857836)")
) -> Dict[str, Any]:
    """
    Find all pages that list a product with the given item_id.

    Returns product info + list of pages (url, page_id, position, affiliate_url).
    """
    item_id = (item_id or "").strip()
    if not item_id:
        return {"error": "item_id is required", "product": None, "pages": []}

    with get_session() as session:
        # Get product from catalog (if populated)
        prod = None
        try:
            prod_q = text("""
                SELECT item_id, product_name, brand_name, affiliate_url
                FROM products
                WHERE item_id = :item_id
                LIMIT 1
            """)
            prod = session.execute(prod_q, {"item_id": item_id}).fetchone()
        except Exception:
            pass

        # Get pages from page_ai_extracts (primary source - has item_id in data JSON from backfill)
        # page_products may not exist or may lack affiliate_url column, so we use extracts
        fallback_q = text("""
            SELECT e.page_id, e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (SELECT page_id, MAX(id) as max_id FROM page_ai_extracts GROUP BY page_id) t
                ON e.page_id = t.page_id AND e.id = t.max_id
            WHERE JSON_SEARCH(e.data, 'one', :item_id, NULL, '$.listings[*].item_id') IS NOT NULL
               OR JSON_SEARCH(e.data, 'one', :item_id, NULL, '$.other_promotions[*].item_id') IS NOT NULL
        """)
        fallback_rows = session.execute(fallback_q, {"item_id": item_id}).fetchall()
        pages = []
        for r in fallback_rows:
            page_id, url, data = r[0], r[1], _parse_data(r[2])
            listings = [x for x in (data.get("listings") or []) if isinstance(x, dict)]
            promos = [x for x in (data.get("other_promotions") or []) if isinstance(x, dict)]
            listing = next((li for li in listings if _safe_get_item_id(li) == item_id), None)
            if not listing:
                listing = next((p for p in promos if _safe_get_item_id(p) == item_id), {})
            pages.append({
                "page_id": page_id,
                "url": url,
                "product_name": listing.get("product_name", "") if isinstance(listing, dict) else "",
                "position": listing.get("position", "") if isinstance(listing, dict) else "",
                "affiliate_url": listing.get("affiliate_link", "") if isinstance(listing, dict) else "",
            })

        product_dict = {
            "item_id": prod[0],
            "product_name": prod[1] or "",
            "brand_name": prod[2] or "",
            "affiliate_url": prod[3] or "",
        } if prod else {"item_id": item_id, "product_name": "", "brand_name": "", "affiliate_url": ""}

        return {
            "product": product_dict,
            "pages": pages,
            "source": "products" if prod else "page_ai_extracts",
        }
