#!/usr/bin/env python3
"""Debug why a page's listings might not have item_id matched."""
import json
import sys
from pathlib import Path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
from sqlalchemy import text

def main():
    page_id = sys.argv[1] if len(sys.argv) > 1 else "unified_002250"
    with get_session() as session:
        inv = session.execute(text("""
            SELECT page_id, url FROM pages_sem_inventory WHERE page_id = :pid LIMIT 1
        """), {"pid": page_id}).fetchone()
        if inv:
            print(f"Inventory: page_id={inv[0]}, url={inv[1]}")
        row = session.execute(text("""
            SELECT e.id, e.page_id, e.url, e.data
            FROM page_ai_extracts e
            WHERE e.page_id = :pid
            ORDER BY e.id DESC
            LIMIT 1
        """), {"pid": page_id}).fetchone()
        if not row and inv:
            url = (inv[1] or "").strip()
            if url:
                row = session.execute(text("""
                    SELECT e.id, e.page_id, e.url, e.data
                    FROM page_ai_extracts e
                    WHERE e.url = :url OR e.url = :url_slash
                    ORDER BY e.id DESC
                    LIMIT 1
                """), {"url": url.rstrip("/"), "url_slash": url.rstrip("/") + "/"}).fetchone()
    if not row:
        print(f"No extract found for page_id={page_id}")
        return
    ext_id, pid, url, data = row[0], row[1], row[2], row[3]
    if isinstance(data, str):
        data = json.loads(data) if data else {}
    listings = data.get("listings") or []
    promos = data.get("other_promotions") or []
    print(f"Page: {page_id}")
    print(f"URL: {url}")
    print(f"Listings: {len(listings)}, Promos: {len(promos)}")
    print()
    for i, li in enumerate(listings + promos):
        item_id = (li.get("item_id") or "").strip()
        aff = (li.get("affiliate_link") or "").strip()
        name = (li.get("product_name") or li.get("product_offer_name") or "").strip()
        print(f"  [{i+1}] item_id={item_id or '(MISSING)'}")
        print(f"      product_name: {name[:60] if name else '(empty)'}")
        print(f"      affiliate_link: {aff[:80] if aff else '(empty)'}...")
        print()

if __name__ == "__main__":
    main()
