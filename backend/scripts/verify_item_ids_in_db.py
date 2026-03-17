#!/usr/bin/env python3
"""Quick verification: count item_ids in page_ai_extracts and sample a few."""
import json
import sys
from pathlib import Path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
from sqlalchemy import text

def _parse_data(raw):
    if raw is None: return {}
    if isinstance(raw, dict): return raw
    if isinstance(raw, str):
        try: return json.loads(raw)
        except Exception: return {}
    return {}

def main():
    with get_session() as session:
        # Count extracts with at least one item_id in listings or other_promotions
        r = session.execute(text("""
            SELECT COUNT(*) FROM page_ai_extracts e
            INNER JOIN (SELECT page_id, MAX(id) as max_id FROM page_ai_extracts GROUP BY page_id) t
                ON e.page_id = t.page_id AND e.id = t.max_id
            WHERE JSON_LENGTH(JSON_EXTRACT(e.data, '$.listings')) > 0
               OR JSON_LENGTH(JSON_EXTRACT(e.data, '$.other_promotions')) > 0
        """)).scalar()
        total_with_listings = r or 0

        # Sample: get a few extracts and count item_ids
        rows = session.execute(text("""
            SELECT e.id, e.page_id, e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (SELECT page_id, MAX(id) as max_id FROM page_ai_extracts GROUP BY page_id) t
                ON e.page_id = t.page_id AND e.id = t.max_id
            LIMIT 5
        """)).fetchall()

    print("Verification: item_ids in page_ai_extracts")
    print("=" * 60)
    print(f"Extracts with listings/promos: {total_with_listings}")
    print("\nSample extracts (first 5):")
    for r in rows:
        ext_id, page_id, url, data = r[0], r[1], r[2], _parse_data(r[3])
        listings = data.get("listings") or []
        promos = data.get("other_promotions") or []
        with_id = sum(1 for li in listings + promos if (li.get("item_id") or "").strip())
        total = len(listings) + len(promos)
        print(f"  id={ext_id} page_id={page_id[:20]}... | {with_id}/{total} have item_id | {url[:50]}...")

if __name__ == "__main__":
    main()
