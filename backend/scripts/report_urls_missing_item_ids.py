#!/usr/bin/env python3
"""
Report URLs in page_ai_extracts that have listings/promos WITHOUT item_id.

Reads from DB only (no HTML) - summarizes current state after any backfill.

Usage:
  cd backend
  python scripts/report_urls_missing_item_ids.py
"""
import argparse
import json
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session


def main() -> None:
    p = argparse.ArgumentParser(description="Report URLs with listings missing item_id")
    p.add_argument("--limit", type=int, default=None, help="Max URLs to check")
    args = p.parse_args()

    def _parse_data(raw):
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

    with get_session() as session:
        from sqlalchemy import text
        stmt = text("""
            SELECT e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM page_ai_extracts
                GROUP BY page_id
            ) t ON e.page_id = t.page_id AND e.id = t.max_id
            ORDER BY e.url
        """)
        rows = session.execute(stmt).fetchall()

    urls_data = [(r[0], _parse_data(r[1])) for r in rows if r[0]]
    if args.limit:
        urls_data = urls_data[: args.limit]

    missing_rows = []
    total_urls = len(urls_data)
    urls_with_missing = 0
    total_listings_all = 0
    total_with_id_all = 0

    for url, data in urls_data:
        listings = data.get("listings", []) or []
        promos = data.get("other_promotions", []) or []
        items = [(li, "listing") for li in listings] + [(p, "promo") for p in promos]
        total = len(items)
        with_id = sum(1 for li, _ in items if (li.get("item_id") or "").strip())
        without_id = total - with_id

        total_listings_all += total
        total_with_id_all += with_id

        if without_id > 0:
            urls_with_missing += 1
            pct_missing = round(100 * without_id / total, 1) if total else 0
            missing_rows.append({
                "url": url,
                "total_listings": total,
                "with_item_id": with_id,
                "without_item_id": without_id,
                "pct_missing": pct_missing,
            })

    total_without_id_all = total_listings_all - total_with_id_all
    pct_missing_overall = round(100 * total_without_id_all / total_listings_all, 1) if total_listings_all else 0

    print("=" * 80)
    print(" URLS WITH MISSING ITEM_IDs")
    print("=" * 80)
    print(f"  Total URLs in page_ai_extracts: {total_urls}")
    print(f"  URLs with at least 1 listing/promo missing item_id: {urls_with_missing}")
    print("")
    print("  OVERALL (all URLs combined):")
    print(f"    Total listings/promos:        {total_listings_all}")
    print(f"    With item_id:                  {total_with_id_all} ({round(100*total_with_id_all/total_listings_all,1)}%)" if total_listings_all else "    With item_id:                  0")
    print(f"    Missing item_id:               {total_without_id_all} ({pct_missing_overall}%)" if total_listings_all else "    Missing item_id:               0")
    print("=" * 80)

    if missing_rows:
        worst = sorted(missing_rows, key=lambda r: (r.get("pct_missing", 0), r["without_item_id"]), reverse=True)[:5]
        print("\nWorst 5 URLs (by pct missing):")
        for r in worst:
            print(f"  {r['without_item_id']}/{r['total_listings']} ({r.get('pct_missing',0)}%) | {r['url'][:60]}...")
    else:
        print("\nAll listings have item_id.")


if __name__ == "__main__":
    main()
