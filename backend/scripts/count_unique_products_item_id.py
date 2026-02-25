#!/usr/bin/env python3
"""
Count unique products and item_id coverage across the entire database.

Checks ALL JSON arrays/keys in page_ai_extracts.data (listings, other_promotions, and any other arrays).
Also includes: products table, page_products, pages_sem_inventory.product_list.

Usage:
  cd backend
  python scripts/count_unique_products_item_id.py
"""
import json
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
import sys
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session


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


def _parse_json_list(raw):
    if raw is None:
        return []
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, list) else []
        except (json.JSONDecodeError, TypeError):
            return []
    return []


def _product_key(obj: dict, source: str) -> str | None:
    """Get a unique key for a product. Returns None if not a valid product."""
    if not isinstance(obj, dict):
        return None
    # item_id is the canonical identifier when present
    item_id = (obj.get("item_id") or "").strip()
    if item_id:
        return f"item_id:{item_id}"
    # Fallback: product_name + brand_name (listings) or description (other_promotions)
    pname = (obj.get("product_name") or obj.get("product_offer_name") or "").strip()
    brand = (obj.get("brand_name") or "").strip()
    desc = (obj.get("description") or "").strip()
    if pname or brand:
        return f"name:{brand}|{pname}" if (brand or pname) else None
    if desc and source == "other_promotions":
        return f"desc:{desc[:80]}"
    return None


def main() -> None:
    with get_session() as session:
        from sqlalchemy import text

        # 1. page_ai_extracts - latest per page_id, check ALL keys in data
        stmt = text("""
            SELECT e.page_id, e.url, e.data
            FROM page_ai_extracts e
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM page_ai_extracts
                GROUP BY page_id
            ) t ON e.page_id = t.page_id AND e.id = t.max_id
        """)
        rows = session.execute(stmt).fetchall()

    # Collect all product occurrences from page_ai_extracts
    product_stats = {}  # key -> {"with_item_id": int, "without_item_id": int, "sources": set}
    total_occurrences = 0
    total_with_item_id = 0
    arrays_checked = set()

    for page_id, url, raw_data in rows:
        data = _parse_data(raw_data)
        if not data:
            continue

        # Iterate ALL top-level keys - don't miss any array
        for key, val in data.items():
            if not isinstance(val, list):
                continue
            arrays_checked.add(key)
            for idx, item in enumerate(val):
                if not isinstance(item, dict):
                    continue
                source = f"{key}[{idx}]"
                key_str = _product_key(item, key)
                if key_str is None:
                    continue

                has_item_id = bool((item.get("item_id") or "").strip())
                total_occurrences += 1
                if has_item_id:
                    total_with_item_id += 1

                if key_str not in product_stats:
                    product_stats[key_str] = {"with_item_id": 0, "without_item_id": 0, "sources": set()}
                if has_item_id:
                    product_stats[key_str]["with_item_id"] += 1
                else:
                    product_stats[key_str]["without_item_id"] += 1
                product_stats[key_str]["sources"].add(key)

    # 2. products table - all have item_id (if table exists)
    try:
        with get_session() as session:
            from sqlalchemy import text
            prod_rows = session.execute(text("SELECT item_id, product_name, brand_name FROM products")).fetchall()
        for item_id, pname, brand in prod_rows:
            key = f"item_id:{item_id}"
            if key not in product_stats:
                product_stats[key] = {"with_item_id": 0, "without_item_id": 0, "sources": set()}
            product_stats[key]["with_item_id"] += 1
            product_stats[key]["sources"].add("products")
            total_occurrences += 1
            total_with_item_id += 1
    except Exception as e:
        print(f"  [Skip] products table: {e}")

    # 3. page_products - has product_name, item_id (nullable, if column exists)
    try:
        with get_session() as session:
            from sqlalchemy import text
            pp_rows = session.execute(text("SELECT product_name, item_id FROM page_products")).fetchall()
        for pname, item_id in pp_rows:
            pname = (pname or "").strip()
            item_id = (item_id or "").strip() if item_id else ""
            key = f"item_id:{item_id}" if item_id else f"name:|{pname}"
            if key not in product_stats:
                product_stats[key] = {"with_item_id": 0, "without_item_id": 0, "sources": set()}
            if item_id:
                product_stats[key]["with_item_id"] += 1
                total_with_item_id += 1
            else:
                product_stats[key]["without_item_id"] += 1
            product_stats[key]["sources"].add("page_products")
            total_occurrences += 1
    except Exception as e:
        print(f"  [Skip] page_products (item_id may not exist): {e}")

    # 4. pages_sem_inventory.product_list - array of product name strings (no item_id here)
    try:
        with get_session() as session:
            from sqlalchemy import text
            inv_rows = session.execute(text("SELECT product_list FROM pages_sem_inventory")).fetchall()
        for (plist,) in inv_rows:
            plist = _parse_json_list(plist)
            for p in plist:
                pname = str(p).strip() if p is not None else ""
                if not pname:
                    continue
                key = f"name:|{pname}"
                if key not in product_stats:
                    product_stats[key] = {"with_item_id": 0, "without_item_id": 0, "sources": set()}
                product_stats[key]["without_item_id"] += 1
                product_stats[key]["sources"].add("pages_sem_inventory.product_list")
                total_occurrences += 1
    except Exception as e:
        print(f"  [Skip] pages_sem_inventory: {e}")

    # Summary
    unique_products = len(product_stats)
    with_id = sum(1 for s in product_stats.values() if s["with_item_id"] > 0)
    without_id_only = sum(1 for s in product_stats.values() if s["with_item_id"] == 0)

    print("=" * 80)
    print(" UNIQUE PRODUCTS & ITEM_ID COVERAGE")
    print("=" * 80)
    print(f"\n  Arrays/keys checked in page_ai_extracts.data: {sorted(arrays_checked)}")
    print(f"\n  Total product occurrences:     {total_occurrences:,}")
    print(f"  Occurrences with item_id:     {total_with_item_id:,} ({100*total_with_item_id/total_occurrences:.1f}%)" if total_occurrences else "  Occurrences with item_id:     0")
    print(f"\n  Unique products (by key):     {unique_products:,}")
    print(f"  Unique products WITH item_id:  {with_id:,} (at least 1 occurrence has item_id)")
    print(f"  Unique products WITHOUT item_id: {without_id_only:,} (no occurrence has item_id)")
    print("=" * 80)

    # Per-product breakdown (sample)
    with_item_id_products = [(k, v) for k, v in product_stats.items() if v["with_item_id"] > 0]
    without_item_id_products = [(k, v) for k, v in product_stats.items() if v["with_item_id"] == 0]

    print(f"\n  Sample products WITH item_id (first 10):")
    for k, v in sorted(with_item_id_products, key=lambda x: -x[1]["with_item_id"])[:10]:
        total_p = v["with_item_id"] + v["without_item_id"]
        print(f"    {k[:60]:60} | with_id={v['with_item_id']}, without={v['without_item_id']} | sources: {v['sources']}")

    print(f"\n  Sample products WITHOUT item_id (first 10):")
    for k, v in sorted(without_item_id_products, key=lambda x: -x[1]["without_item_id"])[:10]:
        print(f"    {k[:60]:60} | count={v['without_item_id']} | sources: {v['sources']}")


if __name__ == "__main__":
    main()
