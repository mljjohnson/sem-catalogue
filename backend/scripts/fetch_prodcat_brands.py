#!/usr/bin/env python3
"""
Fetch product_id / product_name / brand_name from the Product Catalogue API.

Calls the Product Catalogue GraphQL once for all brands (id -> name lookup),
then once per subvertical for active products, joins them, and writes:
    backend/data/exports/prodcat_id_name_brand.csv

Optionally upserts the rows into the local `products` table with --save.

Usage (from backend/):
    python scripts/fetch_prodcat_brands.py
    python scripts/fetch_prodcat_brands.py --production
    python scripts/fetch_prodcat_brands.py --production --save
    python scripts/fetch_prodcat_brands.py --vertical WeightLoss

Requires: PROD_CAT in .env
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from datetime import datetime
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv
for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break

import requests

# Reuse the canonical subvertical list from the existing exporter
from scripts.export_prodcat_full import (  # noqa: E402
    SUBVERTICALS_CANONICAL,
    PRODCAT_URL_STAGING,
    PRODCAT_URL_PRODUCTION,
)


def _graphql(query: str, api_key: str, base_url: str, variables: dict | None = None) -> dict:
    headers = {"Content-Type": "application/json", "Authorization": api_key}
    payload: dict = {"query": query}
    if variables:
        payload["variables"] = variables
    resp = requests.post(base_url, json=payload, headers=headers, timeout=120)
    resp.raise_for_status()
    data = resp.json()
    if "errors" in data:
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data.get("data", {})


def fetch_brand_lookup(api_key: str, base_url: str, limit: int = 10000) -> dict[str, str]:
    """Return {brandIdentifier: brand_name} for all active brands."""
    query = f"""
    query {{
      activeBrandsSearch(limit: {limit}) {{
        identifier
        name
        internalName
      }}
    }}
    """
    rows = _graphql(query, api_key, base_url).get("activeBrandsSearch", []) or []
    lookup: dict[str, str] = {}
    for b in rows:
        bid = (b.get("identifier") or "").strip()
        name = (b.get("name") or b.get("internalName") or "").strip()
        if bid:
            lookup[bid] = name
    return lookup


def fetch_products(sub_vertical: str, api_key: str, base_url: str, limit: int = 10000) -> list[dict]:
    query = f"""
    query {{
      activeProductsSearch(limit: {limit}, subVerticalIdentifier: "{sub_vertical}") {{
        productIdentifier
        name
        internalName
        subVerticalIdentifier
        brandIdentifier
      }}
    }}
    """
    return _graphql(query, api_key, base_url).get("activeProductsSearch", []) or []


def upsert_products_table(rows: list[dict]) -> int:
    """Upsert (item_id, product_name, brand_name) into the local `products` table."""
    from app.models.db import get_session
    from sqlalchemy import text

    inserted = 0
    with get_session() as session:
        # Make sure table exists (the model creates it on app startup; here we rely on it being present).
        for r in rows:
            item_id = (r.get("product_id") or "").strip()
            if not item_id:
                continue
            session.execute(
                text(
                    """
                    INSERT INTO products (item_id, product_name, brand_name, updated_at)
                    VALUES (:item_id, :product_name, :brand_name, :updated_at)
                    ON DUPLICATE KEY UPDATE
                        product_name = VALUES(product_name),
                        brand_name   = VALUES(brand_name),
                        updated_at   = VALUES(updated_at)
                    """
                ),
                {
                    "item_id": item_id,
                    "product_name": r.get("product_name") or "",
                    "brand_name": r.get("brand_name") or "",
                    "updated_at": datetime.utcnow(),
                },
            )
            inserted += 1
        session.commit()
    return inserted


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch product_id, product_name, brand_name from Product Catalogue")
    parser.add_argument("--vertical", help="Limit to a single subvertical identifier (e.g. WeightLoss). Default: all")
    parser.add_argument("--production", action="store_true", help="Use production API (default: staging)")
    parser.add_argument("--limit", type=int, default=10000, help="Max products per subvertical (default 10000)")
    parser.add_argument("--save", action="store_true", help="Also upsert into the local products table (MySQL)")
    parser.add_argument("--out", help="Output CSV path")
    args = parser.parse_args()

    api_key = os.getenv("PROD_CAT")
    if not api_key:
        print("[X] PROD_CAT not set in .env")
        sys.exit(1)

    base_url = PRODCAT_URL_PRODUCTION if args.production else PRODCAT_URL_STAGING
    print(f"API: {base_url}")

    print("Fetching brand lookup (id -> name)...")
    brand_lookup = fetch_brand_lookup(api_key, base_url)
    print(f"  {len(brand_lookup)} brands")

    if args.vertical:
        subverticals = [args.vertical]
    else:
        subverticals = [s["identifier"] for s in SUBVERTICALS_CANONICAL if s.get("identifier")]
    print(f"Fetching products across {len(subverticals)} subvertical(s)...")

    rows: list[dict] = []
    seen: set[str] = set()
    for i, sv in enumerate(subverticals, 1):
        try:
            prods = fetch_products(sv, api_key, base_url, limit=args.limit)
        except Exception as e:
            print(f"  [{i}/{len(subverticals)}] {sv}: ERROR {e}")
            continue
        for p in prods:
            pid = (p.get("productIdentifier") or "").strip()
            if not pid or pid in seen:
                continue
            seen.add(pid)
            brand_id = (p.get("brandIdentifier") or "").strip()
            rows.append(
                {
                    "product_id": pid,
                    "product_name": (p.get("name") or p.get("internalName") or "").strip(),
                    "brand_id": brand_id,
                    "brand_name": brand_lookup.get(brand_id, ""),
                    "subvertical": (p.get("subVerticalIdentifier") or "").strip(),
                }
            )
        print(f"  [{i}/{len(subverticals)}] {sv}: {len(prods)} products (running total: {len(rows)})")
        # mild throttle
        time.sleep(0.05)

    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.out) if args.out else out_dir / "prodcat_id_name_brand.csv"

    with open(out_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["product_id", "product_name", "brand_id", "brand_name", "subvertical"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"\nWrote {len(rows)} rows to {out_path}")

    missing_brand = sum(1 for r in rows if not r["brand_name"])
    if missing_brand:
        print(f"  [Warn] {missing_brand} rows missing brand_name (brandIdentifier not in brand lookup)")

    if args.save:
        print("\nUpserting into local `products` table...")
        n = upsert_products_table(rows)
        print(f"  Upserted {n} rows")


if __name__ == "__main__":
    main()
