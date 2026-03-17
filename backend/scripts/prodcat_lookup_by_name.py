#!/usr/bin/env python3
"""
Look up product ID (productIdentifier) from product name using Product Catalog API.

Usage:
    python scripts/prodcat_lookup_by_name.py "Better Help"
    python scripts/prodcat_lookup_by_name.py "Noom" --publisher forbes-health
    python scripts/prodcat_lookup_by_name.py "Ozempic" --limit 5

Requires: PROD_CAT in .env
"""
import os
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv
for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break

import argparse
import requests

PRODCAT_URL = "https://product-catalog-api.staging.pcat.mktp-platform.com/graphql"


def lookup_product_id(
    product_name: str,
    publisher: str | None = None,
    sub_vertical: str | None = None,
    limit: int = 10,
) -> list[dict]:
    """Search Product Catalog by product name. Returns list of {productIdentifier, name, internalName, ...}."""
    key = os.getenv("PROD_CAT")
    if not key:
        raise ValueError("PROD_CAT not set in .env")

    args = [f'internalProductNameIncludesInsensitive: "{product_name}"', f"limit: {limit}"]
    if publisher:
        args.append(f'publisherIdentifier: "{publisher}"')
    if sub_vertical:
        args.append(f'subVerticalIdentifier: "{sub_vertical}"')
    args_str = ", ".join(args)

    query = f"""
    query SearchByName {{
      activeProductsSearch({args_str}) {{
        productIdentifier
        name
        internalName
        subVerticalIdentifier
        brandIdentifier
      }}
    }}
    """
    resp = requests.post(
        PRODCAT_URL,
        json={"query": query},
        headers={"Content-Type": "application/json", "Authorization": key},
        timeout=60,
    )
    resp.raise_for_status()
    data = resp.json()
    if "errors" in data:
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data.get("data", {}).get("activeProductsSearch", [])


def main():
    parser = argparse.ArgumentParser(description="Look up product ID from product name via Product Catalog API")
    parser.add_argument("name", help="Product name (or partial name) to search")
    parser.add_argument("--publisher", help="Publisher filter (e.g. forbes-health, forbes-advisor)")
    parser.add_argument("--sub-vertical", help="Sub-vertical filter (e.g. WeightLoss, CreditCard)")
    parser.add_argument("--limit", type=int, default=10, help="Max results (default 10)")
    args = parser.parse_args()

    try:
        results = lookup_product_id(
            args.name,
            publisher=args.publisher,
            sub_vertical=args.sub_vertical,
            limit=args.limit,
        )
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)

    if not results:
        print(f"No products found for '{args.name}'")
        return

    print(f"Found {len(results)} product(s) for '{args.name}':\n")
    for r in results:
        pid = r.get("productIdentifier", "")
        name = r.get("name", "")
        internal = r.get("internalName", "")
        sub = r.get("subVerticalIdentifier", "")
        brand = r.get("brandIdentifier", "")
        print(f"  productIdentifier: {pid}")
        print(f"  name: {name}")
        print(f"  internalName: {internal}")
        print(f"  subVertical: {sub} | brand: {brand}")
        print()


if __name__ == "__main__":
    main()
