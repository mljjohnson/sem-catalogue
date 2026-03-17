#!/usr/bin/env python3
"""
Extract Product Catalog API data by vertical and export to Excel.

Fetches:
1. activeSubVerticals - all product categories
2. activeProductsSearch - all products for a vertical (or all verticals)
3. Optional: full product details per product (urls, ratings, etc.) via product-type queries

Usage (from backend/):
    python scripts/export_prodcat_to_excel.py
    python scripts/export_prodcat_to_excel.py --vertical WeightLoss
    python scripts/export_prodcat_to_excel.py --vertical WeightLoss --publisher forbes-health
    python scripts/export_prodcat_to_excel.py --vertical WeightLoss --full
    python scripts/export_prodcat_to_excel.py --subverticals-only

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
import pandas as pd

PRODCAT_URL_STAGING = "https://product-catalog-api.staging.pcat.mktp-platform.com/graphql"
PRODCAT_URL_PRODUCTION = "https://product-catalog-api.production.pcat.mktp-platform.com/graphql"

PUBLISHERS = [
    "forbes-health",
    "forbes-advisor",
    "forbes-home",
    "forbes-vetted",
    "expertise",
    "dream-advisor",
    "mnet-forbes-advisor",
    "mnet-forbes-health",
]


def _graphql(query: str, variables: dict | None = None, api_key: str | None = None, base_url: str | None = None) -> dict:
    """Execute GraphQL query against Product Catalog API."""
    key = api_key or os.getenv("PROD_CAT")
    if not key:
        raise ValueError("PROD_CAT not set in .env")
    url = base_url or PRODCAT_URL_STAGING
    headers = {"Content-Type": "application/json", "Authorization": key}
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    resp = requests.post(url, json=payload, headers=headers, timeout=60)
    resp.raise_for_status()
    data = resp.json()
    if "errors" in data:
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data.get("data", {})


def fetch_subverticals(api_key: str | None = None, base_url: str | None = None) -> list[dict]:
    """Fetch all subverticals (product categories)."""
    query = """
    query ActiveSubVerticals {
      activeSubVerticals {
        name
        identifier
      }
    }
    """
    data = _graphql(query, api_key=api_key, base_url=base_url)
    return data.get("activeSubVerticals", [])


def fetch_products_search(
    sub_vertical: str | None = None,
    publisher: str | None = None,
    limit: int = 500,
    api_key: str | None = None,
    base_url: str | None = None,
) -> list[dict]:
    """Fetch products via activeProductsSearch. Returns list view (not full details)."""
    # Build query with optional filters
    args = []
    if publisher:
        args.append(f'publisherIdentifier: "{publisher}"')
    if sub_vertical:
        args.append(f'subVerticalIdentifier: "{sub_vertical}"')
    args.append(f"limit: {limit}")
    args_str = ", ".join(args)

    query = f"""
    query ActiveProductsSearch {{
      activeProductsSearch({args_str}) {{
        name
        internalName
        productIdentifier
        subVerticalIdentifier
        brandIdentifier
        promotions {{
          promotionIdentifier
          promotionName
          publisherIdentifier
        }}
      }}
    }}
    """
    data = _graphql(query, api_key=api_key, base_url=base_url)
    return data.get("activeProductsSearch", [])


def _subvertical_to_query_name(identifier: str) -> str:
    """Map subVerticalIdentifier to product query name. E.g. WeightLoss -> activeWeightLossProduct."""
    if not identifier:
        return ""
    # identifier is PascalCase: WeightLoss, CreditCard -> activeWeightLossProduct, activeCreditCardProduct
    return f"active{identifier}Product"


def fetch_product_full(
    product_identifier: str,
    sub_vertical: str,
    publisher: str | None,
    api_key: str | None = None,
    base_url: str | None = None,
) -> dict | None:
    """Fetch full product details via product-type-specific query."""
    query_name = _subvertical_to_query_name(sub_vertical)
    if not query_name:
        return None

    args = [f'productIdentifier: "{product_identifier}"']
    if publisher:
        args.append(f'publisherIdentifier: "{publisher}"')
    args.append("semAvailable: null")
    args_str = ", ".join(args)

    # Request all useful fields
    query = f"""
    query ProductFull {{
      {query_name}({args_str}) {{
        productIdentifier
        displayTitle
        brandName
        internalBrandName
        brandIdentifier
        verticalName
        subVerticalName
        productSubTypeName
        urls {{
          url
          urlType
          affiliate
          publisherIdentifier
        }}
        defaultRating {{
          numericalValue
          textValue
          rangeMax
        }}
        ratingOverrides {{
          ratingType
          numericalValue
          textValue
          rangeMax
          publisherIdentifier
        }}
        displayTitleOverrides {{
          title
          titleType
        }}
        extraDetailsField {{
          value
          label
        }}
        lastUpdatedDate
      }}
    }}
    """
    try:
        data = _graphql(query, api_key=api_key, base_url=base_url)
        return data.get(query_name)
    except Exception:
        return None


def flatten_product_for_excel(p: dict, full: dict | None = None) -> dict:
    """Flatten product + optional full details into a single row for Excel."""
    row = {
        "productIdentifier": p.get("productIdentifier", ""),
        "name": p.get("name", ""),
        "internalName": p.get("internalName", ""),
        "subVerticalIdentifier": p.get("subVerticalIdentifier", ""),
        "brandIdentifier": p.get("brandIdentifier", ""),
    }
    if full:
        row["displayTitle"] = full.get("displayTitle", "")
        row["brandName"] = full.get("brandName", "")
        row["verticalName"] = full.get("verticalName", "")
        row["subVerticalName"] = full.get("subVerticalName", "")
        row["productSubTypeName"] = full.get("productSubTypeName", "")
        row["lastUpdatedDate"] = full.get("lastUpdatedDate", "")
        # Flatten rating
        dr = full.get("defaultRating") or {}
        row["rating_value"] = dr.get("numericalValue")
        row["rating_text"] = dr.get("textValue", "")
        row["rating_rangeMax"] = dr.get("rangeMax")
        # URLs - take first SEM or GENERIC
        urls = full.get("urls") or []
        sem_urls = [u for u in urls if (u.get("urlType") or "").upper().find("SEM") >= 0]
        row["affiliate_url"] = (sem_urls[0].get("url") if sem_urls else (urls[0].get("url") if urls else "")) or ""
        row["url_types"] = "|".join(u.get("urlType", "") for u in urls)
    return row


def main():
    parser = argparse.ArgumentParser(description="Export Product Catalog data to Excel")
    parser.add_argument("--vertical", "--subvertical", dest="vertical", help="Subvertical identifier (e.g. WeightLoss)")
    parser.add_argument("--publisher", help="Publisher (e.g. forbes-health). Omit for all publishers.")
    parser.add_argument("--full", action="store_true", help="Fetch full details for each product (slower)")
    parser.add_argument("--subverticals-only", action="store_true", help="Only export subverticals list")
    parser.add_argument("--limit", type=int, default=500, help="Max products per search (default 500)")
    parser.add_argument("--api-key", help="Override PROD_CAT from env")
    parser.add_argument("--production", action="store_true", help="Use production API URL")
    parser.add_argument("--out", help="Output Excel path")
    args = parser.parse_args()

    api_key = args.api_key or os.getenv("PROD_CAT")
    if not api_key:
        print("[X] PROD_CAT not set in .env")
        sys.exit(1)

    base_url = PRODCAT_URL_PRODUCTION if args.production else PRODCAT_URL_STAGING
    print(f"Using API: {base_url}")

    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.subverticals_only:
        print("Fetching subverticals...")
        subs = fetch_subverticals(api_key=api_key, base_url=base_url)
        df = pd.DataFrame(subs)
        out_path = out_dir / "prodcat_subverticals.xlsx"
        if args.out:
            out_path = Path(args.out)
        df.to_excel(out_path, index=False, sheet_name="Subverticals")
        print(f"Exported {len(df)} subverticals to {out_path}")
        return

    # Get subverticals first
    subverticals = fetch_subverticals(api_key=api_key, base_url=base_url)
    print(f"Found {len(subverticals)} subverticals: {[s.get('identifier') for s in subverticals]}")

    verticals_to_fetch = [args.vertical] if args.vertical else [s.get("identifier") for s in subverticals if s.get("identifier")]

    all_rows = []
    for v in verticals_to_fetch:
        if not v:
            continue
        print(f"Fetching products for vertical: {v}...")
        products = fetch_products_search(
            sub_vertical=v,
            publisher=args.publisher,
            limit=args.limit,
            api_key=api_key,
            base_url=base_url,
        )
        print(f"  Got {len(products)} products")
        for i, p in enumerate(products):
            full = None
            if args.full:
                full = fetch_product_full(p.get("productIdentifier", ""), v, args.publisher, api_key=api_key, base_url=base_url)
                if (i + 1) % 20 == 0:
                    print(f"  Fetched full details: {i + 1}/{len(products)}")
            row = flatten_product_for_excel(p, full)
            row["_vertical"] = v
            all_rows.append(row)

    if not all_rows:
        print("No products to export.")
        sys.exit(0)

    df = pd.DataFrame(all_rows)
    suffix = args.vertical or "all"
    out_path = out_dir / f"prodcat_{suffix}.xlsx"
    if args.out:
        out_path = Path(args.out)

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        df.to_excel(writer, index=False, sheet_name="Products")
        ws = writer.sheets["Products"]
        from openpyxl.utils import get_column_letter
        for idx, col in enumerate(df.columns, start=1):
            max_len = max(df[col].astype(str).map(len).max(), len(str(col)))
            ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 50)

    print(f"\nExported {len(df)} products to {out_path}")
    print(f"Columns: {list(df.columns)}")


if __name__ == "__main__":
    main()
