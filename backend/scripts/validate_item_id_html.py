#!/usr/bin/env python3
"""
Validate HTML structure: check for data-ecom-product and itemId.

Usage:
  cd backend
  python scripts/validate_item_id_html.py
  python scripts/validate_item_id_html.py --url "https://www.forbes.com/advisor/l/best-credit-cards/"

Fetches HTML from S3 and reports:
- Count of [data-ecom-product] elements
- Sample of itemId values found
"""
import argparse
import json
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from bs4 import BeautifulSoup

from app.utils.s3_utils import fetch_html_from_s3
from app.utils.item_id_extract import extract_all_products_from_html


DEFAULT_SAMPLE_URLS = [
    "https://www.forbes.com/health/l/calisthenics-apps-geo/",
    "https://www.forbes.com/advisor/l/large-business-loan-lenders/?check=b",
    "https://www.expertise.com/l/best-travel-insurance",
    "https://www.forbes.com/advisor/l/best-cash-back-credit-cards-v2/",
]


ID_ATTRS_CHECK = [
    "data-ecom-product",
    "data-product-id",
    "data-item-id",
    "data-itemid",
    "data-productid",
]


def analyze_html(html: str, url: str) -> dict:
    if not html:
        return {"url": url, "error": "No HTML"}

    soup = BeautifulSoup(html, "lxml")
    elements = soup.select("[data-ecom-product]")

    samples = []
    for el in elements[:20]:
        raw = el.get("data-ecom-product")
        if not raw:
            continue
        try:
            obj = json.loads(raw)
            item_id = obj.get("itemId", "")
            item_name = obj.get("itemName", "")
            samples.append({"itemId": item_id, "itemName": (item_name or "")[:50]})
        except json.JSONDecodeError:
            samples.append({"error": "Invalid JSON"})

    # Count elements with any known ID attribute
    other_attrs = {}
    for attr in ID_ATTRS_CHECK:
        if attr == "data-ecom-product":
            continue
        count = len(soup.select(f"[{attr}]"))
        if count > 0:
            other_attrs[attr] = count

    return {
        "url": url,
        "element_count": len(elements),
        "with_item_id": sum(1 for s in samples if s.get("itemId")),
        "samples": samples[:5],
        "other_id_attrs": other_attrs,
    }


def main() -> None:
    p = argparse.ArgumentParser(description="Validate product ID structure in HTML")
    p.add_argument("--url", action="append", help="URL to check (can repeat)")
    p.add_argument("--file", action="append", help="Local HTML file path (can repeat)")
    args = p.parse_args()

    print("\n" + "=" * 80)
    print(" ITEM_ID HTML VALIDATION")
    print("=" * 80)

    # Check local files first
    if args.file:
        print("Source: Local files\n")
        for filepath in args.file:
            path = Path(filepath)
            if not path.exists():
                print(f"  Skip {filepath} (not found)")
                continue
            html = path.read_text(encoding="utf-8", errors="replace")
            result = analyze_html(html, str(path))
            print(f"File: {path.name}")
            print(f"  Elements with data-ecom-product: {result.get('element_count', 0)}")
            print(f"  With non-empty itemId: {result.get('with_item_id', 0)}")
            if result.get("samples"):
                print("  Samples:")
                for s in result["samples"][:3]:
                    print(f"    - itemId={s.get('itemId', '')!r} itemName={s.get('itemName', '')!r}")
            if result.get("other_id_attrs"):
                print("  Other ID attrs found:", result["other_id_attrs"])
            # Show product catalog from full HTML scan
            catalog = extract_all_products_from_html(html)
            if catalog:
                print(f"  Product catalog (full scan): {len(catalog)} entities")
                for i, p in enumerate(catalog[:5], 1):
                    print(f"    {i}. item_id={p.get('item_id')!r} brand={p.get('item_brand')!r} name={p.get('item_name')!r}")
            print()

    urls = args.url or ([] if args.file else DEFAULT_SAMPLE_URLS)
    if urls:
        print("Source: S3\n")
        for url in urls:
            html, _ = fetch_html_from_s3(url)
            result = analyze_html(html or "", url)
            print(f"URL: {url[:70]}...")
            print(f"  Elements with data-ecom-product: {result.get('element_count', 0)}")
            print(f"  With non-empty itemId: {result.get('with_item_id', 0)}")
            if result.get("samples"):
                print("  Samples:")
                for s in result["samples"][:3]:
                    print(f"    - itemId={s.get('itemId', '')!r} itemName={s.get('itemName', '')!r}")
            if result.get("other_id_attrs"):
                print("  Other ID attrs found:", result["other_id_attrs"])
            catalog = extract_all_products_from_html(html or "")
            if catalog:
                print(f"  Product catalog (full scan): {len(catalog)} entities")
                for i, p in enumerate(catalog[:5], 1):
                    print(f"    {i}. item_id={p.get('item_id')!r} brand={p.get('item_brand')!r} name={p.get('item_name')!r}")
            if result.get("error"):
                print(f"  Error: {result['error']}")
            print()


if __name__ == "__main__":
    main()
