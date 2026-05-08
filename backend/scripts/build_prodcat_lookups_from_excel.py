#!/usr/bin/env python3
"""
Build CSV lookups from a Product Catalogue Excel export.

Reads every sheet in the workbook (one per subvertical), and writes:
  1. prodcat_brand_lookup.csv     — one row per product:
       product_id, product_name, brand_name, brand_id, vertical, subvertical
  2. prodcat_affiliate_lookup.csv — one row per (product, URL):
       product_id, brand_name, publisher, affiliate_network, url_type, url, tid_prefix

These are reference CSVs only — nothing is written to the database.

Usage (from backend/):
  python scripts/build_prodcat_lookups_from_excel.py ../prodcat_products_03022025.xlsx
  python scripts/build_prodcat_lookups_from_excel.py path/to/file.xlsx --out-dir data/exports
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

import pandas as pd


PRODUCT_COLS = {
    "product_id": "productIdentifier",
    "product_name": "name",
    "brand_id": "brandIdentifier",
    "brand_name": "brandName",
    "vertical": "verticalName",
    "subvertical": "subVerticalName",
}

URL_COLS = {
    "publisher": "urls - publisherIdentifier",
    "url": "urls - url",
    "url_type": "urls - urlType",
    "affiliate_network": "urls - affiliate",
    "tid_prefix": "urls - tidPrefix",
}


def _clean(v) -> str:
    if pd.isna(v):
        return ""
    s = str(v).strip()
    return "" if s.lower() == "nan" else s


def main() -> None:
    parser = argparse.ArgumentParser(description="Build CSV lookups from prodcat Excel export")
    parser.add_argument("excel", help="Path to the prodcat .xlsx file")
    parser.add_argument("--out-dir", default="data/exports", help="Output directory (relative to backend/)")
    args = parser.parse_args()

    excel_path = Path(args.excel).resolve()
    if not excel_path.exists():
        print(f"[X] File not found: {excel_path}")
        sys.exit(1)

    backend_dir = Path(__file__).resolve().parent.parent
    out_dir = (backend_dir / args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"Reading {excel_path}")
    xl = pd.ExcelFile(excel_path)
    print(f"  {len(xl.sheet_names)} sheet(s)")

    products: dict[str, dict] = {}  # product_id -> product dict
    affiliate_rows: list[dict] = []

    for sheet_idx, sheet in enumerate(xl.sheet_names, 1):
        try:
            df = pd.read_excel(xl, sheet_name=sheet)
        except Exception as e:
            print(f"  [{sheet_idx}/{len(xl.sheet_names)}] {sheet}: ERROR reading sheet: {e}")
            continue

        if PRODUCT_COLS["product_id"] not in df.columns:
            print(f"  [{sheet_idx}/{len(xl.sheet_names)}] {sheet}: skipped (no productIdentifier column)")
            continue

        for _, row in df.iterrows():
            pid = _clean(row.get(PRODUCT_COLS["product_id"]))
            if not pid:
                continue

            # Capture canonical product info on first sight (or fill in missing fields later)
            existing = products.get(pid)
            product_record = existing or {
                "product_id": pid,
                "product_name": _clean(row.get(PRODUCT_COLS["product_name"])),
                "brand_id": _clean(row.get(PRODUCT_COLS["brand_id"])),
                "brand_name": _clean(row.get(PRODUCT_COLS["brand_name"])),
                "vertical": _clean(row.get(PRODUCT_COLS["vertical"])),
                "subvertical": _clean(row.get(PRODUCT_COLS["subvertical"])) or sheet,
            }
            if existing is not None:
                # Backfill any blanks from later rows
                for k, src in PRODUCT_COLS.items():
                    if not product_record.get(k):
                        product_record[k] = _clean(row.get(src))
            products[pid] = product_record

            url_val = _clean(row.get(URL_COLS["url"]))
            if not url_val:
                continue
            affiliate_rows.append({
                "product_id": pid,
                "brand_name": product_record["brand_name"],
                "publisher": _clean(row.get(URL_COLS["publisher"])),
                "affiliate_network": _clean(row.get(URL_COLS["affiliate_network"])),
                "url_type": _clean(row.get(URL_COLS["url_type"])),
                "url": url_val,
                "tid_prefix": _clean(row.get(URL_COLS["tid_prefix"])),
            })

        print(f"  [{sheet_idx}/{len(xl.sheet_names)}] {sheet}: products={len(products)}, urls={len(affiliate_rows)}")

    # Write product/brand lookup
    brand_path = out_dir / "prodcat_brand_lookup.csv"
    with open(brand_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(PRODUCT_COLS.keys()))
        writer.writeheader()
        for p in products.values():
            writer.writerow({k: p.get(k, "") for k in PRODUCT_COLS.keys()})

    # Write affiliate / network lookup
    aff_path = out_dir / "prodcat_affiliate_lookup.csv"
    with open(aff_path, "w", encoding="utf-8", newline="") as f:
        fieldnames = ["product_id", "brand_name", "publisher", "affiliate_network", "url_type", "url", "tid_prefix"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(affiliate_rows)

    print(f"\nWrote {len(products)} products  -> {brand_path}")
    print(f"Wrote {len(affiliate_rows)} (product, URL) rows -> {aff_path}")

    missing_brand = sum(1 for p in products.values() if not p["brand_name"])
    if missing_brand:
        print(f"  [Warn] {missing_brand} products have no brand_name in the source")


if __name__ == "__main__":
    main()
