#!/usr/bin/env python3
"""Attach LLM-cleaned brands onto every card row.

Step 2 of the brand-cleaning pipeline:
  1. clean_brands_llm.py   -> brand_cleaned.csv  (unique input -> clean brand)
  2. THIS script           -> joins that mapping onto the full card CSV so every
                              one of the ~109k card rows gets a `cleaned_brand`.

We clean the ~20k UNIQUE brand/product strings with the LLM (cheap), then expand
here with a local dict join -- no need to send 109k rows to the model.

Run from backend/ with any python (no DB / no API needed):

    ../.venv/bin/python scripts/map_cleaned_brands_to_cards.py
    ../.venv/bin/python scripts/map_cleaned_brands_to_cards.py \
        --cards ../brand_equals_product_cards_beta.csv \
        --cleaned ../brand_cleaned.csv \
        --out ../brand_equals_product_cards_beta_with_brand.csv
"""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

repo_root = Path(__file__).resolve().parent.parent.parent
DEFAULT_CARDS = repo_root / "brand_equals_product_cards_beta.csv"
DEFAULT_CLEANED = repo_root / "brand_cleaned.csv"
DEFAULT_OUT = repo_root / "brand_equals_product_cards_beta_with_brand.csv"


def load_mapping(path: Path) -> dict[str, str]:
    m: dict[str, str] = {}
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            k = (row.get("input") or "").strip()
            if k:
                m[k] = (row.get("brand") or "").strip()
    return m


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cards", default=str(DEFAULT_CARDS))
    ap.add_argument("--cleaned", default=str(DEFAULT_CLEANED))
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    ap.add_argument("--key", default="brand_name",
                    help="card column to look up in the cleaned mapping (default brand_name)")
    args = ap.parse_args()

    mapping = load_mapping(Path(args.cleaned))
    print(f"cleaned mapping: {len(mapping)} unique brands")

    total = matched = blank_clean = missing = 0
    with open(args.cards, newline="", encoding="utf-8-sig") as fin, \
         open(args.out, "w", newline="", encoding="utf-8-sig") as fout:
        reader = csv.DictReader(fin)
        fields = list(reader.fieldnames or [])
        if "cleaned_brand" not in fields:
            fields.append("cleaned_brand")
        writer = csv.DictWriter(fout, fieldnames=fields)
        writer.writeheader()
        for row in reader:
            total += 1
            key = (row.get(args.key) or "").strip()
            if key in mapping:
                cb = mapping[key]
                row["cleaned_brand"] = cb
                matched += 1
                if not cb:
                    blank_clean += 1  # was in mapping but LLM returned blank (failed chunk)
            else:
                row["cleaned_brand"] = ""
                missing += 1  # not in the cleaned file (shouldn't happen if inputs match)
            writer.writerow(row)

    print(f"card rows written : {total} -> {args.out}")
    print(f"  matched to a clean brand : {matched}")
    print(f"  of those, blank (LLM failed for that value; re-run clean step): {blank_clean}")
    print(f"  not found in cleaned file : {missing}")
    if missing:
        print("  (non-zero 'not found' means the cleaned CSV is incomplete -- finish the "
              "clean_brands_llm.py run first, then re-run this.)")


if __name__ == "__main__":
    main()
