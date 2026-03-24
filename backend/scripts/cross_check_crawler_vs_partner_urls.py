#!/usr/bin/env python3
"""
Cross-check Crawler postUrl vs Partner Hubs production_url in crawler_and_partners_export.xlsx.

Uses app.utils.canonical.normalize_url (same as export / Airtable matching).

Usage (from backend/):
    python scripts/cross_check_crawler_vs_partner_urls.py
    python scripts/cross_check_crawler_vs_partner_urls.py --xlsx data/exports/other.xlsx
    python scripts/cross_check_crawler_vs_partner_urls.py --out data/exports/crawler_partner_url_crosscheck.xlsx
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import pandas as pd

from app.utils.canonical import normalize_url


def main() -> None:
    parser = argparse.ArgumentParser(description="Cross-check crawler vs partner production URLs")
    parser.add_argument(
        "--xlsx",
        type=Path,
        default=backend_dir / "data" / "exports" / "crawler_and_partners_export.xlsx",
        help="Path to export workbook",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Optional Excel path for detail rows (in_both, crawler_only, partner_only)",
    )
    args = parser.parse_args()

    if not args.xlsx.exists():
        print(f"[X] File not found: {args.xlsx}")
        sys.exit(1)

    df_c = pd.read_excel(args.xlsx, sheet_name="Crawler")
    df_p = pd.read_excel(args.xlsx, sheet_name="Partner Hubs")

    if "postUrl" not in df_c.columns:
        print("[X] Crawler sheet missing column postUrl")
        sys.exit(1)
    if "production_url" not in df_p.columns:
        print("[X] Partner Hubs sheet missing column production_url")
        sys.exit(1)

    # Map normalized URL -> one example raw URL (prefer first seen)
    crawler_norm_to_raw: dict[str, str] = {}
    for raw in df_c["postUrl"].dropna():
        s = str(raw).strip()
        if not s:
            continue
        n = normalize_url(s)
        if not n:
            continue
        crawler_norm_to_raw.setdefault(n, s)

    partner_norm_to_raw: dict[str, str] = {}
    for raw in df_p["production_url"].dropna():
        s = str(raw).strip()
        if not s:
            continue
        n = normalize_url(s)
        if not n:
            continue
        partner_norm_to_raw.setdefault(n, s)

    set_c = set(crawler_norm_to_raw.keys())
    set_p = set(partner_norm_to_raw.keys())
    both = set_c & set_p
    only_c = set_c - set_p
    only_p = set_p - set_c

    print("=" * 72)
    print("CROSS-CHECK: Crawler postUrl vs Partner Hubs production_url")
    print("(URLs compared after normalize_url: scheme/host/path + ?check=b only)")
    print("=" * 72)
    print(f"  Crawler rows (sheet):     {len(df_c):,}")
    print(f"  Partner Hubs rows:        {len(df_p):,}")
    print(f"  Unique normalized (CR):   {len(set_c):,}")
    print(f"  Unique normalized (PH):   {len(set_p):,}")
    print()
    print(f"  Same URL (in BOTH):       {len(both):,}")
    print(f"  Crawler ONLY (not in PH): {len(only_c):,}")
    print(f"  Partner ONLY (not in CR): {len(only_p):,}")
    print("=" * 72)

    if args.out:
        args.out = Path(args.out)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        rows_both = [
            {
                "normalized_url": n,
                "crawler_postUrl": crawler_norm_to_raw.get(n, ""),
                "partner_production_url": partner_norm_to_raw.get(n, ""),
            }
            for n in sorted(both)
        ]
        rows_c = [
            {"normalized_url": n, "crawler_postUrl": crawler_norm_to_raw[n]}
            for n in sorted(only_c)
        ]
        rows_p = [
            {"normalized_url": n, "partner_production_url": partner_norm_to_raw[n]}
            for n in sorted(only_p)
        ]
        with pd.ExcelWriter(args.out, engine="openpyxl") as w:
            pd.DataFrame(rows_both).to_excel(w, sheet_name="in_both", index=False)
            pd.DataFrame(rows_c).to_excel(w, sheet_name="crawler_only", index=False)
            pd.DataFrame(rows_p).to_excel(w, sheet_name="partner_only", index=False)
        print(f"\nDetail Excel: {args.out}")


if __name__ == "__main__":
    main()
