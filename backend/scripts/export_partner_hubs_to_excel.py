#!/usr/bin/env python3
"""
Export Partner Hubs API data to Excel.

Fetches pages from the Partner Hubs list-pages API for a given date
and exports to Excel.

Usage (from backend/):
    python scripts/export_partner_hubs_to_excel.py
    python scripts/export_partner_hubs_to_excel.py --from 2026-03-05 --to 2026-03-12
    python scripts/export_partner_hubs_to_excel.py --date 2026-03-05

Requires: PARTNERS_HUB_ACCESS_TOKEN in .env (or --access)
"""
import os
import sys
from pathlib import Path
from datetime import datetime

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


DEFAULT_API_URL = "http://localhost:8081/sem-api/partner-hubs/list-pages"


def fetch_partner_hubs_pages(since_date: str, api_url: str, access_token: str) -> list[dict]:
    """Fetch pages from Partner Hubs API filtered by since date."""
    resp = requests.get(
        api_url,
        params={"access": access_token, "since": since_date, "date_field": "lastModifiedDate"},
        timeout=120,
    )
    resp.raise_for_status()
    data = resp.json()
    return data.get("pages", [])


def filter_exact_date(pages: list[dict], date: str) -> list[dict]:
    """Filter pages to only those with lastModifiedDate on the exact date."""
    return [p for p in pages if (p.get("lastModifiedDate") or "").startswith(date)]


def filter_date_range(pages: list[dict], from_date: str, to_date: str) -> list[dict]:
    """Filter pages where lastModifiedDate is between from_date and to_date (inclusive)."""
    return [
        p for p in pages
        if from_date <= (p.get("lastModifiedDate") or "")[:10] <= to_date
    ]


def main():
    parser = argparse.ArgumentParser(description="Export Partner Hubs data to Excel")
    parser.add_argument("--date", help="Single date (YYYY-MM-DD)")
    parser.add_argument("--from", dest="from_date", help="Start date for range (YYYY-MM-DD)")
    parser.add_argument("--to", dest="to_date", help="End date for range (YYYY-MM-DD)")
    parser.add_argument("--api-url", default=DEFAULT_API_URL, help="Partner hubs API URL")
    parser.add_argument("--access", help="Access token (overrides env)")
    parser.add_argument("--all-since", action="store_true",
                        help="Include all pages from date onwards (no end filter)")
    args = parser.parse_args()

    token = args.access or os.getenv("PARTNERS_HUB_ACCESS_TOKEN")
    if not token:
        print("[X] PARTNERS_HUB_ACCESS_TOKEN not set. Add to .env or use --access TOKEN")
        sys.exit(1)

    # Date range: --from + --to, or single --date
    if args.from_date and args.to_date:
        since_date = args.from_date
        to_date = args.to_date
        date_label = f"{since_date}_to_{to_date}"
        excel_suffix = f"{since_date.replace('-', '')}_{to_date.replace('-', '')}"
    elif args.date:
        since_date = args.date
        to_date = None
        date_label = since_date
        excel_suffix = since_date.replace("-", "")
    else:
        # Default: March 5 to March 12
        since_date = "2026-03-05"
        to_date = "2026-03-12"
        date_label = f"{since_date} to {to_date}"
        excel_suffix = "20260305_20260312"

    print(f"Fetching Partner Hubs data for {date_label}...")
    print(f"  API: {args.api_url}")

    pages = fetch_partner_hubs_pages(since_date, args.api_url, token)
    if args.all_since:
        filtered = pages
        print(f"  Fetched {len(pages)} pages (all since {since_date})")
    elif to_date:
        filtered = filter_date_range(pages, since_date, to_date)
        print(f"  Fetched {len(pages)} pages, {len(filtered)} in range {since_date} to {to_date}")
    else:
        filtered = filter_exact_date(pages, since_date)
        print(f"  Fetched {len(pages)} pages, {len(filtered)} on exact date {since_date}")

    if not filtered:
        print("  No pages to export.")
        sys.exit(0)

    # Export to Excel
    df = pd.DataFrame(filtered)
    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    excel_path = out_dir / f"partner_hubs_{excel_suffix}.xlsx"

    with pd.ExcelWriter(excel_path, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name="Partner Hubs", index=False)
        ws = writer.sheets["Partner Hubs"]
        from openpyxl.utils import get_column_letter
        for idx, col in enumerate(df.columns, start=1):
            max_len = max(df[col].astype(str).map(len).max(), len(str(col)))
            ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 50)

    print(f"\nExcel saved: {excel_path}")
    print(f"  Rows: {len(df)}")
    print(f"  Columns: {list(df.columns)}")


if __name__ == "__main__":
    main()
