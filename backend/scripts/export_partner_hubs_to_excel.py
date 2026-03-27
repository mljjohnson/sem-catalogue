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
from datetime import datetime, timedelta


DEFAULT_API_URL = "http://localhost:8081/sem-api/partner-hubs/list-pages"


def fetch_partner_hubs_pages(since_date: str, api_url: str, access_token: str) -> list[dict]:
    """Fetch pages from Partner Hubs API (since = exact calendar day for date_field)."""
    resp = requests.get(
        api_url,
        params={"access": access_token, "since": since_date, "date_field": "lastModifiedDate"},
        timeout=120,
    )
    resp.raise_for_status()
    data = resp.json()
    return data.get("pages", [])


def _date_range_inclusive(start: str, end: str) -> list[str]:
    s = datetime.strptime(start, "%Y-%m-%d").date()
    e = datetime.strptime(end, "%Y-%m-%d").date()
    out: list[str] = []
    d = s
    while d <= e:
        out.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return out


def _dedupe_pages_by_url(pages: list[dict]) -> list[dict]:
    seen: set[str] = set()
    out: list[dict] = []
    for p in pages:
        u = (p.get("url") or p.get("production_url") or "").strip()
        if not u:
            continue
        if u not in seen:
            seen.add(u)
            out.append(p)
    return out


def main():
    parser = argparse.ArgumentParser(description="Export Partner Hubs data to Excel")
    parser.add_argument("--date", help="Single date (YYYY-MM-DD)")
    parser.add_argument("--from", dest="from_date", help="Start date for range (YYYY-MM-DD)")
    parser.add_argument("--to", dest="to_date", help="End date for range (YYYY-MM-DD)")
    parser.add_argument("--api-url", default=DEFAULT_API_URL, help="Partner hubs API URL")
    parser.add_argument("--access", help="Access token (overrides env)")
    parser.add_argument("--all-since", action="store_true",
                        help="With --date only: fetch each day from that date through yesterday (one API call per day)")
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

    # API `since` = exact calendar day; multi-day = one request per day
    if args.all_since and args.date and not (args.from_date and args.to_date):
        y = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
        days = _date_range_inclusive(since_date, y)
        merged: list[dict] = []
        for day in days:
            merged.extend(fetch_partner_hubs_pages(day, args.api_url, token))
        filtered = _dedupe_pages_by_url(merged)
        print(f"  Fetched {len(merged)} row(s) over {len(days)} day(s), {len(filtered)} unique URLs")
    elif to_date:
        days = _date_range_inclusive(since_date, to_date)
        merged = []
        for day in days:
            merged.extend(fetch_partner_hubs_pages(day, args.api_url, token))
        filtered = _dedupe_pages_by_url(merged)
        print(f"  Fetched {len(merged)} row(s) over {len(days)} day(s), {len(filtered)} unique URLs")
    else:
        pages = fetch_partner_hubs_pages(since_date, args.api_url, token)
        filtered = pages
        print(f"  Fetched {len(pages)} pages on exact date {since_date}")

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
