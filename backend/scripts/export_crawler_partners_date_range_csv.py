#!/usr/bin/env python3
"""
Export all URLs from the Crawler GraphQL API and Partner Hub list-pages for a date range.

Default output: Excel (.xlsx) with two sheets — "Crawler" and "Partner Hubs" — each sorted by date.
Optional: single combined CSV with a `source` column (--combined-csv).

Default range: 2026-03-01 through 2026-03-27 (override with --start / --end).

Requires:
  CRAWLER_API_TOKEN
  PARTNERS_HUB_ACCESS_TOKEN

Usage:
  cd backend
  python scripts/export_crawler_partners_date_range_csv.py --fetch

  python scripts/export_crawler_partners_date_range_csv.py --fetch --out data/exports/mar_2025.xlsx
  python scripts/export_crawler_partners_date_range_csv.py --fetch --combined-csv
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from openpyxl.utils import get_column_letter

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv

for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break


def _date_range_inclusive(start: date, end: date) -> list[str]:
    out: list[str] = []
    d = start
    while d <= end:
        out.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return out


def _parse_sort_dt(published: str | None, last_mod: str | None, fallback_day: str | None) -> datetime:
    """Return timezone-naive datetime for stable sorting."""
    for raw in (last_mod, published):
        if not raw:
            continue
        s = raw.strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(s)
            if dt.tzinfo is not None:
                dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            return dt
        except ValueError:
            try:
                return datetime.strptime(raw[:19], "%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
    if fallback_day:
        try:
            return datetime.strptime(fallback_day[:10], "%Y-%m-%d")
        except ValueError:
            pass
    return datetime.min


def _sort_key_row(row: dict) -> tuple:
    s = _parse_sort_dt(
        row.get("published_date") or None,
        row.get("last_modified_date") or None,
        row.get("crawler_query_date") or None,
    )
    return (s, row.get("url", ""))


def _write_xlsx_two_sheets(
    crawler_rows: list[dict],
    partner_rows: list[dict],
    path: Path,
) -> None:
    cols_crawler = ["url", "last_modified_date", "published_date", "crawler_query_date"]
    cols_partner = ["url", "last_modified_date", "published_date", "post_id"]
    df_c = pd.DataFrame([{c: r.get(c, "") for c in cols_crawler} for r in crawler_rows])
    df_p = pd.DataFrame([{c: r.get(c, "") for c in cols_partner} for r in partner_rows])
    path.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        df_c.to_excel(writer, sheet_name="Crawler", index=False)
        df_p.to_excel(writer, sheet_name="Partner Hubs", index=False)
        for sheet_name, df in [("Crawler", df_c), ("Partner Hubs", df_p)]:
            ws = writer.sheets[sheet_name]
            for idx, col in enumerate(df.columns, start=1):
                ser = df[col].astype(str).map(len)
                max_len = int(ser.max()) if len(ser) else 0
                max_len = max(max_len, len(str(col)))
                ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 72)


def _write_combined_csv(unified: list[dict], path: Path, fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for row in unified:
            w.writerow({k: row.get(k, "") for k in fieldnames})


def flatten_crawler_node(node: dict, source_date: str) -> dict:
    cm = node.get("crawlMetadatum") or {}
    ac = node.get("annotationsConnection") or {}
    return {
        "postUrl": node.get("postUrl"),
        "publishedDate": node.get("publishedDate"),
        "lastModifiedDate": node.get("lastModifiedDate"),
        "annotationsCount": ac.get("totalCount"),
        "htmlPath": cm.get("htmlPath"),
        "crawlDate": cm.get("crawlDate"),
        "sourceDate": source_date,
    }


def fetch_crawler_rows(dates: list[str], delay: float) -> list[dict]:
    import requests

    token = os.getenv("CRAWLER_API_TOKEN")
    if not token:
        print("[X] CRAWLER_API_TOKEN not set.")
        return []

    url = "http://sandbox-crawler-alb-567754458.us-east-1.elb.amazonaws.com/graphql"
    query = """
    query GetPosts($lastModifiedPrefix: String, $first: Int!, $offset: Int!) {
        postsConnection(
            first: $first,
            offset: $offset,
            filter: {
                postUrl: { includesInsensitive: null },
                lastModifiedDate: { includesInsensitive: $lastModifiedPrefix }
            },
            orderBy: LAST_MODIFIED_DATE_DESC
        ) {
            nodes {
                postUrl
                publishedDate
                lastModifiedDate
                annotationsConnection { totalCount }
                crawlMetadatum { htmlPath crawlDate }
            }
        }
    }
    """
    batch = 500
    rows: list[dict] = []
    for day in dates:
        offset = 0
        day_total = 0
        while True:
            time.sleep(delay)
            resp = requests.post(
                url,
                json={
                    "query": query,
                    "variables": {"lastModifiedPrefix": day, "first": batch, "offset": offset},
                },
                headers={"Content-Type": "application/json", "Authorization": token},
                timeout=120,
            )
            resp.raise_for_status()
            data = resp.json()
            nodes = data.get("data", {}).get("postsConnection", {}).get("nodes", [])
            for n in nodes:
                rows.append(flatten_crawler_node(n, day))
            day_total += len(nodes)
            if len(nodes) < batch:
                break
            offset += len(nodes)
        print(f"  Crawler {day}: {day_total} posts")
    return rows


def fetch_partner_rows_in_range(start: date, end: date, timeout: float) -> list[dict]:
    from app.services.partner_hubs_fetch import fetch_all_partner_hub_pages_sync

    token = os.getenv("PARTNERS_HUB_ACCESS_TOKEN")
    if not token:
        print("[X] PARTNERS_HUB_ACCESS_TOKEN not set.")
        return []

    all_pages = fetch_all_partner_hub_pages_sync(access_token=token, timeout=timeout)
    start_d = start
    end_d = end
    filtered: list[dict] = []

    def _hub_parse_dt(s: str | None) -> datetime | None:
        if not s:
            return None
        try:
            return datetime.fromisoformat(s.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            return None

    for p in all_pages:
        lmd = p.get("lastModifiedDate")
        dt = _hub_parse_dt(lmd)
        if not dt:
            continue
        d = dt.date()
        if start_d <= d <= end_d:
            filtered.append(
                {
                    "source": "partner_hubs",
                    "url": (p.get("production_url") or p.get("url") or "").strip(),
                    "published_date": p.get("publishedDate") or "",
                    "last_modified_date": lmd or "",
                    "crawler_query_date": "",
                    "post_id": p.get("postId") or "",
                }
            )
    print(f"  Partner Hubs: {len(filtered)} pages with lastModified in {start_d} .. {end_d} (from {len(all_pages)} total)")
    return filtered


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export crawler + partner hub URLs for a date range (Excel two sheets, optional combined CSV)"
    )
    parser.add_argument("--start", default="2026-03-01", help="Start date inclusive (YYYY-MM-DD)")
    parser.add_argument("--end", default="2026-03-27", help="End date inclusive (YYYY-MM-DD)")
    parser.add_argument("--fetch", action="store_true", help="Call Crawler + Partner Hub APIs (requires env tokens)")
    parser.add_argument("--delay", type=float, default=1.5, help="Seconds between crawler requests")
    parser.add_argument(
        "--out",
        default=None,
        help="Output .xlsx path (default: data/exports/crawler_partner_urls_<start>_to_<end>.xlsx)",
    )
    parser.add_argument(
        "--combined-csv",
        action="store_true",
        help="Also write one combined CSV with a source column (same stem as --out)",
    )
    args = parser.parse_args()

    start = datetime.strptime(args.start, "%Y-%m-%d").date()
    end = datetime.strptime(args.end, "%Y-%m-%d").date()
    if start > end:
        print("[X] --start must be <= --end")
        sys.exit(1)

    dates = _date_range_inclusive(start, end)
    print(f"Date range: {dates[0]} .. {dates[-1]} ({len(dates)} days)")

    unified: list[dict] = []

    if not args.fetch:
        print("Use --fetch to load from APIs. Example:")
        print(f'  python {Path(__file__).name} --fetch --start {args.start} --end {args.end}')
        sys.exit(1)

    print("Fetching crawler...")
    crawler_raw = fetch_crawler_rows(dates, delay=max(0.5, args.delay))
    for r in crawler_raw:
        unified.append(
            {
                "source": "crawler",
                "url": (r.get("postUrl") or "").strip(),
                "published_date": r.get("publishedDate") or "",
                "last_modified_date": r.get("lastModifiedDate") or "",
                "crawler_query_date": r.get("sourceDate") or "",
                "post_id": "",
            }
        )

    print("Fetching partner hubs (full list, filter by lastModified in range)...")
    ph_rows = fetch_partner_rows_in_range(start, end, timeout=180.0)
    unified.extend(ph_rows)

    crawler_only = [r for r in unified if r.get("source") == "crawler"]
    partner_only = [r for r in unified if r.get("source") == "partner_hubs"]
    crawler_only.sort(key=_sort_key_row)
    partner_only.sort(key=_sort_key_row)

    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"crawler_partner_urls_{args.start}_to_{args.end}"
    out_xlsx = Path(args.out) if args.out else out_dir / f"{stem}.xlsx"
    if out_xlsx.suffix.lower() != ".xlsx":
        out_xlsx = out_xlsx.with_suffix(".xlsx")

    _write_xlsx_two_sheets(crawler_only, partner_only, out_xlsx)
    print(f"\nExcel: {out_xlsx}")
    print(f"  Sheet 'Crawler': {len(crawler_only)} rows")
    print(f"  Sheet 'Partner Hubs': {len(partner_only)} rows")

    if args.combined_csv:
        csv_path = out_xlsx.with_suffix(".csv")
        unified.sort(key=lambda r: (_sort_key_row(r), r.get("source", "")))
        fieldnames = [
            "source",
            "url",
            "last_modified_date",
            "published_date",
            "crawler_query_date",
            "post_id",
        ]
        _write_combined_csv(unified, csv_path, fieldnames)
        print(f"Combined CSV: {csv_path} ({len(unified)} rows)")


if __name__ == "__main__":
    main()
