#!/usr/bin/env python3
"""
Export Crawler API and Partner Hubs API data to a single Excel file with two sheets.

Sheet 1: Crawler - posts from old crawler GraphQL (March 12–17)
Sheet 2: Partner Hubs - pages from Partner Hubs API

Usage:
  # From JSON files (save your API responses to JSON first):
  python scripts/export_crawler_and_partners_to_excel.py \
    --crawler-mar12 crawler_mar12.json ... --crawler-mar17 crawler_mar17.json \
    --partners partners_hub.json

  # Or use a directory with crawler_mar10.json, crawler_mar11.json, crawler_mar12.json:
  python scripts/export_crawler_and_partners_to_excel.py \
    --crawler-dir ./data \
    --partners partners_hub.json

  # Fetch live from APIs (requires CRAWLER_API_TOKEN and PARTNERS_HUB_ACCESS_TOKEN):
  python scripts/export_crawler_and_partners_to_excel.py --fetch

  # Create sample Excel with minimal test data:
  python scripts/export_crawler_and_partners_to_excel.py --sample

Output: data/exports/crawler_and_partners_export.xlsx

Excel also includes Slack-style summary sheets (when Airtable is loaded):
  - Totals: Source | Total | In Airtable | %
  - Per day: Date (DD-MM-YYYY) | Crawler | Crawler in AT | Partner Hubs | Partners in AT
Console prints the same tables for easy copy-paste.
"""
import json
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
import time
from datetime import datetime, timedelta
import pandas as pd
from openpyxl.utils import get_column_letter

from app.utils.canonical import normalize_url


def _march_dates_from_1_to_today() -> list[str]:
    """Return list of YYYY-MM-DD from March 1 through today."""
    today = datetime.now().date()
    start = today.replace(month=3, day=1)
    if today < start:  # Jan/Feb: use March 1 of previous year
        start = start.replace(year=today.year - 1)
    dates = []
    d = start
    while d <= today:
        dates.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return dates


def _last_n_calendar_days(n: int) -> list[str]:
    """Last n calendar days inclusive of today, oldest first (YYYY-MM-DD)."""
    if n < 1:
        return []
    today = datetime.now().date()
    return [(today - timedelta(days=n - 1 - i)).strftime("%Y-%m-%d") for i in range(n)]


def _iso_date_to_dd_mm_yyyy(iso: str) -> str:
    """YYYY-MM-DD -> DD-MM-YYYY (for Slack-style reports)."""
    if not iso or len(iso) < 10:
        return iso or ""
    y, m, d = iso[:10].split("-")
    return f"{d}-{m}-{y}"


def get_airtable_urls_set() -> set[str] | None:
    """Fetch all URLs from Airtable (landing_page + new_cms_url when new_cms_variant). Returns None if Airtable unavailable."""
    try:
        from app.services.airtable import AirtableService
        service = AirtableService()
        records = service.fetch_all_records()
        urls = set()
        for r in records:
            lp = r.get("landing_page")
            if lp:
                urls.add(normalize_url(lp))
            if r.get("new_cms_variant"):
                cms = r.get("new_cms_url")
                if cms:
                    urls.add(normalize_url(cms))
        return urls
    except Exception as e:
        print(f"  [Warn] Airtable unavailable: {e}")
        return None


def load_crawler_json(path: Path) -> list[dict]:
    """Load crawler GraphQL response and return flattened nodes."""
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    nodes = data.get("data", {}).get("postsConnection", {}).get("nodes", [])
    return nodes


def flatten_crawler_node(node: dict, source_date: str) -> dict:
    """Flatten a crawler node for Excel."""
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


def load_partners_json(path: Path) -> list[dict]:
    """Load Partner Hubs API response and return pages."""
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    return data.get("pages", [])


def export_to_excel(
    crawler_rows: list[dict],
    partners_rows: list[dict],
    out_path: Path,
    airtable_urls: set[str] | None = None,
    summary_totals_df: pd.DataFrame | None = None,
    summary_per_day_df: pd.DataFrame | None = None,
) -> None:
    """Write Crawler + Partner Hubs sheets; optional Slack-style summary sheets."""
    df_crawler = pd.DataFrame(crawler_rows)
    df_partners = pd.DataFrame(partners_rows)

    if airtable_urls is not None:
        df_crawler["In Airtable"] = df_crawler["postUrl"].apply(
            lambda u: "Yes" if u and normalize_url(u) in airtable_urls else "No"
        )
        df_partners["In Airtable"] = df_partners["production_url"].apply(
            lambda u: "Yes" if u and normalize_url(u) in airtable_urls else "No"
        )

    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        df_crawler.to_excel(writer, sheet_name="Crawler", index=False)
        df_partners.to_excel(writer, sheet_name="Partner Hubs", index=False)

        for sheet_name, df in [("Crawler", df_crawler), ("Partner Hubs", df_partners)]:
            ws = writer.sheets[sheet_name]
            for idx, col in enumerate(df.columns, start=1):
                max_len = max(df[col].astype(str).map(len).max(), len(str(col)))
                ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 60)

        if summary_totals_df is not None and not summary_totals_df.empty:
            summary_totals_df.to_excel(writer, sheet_name="Totals", index=False)
            ws = writer.sheets["Totals"]
            for idx, col in enumerate(summary_totals_df.columns, start=1):
                max_len = max(summary_totals_df[col].astype(str).map(len).max(), len(str(col)))
                ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 24)

        if summary_per_day_df is not None and not summary_per_day_df.empty:
            summary_per_day_df.to_excel(writer, sheet_name="Per day", index=False)
            ws = writer.sheets["Per day"]
            for idx, col in enumerate(summary_per_day_df.columns, start=1):
                max_len = max(summary_per_day_df[col].astype(str).map(len).max(), len(str(col)))
                ws.column_dimensions[get_column_letter(idx)].width = min(max_len + 2, 22)


def main():
    parser = argparse.ArgumentParser(
        description="Export Crawler + Partner Hubs data to Excel (two sheets)"
    )
    parser.add_argument("--crawler-mar12", help="Path to crawler March 12 JSON")
    parser.add_argument("--crawler-mar13", help="Path to crawler March 13 JSON")
    parser.add_argument("--crawler-mar14", help="Path to crawler March 14 JSON")
    parser.add_argument("--crawler-mar15", help="Path to crawler March 15 JSON")
    parser.add_argument("--crawler-mar16", help="Path to crawler March 16 JSON")
    parser.add_argument("--crawler-mar17", help="Path to crawler March 17 JSON")
    parser.add_argument(
        "--crawler-dir",
        help="Directory with crawler_mar12.json through crawler_mar17.json",
    )
    parser.add_argument("--partners", help="Path to Partner Hubs API JSON response")
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Fetch live from APIs (CRAWLER_API_TOKEN, PARTNERS_HUB_ACCESS_TOKEN)",
    )
    parser.add_argument("--sample", action="store_true", help="Create sample Excel with test data")
    parser.add_argument("--out", help="Output Excel path")
    parser.add_argument("--skip-airtable", action="store_true", help="Skip Airtable check (no 'In Airtable' column)")
    parser.add_argument("--delay", type=float, default=1.5, help="Seconds between API requests (default 1.5)")
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        metavar="N",
        help="With --fetch: use last N calendar days only (instead of March 1 through today)",
    )
    parser.add_argument(
        "--partner-hubs-url",
        default=None,
        help="Partner Hubs list-pages URL (default: env PARTNER_HUBS_LIST_PAGES_URL or localhost:8081)",
    )
    args = parser.parse_args()

    crawler_rows: list[dict] = []
    partners_rows: list[dict] = []
    fetch_date_list: list[str] | None = None  # for per-day summary when --fetch

    # --- Sample mode ---
    if args.sample:
        crawler_rows = [
            {
                "postUrl": "https://www.forbes.com/advisor/banking/savings/us-bank-savings-account-interest-rate",
                "publishedDate": "2022-12-19 07:44:14",
                "lastModifiedDate": "2026-03-10 18:06:53",
                "annotationsCount": 0,
                "htmlPath": "www.forbes.com/advisor/banking/savings/us-bank-savings-account-interest-rate/index.html",
                "crawlDate": "2026-03-11T07:44:32.895555",
                "sourceDate": "2026-03-10",
            },
            {
                "postUrl": "https://www.forbes.com/advisor/l/best-personal-loans",
                "publishedDate": "2024-12-09 09:29:29",
                "lastModifiedDate": "2026-03-11 18:40:33",
                "annotationsCount": 0,
                "htmlPath": "www.forbes.com/advisor/l/best-personal-loans/index.html",
                "crawlDate": "2026-03-12T07:12:41.484438",
                "sourceDate": "2026-03-11",
            },
        ]
        partners_rows = [
            {
                "url": "https://partners-hub-forbes-vetted-sem.vercel.app/advisor/l/vetted/best-king-size-mattresses/",
                "production_url": "https://www.forbes.com/advisor/l/vetted/best-king-size-mattresses/",
                "publishedDate": "2025-12-11T21:22:24.239Z",
                "lastModifiedDate": "2026-03-13T11:42:08.636Z",
                "postId": "c425d3e569024f24ab66494e72ad06b6",
            },
            {
                "url": "https://partners-hub-forbes-advisor-sem.vercel.app/advisor/l/best-travel-insurance-cruises/?check=b",
                "production_url": "https://www.forbes.com/advisor/l/best-travel-insurance-cruises/?check=b",
                "publishedDate": "2025-09-12T22:32:40.144Z",
                "lastModifiedDate": "2026-03-13T11:29:26.197Z",
                "postId": "793ed5a68fba4c54b5d69ba9cd94533d",
            },
        ]
        print("  Using sample data (2 crawler + 2 partner hub rows)")
    # --- Crawler data ---
    elif args.fetch:
        import os
        import requests
        if args.days is not None and args.days > 0:
            CRAWLER_DATES = _last_n_calendar_days(args.days)
            print(f"  Date range: last {args.days} day(s) -> {CRAWLER_DATES[0]} .. {CRAWLER_DATES[-1]}")
        else:
            CRAWLER_DATES = _march_dates_from_1_to_today()
        fetch_date_list = list(CRAWLER_DATES)
        delay = max(0.5, getattr(args, "delay", 1.5))
        print(f"  Using {delay}s delay between API requests")
        token = os.getenv("CRAWLER_API_TOKEN")
        if not token:
            print("[X] CRAWLER_API_TOKEN not set. Use --crawler-mar12..17 or --crawler-dir with JSON files.")
        else:
            OLD_CRAWLER_URL = "http://sandbox-crawler-alb-567754458.us-east-1.elb.amazonaws.com/graphql"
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
            BATCH = 500
            for date in CRAWLER_DATES:
                try:
                    offset = 0
                    date_total = 0
                    while True:
                        time.sleep(delay)
                        resp = requests.post(
                            OLD_CRAWLER_URL,
                            json={
                                "query": query,
                                "variables": {"lastModifiedPrefix": date, "first": BATCH, "offset": offset},
                            },
                            headers={"Content-Type": "application/json", "Authorization": token},
                            timeout=120,
                        )
                        resp.raise_for_status()
                        data = resp.json()
                        nodes = data.get("data", {}).get("postsConnection", {}).get("nodes", [])
                        for n in nodes:
                            crawler_rows.append(flatten_crawler_node(n, date))
                        date_total += len(nodes)
                        if len(nodes) < BATCH:
                            break
                        offset += len(nodes)
                    print(f"  Crawler {date}: {date_total} posts")
                except Exception as e:
                    print(f"  Crawler {date} error: {e}")

        ph_token = os.getenv("PARTNERS_HUB_ACCESS_TOKEN")
        ph_list_url = (
            args.partner_hubs_url
            or os.getenv("PARTNER_HUBS_LIST_PAGES_URL")
            or "http://localhost:8081/sem-api/partner-hubs/list-pages"
        )
        if ph_token:
            try:
                time.sleep(delay)
                dates_ph = CRAWLER_DATES if CRAWLER_DATES else [datetime.now().date().strftime("%Y-%m-%d")]
                partners_rows: list[dict] = []
                seen_u: set[str] = set()
                for d in dates_ph:
                    ph_resp = requests.get(
                        ph_list_url,
                        params={"access": ph_token, "since": d, "date_field": "lastModifiedDate"},
                        timeout=120,
                    )
                    ph_resp.raise_for_status()
                    for p in ph_resp.json().get("pages", []) or []:
                        u = (p.get("url") or p.get("production_url") or "").strip()
                        if u and u not in seen_u:
                            seen_u.add(u)
                            partners_rows.append(p)
                print(f"  Partner Hubs: {len(partners_rows)} unique pages ({len(dates_ph)} day(s))")
            except Exception as e:
                print(f"  Partner Hubs error: {e}")
        else:
            print("[X] PARTNERS_HUB_ACCESS_TOKEN not set for --fetch")
    else:
        # Load from JSON files
        crawler_files: list[tuple[str, Path]] = []
        if args.crawler_dir:
            d = Path(args.crawler_dir)
            for date, name in [
                ("2026-03-12", "crawler_mar12.json"),
                ("2026-03-13", "crawler_mar13.json"),
                ("2026-03-14", "crawler_mar14.json"),
                ("2026-03-15", "crawler_mar15.json"),
                ("2026-03-16", "crawler_mar16.json"),
                ("2026-03-17", "crawler_mar17.json"),
            ]:
                p = d / name
                if p.exists():
                    crawler_files.append((date, p))
        else:
            for date, arg in [
                ("2026-03-12", args.crawler_mar12),
                ("2026-03-13", args.crawler_mar13),
                ("2026-03-14", args.crawler_mar14),
                ("2026-03-15", args.crawler_mar15),
                ("2026-03-16", args.crawler_mar16),
                ("2026-03-17", args.crawler_mar17),
            ]:
                if arg and Path(arg).exists():
                    crawler_files.append((date, Path(arg)))

        for date, p in crawler_files:
            try:
                nodes = load_crawler_json(p)
                for n in nodes:
                    crawler_rows.append(flatten_crawler_node(n, date))
                print(f"  Crawler {date}: {len(nodes)} posts from {p.name}")
            except Exception as e:
                print(f"  Error loading {p}: {e}")

        if args.partners:
            p = Path(args.partners)
            if p.exists():
                try:
                    partners_rows = load_partners_json(p)
                    print(f"  Partner Hubs: {len(partners_rows)} pages from {p.name}")
                except Exception as e:
                    print(f"  Error loading {p}: {e}")
            else:
                print(f"  [X] Partners file not found: {p}")

    if not crawler_rows and not partners_rows:
        print("\n[X] No data to export. Provide JSON files or use --fetch with tokens.")
        sys.exit(1)

    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.out) if args.out else out_dir / "crawler_and_partners_export.xlsx"

    airtable_urls = None
    if not args.skip_airtable:
        print("  Fetching Airtable URLs for 'In Airtable' column...")
        airtable_urls = get_airtable_urls_set()
        if airtable_urls:
            print(f"  Airtable: {len(airtable_urls)} URLs loaded")
        else:
            print("  Airtable: skipped (use --skip-airtable to suppress)")

    summary_totals_df: pd.DataFrame | None = None
    summary_per_day_df: pd.DataFrame | None = None

    # Slack-style summary (matches landing_page + new_cms_url in Airtable)
    if airtable_urls:
        from collections import defaultdict

        crawler_in_at = sum(
            1 for r in crawler_rows if r.get("postUrl") and normalize_url(r["postUrl"]) in airtable_urls
        )
        partners_in_at = sum(
            1
            for r in partners_rows
            if r.get("production_url") and normalize_url(r["production_url"]) in airtable_urls
        )
        cr_total = len(crawler_rows)
        ph_total = len(partners_rows)
        cr_pct = (100 * crawler_in_at / cr_total) if cr_total else 0.0
        ph_pct = (100 * partners_in_at / ph_total) if ph_total else 0.0

        summary_totals_df = pd.DataFrame(
            [
                {"Source": "Crawler", "Total": cr_total, "In Airtable": crawler_in_at, "%": f"{cr_pct:.2f}%"},
                {"Source": "Partner Hubs", "Total": ph_total, "In Airtable": partners_in_at, "%": f"{ph_pct:.2f}%"},
            ]
        )

        dates = fetch_date_list if fetch_date_list is not None else _march_dates_from_1_to_today()
        crawler_by_date: dict[str, list] = defaultdict(list)
        partners_by_date: dict[str, list] = defaultdict(list)
        for r in crawler_rows:
            sd = r.get("sourceDate") or ""
            if sd:
                crawler_by_date[sd].append(r)
        for r in partners_rows:
            lmd = r.get("lastModifiedDate") or ""
            if lmd and len(lmd) >= 10:
                partners_by_date[lmd[:10]].append(r)

        per_day_rows = []
        for d in dates:
            cr = crawler_by_date.get(d, [])
            pr = partners_by_date.get(d, [])
            cr_at = sum(1 for r in cr if r.get("postUrl") and normalize_url(r["postUrl"]) in airtable_urls)
            pr_at = sum(1 for r in pr if r.get("production_url") and normalize_url(r["production_url"]) in airtable_urls)
            per_day_rows.append(
                {
                    "Date": _iso_date_to_dd_mm_yyyy(d),
                    "Crawler": len(cr),
                    "Crawler in AT": cr_at,
                    "Partner Hubs": len(pr),
                    "Partners in AT": pr_at,
                }
            )
        summary_per_day_df = pd.DataFrame(per_day_rows)

        # --- Console: same layout as Slack screenshot ---
        print("\n")
        print("Totals")
        print(f"{'Source':<16} {'Total':>8}  {'In Airtable':>12}  {'%':>8}")
        print(f"{'Crawler':<16} {cr_total:>8,}  {crawler_in_at:>12,}  {cr_pct:>7.2f}%")
        print(f"{'Partner Hubs':<16} {ph_total:>8,}  {partners_in_at:>12,}  {ph_pct:>7.2f}%")
        print("\nPer day")
        print(
            f"{'Date':<14} {'Crawler':>8}  {'Crawler in AT':>14}  {'Partner Hubs':>12}  {'Partners in AT':>14}"
        )
        for row in per_day_rows:
            print(
                f"{row['Date']:<14} {row['Crawler']:>8,}  {row['Crawler in AT']:>14,}  {row['Partner Hubs']:>12,}  {row['Partners in AT']:>14,}"
            )

    export_to_excel(
        crawler_rows,
        partners_rows,
        out_path,
        airtable_urls,
        summary_totals_df=summary_totals_df,
        summary_per_day_df=summary_per_day_df,
    )

    print(f"\nExcel saved: {out_path}")
    print(f"  Sheet 'Crawler': {len(crawler_rows)} rows")
    print(f"  Sheet 'Partner Hubs': {len(partners_rows)} rows")
    if summary_totals_df is not None:
        print("  Sheet 'Totals': Source | Total | In Airtable | %")
    if summary_per_day_df is not None:
        print("  Sheet 'Per day': Date (DD-MM-YYYY) | Crawler | Crawler in AT | Partner Hubs | Partners in AT")


if __name__ == "__main__":
    main()
