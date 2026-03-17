#!/usr/bin/env python3
"""
Export Crawler API and Partner Hubs API data to a single Excel file with two sheets.

Sheet 1: Crawler - posts from old crawler GraphQL (March 10, 11, 12)
Sheet 2: Partner Hubs - pages from Partner Hubs API

Usage:
  # From JSON files (save your API responses to JSON first):
  python scripts/export_crawler_and_partners_to_excel.py \
    --crawler-mar10 crawler_mar10.json \
    --crawler-mar11 crawler_mar11.json \
    --crawler-mar12 crawler_mar12.json \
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
import pandas as pd
from openpyxl.utils import get_column_letter

from app.utils.canonical import normalize_url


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
) -> None:
    """Write both datasets to Excel with two sheets. Adds 'In Airtable' column if airtable_urls provided."""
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


def main():
    parser = argparse.ArgumentParser(
        description="Export Crawler + Partner Hubs data to Excel (two sheets)"
    )
    parser.add_argument("--crawler-mar10", help="Path to crawler March 10 JSON")
    parser.add_argument("--crawler-mar11", help="Path to crawler March 11 JSON")
    parser.add_argument("--crawler-mar12", help="Path to crawler March 12 JSON")
    parser.add_argument(
        "--crawler-dir",
        help="Directory with crawler_mar10.json, crawler_mar11.json, crawler_mar12.json",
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
    args = parser.parse_args()

    crawler_rows: list[dict] = []
    partners_rows: list[dict] = []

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
        token = os.getenv("CRAWLER_API_TOKEN")
        if not token:
            print("[X] CRAWLER_API_TOKEN not set. Use --crawler-mar10/11/12 or --crawler-dir with JSON files.")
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
            for date in ["2026-03-10", "2026-03-11", "2026-03-12"]:
                try:
                    resp = requests.post(
                        OLD_CRAWLER_URL,
                        json={
                            "query": query,
                            "variables": {"lastModifiedPrefix": date, "first": 500, "offset": 0},
                        },
                        headers={"Content-Type": "application/json", "Authorization": token},
                        timeout=120,
                    )
                    resp.raise_for_status()
                    data = resp.json()
                    nodes = data.get("data", {}).get("postsConnection", {}).get("nodes", [])
                    for n in nodes:
                        crawler_rows.append(flatten_crawler_node(n, date))
                    print(f"  Crawler {date}: {len(nodes)} posts")
                except Exception as e:
                    print(f"  Crawler {date} error: {e}")

        ph_token = os.getenv("PARTNERS_HUB_ACCESS_TOKEN")
        if ph_token:
            try:
                ph_resp = requests.get(
                    "http://localhost:8081/sem-api/partner-hubs/list-pages",
                    params={"access": ph_token, "since": "2026-03-10", "date_field": "lastModifiedDate"},
                    timeout=120,
                )
                ph_resp.raise_for_status()
                partners_rows = ph_resp.json().get("pages", [])
                print(f"  Partner Hubs: {len(partners_rows)} pages")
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
                ("2026-03-10", "crawler_mar10.json"),
                ("2026-03-11", "crawler_mar11.json"),
                ("2026-03-12", "crawler_mar12.json"),
            ]:
                p = d / name
                if p.exists():
                    crawler_files.append((date, p))
        else:
            for date, arg in [
                ("2026-03-10", args.crawler_mar10),
                ("2026-03-11", args.crawler_mar11),
                ("2026-03-12", args.crawler_mar12),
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

    export_to_excel(crawler_rows, partners_rows, out_path, airtable_urls)

    print(f"\nExcel saved: {out_path}")
    print(f"  Sheet 'Crawler': {len(crawler_rows)} rows")
    print(f"  Sheet 'Partner Hubs': {len(partners_rows)} rows")


if __name__ == "__main__":
    main()
