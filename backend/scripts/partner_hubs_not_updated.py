#!/usr/bin/env python3
"""
Compare Partner Hubs pages with our database.
Fetches ALL pages from Partner Hubs, compares lastModifiedDate with DB last_seen,
and outputs a list of URLs that have NOT been updated in our DB.

A URL is "not updated" if:
- Not in our database, OR
- Partner Hubs lastModifiedDate > our DB last_seen (PH has newer content)

Usage (from backend/):
    python scripts/partner_hubs_not_updated.py
    python scripts/partner_hubs_not_updated.py --direct
    python scripts/partner_hubs_not_updated.py --api-url http://localhost:8083/sem-api/partner-hubs/list-pages
    python scripts/partner_hubs_not_updated.py --direct --write-recatalogue-json

Output: data/exports/partner_hubs_vs_db.xlsx with url, partner_hubs_last_modified, db_last_seen, status (Latest/Not updated)

With --write-recatalogue-json: also writes data/static/recatalogue_ondemand_ph_newer.json
{"urls": [...]} for rows with reason 'PH newer' only. Use with POST /utils/recataloguer-ondemand-list
by temporarily replacing data/static/recatalogue_ondemand_urls.json with that file (one-time batch).

Requires: PARTNERS_HUB_ACCESS_TOKEN in .env
"""
import os
import sys
from datetime import datetime
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv
for p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if p.exists():
        load_dotenv(p)
        break

import argparse
import json
import requests
import pandas as pd
from sqlalchemy import text

from app.models.db import get_session
from app.services.partner_hubs_fetch import fetch_all_partner_hub_pages_sync
from app.utils.canonical import normalize_url


DEFAULT_API_URL = "http://localhost:8083/sem-api/partner-hubs/list-pages"


def _parse_ph_date(s: str | None) -> datetime | None:
    """Parse Partner Hubs ISO date to datetime (date part for comparison)."""
    if not s:
        return None
    try:
        # Handle both "2026-03-13T11:42:08.636Z" and "2026-03-10 18:06:53"
        s = str(s).strip()
        if "T" in s:
            return datetime.fromisoformat(s.replace("Z", "+00:00").split("T")[0])
        return datetime.strptime(s[:10], "%Y-%m-%d")
    except Exception:
        return None


def fetch_all_partner_hubs(api_url: str, access_token: str) -> list[dict]:
    """Fetch ALL pages from Partner Hubs (no since filter)."""
    resp = requests.get(
        api_url,
        params={"access": access_token, "date_field": "lastModifiedDate"},
        timeout=180,
    )
    resp.raise_for_status()
    data = resp.json()
    return data.get("pages", [])


def get_db_url_last_seen(session) -> dict[str, datetime]:
    """Return map: normalized_url -> latest last_seen (date) from pages_sem_inventory."""
    result = session.execute(text("""
        SELECT url, last_seen
        FROM pages_sem_inventory
        WHERE url IS NOT NULL AND url != ''
    """)).fetchall()
    # For each URL we may have multiple rows (different page_ids). Take max last_seen per normalized URL.
    by_norm: dict[str, datetime] = {}
    for url, last_seen in result:
        norm = normalize_url(url)
        if not norm:
            continue
        ls = last_seen
        if ls is None:
            continue
        try:
            if hasattr(ls, "year"):  # date or datetime
                dt = datetime.combine(ls, datetime.min.time()) if not hasattr(ls, "hour") or ls.hour == 0 else ls
            else:
                dt = datetime.strptime(str(ls)[:10], "%Y-%m-%d")
        except Exception:
            continue
        if norm not in by_norm or dt > by_norm[norm]:
            by_norm[norm] = dt
    return by_norm


def main():
    parser = argparse.ArgumentParser(
        description="List Partner Hubs URLs not updated in our database"
    )
    parser.add_argument("--api-url", default=DEFAULT_API_URL, help="Partner Hubs list-pages API URL (ignored if --direct)")
    parser.add_argument(
        "--direct",
        action="store_true",
        help="Fetch hubs directly (same as daily task); no local FastAPI required",
    )
    parser.add_argument("--access", help="Access token (overrides env)")
    parser.add_argument(
        "--write-recatalogue-json",
        nargs="?",
        const="default",
        metavar="PATH",
        help=(
            "After comparison, write {\"urls\": [...]} for PH-newer rows only. "
            "Default path: data/static/recatalogue_ondemand_ph_newer.json"
        ),
    )
    args = parser.parse_args()

    token = args.access or os.getenv("PARTNERS_HUB_ACCESS_TOKEN")
    if not token:
        print("[X] PARTNERS_HUB_ACCESS_TOKEN not set. Set in .env or use --access TOKEN")
        sys.exit(1)

    print("Fetching ALL pages from Partner Hubs (no date filter)...")
    if args.direct:
        ph_pages = fetch_all_partner_hub_pages_sync(token, timeout=180.0)
        print("  (mode: --direct, aggregated from hub endpoints)")
    else:
        ph_pages = fetch_all_partner_hubs(args.api_url, token)
    print(f"  Partner Hubs: {len(ph_pages)} pages")

    print("Loading DB URLs and last_seen...")
    with get_session() as session:
        db_map = get_db_url_last_seen(session)
    print(f"  Database: {len(db_map)} unique URLs")

    # Build full comparison: ALL Partner Hubs pages with both dates and status
    all_rows: list[dict] = []
    not_updated: list[dict] = []
    for p in ph_pages:
        prod_url = p.get("production_url") or p.get("url") or ""
        if not prod_url:
            continue
        norm = normalize_url(prod_url)
        ph_date = _parse_ph_date(p.get("lastModifiedDate"))
        ph_date_str = p.get("lastModifiedDate") or ""
        db_last = db_map.get(norm)
        db_last_str = str(db_last.date()) if db_last and hasattr(db_last, "date") else (str(db_last) if db_last else "")

        if db_last is None:
            status = "Not updated"
            reason = "Not in DB"
            not_updated.append({"url": prod_url, "lastModifiedDate": ph_date_str, "db_last_seen": None, "reason": "Not in DB"})
        elif ph_date and ph_date.date() > db_last.date():
            status = "Not updated"
            reason = "PH newer"
            not_updated.append({"url": prod_url, "lastModifiedDate": ph_date_str, "db_last_seen": db_last_str, "reason": "PH newer"})
        else:
            status = "Latest"
            reason = "Up to date"

        all_rows.append({
            "url": prod_url,
            "partner_hubs_last_modified": ph_date_str,
            "db_last_seen": db_last_str if db_last_str else "—",
            "status": status,
            "reason": reason,
        })

    print(f"\n{'='*70}")
    print("PARTNER HUBS vs DATABASE")
    print(f"{'='*70}")
    print(f"  Partner Hubs total:  {len(ph_pages)}")
    print(f"  Latest (up to date): {len(all_rows) - len(not_updated)}")
    print(f"  Not updated:         {len(not_updated)}")
    print(f"    - Not in DB:      {sum(1 for x in not_updated if x.get('reason') == 'Not in DB')}")
    print(f"    - PH newer:       {sum(1 for x in not_updated if x.get('reason') == 'PH newer')}")
    print(f"{'='*70}\n")

    # Always export Excel with ALL rows (both dates + status)
    out_dir = backend_dir / "data" / "exports"
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path = out_dir / f"partner_hubs_vs_db_{ts}.xlsx"
    df = pd.DataFrame(all_rows)
    df.to_excel(out_path, index=False)
    print(f"Excel saved: {out_path} ({len(all_rows)} rows)")
    print(f"  Columns: url, partner_hubs_last_modified, db_last_seen, status, reason (Not in DB / PH newer / Up to date)")

    if not_updated:
        # Print sample
        print("\nSample not updated (first 20):")
        for i, row in enumerate(not_updated[:20], 1):
            reason = row.get("reason", "")
            print(f"  {i:3}. {row['url'][:65]}... | {reason}")

        # Also write plain URL list for not-updated only
        url_list_path = out_dir / "partner_hubs_not_updated_urls.txt"
        with open(url_list_path, "w", encoding="utf-8") as f:
            for row in not_updated:
                f.write(row["url"] + "\n")
        print(f"\nNot-updated URL list: {url_list_path}")

    if args.write_recatalogue_json:
        ph_newer = [row["url"] for row in not_updated if row.get("reason") == "PH newer"]
        # Dedupe by normalized URL, preserve first occurrence order
        seen: set[str] = set()
        unique_urls: list[str] = []
        for u in ph_newer:
            n = normalize_url(u)
            if not n or n in seen:
                continue
            seen.add(n)
            unique_urls.append(u.strip())

        if args.write_recatalogue_json == "default":
            json_path = backend_dir / "data" / "static" / "recatalogue_ondemand_ph_newer.json"
        else:
            json_path = Path(args.write_recatalogue_json).expanduser()
        json_path.parent.mkdir(parents=True, exist_ok=True)
        json_path.write_text(
            json.dumps({"urls": unique_urls}, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        print(
            f"\nRecatalogue JSON (PH newer only): {json_path} ({len(unique_urls)} URLs)\n"
            "  One-time batch: copy/rename to data/static/recatalogue_ondemand_urls.json on the API host, "
            "then POST /utils/recataloguer-ondemand-list once; daily tasks will pick up new uncatalogued rows."
        )


if __name__ == "__main__":
    main()
