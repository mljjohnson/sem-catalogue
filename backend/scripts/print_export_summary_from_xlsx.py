"""Print Slack-style Totals + Per day from existing crawler_and_partners_export.xlsx + live Airtable."""
import sys
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timedelta

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv

load_dotenv(backend_dir / ".env")

import pandas as pd

from app.utils.canonical import normalize_url
from scripts.export_crawler_and_partners_to_excel import get_airtable_urls_set


def iso_to_ddmmyyyy(iso: str) -> str:
    if not iso or len(iso) < 10:
        return iso or ""
    y, m, d = iso[:10].split("-")
    return f"{d}-{m}-{y}"


def march_dates():
    today = datetime.now().date()
    start = today.replace(month=3, day=1)
    if today < start:
        start = start.replace(year=today.year - 1)
    d = start
    out = []
    while d <= today:
        out.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return out


def main():
    xlsx = backend_dir / "data" / "exports" / "crawler_and_partners_export.xlsx"
    if not xlsx.exists():
        print("Missing", xlsx)
        sys.exit(1)

    df_c = pd.read_excel(xlsx, sheet_name="Crawler")
    df_p = pd.read_excel(xlsx, sheet_name="Partner Hubs")
    crawler_rows = df_c.to_dict("records")
    partners_rows = df_p.to_dict("records")

    print("Loaded Crawler rows:", len(crawler_rows), "| Partner Hubs rows:", len(partners_rows))
    print("Fetching Airtable...")
    at = get_airtable_urls_set()
    if not at:
        print("Airtable unavailable")
        sys.exit(1)
    print("Airtable URLs:", len(at), "\n")

    crawler_in_at = sum(
        1 for r in crawler_rows if r.get("postUrl") and normalize_url(str(r["postUrl"])) in at
    )
    partners_in_at = sum(
        1
        for r in partners_rows
        if r.get("production_url") and normalize_url(str(r["production_url"])) in at
    )
    cr_total = len(crawler_rows)
    ph_total = len(partners_rows)
    cr_pct = (100 * crawler_in_at / cr_total) if cr_total else 0.0
    ph_pct = (100 * partners_in_at / ph_total) if ph_total else 0.0

    dates = march_dates()
    crawler_by_date: dict[str, list] = defaultdict(list)
    partners_by_date: dict[str, list] = defaultdict(list)

    for r in crawler_rows:
        sd = r.get("sourceDate")
        if pd.isna(sd):
            continue
        if hasattr(sd, "strftime"):
            sd = sd.strftime("%Y-%m-%d")
        else:
            sd = str(sd)[:10]
        if sd:
            crawler_by_date[sd].append(r)

    for r in partners_rows:
        lmd = r.get("lastModifiedDate")
        if pd.isna(lmd):
            continue
        s = str(lmd)
        if len(s) >= 10:
            partners_by_date[s[:10]].append(r)

    print("Totals")
    print(f"{'Source':<16} {'Total':>8}  {'In Airtable':>12}  {'%':>8}")
    print(f"{'Crawler':<16} {cr_total:>8,}  {crawler_in_at:>12,}  {cr_pct:>7.2f}%")
    print(f"{'Partner Hubs':<16} {ph_total:>8,}  {partners_in_at:>12,}  {ph_pct:>7.2f}%")
    print()
    print("Per day")
    print(f"{'Date':<14} {'Crawler':>8}  {'Crawler in AT':>14}  {'Partner Hubs':>12}  {'Partners in AT':>14}")
    for d in dates:
        cr = crawler_by_date.get(d, [])
        pr = partners_by_date.get(d, [])
        cr_at = sum(
            1 for r in cr if r.get("postUrl") and normalize_url(str(r["postUrl"])) in at
        )
        pr_at = sum(
            1
            for r in pr
            if r.get("production_url") and normalize_url(str(r["production_url"])) in at
        )
        dd = iso_to_ddmmyyyy(d)
        print(f"{dd:<14} {len(cr):>8,}  {cr_at:>14,}  {len(pr):>12,}  {pr_at:>14,}")


if __name__ == "__main__":
    main()
