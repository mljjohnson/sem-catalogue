#!/usr/bin/env python3
"""
Compare live URLs according to Google Ads vs. what we hold from Airtable.

Hypothesis being tested: the Google Ads API (page_ads_traffic) may be a more
complete source of "live" URLs than the Airtable-sourced SEM inventory
(pages_sem_inventory). This script quantifies the overlap and the gaps.

Definitions (per request):
  - "Live" on the Google Ads side  = a URL with >= MIN_CLICKS clicks summed
    across all customer accounts within the last WINDOW_DAYS days of available
    ads data (window anchored on MAX(date) in page_ads_traffic, so ads-sync lag
    does not silently empty the window).
  - "Present" on the Airtable side = the URL exists in pages_sem_inventory at
    all (latest version per page_id), regardless of page_status.

Both sides are re-normalized in Python with app.utils.canonical.normalize_url so
the comparison never depends on stored collation or historical normalization.

Output: one multi-tab .xlsx workbook plus one CSV per tab, written to
  backend/data/exports/ads_vs_airtable_<YYYY-MM-DD>/

Tabs:
  1. Summary                    - counts + parameters used
  2. Ads_live_not_in_Airtable   - the key bucket for the hypothesis
  3. Airtable_not_in_Ads_live   - SEM inventory URLs with < threshold recent ads
  4. Overlap                    - URLs live in Ads AND present in Airtable
  5. Ads_urls_with_params       - SEPARATE analysis: raw ads URLs carrying query
                                  params (params are stripped by normalization)

Run (from anywhere):
  backend/.venv/bin/python backend/scripts/compare_google_ads_vs_airtable.py
Optional overrides:
  --min-clicks 60 --window-days 30 --anchor-today
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlparse, parse_qs

# Add backend/ to path so `app...` imports resolve
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import pandas as pd  # noqa: E402
import sqlalchemy as sa  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.utils.canonical import normalize_url  # noqa: E402


DEFAULT_MIN_CLICKS = 60
DEFAULT_WINDOW_DAYS = 30


def _params_beyond_check_b(raw_url: str) -> bool:
    """True if the raw URL carries any query param other than check=b."""
    try:
        q = parse_qs(urlparse(raw_url).query)
    except Exception:
        return False
    if not q:
        return False
    # check=b is the only param normalization preserves; anything else is "extra"
    extras = {k: v for k, v in q.items() if not (k == "check" and v == ["b"])}
    return bool(extras)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--min-clicks", type=int, default=DEFAULT_MIN_CLICKS,
                    help=f"Min clicks in window to count a URL as live (default {DEFAULT_MIN_CLICKS})")
    ap.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS,
                    help=f"Trailing window size in days (default {DEFAULT_WINDOW_DAYS})")
    ap.add_argument("--anchor-today", action="store_true",
                    help="Anchor the window on today instead of MAX(date) in ads data")
    args = ap.parse_args()

    min_clicks = args.min_clicks
    window_days = args.window_days

    with get_session() as session:
        # --- Anchor + window -------------------------------------------------
        max_ads_date = session.execute(
            sa.text("SELECT MAX(date) FROM page_ads_traffic")
        ).scalar()
        if max_ads_date is None:
            print("ERROR: page_ads_traffic is empty — no Google Ads data to compare.",
                  file=sys.stderr)
            return 1
        if isinstance(max_ads_date, str):
            max_ads_date = date.fromisoformat(max_ads_date)

        anchor = date.today() if args.anchor_today else max_ads_date
        window_start = anchor - timedelta(days=window_days - 1)

        print(f"Ads data max date : {max_ads_date}")
        print(f"Window anchor     : {anchor} ({'today' if args.anchor_today else 'max ads date'})")
        print(f"Window            : {window_start} .. {anchor}  ({window_days} days)")
        print(f"Live threshold    : >= {min_clicks} clicks in window\n")

        # --- Google Ads side: clicks per URL within the window ---------------
        # Group by stored url_normalized; we re-normalize the key in Python below.
        ads_rows = session.execute(
            sa.text(
                """
                SELECT url_normalized,
                       SUM(clicks)                 AS clicks,
                       SUM(impressions)            AS impressions,
                       MIN(date)                   AS first_date,
                       MAX(date)                   AS last_date,
                       COUNT(DISTINCT customer_id) AS n_customers
                  FROM page_ads_traffic
                 WHERE date >= :ws AND date <= :we
                 GROUP BY url_normalized
                """
            ),
            {"ws": window_start, "we": anchor},
        ).mappings().all()

        # Fold to canonical key (re-normalize to defeat any stored drift)
        ads_live: dict[str, dict] = {}
        for r in ads_rows:
            key = normalize_url(r["url_normalized"] or "")
            if not key:
                continue
            agg = ads_live.setdefault(
                key,
                {"url": key, "clicks": 0, "impressions": 0,
                 "first_date": r["first_date"], "last_date": r["last_date"],
                 "n_customers": 0},
            )
            agg["clicks"] += int(r["clicks"] or 0)
            agg["impressions"] += int(r["impressions"] or 0)
            agg["n_customers"] = max(agg["n_customers"], int(r["n_customers"] or 0))
            if r["first_date"] and (agg["first_date"] is None or r["first_date"] < agg["first_date"]):
                agg["first_date"] = r["first_date"]
            if r["last_date"] and (agg["last_date"] is None or r["last_date"] > agg["last_date"]):
                agg["last_date"] = r["last_date"]

        ads_live = {k: v for k, v in ads_live.items() if v["clicks"] >= min_clicks}
        print(f"Google Ads live URLs (>= {min_clicks} clicks / {window_days}d): {len(ads_live)}")

        # --- Airtable side: latest inventory row per page_id -----------------
        inv_rows = session.execute(
            sa.text(
                """
                SELECT t.url, t.page_status, t.channel, t.team, t.brand
                  FROM pages_sem_inventory t
                  JOIN (
                        SELECT page_id, MAX(id) AS max_id
                          FROM pages_sem_inventory
                         GROUP BY page_id
                  ) latest ON latest.page_id = t.page_id AND latest.max_id = t.id
                """
            )
        ).mappings().all()

        inventory: dict[str, dict] = {}
        for r in inv_rows:
            key = normalize_url(r["url"] or "")
            if not key:
                continue
            # keep first seen (latest per page already); dupes across page_ids collapse
            inventory.setdefault(key, {
                "url": key,
                "page_status": r["page_status"],
                "channel": r["channel"],
                "team": r["team"],
                "brand": r["brand"],
            })
        print(f"Airtable/SEM inventory URLs (distinct, latest per page): {len(inventory)}")

        # --- publish_status enrichment (all-time signal) ---------------------
        ps_rows = session.execute(
            sa.text(
                """
                SELECT url_normalized, first_traffic_date, last_traffic_date,
                       total_clicks
                  FROM page_publish_status
                """
            )
        ).mappings().all()
        publish: dict[str, dict] = {}
        for r in ps_rows:
            key = normalize_url(r["url_normalized"] or "")
            if not key:
                continue
            publish[key] = dict(r)

        # --- Buckets ---------------------------------------------------------
        ads_keys = set(ads_live)
        inv_keys = set(inventory)

        ads_not_air = sorted(ads_keys - inv_keys)
        air_not_ads = sorted(inv_keys - ads_keys)
        overlap = sorted(ads_keys & inv_keys)

        def ads_extra(k: str) -> dict:
            a = ads_live[k]
            p = publish.get(k, {})
            return {
                "url": k,
                "clicks_window": a["clicks"],
                "impressions_window": a["impressions"],
                "customers_window": a["n_customers"],
                "first_date_window": a["first_date"],
                "last_date_window": a["last_date"],
                "all_time_total_clicks": p.get("total_clicks"),
                "all_time_last_traffic_date": p.get("last_traffic_date"),
            }

        df_ads_not_air = pd.DataFrame(
            [ads_extra(k) for k in ads_not_air]
        ).sort_values("clicks_window", ascending=False) if ads_not_air else pd.DataFrame()

        df_air_not_ads = pd.DataFrame([
            {
                "url": k,
                "page_status": inventory[k]["page_status"],
                "channel": inventory[k]["channel"],
                "team": inventory[k]["team"],
                "brand": inventory[k]["brand"],
                "any_ads_traffic_ever": k in publish,
                "all_time_last_traffic_date": publish.get(k, {}).get("last_traffic_date"),
                "all_time_total_clicks": publish.get(k, {}).get("total_clicks"),
            }
            for k in air_not_ads
        ])

        df_overlap = pd.DataFrame([
            {
                **ads_extra(k),
                "page_status": inventory[k]["page_status"],
                "channel": inventory[k]["channel"],
                "team": inventory[k]["team"],
                "brand": inventory[k]["brand"],
            }
            for k in overlap
        ])
        if not df_overlap.empty:
            df_overlap = df_overlap.sort_values("clicks_window", ascending=False)

        # --- Tab 5: raw ads URLs carrying params (separate analysis) ---------
        param_rows = session.execute(
            sa.text(
                """
                SELECT url_raw, url_normalized,
                       SUM(clicks)      AS clicks,
                       SUM(impressions) AS impressions
                  FROM page_ads_traffic
                 WHERE date >= :ws AND date <= :we
                 GROUP BY url_raw, url_normalized
                """
            ),
            {"ws": window_start, "we": anchor},
        ).mappings().all()

        param_records = []
        for r in param_rows:
            raw = r["url_raw"] or ""
            if not _params_beyond_check_b(raw):
                continue
            norm = normalize_url(r["url_normalized"] or "")
            param_records.append({
                "url_raw": raw,
                "url_normalized": norm,
                "clicks_window": int(r["clicks"] or 0),
                "impressions_window": int(r["impressions"] or 0),
                "normalized_in_airtable": norm in inv_keys,
                "query_string": urlparse(raw).query,
            })
        df_params = pd.DataFrame(param_records)
        if not df_params.empty:
            df_params = df_params.sort_values("clicks_window", ascending=False)

    # --- Summary -------------------------------------------------------------
    summary = pd.DataFrame([
        ("Ads data max date", str(max_ads_date)),
        ("Window anchor", str(anchor)),
        ("Window start", str(window_start)),
        ("Window days", window_days),
        ("Live click threshold", min_clicks),
        ("Google Ads live URLs", len(ads_keys)),
        ("Airtable inventory URLs", len(inv_keys)),
        ("Live in Ads but NOT in Airtable", len(ads_not_air)),
        ("In Airtable but NOT live in Ads", len(air_not_ads)),
        ("Overlap (live in Ads AND in Airtable)", len(overlap)),
        ("% of Ads-live URLs missing from Airtable",
         f"{(len(ads_not_air) / len(ads_keys) * 100):.1f}%" if ads_keys else "n/a"),
        ("Ads URLs carrying extra params (tab 5)", len(df_params)),
    ], columns=["metric", "value"])

    # --- Write outputs -------------------------------------------------------
    out_dir = backend_dir / "data" / "exports" / f"ads_vs_airtable_{date.today().isoformat()}"
    out_dir.mkdir(parents=True, exist_ok=True)

    sheets = {
        "Summary": summary,
        "Ads_live_not_in_Airtable": df_ads_not_air,
        "Airtable_not_in_Ads_live": df_air_not_ads,
        "Overlap": df_overlap,
        "Ads_urls_with_params": df_params,
    }

    xlsx_path = out_dir / "ads_vs_airtable.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as xw:
        for name, df in sheets.items():
            (df if not df.empty else pd.DataFrame({"(no rows)": []})).to_excel(
                xw, sheet_name=name[:31], index=False
            )

    for name, df in sheets.items():
        (df if not df.empty else pd.DataFrame()).to_csv(
            out_dir / f"{name}.csv", index=False
        )

    print("\n=== Summary ===")
    print(summary.to_string(index=False))
    print(f"\nWorkbook : {xlsx_path}")
    print(f"CSVs     : {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
