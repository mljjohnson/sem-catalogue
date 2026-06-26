"""
Search every leaf Google Ads account for ads pointing at a given URL pattern.

Use this to figure out whether a "missing" page actually has no ads running,
vs. having ads running on an account we never queried during the backfill.

Usage:
    cd backend && ../.venv/bin/python -m scripts.find_ads_for_url 'best-senior-care'
    cd backend && ../.venv/bin/python -m scripts.find_ads_for_url 'forbes.com/advisor/l/foundation-experts' --days 90

The argument is matched with LIKE '%pattern%' against landing_page_view.unexpanded_final_url.
"""
from __future__ import annotations

import argparse
import logging
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from google.ads.googleads.client import GoogleAdsClient  # noqa: E402
from google.ads.googleads.errors import GoogleAdsException  # noqa: E402

from app.services.google_ads_accounts import load_leaf_accounts  # noqa: E402

YAML_PATH = Path(__file__).resolve().parents[1] / "google-ads.yaml"


def _p(msg: str) -> None:
    print(f"[find_ads] {msg}", flush=True)


def _gaql(pattern: str, days: int) -> str:
    return f"""
    SELECT
      customer.id,
      customer.descriptive_name,
      campaign.name,
      ad_group.name,
      landing_page_view.unexpanded_final_url,
      metrics.impressions,
      metrics.clicks,
      segments.date
    FROM landing_page_view
    WHERE landing_page_view.unexpanded_final_url LIKE '%{pattern}%'
      AND segments.date DURING LAST_{days}_DAYS
      AND metrics.impressions > 0
    LIMIT 100
    """


def search_account(client, account, pattern: str, days: int):
    ga = client.get_service("GoogleAdsService")
    try:
        stream = ga.search_stream(customer_id=account.customer_id, query=_gaql(pattern, days))
        hits = []
        for batch in stream:
            for row in batch.results:
                hits.append({
                    "customer_id": account.customer_id,
                    "customer_name": account.name,
                    "campaign": row.campaign.name,
                    "ad_group": row.ad_group.name,
                    "url": row.landing_page_view.unexpanded_final_url,
                    "date": row.segments.date,
                    "clicks": int(row.metrics.clicks or 0),
                    "impressions": int(row.metrics.impressions or 0),
                })
        return hits, None
    except GoogleAdsException as ex:
        return [], f"{ex.failure.errors[0].error_code}: {ex.failure.errors[0].message}"
    except Exception as ex:  # noqa: BLE001
        return [], f"{type(ex).__name__}: {ex}"


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("pattern", help="Substring to match in unexpanded_final_url (case-sensitive)")
    p.add_argument("--days", type=int, default=30, choices=[7, 14, 30, 90],
                   help="Look back this many days (Google Ads LAST_N_DAYS literal)")
    p.add_argument("--workers", type=int, default=10)
    args = p.parse_args()

    logging.getLogger("google.ads.googleads.client").setLevel(logging.ERROR)

    client = GoogleAdsClient.load_from_storage(str(YAML_PATH))
    accounts = load_leaf_accounts(only_with_campaigns=False)
    _p(f"searching {len(accounts)} accounts for URLs containing '{args.pattern}' over LAST_{args.days}_DAYS")

    all_hits = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(search_account, client, acc, args.pattern, args.days): acc for acc in accounts}
        for i, fut in enumerate(as_completed(futures), start=1):
            hits, err = fut.result()
            if hits:
                acc = next(a for a in accounts if a.customer_id == hits[0]["customer_id"])
                _p(f"  [{i}/{len(accounts)}] HIT {acc.name} ({acc.customer_id}) — {len(hits)} rows")
                all_hits.extend(hits)

    if not all_hits:
        _p("No ads found for that pattern in any account.")
        return 0

    # Summarize
    _p(f"\nTotal hits: {len(all_hits)}")
    # Group by url to make this readable
    by_url: dict = {}
    for h in all_hits:
        key = h["url"]
        if key not in by_url:
            by_url[key] = {"clicks": 0, "impressions": 0, "accounts": set(), "campaigns": set()}
        by_url[key]["clicks"] += h["clicks"]
        by_url[key]["impressions"] += h["impressions"]
        by_url[key]["accounts"].add(f"{h['customer_name']} ({h['customer_id']})")
        by_url[key]["campaigns"].add(h["campaign"])

    print()
    print("=" * 100)
    for url, info in sorted(by_url.items(), key=lambda x: -x[1]["clicks"]):
        print(f"URL: {url}")
        print(f"  clicks={info['clicks']}  impressions={info['impressions']}")
        print(f"  accounts: {', '.join(sorted(info['accounts']))}")
        print(f"  campaigns: {', '.join(sorted(info['campaigns'])[:5])}{'...' if len(info['campaigns']) > 5 else ''}")
        print()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
