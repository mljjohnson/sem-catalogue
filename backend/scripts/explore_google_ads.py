"""
Connectivity smoke test for the Google Ads API.

Picks one leaf account with campaigns from accounts_map.json, runs a small
landing_page_view query over the last 7 days, and prints sample rows so we
can eyeball URL format vs pages_sem_inventory.

Usage:
    cd backend && ../.venv/bin/python -m scripts.explore_google_ads
    # or:
    cd backend && ../.venv/bin/python -m scripts.explore_google_ads --customer-id 4269915733
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

# When run as a script we need backend/ on sys.path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.services.google_ads_accounts import load_leaf_accounts  # noqa: E402

YAML_PATH = Path(__file__).resolve().parents[1] / "google-ads.yaml"


GAQL_LANDING_PAGE = """
SELECT
  landing_page_view.unexpanded_final_url,
  metrics.clicks,
  metrics.impressions,
  segments.date
FROM landing_page_view
WHERE segments.date DURING LAST_7_DAYS
  AND metrics.impressions > 0
ORDER BY metrics.clicks DESC
LIMIT 25
"""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--customer-id",
        default=None,
        help="Override the customer ID. Default: first leaf account with has_campaigns=True.",
    )
    parser.add_argument(
        "--show-yaml-keys",
        action="store_true",
        help="Print yaml keys (not values) to verify the file is structured correctly.",
    )
    args = parser.parse_args()

    if args.show_yaml_keys:
        import yaml
        with open(YAML_PATH) as f:
            cfg = yaml.safe_load(f)
        print("yaml top-level keys:", sorted(cfg.keys()))
        for k in cfg:
            v = cfg[k]
            kind = type(v).__name__
            shown = "***" if isinstance(v, str) and v else repr(v)
            print(f"  {k}: <{kind}> {shown}")
        print()

    # Late import so --show-yaml-keys works even if SDK can't load
    from google.ads.googleads.client import GoogleAdsClient
    from google.ads.googleads.errors import GoogleAdsException

    client = GoogleAdsClient.load_from_storage(str(YAML_PATH))
    print(f"Loaded GoogleAdsClient. Version: {client.version}")
    ga_service = client.get_service("GoogleAdsService")

    if args.customer_id:
        cid = args.customer_id.replace("-", "")
        label = f"CID {cid} (override)"
    else:
        leaves = load_leaf_accounts(only_with_campaigns=True)
        if not leaves:
            print("No leaf accounts with campaigns in accounts_map.json", file=sys.stderr)
            return 1
        first = leaves[0]
        cid = first.customer_id
        label = f"{first.name} ({cid})"

    print(f"Querying landing_page_view for {label} ...")
    try:
        stream = ga_service.search_stream(customer_id=cid, query=GAQL_LANDING_PAGE)
        total_rows = 0
        sample_urls = []
        for batch in stream:
            for row in batch.results:
                total_rows += 1
                url = row.landing_page_view.unexpanded_final_url
                clicks = row.metrics.clicks
                impressions = row.metrics.impressions
                date = row.segments.date
                if len(sample_urls) < 25:
                    sample_urls.append((date, clicks, impressions, url))
        print(f"\nGot {total_rows} rows. Sample (date, clicks, impressions, url):")
        for d, c, i, u in sample_urls:
            print(f"  {d}  clicks={c:>5}  imp={i:>7}  {u}")
        return 0
    except GoogleAdsException as ex:
        print(f"GoogleAdsException: request_id={ex.request_id}")
        for err in ex.failure.errors:
            print(f"  error: {err.error_code} - {err.message}")
            if err.location:
                for field_path_element in err.location.field_path_elements:
                    print(f"    on field: {field_path_element.field_name}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
