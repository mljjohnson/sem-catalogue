"""
Query the master MCC for currently accessible leaf accounts and write
backend/accounts_live.json. This is the source of truth used by the daily
sync — accounts_map.json is a historical snapshot that gets stale.

Usage:
    cd backend && ../.venv/bin/python -m scripts.refresh_ads_accounts
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from google.ads.googleads.client import GoogleAdsClient  # noqa: E402

from app.services.google_ads_accounts import master_mcc_id  # noqa: E402

YAML_PATH = Path(__file__).resolve().parents[1] / "google-ads.yaml"
OUTPUT_PATH = Path(__file__).resolve().parents[1] / "accounts_live.json"

# Walks the customer_client tree under the master MCC. ENABLED + non-manager + status_ok only.
GAQL = """
SELECT
  customer_client.id,
  customer_client.descriptive_name,
  customer_client.manager,
  customer_client.status,
  customer_client.currency_code,
  customer_client.time_zone,
  customer_client.level
FROM customer_client
WHERE customer_client.status = 'ENABLED'
"""


def main() -> int:
    client = GoogleAdsClient.load_from_storage(str(YAML_PATH))
    ga_service = client.get_service("GoogleAdsService")
    mcc = master_mcc_id()
    print(f"Walking customer_client under master MCC {mcc} ...", flush=True)

    stream = ga_service.search_stream(customer_id=mcc, query=GAQL)
    leaves = []
    managers = 0
    for batch in stream:
        for row in batch.results:
            cc = row.customer_client
            if cc.manager:
                managers += 1
                continue
            leaves.append({
                "customer_id": str(cc.id),
                "name": cc.descriptive_name,
                "currency": cc.currency_code,
                "timezone": cc.time_zone,
                "level": int(cc.level),
            })

    # Dedupe by customer_id (the same leaf can show up under multiple manager paths).
    seen = {}
    for a in leaves:
        seen[a["customer_id"]] = a
    leaves = sorted(seen.values(), key=lambda a: a["name"])

    out = {
        "master_mcc": mcc,
        "generated_at": datetime.utcnow().isoformat(),
        "leaf_accounts": leaves,
    }
    OUTPUT_PATH.write_text(json.dumps(out, indent=2))
    print(f"Wrote {len(leaves)} ENABLED leaf accounts to {OUTPUT_PATH}", flush=True)
    print(f"(Skipped {managers} manager accounts.)", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
