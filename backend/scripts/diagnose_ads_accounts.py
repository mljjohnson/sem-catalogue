"""
Diagnostic for the ads accounts walk. Compares what we see in the live API
against accounts_map.json to figure out why the live count is so much lower
than the map.

Usage:
    cd backend && ../.venv/bin/python -m scripts.diagnose_ads_accounts
"""
from __future__ import annotations

import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from google.ads.googleads.client import GoogleAdsClient  # noqa: E402

from app.services.google_ads_accounts import master_mcc_id, accounts_map_path  # noqa: E402

YAML_PATH = Path(__file__).resolve().parents[1] / "google-ads.yaml"


GAQL_ALL = """
SELECT
  customer_client.id,
  customer_client.descriptive_name,
  customer_client.manager,
  customer_client.status,
  customer_client.level,
  customer_client.hidden
FROM customer_client
"""


def stale_map_cids() -> dict:
    data = json.loads(accounts_map_path().read_text())
    out = {}

    def walk(node):
        if not node.get("is_manager"):
            out[str(node.get("customer_id"))] = node.get("name") or ""
        for child in node.get("children") or []:
            walk(child)

    for n in data.get("accounts", []):
        walk(n)
    return out


def query_under(client, mcc_id: str) -> list[dict]:
    ga = client.get_service("GoogleAdsService")
    rows = []
    try:
        stream = ga.search_stream(customer_id=mcc_id, query=GAQL_ALL)
        for batch in stream:
            for row in batch.results:
                cc = row.customer_client
                rows.append({
                    "id": str(cc.id),
                    "name": cc.descriptive_name,
                    "manager": cc.manager,
                    "status": str(cc.status),
                    "level": int(cc.level),
                    "hidden": bool(cc.hidden),
                })
    except Exception as ex:  # noqa: BLE001
        print(f"  ERROR querying under {mcc_id}: {type(ex).__name__}: {ex}", flush=True)
    return rows


def main() -> int:
    client = GoogleAdsClient.load_from_storage(str(YAML_PATH))
    master = master_mcc_id()

    print(f"=== STEP 1: query customer_client from master MCC {master}, NO filters ===")
    all_rows = query_under(client, master)
    print(f"Total rows returned: {len(all_rows)}")

    # Breakdown by status
    by_status = Counter(r["status"] for r in all_rows)
    print("\nBy status:")
    for status, n in by_status.most_common():
        print(f"  {status:30s} {n}")

    # Breakdown by manager flag
    print("\nBy manager flag:")
    managers = sum(1 for r in all_rows if r["manager"])
    leaves = sum(1 for r in all_rows if not r["manager"])
    print(f"  manager=True:  {managers}")
    print(f"  manager=False: {leaves}")

    # By level (depth in tree)
    by_level = Counter(r["level"] for r in all_rows)
    print("\nBy level (depth from master MCC):")
    for level in sorted(by_level):
        print(f"  level {level}: {by_level[level]}")

    # Compare with stale map
    print(f"\n=== STEP 2: compare with accounts_map.json (stale snapshot) ===")
    stale = stale_map_cids()
    live_leaf_ids = {r["id"] for r in all_rows if not r["manager"]}
    live_enabled_leaf_ids = {r["id"] for r in all_rows if not r["manager"] and r["status"] == "CustomerStatus.ENABLED"}

    in_map_not_in_live = set(stale.keys()) - live_leaf_ids
    in_live_not_in_map = live_leaf_ids - set(stale.keys())
    in_both = set(stale.keys()) & live_leaf_ids

    print(f"Stale-map leaves: {len(stale)}")
    print(f"Live leaves (any status):     {len(live_leaf_ids)}")
    print(f"Live leaves (ENABLED only):   {len(live_enabled_leaf_ids)}")
    print(f"In both:                      {len(in_both)}")
    print(f"In map but missing from live: {len(in_map_not_in_live)}")
    print(f"In live but new since map:    {len(in_live_not_in_map)}")

    if in_map_not_in_live:
        print(f"\nFirst 20 missing-from-live accounts (probably deactivated since 2025-10-27):")
        sample = list(in_map_not_in_live)[:20]
        for cid in sample:
            print(f"  {cid}  {stale[cid]}")

    # STEP 3: did we get all expected sub-MCCs?
    print(f"\n=== STEP 3: walk into each manager (level > 0) to find anything missed ===")
    manager_ids = [r["id"] for r in all_rows if r["manager"]]
    print(f"{len(manager_ids)} managers to walk.")
    extra_leaves: dict[str, dict] = {}
    for mgr in manager_ids:
        rows = query_under(client, mgr)
        for r in rows:
            if not r["manager"] and r["id"] not in live_leaf_ids:
                extra_leaves[r["id"]] = r
    print(f"Leaves found via sub-MCC traversal NOT seen from master: {len(extra_leaves)}")
    if extra_leaves:
        print("First 10 newly found:")
        for cid, r in list(extra_leaves.items())[:10]:
            print(f"  {cid}  {r['name']}  status={r['status']}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
