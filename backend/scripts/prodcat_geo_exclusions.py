#!/usr/bin/env python3
"""
Discover per-state (geo) exclusions for Product Catalogue products.

WHY THIS IS INDIRECT
--------------------
Geo exclusions are stored in the Product Catalogue as a `ProductGeoExclusion`
table (product_id -> region_id / sub_region_id), exposed ONLY on the management
GraphQL endpoint via `productGeoExclusionsConnection`. Our PROD_CAT_API_KEY can
introspect that schema but is NOT authorized to read it:

    productGeoExclusionsConnection -> "User not authorized to perform operation"

The public GraphQL endpoint exposes no geo/exclusion field at all. However every
public product query accepts `region` / `subRegion` filter arguments, and the API
applies the exclusion table when resolving them. So we can recover the exclusion
list by DIFFING: ask for a subvertical's products with no geo filter (baseline),
then once per state, and whatever drops out is excluded in that state.

Validated against a known case: RTIKOUSTD (Geico, RentersInsurance) returns
exclusions MS + RI via both the per-product probe and the subvertical diff.
Sanity check: a bogus subRegion ("ZZ") still returns the product, so a null/absent
result reflects a real exclusion rather than an unrecognised region code.

COST
----
The diff mode is the cheap one: 1 + 51 calls per subvertical returns the full
exclusion map for every product in it. Per-product probing costs 51 calls for a
single product, so prefer --vertical / --all for anything bulk.

Usage (from backend/):
    ../.venv/bin/python -m scripts.prodcat_geo_exclusions --product RTIKOUSTD
    ../.venv/bin/python -m scripts.prodcat_geo_exclusions --vertical RentersInsurance
    ../.venv/bin/python -m scripts.prodcat_geo_exclusions --vertical RentersInsurance --csv out.csv
    ../.venv/bin/python -m scripts.prodcat_geo_exclusions --all --csv all_exclusions.csv
    ../.venv/bin/python -m scripts.prodcat_geo_exclusions --list-verticals

Requires: PROD_CAT_API_KEY (or PROD_CAT) in .env

Caveats:
  - Only states/DC are probed (see US_SUBREGIONS). Because an unrecognised code
    behaves like "no exclusion", we cannot enumerate valid subRegion codes by
    probing; territories (PR, GU, VI, ...) are opt-in via --subregions.
  - A product excluded at REGION level (whole country) rather than subRegion will
    be absent from the baseline entirely and so will not appear here.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv  # noqa: E402

for _p in [backend_dir / ".env", backend_dir.parent / ".env", Path(".env")]:
    if _p.exists():
        load_dotenv(_p)
        break

import requests  # noqa: E402

from scripts.export_prodcat_full import (  # noqa: E402
    PRODCAT_URL_PRODUCTION,
    PRODCAT_URL_STAGING,
)

US_SUBREGIONS = [
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
    "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY", "DC",
]

DEFAULT_REGION = "US"


def _p(msg: str) -> None:
    print(f"[geo_exclusions] {msg}", flush=True)


def _get_key() -> str:
    key = os.getenv("PROD_CAT_API_KEY") or os.getenv("PROD_CAT")
    if not key:
        raise RuntimeError("PROD_CAT_API_KEY not set in .env")
    return key


class Client:
    def __init__(self, base_url: str, key: str):
        self.base_url = base_url
        self.key = key
        self.session = requests.Session()

    def query(self, q: str, *, retries: int = 3) -> dict:
        last = None
        for attempt in range(retries):
            try:
                r = self.session.post(
                    self.base_url,
                    json={"query": q},
                    headers={"Content-Type": "application/json", "Authorization": self.key},
                    timeout=180,
                )
                r.raise_for_status()
                d = r.json()
                if d.get("errors"):
                    raise RuntimeError("; ".join(e.get("message", "?") for e in d["errors"][:3]))
                return d.get("data") or {}
            except Exception as exc:  # noqa: BLE001
                last = exc
        raise RuntimeError(f"query failed after {retries} attempts: {last}")


def discover_subverticals(client: Client) -> list[str]:
    """Return every subvertical that has an active<X>Products query, from introspection.

    Preferred over the hardcoded SUBVERTICALS_CANONICAL list, which is missing
    ~16 newer subverticals (AiCompanion, Electrolyte, StdTesting, ...).
    """
    data = client.query("{ __schema { queryType { fields { name } } } }")
    names = [f["name"] for f in data["__schema"]["queryType"]["fields"]]
    out = []
    for n in names:
        m = re.match(r"^active(.+)Products$", n)
        if m:
            out.append(m.group(1))
    return sorted(out)


def _product_ids(client: Client, sub_vertical: str, sub_region: str | None, region: str) -> set[str]:
    args = []
    if sub_region:
        args.append(f'region: "{region}", subRegion: "{sub_region}"')
    arg_str = f"({', '.join(args)})" if args else ""
    q = f"{{ active{sub_vertical}Products{arg_str} {{ productIdentifier }} }}"
    data = client.query(q)
    rows = data.get(f"active{sub_vertical}Products") or []
    return {r["productIdentifier"] for r in rows if r.get("productIdentifier")}


def exclusions_for_subvertical(
    client: Client,
    sub_vertical: str,
    subregions: list[str],
    region: str = DEFAULT_REGION,
    workers: int = 10,
) -> tuple[dict[str, list[str]], int]:
    """Return {productIdentifier: [excluded states]} plus the baseline product count."""
    baseline = _product_ids(client, sub_vertical, None, region)
    if not baseline:
        return {}, 0

    excluded: dict[str, list[str]] = defaultdict(list)

    def one(state: str):
        try:
            present = _product_ids(client, sub_vertical, state, region)
        except Exception as exc:  # noqa: BLE001
            _p(f"  WARN {sub_vertical}/{state}: {exc}")
            return state, None
        return state, baseline - present

    with ThreadPoolExecutor(workers) as ex:
        for state, missing in ex.map(one, subregions):
            if not missing:
                continue
            for pid in missing:
                excluded[pid].append(state)

    for pid in excluded:
        excluded[pid].sort()
    return dict(excluded), len(baseline)


def find_subvertical_for_product(client: Client, product_id: str) -> str | None:
    q = (
        "{ activeProductsSearch(productIdentifier: "
        f'"{product_id}"'
        ", limit: 5) { productIdentifier name subVerticalIdentifier } }"
    )
    rows = client.query(q).get("activeProductsSearch") or []
    for r in rows:
        if r.get("productIdentifier") == product_id:
            return r.get("subVerticalIdentifier")
    return rows[0].get("subVerticalIdentifier") if rows else None


def product_names(client: Client, sub_vertical: str) -> dict[str, str]:
    q = (
        "{ activeProductsSearch(subVerticalIdentifier: "
        f'"{sub_vertical}"'
        ", limit: 10000) { productIdentifier name internalName } }"
    )
    try:
        rows = client.query(q).get("activeProductsSearch") or []
    except Exception:
        return {}
    return {r["productIdentifier"]: (r.get("name") or r.get("internalName") or "") for r in rows}


def main() -> None:
    ap = argparse.ArgumentParser(description="Discover per-state geo exclusions in the Product Catalogue")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--product", help="Single productIdentifier, e.g. RTIKOUSTD")
    g.add_argument("--vertical", help="Subvertical identifier, e.g. RentersInsurance")
    g.add_argument("--all", action="store_true", help="Every subvertical (slow: ~52 calls each)")
    g.add_argument("--list-verticals", action="store_true", help="List subverticals with a products query")
    ap.add_argument("--subregions", help="Comma-separated state codes to probe (default: 50 states + DC)")
    ap.add_argument("--region", default=DEFAULT_REGION, help=f"Region code (default {DEFAULT_REGION})")
    ap.add_argument("--workers", type=int, default=10)
    ap.add_argument("--staging", action="store_true", help="Use the staging endpoint (default: production)")
    ap.add_argument("--csv", help="Write results to this CSV path")
    ap.add_argument("--json", dest="json_out", help="Write results to this JSON path")
    args = ap.parse_args()

    base_url = PRODCAT_URL_STAGING if args.staging else PRODCAT_URL_PRODUCTION
    client = Client(base_url, _get_key())
    _p(f"endpoint: {base_url}")

    if args.list_verticals:
        subs = discover_subverticals(client)
        _p(f"{len(subs)} subverticals with an active<X>Products query:")
        for s in subs:
            print(f"  {s}")
        return

    subregions = [s.strip().upper() for s in args.subregions.split(",")] if args.subregions else US_SUBREGIONS

    targets: list[str]
    focus_product: str | None = None
    if args.product:
        focus_product = args.product.strip()
        sv = find_subvertical_for_product(client, focus_product)
        if not sv:
            _p(f"could not resolve a subvertical for {focus_product} - is it an active product?")
            sys.exit(1)
        _p(f"{focus_product} is in subvertical {sv}")
        targets = [sv]
    elif args.vertical:
        targets = [args.vertical]
    else:
        targets = discover_subverticals(client)
        _p(f"scanning all {len(targets)} subverticals")

    FIELDS = [
        "productIdentifier",
        "name",
        "subVerticalIdentifier",
        "excluded_state_count",
        "excluded_states",
    ]

    # Write the CSV incrementally (flushed per subvertical). A full --all scan is
    # ~143 subverticals x 52 calls and can take a while; if it is interrupted we
    # still want everything found so far on disk rather than losing the lot.
    csv_fh = None
    csv_writer = None
    if args.csv:
        out = Path(args.csv)
        out.parent.mkdir(parents=True, exist_ok=True)
        csv_fh = out.open("w", newline="", encoding="utf-8")
        csv_writer = csv.DictWriter(csv_fh, fieldnames=FIELDS)
        csv_writer.writeheader()
        csv_fh.flush()

    rows: list[dict] = []
    try:
        for i, sv in enumerate(targets, 1):
            try:
                excl, total = exclusions_for_subvertical(
                    client, sv, subregions, region=args.region, workers=args.workers
                )
            except Exception as exc:  # noqa: BLE001
                _p(f"[{i}/{len(targets)}] {sv}: FAILED {exc}")
                continue
            names = product_names(client, sv) if excl else {}
            _p(f"[{i}/{len(targets)}] {sv}: {len(excl)}/{total} products have state exclusions")
            new_rows = [
                {
                    "productIdentifier": pid,
                    "name": names.get(pid, ""),
                    "subVerticalIdentifier": sv,
                    "excluded_state_count": len(states),
                    "excluded_states": ",".join(states),
                }
                for pid, states in sorted(excl.items())
            ]
            rows.extend(new_rows)
            if csv_writer and new_rows:
                csv_writer.writerows(new_rows)
                csv_fh.flush()
    except KeyboardInterrupt:
        _p("interrupted - partial results retained")
    finally:
        if csv_fh:
            csv_fh.close()
            _p(f"CSV written: {args.csv} ({len(rows)} rows)")

    if focus_product:
        mine = [r for r in rows if r["productIdentifier"] == focus_product]
        print()
        if mine:
            r = mine[0]
            _p(f"RESULT {focus_product} ({r['name']}) excluded in {r['excluded_state_count']} states: {r['excluded_states']}")
        else:
            _p(f"RESULT {focus_product} has no state exclusions across {len(subregions)} probed regions")

    if not rows:
        _p("no exclusions found")
    else:
        print()
        _p(f"{len(rows)} products with state exclusions")
        for r in rows[:40]:
            print(f"  {r['productIdentifier']:12} {r['name'][:28]:30} {r['subVerticalIdentifier']:24} {r['excluded_states']}")
        if len(rows) > 40:
            print(f"  ... and {len(rows) - 40} more")

    if args.json_out and rows:
        out = Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(rows, indent=2))
        _p(f"JSON written: {out}")


if __name__ == "__main__":
    main()
