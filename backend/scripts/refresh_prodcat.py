#!/usr/bin/env python3
"""
Refresh the prodcat_lookup + products tables directly from the Product Catalogue
PRODUCTION GraphQL API. Replaces the old manual chain (export to Excel ->
build_prodcat_lookups_from_excel.py -> import_prodcat_lookup.py), which relied on
the now-dead PROD_CAT key and dropped brandIdentifier before the DB load.

What it pulls:
  Pass A  (cheap, ~1 call per subvertical):
      activeProductsSearch -> productIdentifier, brandIdentifier, name, subvertical
      activeBrandsSearch   -> brandIdentifier -> brand name
  Pass B  (optional, 1 call per product, threaded):
      active<Type>Product  -> urls{ url, urlType, affiliate, publisherIdentifier,
                              tidPrefix } so we can attach the affiliate network,
                              publisher and a representative URL per product.

Then upserts every product into:
  - prodcat_lookup (product_id PK; now carries brand_id)
  - products       (item_id == product_id; now carries brand_id)

Key/endpoint: uses PROD_CAT_API_KEY (the live production key) with a PROD_CAT
fallback, and the production endpoint by default. --staging flips the endpoint.

Usage (from backend/):
    ../.venv/bin/python -m scripts.refresh_prodcat --dry-run --vertical CreditCard
    ../.venv/bin/python -m scripts.refresh_prodcat --dry-run          # all, no DB writes
    ../.venv/bin/python -m scripts.refresh_prodcat                    # full refresh
    ../.venv/bin/python -m scripts.refresh_prodcat --no-affiliate     # IDs + names only (fast)

Requires: PROD_CAT_API_KEY in .env

Importable entry point (daily-task orchestrator):

    from scripts.refresh_prodcat import run_prodcat_refresh
    stats = run_prodcat_refresh(affiliate=True, workers=8)
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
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
    SUBVERTICALS_CANONICAL,
    PRODCAT_URL_PRODUCTION,
    PRODCAT_URL_STAGING,
    _subvertical_to_query_name,
)


def _p(msg: str) -> None:
    print(f"[refresh_prodcat] {msg}", flush=True)


def _get_key() -> str:
    key = os.getenv("PROD_CAT_API_KEY") or os.getenv("PROD_CAT")
    if not key:
        raise RuntimeError("PROD_CAT_API_KEY not set in .env")
    return key


def _graphql(query: str, key: str, base_url: str, *, retries: int = 3) -> dict:
    headers = {"Content-Type": "application/json", "Authorization": key}
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            resp = requests.post(base_url, json={"query": query}, headers=headers, timeout=120)
            resp.raise_for_status()
            data = resp.json()
            if "errors" in data:
                raise RuntimeError(f"GraphQL errors: {str(data['errors'])[:300]}")
            return data.get("data", {}) or {}
        except Exception as e:  # noqa: BLE001
            last_exc = e
            time.sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"GraphQL failed after {retries} tries: {last_exc}")


# Preferred publisher when a product has URLs for several publishers — keeps the
# single-row-per-product table aligned with how the report attributes networks.
_PREFERRED_PUBLISHERS = [
    "forbes-advisor",
    "forbes-health",
    "forbes-home",
    "forbes-vetted",
]


def fetch_brand_lookup(key: str, base_url: str, limit: int = 100000) -> dict[str, str]:
    query = f"""
    query {{
      activeBrandsSearch(limit: {limit}) {{
        identifier
        name
        internalName
      }}
    }}
    """
    rows = _graphql(query, key, base_url).get("activeBrandsSearch", []) or []
    out: dict[str, str] = {}
    for b in rows:
        bid = (b.get("identifier") or "").strip()
        name = (b.get("name") or b.get("internalName") or "").strip()
        if bid:
            out[bid] = name
    return out


def fetch_products(sub_vertical: str, key: str, base_url: str, limit: int = 10000) -> list[dict]:
    query = f"""
    query {{
      activeProductsSearch(limit: {limit}, subVerticalIdentifier: "{sub_vertical}") {{
        productIdentifier
        name
        internalName
        subVerticalIdentifier
        brandIdentifier
      }}
    }}
    """
    return _graphql(query, key, base_url).get("activeProductsSearch", []) or []


def fetch_product_detail(product_id: str, sub_vertical: str, key: str, base_url: str) -> dict | None:
    query_name = _subvertical_to_query_name(sub_vertical)
    if not query_name:
        return None
    query = f"""
    query {{
      {query_name}(productIdentifier: "{product_id}") {{
        productIdentifier
        brandIdentifier
        brandName
        internalBrandName
        urls {{ url urlType affiliate publisherIdentifier tidPrefix }}
      }}
    }}
    """
    try:
        return _graphql(query, key, base_url).get(query_name)
    except Exception as e:  # noqa: BLE001
        _p(f"  detail {product_id} ({query_name}) failed: {str(e)[:120]}")
        return None


def _pick_url(urls: list[dict]) -> dict | None:
    """Pick the representative URL for the single-row-per-product table."""
    if not urls:
        return None
    for pub in _PREFERRED_PUBLISHERS:
        for u in urls:
            if (u.get("publisherIdentifier") or "").strip().lower() == pub:
                return u
    return urls[0]


def run_prodcat_refresh(
    *,
    staging: bool = False,
    affiliate: bool = True,
    workers: int = 8,
    vertical: str | None = None,
    dry_run: bool = False,
    limit_products: int | None = None,
) -> dict:
    """Pull Product Catalogue GraphQL and upsert prodcat_lookup + products.

    Importable entry point for the daily-task orchestrator (Phase A0). Returns a
    JSON-able stats dict. Raises on missing API key (does not SystemExit).
    """
    start = time.time()
    stats: dict = {
        "products_prepared": 0,
        "with_brand_id": 0,
        "with_network": 0,
        "upserted": 0,
        "prodcat_lookup_total": 0,
        "with_brand_id_db": 0,
        "dry_run": dry_run,
        "staging": staging,
        "affiliate": affiliate,
        "elapsed_seconds": 0.0,
    }

    key = _get_key()

    base_url = PRODCAT_URL_STAGING if staging else PRODCAT_URL_PRODUCTION
    do_affiliate = affiliate
    _p(f"endpoint={base_url}")
    _p(f"affiliate_pass={'on' if do_affiliate else 'off'} dry_run={dry_run}")

    # --- Pass A: brands + products (IDs + names) ---
    _p("fetching brand lookup ...")
    brand_lookup = fetch_brand_lookup(key, base_url)
    _p(f"  {len(brand_lookup)} brands")

    subverticals = (
        [vertical]
        if vertical
        else [s["identifier"] for s in SUBVERTICALS_CANONICAL if s.get("identifier")]
    )
    _p(f"fetching products across {len(subverticals)} subvertical(s) ...")

    # product_id -> row dict
    products: dict[str, dict] = {}
    for i, sv in enumerate(subverticals, 1):
        try:
            prods = fetch_products(sv, key, base_url)
        except Exception as e:  # noqa: BLE001
            _p(f"  [{i}/{len(subverticals)}] {sv}: ERROR {str(e)[:120]}")
            continue
        for prod in prods:
            pid = (prod.get("productIdentifier") or "").strip()
            if not pid or pid in products:
                continue
            bid = (prod.get("brandIdentifier") or "").strip()
            products[pid] = {
                "product_id": pid,
                "brand_id": bid,
                "brand_name": brand_lookup.get(bid, ""),
                "subvertical": sv,
                "product_name": (prod.get("name") or prod.get("internalName") or "").strip(),
                # filled by Pass B (left blank otherwise):
                "affiliate_network": "",
                "publisher": "",
                "url_type": "",
                "url": "",
                "tid_prefix": "",
            }
        _p(f"  [{i}/{len(subverticals)}] {sv}: {len(prods)} products (running total: {len(products)})")

    if limit_products:
        keep = list(products.items())[:limit_products]
        products = dict(keep)
        _p(f"  capped to {len(products)} products (--limit-products)")

    # --- Pass B: per-product affiliate / url detail (threaded) ---
    if do_affiliate and products:
        _p(f"fetching per-product detail for {len(products)} products ({workers} workers) ...")
        done = 0
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futures = {
                ex.submit(fetch_product_detail, row["product_id"], row["subvertical"], key, base_url): pid
                for pid, row in products.items()
            }
            for fut in as_completed(futures):
                pid = futures[fut]
                done += 1
                if done % 200 == 0:
                    _p(f"  detail {done}/{len(products)} ...")
                detail = fut.result()
                if not detail:
                    continue
                row = products[pid]
                # Prefer the canonical brand name/id from the detail payload.
                d_bid = (detail.get("brandIdentifier") or "").strip()
                if d_bid:
                    row["brand_id"] = d_bid
                    if not row["brand_name"]:
                        row["brand_name"] = (
                            detail.get("brandName") or detail.get("internalBrandName") or brand_lookup.get(d_bid, "")
                        ).strip()
                chosen = _pick_url(detail.get("urls") or [])
                if chosen:
                    row["affiliate_network"] = (chosen.get("affiliate") or "").strip()
                    row["publisher"] = (chosen.get("publisherIdentifier") or "").strip()
                    row["url_type"] = (chosen.get("urlType") or "").strip()
                    row["url"] = (chosen.get("url") or "").strip()
                    row["tid_prefix"] = (chosen.get("tidPrefix") or "").strip()
        _p(f"  detail complete ({done}/{len(products)})")

    rows = list(products.values())
    with_brand_id = sum(1 for r in rows if r["brand_id"])
    with_network = sum(1 for r in rows if r["affiliate_network"])
    _p(f"prepared {len(rows)} products: with_brand_id={with_brand_id} with_network={with_network}")

    stats["products_prepared"] = len(rows)
    stats["with_brand_id"] = with_brand_id
    stats["with_network"] = with_network

    if dry_run:
        _p("dry-run: no DB writes. Sample rows:")
        for r in rows[:10]:
            _p(
                f"  {r['product_id']} | brand_id={r['brand_id']} | {r['brand_name']!r} | "
                f"net={r['affiliate_network']!r} | pub={r['publisher']!r} | sv={r['subvertical']}"
            )
        stats["elapsed_seconds"] = round(time.time() - start, 1)
        _p(f"done (dry-run) in {stats['elapsed_seconds']}s")
        return stats

    # --- Upsert into prodcat_lookup + products ---
    from sqlalchemy import text  # noqa: E402
    from app.models.db import get_session  # noqa: E402

    lookup_sql = text("""
        INSERT INTO prodcat_lookup
            (product_id, brand_id, brand_name, publisher, affiliate_network, url_type, url, tid_prefix)
        VALUES
            (:product_id, :brand_id, :brand_name, :publisher, :affiliate_network, :url_type, :url, :tid_prefix)
        ON DUPLICATE KEY UPDATE
            brand_id = VALUES(brand_id),
            brand_name = VALUES(brand_name),
            publisher = VALUES(publisher),
            affiliate_network = VALUES(affiliate_network),
            url_type = VALUES(url_type),
            url = VALUES(url),
            tid_prefix = VALUES(tid_prefix)
    """)
    products_sql = text("""
        INSERT INTO products (item_id, product_name, brand_name, brand_id, updated_at)
        VALUES (:item_id, :product_name, :brand_name, :brand_id, :updated_at)
        ON DUPLICATE KEY UPDATE
            product_name = VALUES(product_name),
            brand_name = VALUES(brand_name),
            brand_id = VALUES(brand_id),
            updated_at = VALUES(updated_at)
    """)

    now = datetime.utcnow()
    BATCH = 500
    written = 0
    with get_session() as session:
        for i in range(0, len(rows), BATCH):
            chunk = rows[i : i + BATCH]
            session.execute(lookup_sql, [
                {
                    "product_id": r["product_id"][:64],
                    "brand_id": (r["brand_id"] or None),
                    "brand_name": (r["brand_name"] or "")[:255],
                    "publisher": (r["publisher"] or "")[:128],
                    "affiliate_network": (r["affiliate_network"] or "")[:128],
                    "url_type": (r["url_type"] or "")[:64],
                    "url": (r["url"] or ""),
                    "tid_prefix": (r["tid_prefix"] or "")[:128],
                }
                for r in chunk
            ])
            session.execute(products_sql, [
                {
                    "item_id": r["product_id"][:64],
                    "product_name": (r["product_name"] or "")[:255],
                    "brand_name": (r["brand_name"] or "")[:255],
                    "brand_id": (r["brand_id"] or None),
                    "updated_at": now,
                }
                for r in chunk
            ])
            session.commit()
            written += len(chunk)
            _p(f"  upserted {written}/{len(rows)} ...")

    with get_session() as session:
        total = session.execute(text("SELECT COUNT(*) FROM prodcat_lookup")).scalar() or 0
        with_bid = session.execute(text("SELECT COUNT(*) FROM prodcat_lookup WHERE brand_id IS NOT NULL")).scalar() or 0

    stats["upserted"] = written
    stats["prodcat_lookup_total"] = int(total)
    stats["with_brand_id_db"] = int(with_bid)
    stats["elapsed_seconds"] = round(time.time() - start, 1)
    _p(
        f"done in {stats['elapsed_seconds']}s. "
        f"prodcat_lookup total={total} with_brand_id={with_bid}"
    )
    return stats


def main() -> int:
    ap = argparse.ArgumentParser(description="Refresh prodcat_lookup + products from PCat production")
    ap.add_argument("--vertical", help="Limit to one subVerticalIdentifier (e.g. CreditCard). Default: all")
    ap.add_argument("--staging", action="store_true", help="Use staging endpoint instead of production")
    ap.add_argument("--no-affiliate", action="store_true", help="Skip Pass B (no per-product detail / affiliate network). IDs + names only.")
    ap.add_argument("--dry-run", action="store_true", help="Do not write to the DB; print what would be upserted.")
    ap.add_argument("--workers", type=int, default=8, help="Parallel workers for Pass B detail calls (default 8).")
    ap.add_argument("--limit-products", type=int, help="Cap products processed (for testing).")
    args = ap.parse_args()

    try:
        run_prodcat_refresh(
            staging=args.staging,
            affiliate=not args.no_affiliate,
            workers=args.workers,
            vertical=args.vertical,
            dry_run=args.dry_run,
            limit_products=args.limit_products,
        )
        return 0
    except Exception as e:  # noqa: BLE001
        _p(f"ERROR: {e}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
