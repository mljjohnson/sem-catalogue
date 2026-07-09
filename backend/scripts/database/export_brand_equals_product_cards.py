#!/usr/bin/env python3
"""Export card-level rows where brand_name == product_name.

These are cards (product_card / fpo / table / cta / carousel etc.) where no
distinct brand was extracted, so the full title was copied into BOTH the brand
and product fields. Use this list to drive brand back-fill / fixing.

Live source: content_beta_runs.cards (JSON). We take the LATEST run per URL so
the snapshot reflects current state, not stale history. The script also prints
the legacy content_listings count for comparison, and can export from that
table instead with --source listings.

Run from backend/ with the venv python (loads .env / DB config):

    ../.venv/bin/python scripts/database/export_brand_equals_product_cards.py
    ../.venv/bin/python scripts/database/export_brand_equals_product_cards.py --source listings
    ../.venv/bin/python scripts/database/export_brand_equals_product_cards.py --out /tmp/foo.csv
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))


def _norm(v) -> str:
    return (v or "").strip().lower() if isinstance(v, str) else ""


def export_beta(out_path: str) -> int:
    import sqlalchemy as sa
    from app.models.db import get_session

    fields = [
        "url", "card_type", "listing_section", "position",
        "brand_name", "product_name", "item_id", "network",
        "has_cta", "cta_text", "run_id", "run_at",
    ]
    n = 0
    by_type: Counter = Counter()
    with get_session() as s, open(out_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(fields)
        # Latest run per url only.
        rows = s.execute(sa.text(
            """
            SELECT r.id, r.url, r.run_at, r.cards
            FROM content_beta_runs r
            JOIN (SELECT url, MAX(run_at) mx FROM content_beta_runs GROUP BY url) t
              ON r.url = t.url AND r.run_at = t.mx
            WHERE JSON_LENGTH(r.cards) > 0
            """
        )).fetchall()
        for run_id, url, run_at, cards in rows:
            arr = cards if isinstance(cards, list) else json.loads(cards or "[]")
            for c in arr:
                bn, pn = c.get("brand_name"), c.get("product_name")
                if _norm(bn) and _norm(bn) == _norm(pn):
                    ct = c.get("card_type") or "?"
                    by_type[ct] += 1
                    n += 1
                    w.writerow([
                        url, ct, c.get("listing_section"), c.get("position"),
                        bn, pn, c.get("item_id"), c.get("network"),
                        c.get("has_cta"), c.get("cta_text"), run_id, run_at,
                    ])
    print(f"[beta] wrote {n} card rows -> {out_path}")
    for k, v in by_type.most_common():
        print(f"  {k}: {v}")
    return n


def export_listings(out_path: str) -> int:
    import sqlalchemy as sa
    from app.models.db import get_session

    with get_session() as s, open(out_path, "w", newline="", encoding="utf-8-sig") as f:
        rows = s.execute(sa.text(
            """
            SELECT cl.page_id, cp.url, cl.card_type, cl.listing_section, cl.position,
                   cl.brand_name, cl.product_name, cl.item_id, cl.network,
                   cl.has_cta, cl.cta_text, cl.created_at
            FROM content_listings cl
            LEFT JOIN content_pages cp ON cp.page_id = cl.page_id
            WHERE cl.brand_name IS NOT NULL AND cl.product_name IS NOT NULL
              AND TRIM(LOWER(cl.brand_name)) = TRIM(LOWER(cl.product_name))
            ORDER BY cp.url, cl.position
            """
        )).fetchall()
        w = csv.writer(f)
        w.writerow(["page_id", "url", "card_type", "listing_section", "position",
                    "brand_name", "product_name", "item_id", "network",
                    "has_cta", "cta_text", "created_at"])
        for r in rows:
            w.writerow(list(r))
    print(f"[listings] wrote {len(rows)} card rows -> {out_path}")
    return len(rows)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--source", choices=["beta", "listings"], default="beta",
                   help="beta = content_beta_runs latest-per-url (live); listings = legacy content_listings")
    p.add_argument("--out", default=None, help="output CSV path")
    args = p.parse_args()

    out = args.out or (
        "brand_equals_product_cards_beta.csv" if args.source == "beta"
        else "brand_equals_product_cards_listings.csv"
    )
    if args.source == "beta":
        export_beta(out)
    else:
        export_listings(out)


if __name__ == "__main__":
    main()
