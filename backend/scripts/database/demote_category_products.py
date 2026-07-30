"""Backfill: demote 'brand + plural category' product mentions to brand mentions.

Why
---
The LLM returns kind=product for phrases like "Southwest credit cards", "Amex
cards" and "Bank of America Checking Accounts". Those name a CLASS of products,
not a product, so they pollute the product catalogue. `_category_class_brand`
in extract_mentions.py now stops new ones at extraction time; this script fixes
the rows already in the database.

The mention is DEMOTED, not deleted: the brand reference is real, only the
product claim is fabricated. The row, its surface_text and its char offsets are
untouched, so the highlight view keeps working — the span simply renders as a
brand mark. Rows whose phrase names no brand at all ("Credit cards") ARE
deleted, because nothing in them is true.

The debug resync is the point
-----------------------------
`mention_runs.debug` holds denormalised summaries the UI reads instead of the
mention rows (same trap CLAUDE.md documents for content_beta_runs.cards). A
writer that fixes `mentions` and leaves `debug` alone makes the dashboard offer
product filters matching zero rows. Two keys matter, and they can be patched
deterministically rather than by re-fetching every page:

  debug.occurrences.products[name]  -- drop the key. count_occurrences()
      (highlight.py:413-424) increments `brands` for EVERY mention and
      `products` only additionally, so removing the product key leaves the
      brand count and `total` already correct.
  debug.occurrences.brands[name]    -- only touched when a demotion also
      rewrites brand_name, and for deletions.
  debug.mentions_found              -- only changes for deletions.

Usage
-----
    .venv/bin/python backend/scripts/database/demote_category_products.py          # dry run
    .venv/bin/python backend/scripts/database/demote_category_products.py --apply  # write

Dry run is the default and prints exactly what --apply would do.
"""

from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Tuple

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv  # noqa: E402

load_dotenv(backend_dir / ".env")

from sqlalchemy.orm.attributes import flag_modified  # noqa: E402

from app.mentions.extract_mentions import (  # noqa: E402
    _category_class_brand,
    _is_generic_surface,
)
from app.models.db import get_session  # noqa: E402
from app.models.mentions import Mention, MentionRun  # noqa: E402


def _norm(s: str) -> str:
    return (s or "").strip()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--apply",
        action="store_true",
        help="write the changes (default is a dry run that writes nothing)",
    )
    args = ap.parse_args()

    demote: List[Tuple[Mention, str]] = []
    delete: List[Mention] = []

    with get_session() as session:
        rows = (
            session.query(Mention)
            .filter(Mention.product_name.isnot(None), Mention.product_name != "")
            .all()
        )
        for m in rows:
            is_class, brand = _category_class_brand(
                _norm(m.product_name), _norm(m.brand_name)
            )
            if not is_class:
                continue
            # Order matters, and must match the live pipeline: extract_mentions
            # runs `_is_generic_surface(surface)` BEFORE the demote logic, so a
            # row whose SURFACE is a bare category phrase is dropped and never
            # demoted. Demoting it instead would leave a mark on the words
            # "credit cards" labelled *Discover* — a brand mark on ordinary
            # English, which is the bug this whole change set started from.
            if brand is None or _is_generic_surface(_norm(m.surface_text)):
                delete.append(m)
            else:
                demote.append((m, brand))

        # ── per-run summary of what has to change in debug ──
        # run_id -> {"products": {name: True}, "brand_moves": [(old, new)], "deleted": n}
        per_run: Dict[int, Dict[str, Any]] = defaultdict(
            lambda: {"products": set(), "brand_moves": [], "deleted": []}
        )
        for m, brand in demote:
            per_run[m.run_id]["products"].add(_norm(m.product_name))
            if _norm(m.brand_name) != brand:
                per_run[m.run_id]["brand_moves"].append((_norm(m.brand_name), brand))
        for m in delete:
            per_run[m.run_id]["deleted"].append(
                (_norm(m.brand_name), _norm(m.product_name))
            )

        print(f"mention rows to demote product -> brand : {len(demote)}")
        print(f"mention rows to delete (no real brand)  : {len(delete)}")
        print(f"runs whose debug summary needs a resync : {len(per_run)}")

        by_name: Dict[Tuple[str, str], int] = defaultdict(int)
        for m, brand in demote:
            by_name[(_norm(m.product_name), brand)] += 1
        print("\n--- demotions by name ---")
        for (pn, brand), n in sorted(by_name.items(), key=lambda kv: -kv[1]):
            arrow = f" (brand -> {brand!r})" if pn.lower() != brand.lower() else ""
            print(f"{n:4d}  {pn!r}{arrow}")

        if delete:
            print("\n--- deletions ---")
            for m in delete:
                print(f"      run={m.run_id} product={m.product_name!r} "
                      f"brand={m.brand_name!r} surface={m.surface_text!r}")

        if not args.apply:
            print("\nDRY RUN — nothing written. Re-run with --apply to commit.")
            return 0

        # ── write ──
        for m, brand in demote:
            m.kind = "brand"
            m.brand_name = brand
            m.product_name = None
        for m in delete:
            session.delete(m)

        runs = (
            session.query(MentionRun)
            .filter(MentionRun.id.in_(list(per_run.keys())))
            .all()
        )
        resynced = 0
        for run in runs:
            debug = dict(run.debug or {})
            change = per_run[run.id]
            occ = debug.get("occurrences")
            if isinstance(occ, dict):
                occ = {
                    "brands": dict(occ.get("brands") or {}),
                    "products": dict(occ.get("products") or {}),
                    "total": occ.get("total") or 0,
                }
                for pn in change["products"]:
                    occ["products"].pop(pn, None)
                for old, new in change["brand_moves"]:
                    n = occ["brands"].pop(old, None)
                    if n:
                        occ["brands"][new] = occ["brands"].get(new, 0) + n
                for brand, pn in change["deleted"]:
                    n = occ["products"].pop(pn, 0)
                    if brand in occ["brands"]:
                        occ["brands"][brand] = max(occ["brands"][brand] - n, 0)
                        if occ["brands"][brand] == 0:
                            occ["brands"].pop(brand)
                    occ["total"] = max(occ["total"] - n, 0)
                debug["occurrences"] = occ
            if change["deleted"] and isinstance(debug.get("mentions_found"), int):
                debug["mentions_found"] = max(
                    debug["mentions_found"] - len(change["deleted"]), 0
                )
            run.debug = debug
            flag_modified(run, "debug")
            resynced += 1

        session.commit()
        print(f"\nAPPLIED: {len(demote)} demoted, {len(delete)} deleted, "
              f"{resynced} run debug summaries resynced.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
