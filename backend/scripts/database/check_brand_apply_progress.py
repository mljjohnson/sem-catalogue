#!/usr/bin/env python3
"""Read-only progress check for a refresh_brands.py --apply run.

Reads the overwrite backup CSV (run_id, item_id, old_brand_name, new_brand_name)
written by refresh_brands.py, then samples the live content_beta_runs.cards to
report how many of those runs have actually had the new brand written.

A run's card update is atomic (one UPDATE per run), so checking a single intended
card per run is sufficient to classify the whole run as applied / pending.

Read-only: issues SELECTs only, never writes. Safe to run while (or after) an
apply. Use a fresh terminal if a previous apply is wedged on a dead VPN socket.

    ../.venv/bin/python scripts/database/check_brand_apply_progress.py
    ../.venv/bin/python scripts/database/check_brand_apply_progress.py --backup ../brand_overwrite_backup.csv
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))
repo_root = backend_dir.parent


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--backup", default=str(repo_root / "brand_overwrite_backup.csv"))
    ap.add_argument("--id-chunk", type=int, default=300)
    args = ap.parse_args()

    import sqlalchemy as sa
    from app.models.db import get_session

    # One representative intended overwrite per run: item_id -> new brand.
    # (old kept only for the "still old" sanity classification.)
    want: dict[int, dict[str, str]] = {}   # run_id -> {item_id: new_brand}
    old: dict[int, dict[str, str]] = {}     # run_id -> {item_id: old_brand}
    with open(args.backup, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            try:
                rid = int(r["run_id"])
            except (KeyError, ValueError, TypeError):
                continue
            iid = (r.get("item_id") or "").strip()
            want.setdefault(rid, {})[iid] = (r.get("new_brand_name") or "").strip()
            old.setdefault(rid, {})[iid] = (r.get("old_brand_name") or "").strip()

    run_ids = list(want.keys())
    total = len(run_ids)
    print(f"backup: {args.backup}")
    print(f"runs with intended overwrites: {total}")
    if not total:
        return

    applied = pending = missing = 0
    with get_session() as session:
        for i in range(0, total, args.id_chunk):
            chunk = run_ids[i:i + args.id_chunk]
            ph = ",".join(f":id{j}" for j in range(len(chunk)))
            p = {f"id{j}": v for j, v in enumerate(chunk)}
            found = {
                rid: (cards if isinstance(cards, list) else json.loads(cards or "[]"))
                for rid, cards in session.execute(
                    sa.text(f"SELECT id, cards FROM content_beta_runs WHERE id IN ({ph})"), p
                ).fetchall()
            }
            for rid in chunk:
                arr = found.get(rid)
                if arr is None:
                    missing += 1
                    continue
                by_item = {(c.get("item_id") or ""): c for c in arr}
                # classify on the first intended card we can locate
                verdict = None
                for iid, new_brand in want[rid].items():
                    card = by_item.get(iid)
                    if card is None:
                        continue
                    bn = (card.get("brand_name") or "").strip()
                    if bn == new_brand:
                        verdict = "applied"
                    elif bn == old[rid].get(iid):
                        verdict = "pending"
                    else:
                        verdict = "applied"  # changed to something else already; not the old value
                    break
                if verdict == "applied":
                    applied += 1
                elif verdict == "pending":
                    pending += 1
                else:
                    missing += 1

    print(f"applied : {applied}")
    print(f"pending : {pending}")
    print(f"unknown : {missing}  (run/card not found by id/item_id)")
    if total:
        print(f"progress: {applied}/{total} = {applied * 100.0 / total:.1f}%")
    if pending:
        print("\nRemaining work exists. Re-running refresh_brands.py --apply is safe "
              "(idempotent) and will process only the pending runs.")


if __name__ == "__main__":
    main()
