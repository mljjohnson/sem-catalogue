#!/usr/bin/env python3
"""Backfill debug['networks'], debug['product_pids'],
debug['product_pids_by_component'] (and debug['card_type_counts'] if missing)
onto existing ContentBetaRun rows.

New catalogue runs compute these at extraction time, but older runs predate the
network + product-PID denormalisation, so the consumer /pages network filter +
facet and the per-sub-vertical PID report overview would show nothing for them
until re-catalogued. This fills the summary fields in-place — no re-extraction,
no ScrapingBee, no S3.

IMPORTANT (perf over the VPN): we DO NOT load the full cards JSON (~tens of MB
per row). Instead we ask MySQL to extract just the fields we need —
`$[*].card_type`, `$[*].network` and `$[*].item_id` — which are a few KB per
row. Loading whole cards per row previously timed the connection out after a few
hundred rows.

Resumable + resilient: rows are paged by ascending id; only rows still missing
debug.networks are visited (unless --force); a dropped connection is retried.

Run from backend/ with the venv python (loads .env / DB config):

    ../.venv/bin/python scripts/backfill_run_networks.py            # all engines
    ../.venv/bin/python scripts/backfill_run_networks.py --engine deterministic
    ../.venv/bin/python scripts/backfill_run_networks.py --force    # recompute even if present
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa  # noqa: E402
from sqlalchemy.exc import OperationalError  # noqa: E402

from app.models.db import get_session  # noqa: E402


def _counts_from_card_types(values: list) -> dict[str, int]:
    counts: dict[str, int] = {}
    for v in values or []:
        ct = (v or "").strip() if isinstance(v, str) else ""
        if ct.startswith("table_widget"):
            ct = "table_widget"
        if ct:
            counts[ct] = counts.get(ct, 0) + 1
    return counts


def _networks_from_values(values: list) -> list[str]:
    seen: set[str] = set()
    for v in values or []:
        net = (v or "").strip() if isinstance(v, str) else ""
        if net:
            seen.add(net)
    return sorted(seen)


def _pids_from_pairs(card_types: list, item_ids: list) -> list[str]:
    """Distinct numeric product PIDs, excluding any sourced from a CTA builder.

    ``card_types`` and ``item_ids`` are the parallel JSON_EXTRACT($[*].card_type)
    and ($[*].item_id) arrays. Both keys are ``required`` in the extraction schema,
    so the arrays align element-for-element. Mirrors _card_product_pids in
    routes_content_beta.py: keep only numeric item_ids whose card is NOT a CTA
    builder (CTA builders are promo/journey banners, not product placements).
    Non-numeric item_ids (free-text labels like "Compare Rates...") are excluded."""
    seen: set[str] = set()
    for ct, iid in zip(card_types or [], item_ids or []):
        pid = iid.strip() if isinstance(iid, str) else ""
        if not pid.isdigit():
            continue
        c = ct.strip() if isinstance(ct, str) else ""
        if c == "cta_builder":
            continue
        seen.add(pid)
    return sorted(seen)


def _pids_by_component_from_pairs(card_types: list, item_ids: list) -> dict[str, list[str]]:
    """Distinct numeric product PIDs per component family.

    Mirrors _card_product_pids_by_component in routes_content_beta.py: numeric
    item_ids only, CTA-builder PIDs excluded, table_widget_* collapsed to
    table_widget. A PID rendered in two families counts once under each."""
    by_component: dict[str, set[str]] = {}
    for ct, iid in zip(card_types or [], item_ids or []):
        pid = iid.strip() if isinstance(iid, str) else ""
        if not pid.isdigit():
            continue
        c = ct.strip() if isinstance(ct, str) else ""
        if c.startswith("table_widget"):
            c = "table_widget"
        if not c or c == "cta_builder":
            continue
        by_component.setdefault(c, set()).add(pid)
    return {comp: sorted(pids) for comp, pids in by_component.items()}


def _loads_json_array(raw) -> list:
    if raw is None:
        return []
    if isinstance(raw, list):
        return raw
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, list) else []
    except (TypeError, ValueError):
        return []


def main() -> int:
    ap = argparse.ArgumentParser(description="Backfill networks/card_type_counts on runs.")
    ap.add_argument("--engine", default=None, help="Limit to one engine (e.g. deterministic).")
    ap.add_argument("--force", action="store_true", help="Recompute even if already present.")
    ap.add_argument("--batch", type=int, default=200, help="Rows per page/commit (default 200).")
    args = ap.parse_args()

    where = ["1=1"]
    params: dict = {}
    if args.engine:
        where.append("engine = :engine")
        params["engine"] = args.engine
    if not args.force:
        # Only rows still missing either summary field (resumable). Broadened to
        # product_pids so rows already backfilled with networks get revisited to
        # gain the product_pids summary too.
        where.append(
            "(JSON_EXTRACT(debug, '$.networks') IS NULL "
            "OR JSON_EXTRACT(debug, '$.product_pids') IS NULL "
            "OR JSON_EXTRACT(debug, '$.product_pids_by_component') IS NULL)"
        )
    where_sql = " AND ".join(where)

    updated = 0
    scanned = 0
    last_id = 0
    print(
        "Backfilling networks/product_pids/product_pids_by_component/card_type_counts"
        + (f" (engine={args.engine})" if args.engine else "")
        + (" [force]" if args.force else "")
        + f" — batch={args.batch}",
        flush=True,
    )

    while True:
        batch_params = {**params, "last_id": last_id, "lim": args.batch}
        rows = None
        for attempt in range(1, 6):
            try:
                with get_session() as session:
                    rows = session.execute(sa.text(f"""
                        SELECT
                            id,
                            debug,
                            JSON_EXTRACT(cards, '$[*].card_type') AS card_types,
                            JSON_EXTRACT(cards, '$[*].network')   AS networks,
                            JSON_EXTRACT(cards, '$[*].item_id')   AS item_ids
                        FROM content_beta_runs
                        WHERE {where_sql} AND id > :last_id
                        ORDER BY id
                        LIMIT :lim
                    """), batch_params).all()
                break
            except OperationalError as e:
                wait = min(30, 2 ** attempt)
                print(f"  ! DB error on fetch (attempt {attempt}): {e.orig}; retrying in {wait}s", flush=True)
                time.sleep(wait)
        if rows is None:
            print("  !! giving up after repeated fetch failures", flush=True)
            return 1
        if not rows:
            break

        # Build per-row updates in memory, then write them back (small payloads).
        pending: list[tuple[int, str]] = []
        for r in rows:
            scanned += 1
            last_id = r.id
            debug = dict(r.debug) if isinstance(r.debug, dict) else {}
            changed = False
            if args.force or "networks" not in debug:
                debug["networks"] = _networks_from_values(_loads_json_array(r.networks))
                changed = True
            if args.force or "card_type_counts" not in debug:
                debug["card_type_counts"] = _counts_from_card_types(_loads_json_array(r.card_types))
                changed = True
            if args.force or "product_pids" not in debug:
                debug["product_pids"] = _pids_from_pairs(
                    _loads_json_array(r.card_types), _loads_json_array(r.item_ids)
                )
                changed = True
            if args.force or "product_pids_by_component" not in debug:
                debug["product_pids_by_component"] = _pids_by_component_from_pairs(
                    _loads_json_array(r.card_types), _loads_json_array(r.item_ids)
                )
                changed = True
            if changed:
                pending.append((r.id, json.dumps(debug)))

        if pending:
            for attempt in range(1, 6):
                try:
                    with get_session() as session:
                        for rid, dbg_json in pending:
                            session.execute(
                                sa.text("UPDATE content_beta_runs SET debug = :d WHERE id = :id"),
                                {"d": dbg_json, "id": rid},
                            )
                        session.commit()
                    updated += len(pending)
                    break
                except OperationalError as e:
                    wait = min(30, 2 ** attempt)
                    print(f"  ! DB error on write (attempt {attempt}): {e.orig}; retrying in {wait}s", flush=True)
                    time.sleep(wait)
            else:
                print("  !! giving up after repeated write failures", flush=True)
                return 1

        print(f"  scanned {scanned}, updated {updated} (through id {last_id})...", flush=True)

    print(f"Done: {updated} runs updated ({scanned} scanned).", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
