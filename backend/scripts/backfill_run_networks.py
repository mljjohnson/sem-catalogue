#!/usr/bin/env python3
"""Backfill debug['networks'], debug['product_pids'],
debug['product_pids_by_component'], debug['brands'], debug['products']
(and debug['card_type_counts'] if missing) onto existing ContentBetaRun rows.

New catalogue runs compute these at extraction time, but older runs predate the
denormalisation, so the consumer /pages network filter + facet, the brand
dropdown facet, the product-name typeahead and the per-sub-vertical PID report
overview would show nothing for them until re-catalogued. This fills the
summary fields in-place — no re-extraction, no ScrapingBee, no S3.

IMPORTANT (perf over the VPN): we DO NOT load the full cards JSON (~tens of MB
per row). Instead we ask MySQL to extract just the fields we need —
`$[*].card_type`, `$[*].network`, `$[*].item_id`, `$[*].brand_name` and
`$[*].product_name` — which are a few KB per row. Loading whole cards per row
previously timed the connection out after a few hundred rows.

Writes are batched into ONE round trip per page, not one UPDATE per row —
per-row statements each paid a full VPN RTT, which dominated the runtime
(~200 RTTs per batch). Computed summaries are bulk-inserted into a
per-connection temp table, then a single UPDATE ... JOIN merges them into
debug via JSON_SET server-side. The existing debug blob is never read or
transferred at all (JSON_SET preserves its other keys in place).

Resumable + resilient: rows are paged by ascending id; only rows still missing
one of the summary keys are visited (unless --force); a dropped connection is
retried. --min-id/--max-id bound the id range so several workers can run in
parallel over disjoint shards.

Run from backend/ with the venv python (loads .env / DB config):

    ../.venv/bin/python scripts/backfill_run_networks.py            # all engines
    ../.venv/bin/python scripts/backfill_run_networks.py --engine deterministic
    ../.venv/bin/python scripts/backfill_run_networks.py --force    # recompute even if present
    ../.venv/bin/python scripts/backfill_run_networks.py --min-id 10000 --max-id 20000  # shard
"""
from __future__ import annotations

import argparse
import json
import re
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


# --- Facet-name hygiene: keep in sync with clean_facet_name /
# is_junk_facet_name / card_brands / card_product_names in
# app/utils/facet_names.py (kept inline here because this script operates on
# parallel JSON_EXTRACT arrays, not card dicts) --------------------------------
_RANK_PREFIX_RE = re.compile(r"^#?\d{1,2}(?:[.):]\s*|\s+)(?=\D)")
_CORP_SUFFIXES = ("inc.", "co.", "corp.", "ltd.", "llc.", "l.l.c.", "p.c.", "jr.", "sr.")
_TM_CHARS_RE = re.compile(r"[®™℠©]")
_MULTI_SPACE_RE = re.compile(r"\s{2,}")


def _clean_facet_name(s: str) -> str:
    """Drop trademark symbols ("SoFi®" == "SoFi") and strip list-rank prefixes
    ("1 Chase", "2. Amex"); keeps "1 800 Flowers", "7-Eleven", "23andMe"."""
    s = _TM_CHARS_RE.sub("", s or "")
    s = _MULTI_SPACE_RE.sub(" ", s).strip()
    return _RANK_PREFIX_RE.sub("", s).strip() or s


def _is_junk_facet_name(s: str) -> bool:
    """Footnote / disclaimer / source lines masquerading as names."""
    if s.startswith(("*", "†", "‡")):
        return True
    if not any(ch.isalpha() for ch in s):
        return True
    if len(s) > 80:
        return True
    if s.endswith((".", "!", "?")) and len(s.split()) >= 4 and not s.casefold().endswith(_CORP_SUFFIXES):
        return True
    return False


def _distinct_names_from_pairs(card_types: list, values: list) -> list[str]:
    """Distinct cleaned brand/product names, case-insensitive dedup keeping
    first-seen casing. Mirrors card_brands / card_product_names in
    app/utils/facet_names.py: cta_builder cards skipped (their name slots hold
    the CTA label), rank prefixes stripped, footnote junk dropped.
    ``card_types``/``values`` are parallel JSON_EXTRACT($[*].x) arrays —
    card_type is required in the extraction schema so they align."""
    seen: dict[str, str] = {}
    for ct, v in zip(card_types or [], values or []):
        c = ct.strip() if isinstance(ct, str) else ""
        if c == "cta_builder":
            continue
        s = _clean_facet_name(v if isinstance(v, str) else "")
        if s and not _is_junk_facet_name(s):
            seen.setdefault(s.casefold(), s)
    return sorted(seen.values(), key=str.casefold)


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
    ap.add_argument("--min-id", type=int, default=0,
                    help="Only rows with id > this (parallel shard lower bound).")
    ap.add_argument("--max-id", type=int, default=None,
                    help="Only rows with id <= this (parallel shard upper bound).")
    args = ap.parse_args()

    where = ["1=1"]
    params: dict = {}
    if args.engine:
        where.append("engine = :engine")
        params["engine"] = args.engine
    if args.max_id is not None:
        where.append("id <= :max_id")
        params["max_id"] = args.max_id
    if not args.force:
        # Only rows still missing either summary field (resumable). Broadened to
        # product_pids so rows already backfilled with networks get revisited to
        # gain the product_pids summary too.
        where.append(
            "(JSON_EXTRACT(debug, '$.networks') IS NULL "
            "OR JSON_EXTRACT(debug, '$.product_pids') IS NULL "
            "OR JSON_EXTRACT(debug, '$.product_pids_by_component') IS NULL "
            "OR JSON_EXTRACT(debug, '$.brands') IS NULL "
            "OR JSON_EXTRACT(debug, '$.products') IS NULL)"
        )
    where_sql = " AND ".join(where)

    updated = 0
    scanned = 0
    last_id = args.min_id
    print(
        "Backfilling networks/product_pids/product_pids_by_component/brands/products/card_type_counts"
        + (f" (engine={args.engine})" if args.engine else "")
        + (" [force]" if args.force else "")
        + f" — batch={args.batch}"
        + (f", shard ({args.min_id}, {args.max_id}]" if (args.min_id or args.max_id is not None) else ""),
        flush=True,
    )

    while True:
        batch_params = {**params, "last_id": last_id, "lim": args.batch}
        rows = None
        t_fetch = time.monotonic()
        for attempt in range(1, 6):
            try:
                with get_session() as session:
                    rows = session.execute(sa.text(f"""
                        SELECT
                            id,
                            JSON_EXTRACT(cards, '$[*].card_type')    AS card_types,
                            JSON_EXTRACT(cards, '$[*].network')      AS networks,
                            JSON_EXTRACT(cards, '$[*].item_id')      AS item_ids,
                            JSON_EXTRACT(cards, '$[*].brand_name')   AS brand_names,
                            JSON_EXTRACT(cards, '$[*].product_name') AS product_names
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
        fetch_s = time.monotonic() - t_fetch

        # Compute all six summaries per row. Rows were selected because at
        # least one key is missing; recomputing the rest is idempotent (the
        # helpers mirror extraction-time logic), so we always set all six.
        pending: list[dict] = []
        for r in rows:
            scanned += 1
            last_id = r.id
            card_types = _loads_json_array(r.card_types)
            item_ids = _loads_json_array(r.item_ids)
            patch = {
                "networks": _networks_from_values(_loads_json_array(r.networks)),
                "card_type_counts": _counts_from_card_types(card_types),
                "product_pids": _pids_from_pairs(card_types, item_ids),
                "product_pids_by_component": _pids_by_component_from_pairs(card_types, item_ids),
                "brands": _distinct_names_from_pairs(card_types, _loads_json_array(r.brand_names)),
                "products": _distinct_names_from_pairs(card_types, _loads_json_array(r.product_names)),
            }
            pending.append({"id": r.id, "d": json.dumps(patch)})

        t_write = time.monotonic()
        if pending:
            for attempt in range(1, 6):
                try:
                    with get_session() as session:
                        # Stage the page in a temp table (one multi-row INSERT),
                        # then merge server-side in ONE statement. JSON_SET
                        # overwrites just our six keys and keeps any other
                        # debug keys untouched — the debug blob never crosses
                        # the wire. (CREATE TEMPORARY TABLE does not implicitly
                        # commit in MySQL; temp tables are per-connection.)
                        session.execute(sa.text(
                            "CREATE TEMPORARY TABLE IF NOT EXISTS tmp_backfill_debug "
                            "(id BIGINT PRIMARY KEY, d JSON)"
                        ))
                        session.execute(sa.text("DELETE FROM tmp_backfill_debug"))
                        session.execute(
                            sa.text("INSERT INTO tmp_backfill_debug (id, d) VALUES (:id, :d)"),
                            pending,
                        )
                        session.execute(sa.text("""
                            UPDATE content_beta_runs r
                            JOIN tmp_backfill_debug t ON r.id = t.id
                            SET r.debug = JSON_SET(COALESCE(r.debug, '{}'),
                                '$.networks',                  JSON_EXTRACT(t.d, '$.networks'),
                                '$.card_type_counts',          JSON_EXTRACT(t.d, '$.card_type_counts'),
                                '$.product_pids',              JSON_EXTRACT(t.d, '$.product_pids'),
                                '$.product_pids_by_component', JSON_EXTRACT(t.d, '$.product_pids_by_component'),
                                '$.brands',                    JSON_EXTRACT(t.d, '$.brands'),
                                '$.products',                  JSON_EXTRACT(t.d, '$.products'))
                        """))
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
        write_s = time.monotonic() - t_write

        print(
            f"  scanned {scanned}, updated {updated} (through id {last_id}) "
            f"[fetch {fetch_s:.1f}s, write {write_s:.1f}s]...",
            flush=True,
        )

    print(f"Done: {updated} runs updated ({scanned} scanned).", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
