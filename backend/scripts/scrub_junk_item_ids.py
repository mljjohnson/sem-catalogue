#!/usr/bin/env python3
"""One-off scrub of junk item_ids on stored ContentBetaRun rows.

Many stored cards have the item_id slot polluted with free text — the product
name itself, a CTA label like "Compare Rates and Save on Your Auto Loan", or a
name-ish slug. New runs are scrubbed at persistence time by
_scrub_junk_item_ids in routes_content_beta.py; this script mirrors those
exact rules for rows written before the scrub existed. Rules (conservative —
only blank what is clearly NOT an ID):

  * all digits                          -> real PID, keep
  * equals product/item/brand name      -> name-as-id fallback, junk
  * contains whitespace                 -> free-text label, junk
  * contains no digit at all            -> name-ish slug ("aeroplan-card"), junk
  * compact alphanumeric with >=1 digit -> code-like ("abc-123", UUID), keep

IMPORTANT (perf over the VPN): we never transfer the cards blob (~tens of MB
per row). Reads use JSON_TABLE to pull just (index, item_id, product_name,
item_name, brand_name) per card — a few KB per row. JSON_TABLE (not parallel
JSON_EXTRACT('$[*].x') arrays) because product/item/brand_name are optional
keys, so bare arrays would misalign; FOR ORDINALITY keeps per-card alignment
with NULLs for missing keys. Writes rewrite only the affected slots
server-side via chained JSON_REPLACE(cards, '$[i].item_id', '') — the blob
never leaves MySQL.

Resumable + resilient: rows are paged by ascending id; every visited row gets
debug.item_ids_scrubbed set (count, 0 if clean) via JSON_SET, and only rows
still missing that marker are revisited (unless --force). Note this does NOT
touch the debug.product_pids* summaries — junk ids are non-numeric so they
were never counted there. A dropped connection is retried with backoff.

Run from backend/ with the venv python (loads .env / DB config):

    ../.venv/bin/python scripts/scrub_junk_item_ids.py              # all engines
    ../.venv/bin/python scripts/scrub_junk_item_ids.py --engine deterministic
    ../.venv/bin/python scripts/scrub_junk_item_ids.py --dry-run    # report only
    ../.venv/bin/python scripts/scrub_junk_item_ids.py --force      # revisit marked rows
"""
from __future__ import annotations

import argparse
import random
import sys
import time
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa  # noqa: E402
from sqlalchemy.exc import OperationalError  # noqa: E402

from app.models.db import get_session  # noqa: E402


def _is_junk_item_id(item_id: str, names: tuple) -> bool:
    """Mirror of _is_junk_item_id in routes_content_beta.py.

    ``names`` is the (product_name, item_name, brand_name) triple for the same
    card (any element may be None). Keep the two implementations in sync."""
    pid = (item_id or "").strip()
    if not pid:
        return False  # already blank — nothing to scrub
    if pid.isdigit():
        return False
    folded = pid.casefold()
    for other in names:
        if isinstance(other, str) and other.strip().casefold() == folded:
            return True
    if any(ch.isspace() for ch in pid):
        return True
    if not any(ch.isdigit() for ch in pid):
        return True
    return False


def main() -> int:
    ap = argparse.ArgumentParser(description="Blank junk item_ids on stored runs.")
    ap.add_argument("--engine", default=None, help="Limit to one engine (e.g. deterministic).")
    ap.add_argument("--force", action="store_true", help="Revisit rows already marked as checked.")
    ap.add_argument("--dry-run", action="store_true", help="Report what would change; write nothing.")
    ap.add_argument("--batch", type=int, default=100, help="Runs per page/commit (default 100).")
    ap.add_argument("--sample", type=int, default=20,
                    help="How many random junk values to show at the end (default 20).")
    args = ap.parse_args()

    where = ["1=1"]
    params: dict = {}
    if args.engine:
        where.append("r.engine = :engine")
        params["engine"] = args.engine
    if not args.force:
        # debug.item_ids_scrubbed doubles as the "visited" marker (0 == clean).
        where.append("JSON_EXTRACT(r.debug, '$.item_ids_scrubbed') IS NULL")
    where_sql = " AND ".join(where)

    scanned = 0
    runs_changed = 0
    ids_blanked = 0
    last_id = 0
    # Reservoir sample of the junk VALUES (run_id, item_id) so the output stays
    # readable at scale: uniform random ~N examples instead of a line per run.
    sample: list[tuple[int, str]] = []
    junk_seen = 0
    print(
        "Scrubbing junk item_ids"
        + (f" (engine={args.engine})" if args.engine else "")
        + (" [force]" if args.force else "")
        + (" [dry-run]" if args.dry_run else "")
        + f" — batch={args.batch}",
        flush=True,
    )

    while True:
        batch_params = {**params, "last_id": last_id, "lim": args.batch}
        ids = None
        for attempt in range(1, 6):
            try:
                with get_session() as session:
                    ids = [
                        row.id
                        for row in session.execute(sa.text(f"""
                            SELECT r.id
                            FROM content_beta_runs r
                            WHERE {where_sql} AND r.id > :last_id
                            ORDER BY r.id
                            LIMIT :lim
                        """), batch_params).all()
                    ]
                break
            except OperationalError as e:
                wait = min(30, 2 ** attempt)
                print(f"  ! DB error on id fetch (attempt {attempt}): {e.orig}; retrying in {wait}s", flush=True)
                time.sleep(wait)
        if ids is None:
            print("  !! giving up after repeated fetch failures", flush=True)
            return 1
        if not ids:
            break
        last_id = ids[-1]

        # Pull only the slim per-card fields for this page of runs. Runs with
        # NULL/empty cards simply emit no rows here but are still marked below.
        card_rows = None
        for attempt in range(1, 6):
            try:
                with get_session() as session:
                    card_rows = session.execute(sa.text("""
                        SELECT
                            r.id AS run_id,
                            jt.ord - 1 AS idx,
                            jt.item_id,
                            jt.product_name,
                            jt.item_name,
                            jt.brand_name
                        FROM content_beta_runs r,
                        JSON_TABLE(r.cards, '$[*]' COLUMNS (
                            ord FOR ORDINALITY,
                            item_id      VARCHAR(1024) PATH '$.item_id',
                            product_name VARCHAR(1024) PATH '$.product_name',
                            item_name    VARCHAR(1024) PATH '$.item_name',
                            brand_name   VARCHAR(1024) PATH '$.brand_name'
                        )) jt
                        WHERE r.id IN :ids
                    """).bindparams(sa.bindparam("ids", expanding=True)), {"ids": ids}).all()
                break
            except OperationalError as e:
                wait = min(30, 2 ** attempt)
                print(f"  ! DB error on card fetch (attempt {attempt}): {e.orig}; retrying in {wait}s", flush=True)
                time.sleep(wait)
        if card_rows is None:
            print("  !! giving up after repeated fetch failures", flush=True)
            return 1

        junk_by_run: dict[int, list[int]] = {}
        for row in card_rows:
            if _is_junk_item_id(row.item_id, (row.product_name, row.item_name, row.brand_name)):
                junk_by_run.setdefault(row.run_id, []).append(row.idx)
                # Reservoir sampling: every junk value has an equal chance of
                # ending up in the final sample, however many we scan.
                junk_seen += 1
                if len(sample) < max(args.sample, 0):
                    sample.append((row.run_id, row.item_id))
                else:
                    j = random.randrange(junk_seen)
                    if j < len(sample):
                        sample[j] = (row.run_id, row.item_id)

        scanned += len(ids)
        if args.dry_run:
            for rid in ids:
                idxs = junk_by_run.get(rid)
                if idxs:
                    runs_changed += 1
                    ids_blanked += len(idxs)
        else:
            for attempt in range(1, 6):
                try:
                    with get_session() as session:
                        for rid in ids:
                            idxs = junk_by_run.get(rid, [])
                            if idxs:
                                # Chain one JSON_REPLACE per junk slot; blob stays in MySQL.
                                expr = "cards"
                                for i in idxs:
                                    expr = f"JSON_REPLACE({expr}, '$[{i}].item_id', '')"
                                session.execute(
                                    sa.text(
                                        f"UPDATE content_beta_runs SET cards = {expr}, "
                                        "debug = JSON_SET(COALESCE(debug, '{}'), '$.item_ids_scrubbed', :n) "
                                        "WHERE id = :id"
                                    ),
                                    {"n": len(idxs), "id": rid},
                                )
                            else:
                                session.execute(
                                    sa.text(
                                        "UPDATE content_beta_runs SET "
                                        "debug = JSON_SET(COALESCE(debug, '{}'), '$.item_ids_scrubbed', 0) "
                                        "WHERE id = :id"
                                    ),
                                    {"id": rid},
                                )
                        session.commit()
                    runs_changed += len([r for r in ids if junk_by_run.get(r)])
                    ids_blanked += sum(len(v) for r, v in junk_by_run.items() if r in set(ids))
                    break
                except OperationalError as e:
                    wait = min(30, 2 ** attempt)
                    print(f"  ! DB error on write (attempt {attempt}): {e.orig}; retrying in {wait}s", flush=True)
                    time.sleep(wait)
            else:
                print("  !! giving up after repeated write failures", flush=True)
                return 1

        print(
            f"  scanned {scanned}, {runs_changed} runs with junk, {ids_blanked} item_ids blanked (through id {last_id})...",
            flush=True,
        )

    verb = "would be" if args.dry_run else "were"
    print(f"Done: {ids_blanked} item_ids {verb} blanked across {runs_changed} runs ({scanned} scanned).", flush=True)
    if sample:
        print(f"\nRandom sample of {len(sample)} junk value(s) {verb} blanked:", flush=True)
        for rid, val in sample:
            print(f"  run {rid}: {val!r}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
