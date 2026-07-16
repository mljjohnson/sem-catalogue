#!/usr/bin/env python3
"""Repair debug JSON on rows wiped by the 2026-07-15 backfill bug.

What happened: backfill_run_networks.py used to SELECT debug via textual SQL
(sa.text), which bypasses SQLAlchemy's JSON column type — so debug arrived as a
*str*, `isinstance(r.debug, dict)` was always False, the script rebuilt the
blob from `{}` and wrote it back wholesale. Every row it visited that day
(9,200 rows, ids 159..49676) lost all pre-existing debug keys: status, model,
source, worker, queued_at, claimed_at, batch_token, claim_token, duration_ms,
finished_at, matched_path, contexts_sent, cards_returned_raw (error too, on
failed runs). The six summary keys it was adding survived, as did
item_ids_scrubbed markers written afterwards by the scrub script.

What this restores (server-side, from real columns on the same row):

    debug.status             'complete' if JSON_LENGTH(cards) > 0 else 'no_data'
    debug.engine             engine column
    debug.model              model_name column (JSON null when column NULL)
    debug.contexts_sent      contexts_sent column
    debug.cards_returned_raw cards_returned column
    debug.finished_at        run_at column (approximation: run start, not end)

Known degradations (unrecoverable without an RDS snapshot):
  * runs that had status='failed' become 'no_data' (their cards are empty);
    their debug.error text is gone
  * source/worker/queue timestamps/claim+batch tokens/duration_ms/matched_path
    are transient bookkeeping and are not restored

Every repaired row also gets debug.restored_from_columns = true so the wiped
set stays identifiable if we later merge true values from an RDS snapshot.

Targets ONLY rows still missing debug.status, so it is resumable, idempotent,
and cannot touch healthy rows. All work is one UPDATE per id-range batch —
no JSON crosses the wire.

Run from backend/ with the venv python (loads .env / DB config):

    ../.venv/bin/python scripts/repair_wiped_debug.py --dry-run   # count only
    ../.venv/bin/python scripts/repair_wiped_debug.py
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa  # noqa: E402
from sqlalchemy.exc import OperationalError  # noqa: E402

from app.models.db import get_session  # noqa: E402

_REPAIR_SQL = """
UPDATE content_beta_runs
SET debug = JSON_SET(COALESCE(debug, '{}'),
    '$.status', IF(cards IS NOT NULL AND JSON_LENGTH(cards) > 0, 'complete', 'no_data'),
    '$.engine', engine,
    '$.model', model_name,
    '$.contexts_sent', contexts_sent,
    '$.cards_returned_raw', cards_returned,
    '$.finished_at', DATE_FORMAT(run_at, '%Y-%m-%dT%H:%i:%s'),
    '$.restored_from_columns', TRUE)
WHERE JSON_EXTRACT(debug, '$.status') IS NULL
  AND id > :lo AND id <= :hi
"""


def main() -> int:
    ap = argparse.ArgumentParser(description="Restore wiped debug keys from real columns.")
    ap.add_argument("--dry-run", action="store_true", help="Report affected row count; write nothing.")
    ap.add_argument("--batch", type=int, default=1000, help="Id-range width per UPDATE/commit (default 1000).")
    args = ap.parse_args()

    with get_session() as session:
        n, lo, hi = session.execute(sa.text(
            "SELECT COUNT(*), COALESCE(MIN(id), 0), COALESCE(MAX(id), 0) "
            "FROM content_beta_runs WHERE JSON_EXTRACT(debug, '$.status') IS NULL"
        )).one()
    print(f"{n} wiped rows (id range {lo}..{hi})", flush=True)
    if args.dry_run or not n:
        print("Dry-run / nothing to do — no writes.", flush=True)
        return 0

    repaired = 0
    cursor = lo - 1
    while cursor < hi:
        upper = min(cursor + args.batch, hi)
        for attempt in range(1, 6):
            try:
                with get_session() as session:
                    res = session.execute(sa.text(_REPAIR_SQL), {"lo": cursor, "hi": upper})
                    session.commit()
                repaired += res.rowcount
                break
            except OperationalError as e:
                wait = min(30, 2 ** attempt)
                print(f"  ! DB error (attempt {attempt}): {e.orig}; retrying in {wait}s", flush=True)
                time.sleep(wait)
        else:
            print("  !! giving up after repeated failures", flush=True)
            return 1
        cursor = upper
        print(f"  repaired {repaired} (through id {cursor})...", flush=True)

    print(f"Done: {repaired} rows repaired.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
