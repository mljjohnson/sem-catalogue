"""
Backfill pages_sem_inventory.url_normalized for every existing row.

Strategy:
  1. Fetch all distinct raw URLs in one query (many fewer than total rows —
     each URL has multiple historical crawl rows).
  2. Normalise in Python.
  3. Group rows by their normalised target, issue UPDATEs by url (not id) so
     one statement updates all historical rows of the same URL at once.

Idempotent — re-running only re-updates rows whose normalised form changed.

Usage:
    cd backend && ../.venv/bin/python -m scripts.backfill_pages_sem_inventory_url_normalized
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.services.url_normalize import normalize_url  # noqa: E402


def _p(msg: str) -> None:
    print(f"[backfill_url_norm] {msg}", flush=True)


# How many distinct URLs to update per round-trip. Each statement uses
# WHERE url IN (...) and a CASE expression — MySQL handles a few hundred
# fine in one go.
URLS_PER_STATEMENT = 200


def main() -> int:
    start = time.time()

    _p("fetching distinct URLs from pages_sem_inventory ...")
    with get_session() as session:
        total_rows = session.execute(text("SELECT COUNT(*) FROM pages_sem_inventory")).scalar() or 0
        urls = [r.url for r in session.execute(text("""
            SELECT DISTINCT url
            FROM pages_sem_inventory
            WHERE url IS NOT NULL
        """)).all()]
    _p(f"  {total_rows} total rows, {len(urls)} distinct URLs ({time.time()-start:.1f}s)")

    # Compute mapping url → normalized once.
    pairs = []
    for u in urls:
        n = normalize_url(u)
        if n is None:
            continue
        if len(n) > 512:
            n = n[:512]
        pairs.append((u, n))
    _p(f"  normalised {len(pairs)} URLs in Python")

    # Group into chunks for bulk UPDATEs.
    processed = 0
    chunks = (len(pairs) + URLS_PER_STATEMENT - 1) // URLS_PER_STATEMENT
    for i in range(0, len(pairs), URLS_PER_STATEMENT):
        chunk = pairs[i : i + URLS_PER_STATEMENT]

        # Build a single UPDATE ... CASE statement for this chunk.
        # Params: u_0, u_1, ... (urls), n_0, n_1, ... (normalised values).
        case_parts = []
        in_parts = []
        params: dict = {}
        for idx, (u, n) in enumerate(chunk):
            case_parts.append(f"WHEN :u_{idx} THEN :n_{idx}")
            in_parts.append(f":u_{idx}")
            params[f"u_{idx}"] = u
            params[f"n_{idx}"] = n

        sql = (
            "UPDATE pages_sem_inventory SET url_normalized = CASE url "
            + " ".join(case_parts)
            + " END WHERE url IN (" + ", ".join(in_parts) + ")"
        )
        with get_session() as session:
            session.execute(text(sql), params)
            session.commit()

        processed += len(chunk)
        rate = processed / max(time.time() - start, 0.01)
        _p(f"  chunk {i//URLS_PER_STATEMENT + 1}/{chunks}  urls_done={processed}/{len(pairs)}  rate={rate:.0f} urls/s")

    elapsed = time.time() - start
    _p(f"done in {elapsed:.1f}s. distinct_urls={len(pairs)} total_rows={total_rows}")

    # Sanity-check
    with get_session() as session:
        nrm = session.execute(text("SELECT COUNT(*) FROM pages_sem_inventory WHERE url_normalized IS NOT NULL")).scalar() or 0
        nnull = session.execute(text("SELECT COUNT(*) FROM pages_sem_inventory WHERE url_normalized IS NULL")).scalar() or 0
    _p(f"final state: with_normalized={nrm} null={nnull}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
