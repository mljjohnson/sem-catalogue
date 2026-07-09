#!/usr/bin/env python3
"""Prune superseded (non-latest) content_beta_runs rows, with a backup first.

Every catalogue attempt/retry inserts a NEW row into content_beta_runs, so a URL
that has been catalogued many times accumulates many rows. Only the newest row
per URL (highest id) is the live report; the older ones are historical noise that
bloat the shared staging RDS. This script deletes those superseded rows — but
NEVER before writing every deleted row to a gzipped JSONL backup you can restore
from.

WHAT IT KEEPS (never deleted):
  * the latest run per URL (highest id) — the live report. Use --keep-per-url N
    to keep the N most-recent rows per URL instead of just 1.

By default a superseded row is deleted even if it carries a human_review_status
sign-off (re-cataloguing already made a newer row). Pass --keep-reviewed if you
want to preserve older human-reviewed rows as an approval record.

SAFETY MODEL:
  * dry-run by default: prints exactly what WOULD be backed up + deleted, writes
    nothing. Pass --apply to actually back up and delete.
  * backup-before-delete: with --apply it first streams every delete-candidate
    row (all columns, incl. the heavy cards/contexts blobs) to a gzip JSONL file,
    then deletes in id-batches with per-batch commits. If the backup step fails,
    nothing is deleted.
  * VPN-resilient: reads and deletes are chunked with per-batch commits and retry
    on lost-connection / lock-wait, so a dropped OpenVPN tunnel just means you
    re-run (already-deleted batches are simply absent next time — idempotent).

Point your environment at the SAME database the staging app uses (run it where
the app's DB env resolves to staging RDS). Run from backend/ with the venv:

    ../.venv/bin/python scripts/database/prune_old_runs.py            # counts only
    ../.venv/bin/python scripts/database/prune_old_runs.py --apply    # backup + delete
    ../.venv/bin/python scripts/database/prune_old_runs.py --keep-per-url 2 --apply
"""
from __future__ import annotations

import argparse
import gzip
import json
import sys
import time
from datetime import datetime, date
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))
repo_root = backend_dir.parent

# All columns we round-trip into the backup so a row can be reconstructed fully.
_COLUMNS = (
    "id", "url", "run_at", "model_name", "engine", "contexts_sent",
    "cards_returned", "cards", "contexts", "debug", "validation",
    "human_review_status", "human_reviewed_by", "human_reviewed_at",
    "human_review_notes",
)


def _default_backup_path() -> Path:
    stamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    return repo_root / f"content_beta_runs_pruned_{stamp}.jsonl.gz"


def _json_default(o):
    if isinstance(o, (datetime, date)):
        return o.isoformat()
    return str(o)


def _coerce(value):
    """JSON columns come back as str under raw SQL on some drivers; parse them so
    the backup stores real JSON, not a string-encoded blob."""
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str):
        s = value.strip()
        if s and s[0] in "[{":
            try:
                return json.loads(s)
            except (ValueError, TypeError):
                return value
    return value


def _fetch_delete_ids(session, keep_per_url: int, keep_reviewed: bool) -> list[int]:
    """IDs of rows to delete: NOT among the keep_per_url newest per URL. With
    --keep-reviewed, human-reviewed rows are also spared. Reads only id columns —
    never the heavy blobs — so this stays cheap over the VPN."""
    import sqlalchemy as sa

    reviewed_guard = \
        " AND (r.human_review_status IS NULL OR r.human_review_status = '')" \
        if keep_reviewed else ""

    if keep_per_url <= 1:
        # Keep only MAX(id) per url. Simple + index-friendly.
        sql = (
            "SELECT r.id AS id FROM content_beta_runs r "
            "JOIN (SELECT url, MAX(id) mx FROM content_beta_runs GROUP BY url) t "
            "  ON r.url = t.url "
            "WHERE r.id <> t.mx" + reviewed_guard
        )
        rows = session.execute(sa.text(sql)).fetchall()
        return sorted(r[0] for r in rows)

    # keep_per_url > 1: rank rows per url by id desc, delete rank > keep.
    # Portable correlated-subquery ranking (works on MySQL 5.7 + SQLite).
    sql = (
        "SELECT r.id AS id FROM content_beta_runs r "
        "WHERE (SELECT COUNT(*) FROM content_beta_runs r2 "
        "       WHERE r2.url = r.url AND r2.id >= r.id) > :keep" + reviewed_guard
    )
    rows = session.execute(sa.text(sql), {"keep": keep_per_url}).fetchall()
    return sorted(r[0] for r in rows)


def _backup_rows(session, ids: list[int], path: Path, read_chunk: int) -> int:
    """Stream full rows for `ids` into a gzip JSONL file, in id-chunks. Returns
    the number of rows written. Retries each chunk on lost-connection."""
    import sqlalchemy as sa
    from sqlalchemy.exc import OperationalError

    cols = ", ".join(_COLUMNS)
    written = 0
    total = len(ids)
    n_chunks = (total + read_chunk - 1) // read_chunk
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        for ci in range(n_chunks):
            chunk = ids[ci * read_chunk:(ci + 1) * read_chunk]
            placeholders = ",".join(f":i{j}" for j in range(len(chunk)))
            params = {f"i{j}": v for j, v in enumerate(chunk)}
            stmt = sa.text(f"SELECT {cols} FROM content_beta_runs "
                           f"WHERE id IN ({placeholders})")
            backoff = 2.0
            for attempt in range(5):
                try:
                    result = session.execute(stmt, params)
                    keys = list(result.keys())
                    for row in result.fetchall():
                        rec = {k: _coerce(v) for k, v in zip(keys, row)}
                        fh.write(json.dumps(rec, default=_json_default) + "\n")
                        written += 1
                    break
                except OperationalError as e:
                    session.rollback()
                    code = e.orig.args[0] if getattr(e, "orig", None) and e.orig.args else None
                    if code in (2013, 2006, 1205) and attempt < 4:
                        print(f"  backup chunk {ci + 1}/{n_chunks}: db error {code}; "
                              f"retry {attempt + 1} in {backoff:.0f}s", file=sys.stderr)
                        time.sleep(backoff)
                        backoff *= 2
                        continue
                    raise
            if (ci + 1) % 10 == 0 or ci + 1 == n_chunks:
                print(f"  backed up {written}/{total} rows -> {path.name}")
    return written


def _delete_ids(session, ids: list[int], batch: int) -> int:
    """Delete rows by id in batches with per-batch commit + retry."""
    import sqlalchemy as sa
    from sqlalchemy.exc import OperationalError

    deleted, total = 0, len(ids)
    n_chunks = (total + batch - 1) // batch
    for ci in range(n_chunks):
        chunk = ids[ci * batch:(ci + 1) * batch]
        placeholders = ",".join(f":i{j}" for j in range(len(chunk)))
        params = {f"i{j}": v for j, v in enumerate(chunk)}
        stmt = sa.text(f"DELETE FROM content_beta_runs WHERE id IN ({placeholders})")
        backoff = 2.0
        for attempt in range(5):
            try:
                session.execute(stmt, params)
                session.commit()
                deleted += len(chunk)
                break
            except OperationalError as e:
                session.rollback()
                code = e.orig.args[0] if getattr(e, "orig", None) and e.orig.args else None
                if code in (2013, 2006, 1205) and attempt < 4:
                    print(f"  delete batch {ci + 1}/{n_chunks}: db error {code}; "
                          f"retry {attempt + 1} in {backoff:.0f}s", file=sys.stderr)
                    time.sleep(backoff)
                    backoff *= 2
                    continue
                raise
        if (ci + 1) % 10 == 0 or ci + 1 == n_chunks:
            print(f"  deleted {deleted}/{total} rows")
    return deleted


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep-per-url", type=int, default=1,
                    help="Keep the N most-recent runs per URL (default 1 = latest only).")
    ap.add_argument("--keep-reviewed", action="store_true",
                    help="Preserve non-latest rows that carry a human_review_status "
                         "sign-off (default: they are deleted like any other superseded row).")
    ap.add_argument("--read-chunk", type=int, default=200,
                    help="Rows per SELECT when streaming the backup (default 200).")
    ap.add_argument("--delete-batch", type=int, default=500,
                    help="Rows per DELETE batch/commit (default 500).")
    ap.add_argument("--backup-path", default=None,
                    help="Where to write the gzip JSONL backup (default: "
                         "content_beta_runs_pruned_<ts>.jsonl.gz in the repo root).")
    ap.add_argument("--apply", action="store_true",
                    help="Actually back up and delete. Without this, prints counts only.")
    args = ap.parse_args()

    if args.keep_per_url < 1:
        ap.error("--keep-per-url must be >= 1")

    import sqlalchemy as sa
    from app.models.db import get_session

    backup_path = Path(args.backup_path) if args.backup_path else _default_backup_path()

    with get_session() as session:
        total_rows = session.execute(
            sa.text("SELECT COUNT(*) FROM content_beta_runs")
        ).scalar() or 0
        total_urls = session.execute(
            sa.text("SELECT COUNT(DISTINCT url) FROM content_beta_runs")
        ).scalar() or 0

        ids = _fetch_delete_ids(session, args.keep_per_url, args.keep_reviewed)

        print(f"total rows           : {total_rows}")
        print(f"distinct urls        : {total_urls}")
        print(f"keep per url         : {args.keep_per_url} (most recent)")
        print(f"reviewed rows        : {'kept (protected)' if args.keep_reviewed else 'deleted if superseded'}")
        print(f"delete candidates    : {len(ids)}")
        print(f"rows kept after prune : {total_rows - len(ids)}")

        if not ids:
            print("\nNothing to prune. Every URL has <= keep-per-url rows.")
            return

        if not args.apply:
            print(f"\nDry run. Would back up {len(ids)} rows to:\n  {backup_path}")
            print("then delete them. Re-run with --apply to do it.")
            return

        print(f"\nBacking up {len(ids)} rows before delete -> {backup_path}")
        written = _backup_rows(session, ids, backup_path, args.read_chunk)
        if written != len(ids):
            print(f"\nABORT: backed up {written} rows but expected {len(ids)}. "
                  "No rows deleted. Investigate before retrying.", file=sys.stderr)
            sys.exit(1)
        print(f"backup complete: {written} rows in {backup_path}")

        print(f"\nDeleting {len(ids)} superseded rows...")
        deleted = _delete_ids(session, ids, args.delete_batch)
        print(f"\ndeleted              : {deleted}")
        print(f"backup file          : {backup_path}")
        print("Restore later with: gunzip -c <file> and re-INSERT (each line is one row's JSON).")


if __name__ == "__main__":
    main()
