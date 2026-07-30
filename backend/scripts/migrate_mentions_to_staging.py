#!/usr/bin/env python3
"""Copy mentions data from the LOCAL batch DB up to staging RDS, in one pass.

Companion to bin/mentions-local-db + bin/mentions-batch: you run the whole
mentions corpus against a local MySQL container (no VPN, any concurrency), then
this migrates the results up to staging — the single VPN-dependent step, done
once in bulk instead of per-URL.

What it moves (all four mentions tables):
  * mention_runs   — each local run is INSERTED with a FRESH staging id
                     (local ids WILL collide with staging's existing rows), and
  * mentions       — copied with their run_id REMAPPED to the new run id.
  * mention_brands            \\  self-growing dictionaries — merged by their
  * mention_blocked_phrases   /  unique key (INSERT ... ON DUPLICATE KEY),
                                 so learned brands/phrases are additive.

Existing-URL policy (--on-existing):
  * supersede (default) — always insert the local run as a NEW staging run.
    Non-destructive: staging's old run stays, but because the migrated run is
    newer (its created_at is from the local batch) the UI's latest-per-URL logic
    picks up the new one. This is the "recover everything I just re-extracted"
    default.
  * skip — don't copy a local run whose URL already has a COMPLETE run on
    staging. Use when local only filled gaps and you don't want duplicates.

Full-replace mode (--purge-target):
  DELETEs every row from staging's `mentions` and `mention_runs` before copying,
  so staging ends up as an exact mirror of what was migrated instead of an
  accumulation of old and new. Use with --latest-only --include-failed for the
  "staging should look exactly like my local corpus" migration.

  It does NOT purge `mention_brands` / `mention_blocked_phrases`. Those are
  self-growing dictionaries learned across every batch ever run, not a snapshot
  of a corpus — wiping them throws away learning that no re-extraction restores.
  They are merged additively as always. Pass --purge-dictionaries if you really
  do want them reset too.

Which local runs are copied (--latest-only, on by default):
  A URL re-run after a failure has several rows in mention_runs. Only the NEWEST
  run per URL is migrated, so staging gets one row per URL rather than the retry
  history. Verified lossless on the current corpus: 0 mentions live on a
  superseded run. Pass --all-runs to copy the full history instead.

Safety:
  * DRY RUN by default. Prints exactly what it would do. Pass --commit to write.
  * The target is read from an env FILE (NOT os.environ), so an exported local
    MYSQL_* in this shell cannot retarget the migration.
  * It refuses to run if the target looks local (127.0.0.1/localhost) unless you
    pass --allow-local-target, and refuses outright if source == target.
  * Needs the VPN (this is the staging write). Fails fast with a clear message
    if staging isn't reachable.

Which env file supplies the target (--to-env-file, default .env):
  backend/.env is NOT reliably the staging pointer. Running the corpus against
  the local container means repointing .env at 127.0.0.1:3308, and if it is
  still in that state the migration would target the local DB — caught here by
  the identical-URL and looks-local guards, but only by luck of those guards.
  Keep the staging values in a separate file (e.g. .env.staging-backup-*) and
  name it explicitly, so .env can stay pointed wherever bin/launch needs it:

      --to-env-file .env.staging-backup-20260730-1620

  Preferred over --to-url because the credentials never reach your shell
  history or the process list.

Usage (from backend/, repo-root venv):

    # dry run — see the plan, write nothing
    ../.venv/bin/python scripts/migrate_mentions_to_staging.py

    # do it
    ../.venv/bin/python scripts/migrate_mentions_to_staging.py --commit

    # only fill gaps (skip URLs staging already completed)
    ../.venv/bin/python scripts/migrate_mentions_to_staging.py --commit --on-existing skip

    # full replace: staging ends up mirroring local exactly, failures included.
    # --to-env-file because .env is currently pointed at the local container.
    ../.venv/bin/python scripts/migrate_mentions_to_staging.py \
        --to-env-file .env.staging-backup-20260730-1620 --purge-target --include-failed
    ../.venv/bin/python scripts/migrate_mentions_to_staging.py \
        --to-env-file .env.staging-backup-20260730-1620 --purge-target --include-failed --commit
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dotenv import dotenv_values  # noqa: E402
from sqlalchemy import create_engine, func, inspect, select, text  # noqa: E402
from sqlalchemy.dialects.mysql import insert as mysql_insert  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402

from app.models.mentions import (  # noqa: E402
    Mention,
    MentionBlockedPhrase,
    MentionBrand,
    MentionRun,
)
from app.models.tables import Base  # noqa: E402

# Default local source (matches bin/mentions-local-db).
_DEFAULT_FROM = "mysql+pymysql://mentions:mentions@127.0.0.1:3308/sem_catalogue"

_MYSQL_CONNECT_ARGS = {"connect_timeout": 10, "read_timeout": 120, "write_timeout": 120}


def _staging_url_from_dotenv(env_file: str = ".env") -> str:
    """Build the target DB URL from an env file's MYSQL_* values on DISK.

    Reads the file directly (not os.environ) so an exported local MYSQL_* in the
    current shell can't accidentally retarget the migration at the local DB.
    `env_file` is resolved relative to backend/ unless already absolute, so
    `--to-env-file .env.staging-backup-20260730-1620` works from anywhere."""
    env_path = Path(env_file)
    if not env_path.is_absolute():
        env_path = Path(__file__).resolve().parents[1] / env_path
    if not env_path.exists():
        raise SystemExit(f"Target env file not found: {env_path}")
    vals = dotenv_values(env_path)
    host = vals.get("MYSQL_HOST")
    user = vals.get("MYSQL_USER")
    pw = vals.get("MYSQL_PASSWORD")
    db = vals.get("MYSQL_DATABASE") or "sem_catalogue"
    port = vals.get("MYSQL_PORT")
    if not (host and user and pw):
        raise SystemExit(
            f"Could not read staging MYSQL_HOST/USER/PASSWORD from {env_path}. "
            "Pass --to-url explicitly."
        )
    port_part = f":{port}" if port else ""
    return f"mysql+pymysql://{user}:{pw}@{host}{port_part}/{db}"


def _copyable_columns(model) -> list[str]:
    """Column names to copy verbatim — everything except the autoincrement PK."""
    pk = {c.name for c in inspect(model).primary_key}
    return [c.key for c in inspect(model).columns if c.key not in pk]


def _row_to_kwargs(row, cols: list[str]) -> dict:
    return {c: getattr(row, c) for c in cols}


def _probe(engine, label: str) -> None:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as e:  # noqa: BLE001
        raise SystemExit(
            f"Cannot reach {label} DB ({engine.url.render_as_string(hide_password=True)}): "
            f"{type(e).__name__}: {e}\n"
            + ("Is the VPN connected? " if label == "staging" else "Is the container up (bin/mentions-local-db up)? ")
        ) from e


def _norm(u: str | None) -> str:
    return (u or "").rstrip("/")


def _row_bytes(row: dict) -> int:
    """Rough serialised size of one row, for packet-budget chunking."""
    n = 0
    for v in row.values():
        if v is None:
            n += 4
        elif isinstance(v, (str, bytes)):
            n += len(v) + 3
        elif isinstance(v, (dict, list)):
            n += len(str(v)) + 3
        else:
            n += 24
    return n


def _bulk_insert(dst_session, table, rows: list[dict], byte_budget: int) -> int:
    """Multi-row INSERT, chunked so no single statement exceeds `byte_budget`.

    This is the whole reason the migration is minutes rather than hours. The
    original loop added one ORM object per mention, so SQLAlchemy issued one
    INSERT per row to retrieve each autoincrement id. Against a local socket
    that is fine; against staging RDS over the VPN each row costs a full
    round-trip, measured at ~194ms RTT — about 5 rows/sec, i.e. 4+ hours for
    75k mentions, and the observed 8 KB/s throughput matched that exactly.
    Batching many rows per statement fills the TCP window instead of idling on
    it, lifting throughput by more than an order of magnitude.

    Chunking is by BYTES, not row count, because mention_runs rows are wildly
    uneven: the `debug` JSON blob averages ~42 KB, so a flat "200 rows" chunk
    would build an 8 MB statement, while 200 mention rows is only ~75 KB. A
    fixed row count therefore either overshoots the packet limit on one table
    or wastes the window on the other. Any single row larger than the budget is
    still sent alone rather than silently dropped.
    """
    if not rows:
        return 0
    sent = 0
    chunk: list[dict] = []
    size = 0
    for row in rows:
        rb = _row_bytes(row)
        if chunk and size + rb > byte_budget:
            dst_session.execute(table.insert(), chunk)
            sent += len(chunk)
            chunk, size = [], 0
        chunk.append(row)
        size += rb
    if chunk:
        dst_session.execute(table.insert(), chunk)
        sent += len(chunk)
    return sent


def _merge_dictionary(src_session, dst_session, model, unique_col: str, commit: bool) -> tuple[int, int]:
    """INSERT ... ON DUPLICATE KEY for a self-growing dictionary table.

    Returns (rows_in_source, rows_that_are_new_to_staging). Only writes on commit."""
    cols = _copyable_columns(model)
    src_rows = src_session.execute(select(model)).scalars().all()
    existing = {
        r for (r,) in dst_session.execute(select(getattr(model, unique_col))).all()
    }
    new_count = sum(1 for r in src_rows if getattr(r, unique_col) not in existing)
    if commit and src_rows:
        table = model.__table__
        payload = [_row_to_kwargs(r, cols) for r in src_rows]
        stmt = mysql_insert(table).values(payload)
        # No-op update on conflict: keep staging's existing row, just don't error.
        stmt = stmt.on_duplicate_key_update({unique_col: getattr(stmt.inserted, unique_col)})
        dst_session.execute(stmt)
        dst_session.commit()
    return len(src_rows), new_count


def _purge_table(dst_session, model, commit: bool, chunk: int = 20000) -> int:
    """Empty a staging table, returning the row count that was (or would be) removed.

    Deleted in chunks rather than one unbounded `DELETE FROM`: staging is a
    shared RDS reached over the VPN, and a single statement covering tens of
    thousands of rows holds one long transaction and can blow past the 120s
    write_timeout set in _MYSQL_CONNECT_ARGS — leaving a rolled-back purge and a
    half-finished migration.

    Note `mentions.run_id` is a plain indexed Integer, NOT a real FOREIGN KEY
    (app/models/mentions.py:42), so the database will not stop you leaving
    orphaned mentions behind. That makes the caller's delete ORDER a correctness
    requirement rather than something the schema enforces: mentions first, then
    mention_runs. Reverse it and an interrupted purge leaves mentions pointing at
    run ids that no longer exist, which nothing will complain about until the UI
    renders a page of ghosts.
    """
    n = dst_session.execute(select(func.count()).select_from(model)).scalar_one()
    if not commit or not n:
        return n
    # Table name comes from the mapped model, never from user input, so the
    # f-string here can't be an injection vector; SQLAlchemy Core has no
    # portable DELETE ... LIMIT, which is why this is raw text().
    stmt = text(f"DELETE FROM {model.__table__.name} LIMIT {int(chunk)}")
    while True:
        res = dst_session.execute(stmt)
        dst_session.commit()
        if res.rowcount <= 0:
            break
    return n


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from-url", default=_DEFAULT_FROM,
                    help=f"source (local) DB URL (default: {_DEFAULT_FROM})")
    ap.add_argument("--to-url", default=None,
                    help="target (staging) DB URL. Prefer --to-env-file: a URL "
                         "here puts the password in your shell history and ps output")
    ap.add_argument("--to-env-file", default=".env",
                    help="env file (relative to backend/) holding the TARGET "
                         "MYSQL_* values. Use the staging backup when .env is "
                         "pointed at the local container (default: .env)")
    ap.add_argument("--on-existing", choices=["supersede", "skip"], default="supersede",
                    help="URLs staging already has a COMPLETE run for: 'supersede' "
                         "(insert a newer run anyway, default) or 'skip'")
    ap.add_argument("--include-failed", action="store_true",
                    help="also migrate local runs whose status != 'complete' — "
                         "the 301/404/unreachable pages, so staging records that "
                         "they were attempted (default: complete runs only)")
    ap.add_argument("--all-runs", dest="latest_only", action="store_false",
                    default=True,
                    help="copy every local run including superseded retries "
                         "(default: newest run per URL only)")
    ap.add_argument("--purge-target", action="store_true",
                    help="DELETE all staging mention_runs + mentions first, so "
                         "staging mirrors this migration exactly")
    ap.add_argument("--purge-dictionaries", action="store_true",
                    help="also wipe staging mention_brands / mention_blocked_phrases "
                         "(NOT implied by --purge-target: those are learned across "
                         "every batch, not a corpus snapshot)")
    ap.add_argument("--batch", type=int, default=200,
                    help="commit every N runs (default: 200)")
    ap.add_argument("--packet-bytes", type=int, default=4_000_000,
                    help="max approximate size of a single multi-row INSERT "
                         "(default: 4MB; staging max_allowed_packet is 64MB, so "
                         "this is deliberately conservative)")
    ap.add_argument("--allow-local-target", action="store_true",
                    help="permit a 127.0.0.1/localhost target (normally refused)")
    ap.add_argument("--commit", action="store_true",
                    help="actually write. Without this it's a DRY RUN.")
    args = ap.parse_args()

    to_url = args.to_url or _staging_url_from_dotenv(args.to_env_file)
    from_engine = create_engine(args.from_url, connect_args=_MYSQL_CONNECT_ARGS, pool_pre_ping=True)
    to_engine = create_engine(to_url, connect_args=_MYSQL_CONNECT_ARGS, pool_pre_ping=True)

    if args.from_url == to_url:
        # Almost always means the target env file is still pointed at the local
        # container from a batch run, rather than at staging. Say so, because
        # "they're identical" alone doesn't tell you which one to fix.
        raise SystemExit(
            "Source and target are the SAME database — refusing to migrate a DB "
            f"onto itself.\n  target came from: {args.to_env_file!r}\n"
            "That file's MYSQL_* still points at the local container. Pass the "
            "staging env file explicitly, e.g.:\n"
            "  --to-env-file .env.staging-backup-YYYYMMDD-HHMM"
        )
    to_host = (to_engine.url.host or "").lower()
    if to_host in ("127.0.0.1", "localhost", "::1") and not args.allow_local_target:
        raise SystemExit(
            f"Target host is {to_host!r} — that looks local, not staging. "
            "If you really mean it, pass --allow-local-target."
        )

    _probe(from_engine, "local")
    _probe(to_engine, "staging")

    # Defensive: make sure the four mentions tables exist on the target.
    mention_tables = [t.__table__ for t in (MentionRun, Mention, MentionBrand, MentionBlockedPhrase)]
    Base.metadata.create_all(bind=to_engine, tables=mention_tables)

    SrcSession = sessionmaker(bind=from_engine, autoflush=False)
    DstSession = sessionmaker(bind=to_engine, autoflush=False)

    mode = "COMMIT" if args.commit else "DRY RUN"
    print(f"── mentions migration [{mode}] ──")
    print(f"  from : {from_engine.url.render_as_string(hide_password=True)}")
    print(f"  to   : {to_engine.url.render_as_string(hide_password=True)}")
    print(f"  policy: on-existing={args.on_existing}  include_failed={args.include_failed}")
    print(f"          latest_only={args.latest_only}  purge_target={args.purge_target}  "
          f"purge_dictionaries={args.purge_dictionaries}")
    if args.purge_target and args.on_existing == "skip":
        # Nothing survives the purge, so "skip URLs staging already has" would
        # silently drop rows for no reason. Fail loudly rather than half-apply.
        raise SystemExit(
            "--purge-target with --on-existing skip is contradictory: the purge "
            "empties staging, so there is nothing to skip against."
        )

    run_cols = _copyable_columns(MentionRun)
    # run_id is excluded deliberately: it is not the PK, so _copyable_columns
    # returns it, but every mention is re-pointed at the FRESH staging run id at
    # insert time. Leaving it in makes `Mention(run_id=new_run.id, **kwargs)`
    # raise "got multiple values for keyword argument 'run_id'" on the very
    # first mention — i.e. the copy could never have run to completion.
    men_cols = [c for c in _copyable_columns(Mention) if c != "run_id"]

    with SrcSession() as src, DstSession() as dst:
        before_runs = dst.execute(select(func.count()).select_from(MentionRun)).scalar_one()
        before_mentions = dst.execute(select(func.count()).select_from(Mention)).scalar_one()

        staging_complete = {
            _norm(u) for (u,) in dst.execute(
                select(MentionRun.url).where(MentionRun.status == "complete")
            ).all()
        }

        # ── purge ──────────────────────────────────────────────────────────
        # Runs BEFORE the copy so the migration is a replace, not an append.
        # Children first (mentions FK -> mention_runs), else the FK rejects it.
        # flush=True throughout: stdout is block-buffered the moment this is
        # redirected to a file or a pipe, so without it the operator watching a
        # multi-minute staging purge sees an empty log and cannot tell a slow
        # delete apart from a hung VPN connection.
        purged = {}
        if args.purge_target:
            print("\n  purging staging (mentions, then mention_runs)…", flush=True)
            purged["mentions"] = _purge_table(dst, Mention, args.commit)
            purged["mention_runs"] = _purge_table(dst, MentionRun, args.commit)
            staging_complete = set()  # nothing left to compare against
        if args.purge_dictionaries:
            purged["mention_brands"] = _purge_table(dst, MentionBrand, args.commit)
            purged["mention_blocked_phrases"] = _purge_table(
                dst, MentionBlockedPhrase, args.commit
            )
        if purged:
            verb = "DELETED" if args.commit else "would delete"
            print("\n  purge of staging:", flush=True)
            for label, n in purged.items():
                print(f"    {label}: {n} rows {verb}", flush=True)

        q = select(MentionRun)
        if not args.include_failed:
            q = q.where(MentionRun.status == "complete")
        local_runs = src.execute(q.order_by(MentionRun.id)).scalars().all()

        # Newest run per URL. A URL re-run after a 301/timeout has several rows;
        # copying all of them would put the retry history on staging and make
        # latest-per-URL views depend on tie-breaking. Ordered by (created_at,
        # id) so a NULL created_at still resolves deterministically by id.
        superseded = 0
        if args.latest_only:
            # datetime.min, not 0, as the null sentinel: a tuple comparison of
            # (datetime, int) against (int, int) raises TypeError the moment one
            # run has a NULL created_at and another doesn't.
            def _key(r: MentionRun):
                return (r.created_at or datetime.min, r.id)

            newest: dict[str, MentionRun] = {}
            for r in local_runs:
                k = _norm(r.url)
                cur = newest.get(k)
                if cur is None or _key(r) > _key(cur):
                    newest[k] = r
            superseded = len(local_runs) - len(newest)
            local_runs = sorted(newest.values(), key=lambda r: r.id)

        planned = []
        skipped_existing = 0
        for r in local_runs:
            if args.on_existing == "skip" and _norm(r.url) in staging_complete:
                skipped_existing += 1
                continue
            planned.append(r)

        # Count mentions that would move (source side), for the dry-run report.
        planned_run_ids = [r.id for r in planned]
        planned_mentions = 0
        if planned_run_ids:
            planned_mentions = src.execute(
                select(func.count()).select_from(Mention).where(Mention.run_id.in_(planned_run_ids))
            ).scalar_one()

        print(f"\n  local runs (status filter applied): {len(local_runs)}")
        print(f"  dropped as superseded retries (--latest-only): {superseded}")
        print(f"  skipped (already complete on staging, --on-existing skip): {skipped_existing}")
        print(f"  runs to migrate: {len(planned)}  (carrying {planned_mentions} mentions)",
              flush=True)

        moved_runs = moved_mentions = 0
        if args.commit and planned:
            # New run ids are assigned by US, not by the server, so a batch of
            # runs and all of their mentions can be written without a read-back
            # in between. Reading ids back would mean either a round-trip per
            # run (the slow path this replaces) or trusting a multi-row INSERT
            # to hand out CONTIGUOUS autoincrement values — which staging
            # explicitly cannot guarantee: innodb_autoinc_lock_mode=2
            # (interleaved) is free to leave gaps.
            next_id = (dst.execute(select(func.max(MentionRun.id))).scalar() or 0) + 1
            t0 = time.monotonic()
            for start in range(0, len(planned), args.batch):
                group = planned[start:start + args.batch]
                run_payload, mention_payload = [], []
                for r in group:
                    rid = next_id
                    next_id += 1
                    run_payload.append({"id": rid, **_row_to_kwargs(r, run_cols)})
                    for m in src.execute(
                        select(Mention).where(Mention.run_id == r.id)
                    ).scalars():
                        mention_payload.append(
                            {"run_id": rid, **_row_to_kwargs(m, men_cols)}
                        )
                # Runs before mentions: an interrupted batch then leaves runs
                # with no mentions (visibly empty, and re-runnable) rather than
                # mentions pointing at run ids that were never inserted.
                moved_runs += _bulk_insert(dst, MentionRun.__table__, run_payload,
                                           args.packet_bytes)
                moved_mentions += _bulk_insert(dst, Mention.__table__, mention_payload,
                                               args.packet_bytes)
                dst.commit()
                el = time.monotonic() - t0
                rate = moved_mentions / el if el > 0 else 0
                print(f"    …committed {moved_runs}/{len(planned)} runs, "
                      f"{moved_mentions} mentions  [{el:5.0f}s, {rate:.0f} mentions/s]",
                      flush=True)

        # Dictionaries.
        print("\n  self-growing dictionaries:")
        for model, unique_col, label in (
            (MentionBrand, "brand_name", "mention_brands"),
            (MentionBlockedPhrase, "phrase", "mention_blocked_phrases"),
        ):
            total, new = _merge_dictionary(src, dst, model, unique_col, args.commit)
            verb = "merged" if args.commit else "would add"
            print(f"    {label}: local={total}  new-to-staging={new}  ({verb})")

        after_runs = dst.execute(select(func.count()).select_from(MentionRun)).scalar_one()
        after_mentions = dst.execute(select(func.count()).select_from(Mention)).scalar_one()

    print("\n  staging row counts:")
    print(f"    mention_runs : {before_runs} -> {after_runs}")
    print(f"    mentions     : {before_mentions} -> {after_mentions}")

    if not args.commit:
        print(f"\nDRY RUN — nothing written. Would migrate {len(planned)} runs "
              f"({planned_mentions} mentions). Re-run with --commit to apply.")
    else:
        print(f"\nDONE — migrated {moved_runs} runs ({moved_mentions} mentions) to staging.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
