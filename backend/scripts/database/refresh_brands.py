#!/usr/bin/env python3
"""Daily brand-normalisation step for the catalogue.

Runs at the END of the daily catalogue task (after new/updated pages are
re-catalogued). Flow:

  1. Load the persistent map from the brand_overrides table
     (norm_key -> clean_brand / not-a-brand).
  2. Scan the latest run per URL in content_beta_runs, collate every card whose
     brand_name == product_name (brand was never distinctly extracted).
  3. Any UNIQUE such string not already in the map is sent to the fixer LLM ONCE
     (app/ai/brand_cleaner.py) and upserted into brand_overrides. Known strings
     are never re-cleaned, so daily LLM cost is ~only the day's new strings.
  4. Apply the map to the cards:
       * clean brand  -> OVERWRITE card["brand_name"] (backup CSV written first).
       * [Not Product or Brand] on a CTA (cta_builder/header_cta/sticky_header)
         -> ignore.
       * [Not Product or Brand] on any other component -> flag CSV, brand left
         untouched.
  5. Write changed runs back to content_beta_runs.

SAFETY: dry-run by default (produces CSVs, upserts nothing, writes no cards).
Pass --apply to (a) upsert new LLM results into brand_overrides and (b) write
brand_name changes to content_beta_runs. DB writes are batched with 1205
lock-wait-timeout retry.

Run from backend/ with the venv python:

    # first time only: seed the table from the existing batch output
    ../.venv/bin/python scripts/database/refresh_brands.py --seed-csv ../brand_cleaned.csv --apply

    # dry run of the daily step (no LLM spend unless there are new strings)
    ../.venv/bin/python scripts/database/refresh_brands.py

    # the real daily step
    ../.venv/bin/python scripts/database/refresh_brands.py --apply

    # re-apply the existing map without any LLM call (e.g. after manual edits)
    ../.venv/bin/python scripts/database/refresh_brands.py --no-llm --apply
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))
repo_root = backend_dir.parent

DEFAULT_BACKUP = repo_root / "brand_overwrite_backup.csv"
DEFAULT_FLAGS = repo_root / "brand_not_a_brand_flags.csv"

CTA_TYPES = {"cta_builder", "header_cta", "sticky_header"}


def _run_async(coro):
    """Run *coro* from sync code, including when an event loop is already active."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    import concurrent.futures

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _norm_eq(v) -> str:
    """For the brand==product test (case/space-insensitive)."""
    return v.strip().lower() if isinstance(v, str) else ""


def _upsert_overrides(session, rows: list[dict], batch: int = 1000) -> int:
    """INSERT ... ON DUPLICATE KEY UPDATE into brand_overrides, in batches."""
    from sqlalchemy.dialects.mysql import insert as mysql_insert
    from app.models.tables import BrandOverride

    if not rows:
        return 0
    n = 0
    for i in range(0, len(rows), batch):
        chunk = rows[i:i + batch]
        stmt = mysql_insert(BrandOverride).values(chunk)
        stmt = stmt.on_duplicate_key_update(
            raw_input=stmt.inserted.raw_input,
            clean_brand=stmt.inserted.clean_brand,
            is_not_a_brand=stmt.inserted.is_not_a_brand,
            source=stmt.inserted.source,
            updated_at=datetime.utcnow(),
        )
        session.execute(stmt)
        session.commit()
        n += len(chunk)
    return n


def _seed_from_csv(session, path: Path) -> int:
    """One-time seed of brand_overrides from clean_brands_llm.py output
    (columns: input, brand). NOT_A_BRAND rows are stored with is_not_a_brand."""
    from app.ai.brand_cleaner import NOT_A_BRAND, normalize_key

    rows: dict[str, dict] = {}  # norm_key -> row (dedupe within the CSV)
    with open(path, newline="", encoding="utf-8-sig") as f:
        for r in csv.DictReader(f):
            raw = (r.get("input") or "").strip()
            brand = (r.get("brand") or "").strip()
            if not raw or not brand:
                continue  # blank brand = failed chunk; don't seed it
            key = normalize_key(raw)
            rows[key] = {
                "norm_key": key,
                "raw_input": raw,
                "clean_brand": None if brand == NOT_A_BRAND else brand,
                "is_not_a_brand": brand == NOT_A_BRAND,
                "source": "seed",
            }
    return _upsert_overrides(session, list(rows.values()))


def _load_map(session) -> dict[str, dict]:
    """norm_key -> {clean_brand, is_not_a_brand}."""
    import sqlalchemy as sa
    out: dict[str, dict] = {}
    for norm_key, clean_brand, is_nab in session.execute(sa.text(
        "SELECT norm_key, clean_brand, is_not_a_brand FROM brand_overrides"
    )):
        out[norm_key] = {"clean_brand": clean_brand, "is_not_a_brand": bool(is_nab)}
    return out


def _fetch_latest_runs(session, since_hours: int | None, id_chunk: int = 300) -> list[tuple[int, str, list, list | None]]:
    """Two-phase fetch resilient to VPN drops (MySQL 2013).

    Phase 1 pulls just id+url for the latest run per URL. It MUST NOT touch the
    cards column: a ``WHERE JSON_LENGTH(cards) > 0`` predicate here forces MySQL
    to read+parse every row's cards blob over the VPN, which hangs for minutes on
    the shared RDS (defeating the whole two-phase point). Empty-card runs are
    cheaply filtered out in Phase 2 instead. Phase 2 pulls the heavy cards JSON
    in small id batches, so no single query streams the entire column at once.
    """
    import sqlalchemy as sa

    where_recent, params = "", {}
    if since_hours:
        where_recent = "WHERE r.run_at >= :cutoff"
        params["cutoff"] = datetime.utcnow() - timedelta(hours=since_hours)
    id_rows = session.execute(sa.text(
        f"""
        SELECT r.id, r.url
        FROM content_beta_runs r
        JOIN (SELECT url, MAX(run_at) mx FROM content_beta_runs GROUP BY url) t
          ON r.url = t.url AND r.run_at = t.mx
        {where_recent}
        """
    ), params).fetchall()
    url_by_id = {rid: url for rid, url in id_rows}
    ids = list(url_by_id.keys())
    print(f"  phase 1: {len(ids)} latest-run ids to fetch cards for")

    out: list[tuple[int, str, list, list | None]] = []
    n_chunks = (len(ids) + id_chunk - 1) // id_chunk
    for i in range(0, len(ids), id_chunk):
        chunk_ids = ids[i:i + id_chunk]
        placeholders = ",".join(f":id{j}" for j in range(len(chunk_ids)))
        p = {f"id{j}": v for j, v in enumerate(chunk_ids)}
        # debug.brands rides along (tiny array) so the caller can detect runs
        # whose denormalised brand summary is out of sync with the cards —
        # e.g. a past brand overwrite that predates the summary resync below.
        for rid, cards, dbg_brands in session.execute(sa.text(
            f"SELECT id, cards, JSON_EXTRACT(debug, '$.brands') "
            f"FROM content_beta_runs WHERE id IN ({placeholders})"
        ), p).fetchall():
            arr = cards if isinstance(cards, list) else json.loads(cards or "[]")
            if not arr:
                continue  # empty-card run; cheap to skip here (see Phase 1 note)
            if dbg_brands is not None and not isinstance(dbg_brands, list):
                try:
                    dbg_brands = json.loads(dbg_brands)
                except (TypeError, ValueError):
                    dbg_brands = None
            out.append((rid, url_by_id.get(rid), arr, dbg_brands if isinstance(dbg_brands, list) else None))
        ci = i // id_chunk + 1
        if ci % 10 == 0 or ci == n_chunks:
            print(f"  phase 2: fetched cards for {min(i + id_chunk, len(ids))}/{len(ids)} runs")
    return out


def _apply_card_updates(session, updates: list[tuple[int, str | None, str]], batch: int, max_retries: int = 4) -> int:
    """Write updates back. Each item is (run_id, cards_json | None, brands_json).

    cards_json is None when only the denormalised debug.brands summary needs
    resyncing (cards unchanged). debug.brands is ALWAYS rewritten alongside a
    cards write — the consumer /pages brand facet reads debug.brands, so a
    brand_name overwrite that skips the summary leaves the facet offering
    values (old product-name-as-brand strings) that match zero pages."""
    import sqlalchemy as sa
    from sqlalchemy.exc import OperationalError

    applied, total = 0, len(updates)
    n_chunks = (total + batch - 1) // batch
    stmt_cards = sa.text(
        "UPDATE content_beta_runs SET cards = :cards, "
        "debug = JSON_SET(COALESCE(debug, JSON_OBJECT()), '$.brands', CAST(:brands AS JSON)) "
        "WHERE id = :id"
    )
    stmt_debug_only = sa.text(
        "UPDATE content_beta_runs SET "
        "debug = JSON_SET(COALESCE(debug, JSON_OBJECT()), '$.brands', CAST(:brands AS JSON)) "
        "WHERE id = :id"
    )
    for ci in range(n_chunks):
        chunk = updates[ci * batch:(ci + 1) * batch]
        backoff = 2.0
        for attempt in range(max_retries):
            try:
                for run_id, cards_json, brands_json in chunk:
                    if cards_json is not None:
                        session.execute(stmt_cards, {"cards": cards_json, "brands": brands_json, "id": run_id})
                    else:
                        session.execute(stmt_debug_only, {"brands": brands_json, "id": run_id})
                session.commit()
                applied += len(chunk)
                break
            except OperationalError as e:
                session.rollback()
                code = e.orig.args[0] if getattr(e, "orig", None) and e.orig.args else None
                if code == 1205 and attempt < max_retries - 1:
                    print(f"  lock wait timeout on batch {ci + 1}/{n_chunks}; "
                          f"retry {attempt + 1} in {backoff:.0f}s", file=sys.stderr)
                    time.sleep(backoff)
                    backoff *= 2
                    continue
                raise
        if (ci + 1) % 10 == 0 or ci + 1 == n_chunks:
            print(f"  committed {applied}/{total} runs")
    return applied


def run_brand_refresh(
    *,
    since_hours: int | None = None,
    apply: bool = False,
    use_llm: bool = True,
    seed_csv: str | None = None,
    model: str | None = None,
    chunk_size: int = 40,
    concurrency: int = 6,
    commit_batch: int = 200,
    backup: str = str(DEFAULT_BACKUP),
    flags: str = str(DEFAULT_FLAGS),
) -> dict:
    """Run one brand-refresh pass and return a stats dict.

    This is the importable entry point for the daily-task orchestrator (Phase C2):

        from scripts.database.refresh_brands import run_brand_refresh
        stats = run_brand_refresh(since_hours=48, apply=True)

    It is self-contained: opens its own DB session(s), ensures the
    brand_overrides table exists, and never touches state outside
    content_beta_runs / brand_overrides. Safe to call standalone or inside the
    daily job. Dry-run unless apply=True. Set use_llm=False to apply the existing
    map without any OpenAI call.

    Returns:
        {"dry_run", "seeded", "map_entries", "runs_scanned", "unique_strings",
         "unseen_strings", "upserted", "overwrites", "flagged", "cta_ignored",
         "unresolved", "runs_to_update", "applied", "backup", "flags"}
    """
    from app.models.db import engine, get_session
    from app.models.tables import BrandOverride
    from app.ai.brand_cleaner import NOT_A_BRAND, clean_brand_strings, normalize_key

    dry = not apply
    seeded = upserted = applied = 0

    # Ensure the map table exists (created at app startup normally; standalone
    # runs against MySQL need it too). checkfirst => only creates if missing.
    BrandOverride.__table__.create(engine, checkfirst=True)

    with get_session() as session:
        # 0) optional one-time seed
        if seed_csv:
            if dry:
                print("(dry run) seed_csv ignored; re-run with apply=True to seed the table")
            else:
                seeded = _seed_from_csv(session, Path(seed_csv))
                print(f"seeded brand_overrides: {seeded} rows from {seed_csv}")

        # 1) load the persistent map
        brand_map = _load_map(session)
        print(f"brand_overrides map: {len(brand_map)} entries")

        # 2) scan latest run per url, collate brand==product cards
        rows = _fetch_latest_runs(session, since_hours)

        # raw string per norm_key (for the LLM input / upsert raw_input)
        seen_raw: dict[str, str] = {}
        for _rid, _url, arr, _dbg_brands in rows:
            for c in arr:
                bn, pn = c.get("brand_name"), c.get("product_name")
                if _norm_eq(bn) and _norm_eq(bn) == _norm_eq(pn):
                    key = normalize_key(bn)
                    seen_raw.setdefault(key, (bn or "").strip())
        print(f"scanned {len(rows)} runs | {len(seen_raw)} unique brand==product strings")

        # 3) clean strings not yet in the map
        unseen_keys = [k for k in seen_raw if k not in brand_map]
        print(f"unseen strings (not in map): {len(unseen_keys)}")
        if unseen_keys and use_llm:
            if dry:
                print(f"(dry run) would send {len(unseen_keys)} strings to the fixer LLM")
            else:
                to_clean = [seen_raw[k] for k in unseen_keys]
                print(f"cleaning {len(to_clean)} new strings via LLM ...")
                cleaned = _run_async(clean_brand_strings(
                    to_clean, model=model,
                    chunk_size=chunk_size, concurrency=concurrency,
                ))
                new_rows = []
                for raw, brand in cleaned.items():
                    if not brand:
                        continue  # failed chunk; leave for next run
                    key = normalize_key(raw)
                    is_nab = brand == NOT_A_BRAND
                    row = {
                        "norm_key": key, "raw_input": raw,
                        "clean_brand": None if is_nab else brand,
                        "is_not_a_brand": is_nab, "source": "daily",
                    }
                    new_rows.append(row)
                    brand_map[key] = {"clean_brand": row["clean_brand"], "is_not_a_brand": is_nab}
                upserted = _upsert_overrides(session, new_rows)
                print(f"upserted {upserted} new brand_overrides rows")

        # 4) apply the map to cards + keep the denormalised debug.brands summary
        # in sync. The /pages brand facet reads debug.brands (never the cards
        # blob), so every brand_name overwrite must resync it — and runs whose
        # summary is ALREADY stale (overwritten by an earlier pass that skipped
        # the resync) self-heal here even when no new overwrite applies.
        from app.utils.facet_names import card_brands as _card_brands

        overwrite_rows, flag_rows, updates = [], [], []
        n_overwrite = n_flag = n_cta_ignored = n_unresolved = n_brands_synced = 0
        for run_id, url, arr, dbg_brands in rows:
            changed = False
            for c in arr:
                bn, pn = c.get("brand_name"), c.get("product_name")
                if not (_norm_eq(bn) and _norm_eq(bn) == _norm_eq(pn)):
                    continue
                entry = brand_map.get(normalize_key(bn))
                if entry is None:
                    n_unresolved += 1  # not cleaned yet (dry run / no-llm / LLM fail)
                    continue
                ct = c.get("card_type") or ""
                if entry["is_not_a_brand"]:
                    if ct in CTA_TYPES:
                        n_cta_ignored += 1
                    else:
                        n_flag += 1
                        flag_rows.append([run_id, url, ct, c.get("position"), c.get("item_id"), bn])
                    continue
                clean = entry["clean_brand"]
                if clean and clean != bn:
                    overwrite_rows.append([run_id, url, ct, c.get("position"), c.get("item_id"), bn, clean])
                    c["brand_name"] = clean
                    changed = True
                    n_overwrite += 1
            expected_brands = _card_brands(arr)  # post-overwrite, extraction-time logic
            brands_stale = dbg_brands != expected_brands
            if changed or brands_stale:
                if brands_stale and not changed:
                    n_brands_synced += 1
                updates.append((
                    run_id,
                    json.dumps(arr, ensure_ascii=False) if changed else None,
                    json.dumps(expected_brands, ensure_ascii=False),
                ))

    # report CSVs (always written)
    with open(backup, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "url", "card_type", "position", "item_id", "old_brand_name", "new_brand_name"])
        w.writerows(overwrite_rows)
    with open(flags, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "url", "card_type", "position", "item_id", "brand_name"])
        w.writerows(flag_rows)

    print(f"overwrites (brand fixed) : {n_overwrite}  -> backup: {backup}")
    print(f"flagged (not a brand)    : {n_flag}       -> flags:  {flags}")
    print(f"CTA not-a-brand ignored  : {n_cta_ignored}")
    print(f"unresolved (no map entry): {n_unresolved}")
    print(f"stale debug.brands resync: {n_brands_synced} (facet summary out of sync with cards)")
    print(f"runs needing a DB update : {len(updates)}")

    stats = {
        "dry_run": dry, "seeded": seeded, "map_entries": len(brand_map),
        "runs_scanned": len(rows), "unique_strings": len(seen_raw),
        "unseen_strings": len(unseen_keys), "upserted": upserted,
        "overwrites": n_overwrite, "flagged": n_flag,
        "cta_ignored": n_cta_ignored, "unresolved": n_unresolved,
        "brands_synced": n_brands_synced,
        "runs_to_update": len(updates), "applied": 0,
        "backup": backup, "flags": flags,
    }

    if dry:
        print("\nDRY RUN -- no DB writes. Re-run with apply=True to seed/clean/overwrite.")
        return stats
    if not updates:
        print("no card brand_name changes to write.")
        return stats
    print(f"\nAPPLYING {len(updates)} run updates ...")
    with get_session() as session:
        applied = _apply_card_updates(session, updates, commit_batch)
    print(f"done -> updated {applied} runs")
    stats["applied"] = applied
    return stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed-csv", default=None,
                    help="one-time: seed brand_overrides from a clean_brands_llm.py CSV, then continue")
    ap.add_argument("--since-hours", type=int, default=None,
                    help="only scan/apply runs with run_at within the last N hours (daily: e.g. 48)")
    ap.add_argument("--no-llm", action="store_true",
                    help="do not call the LLM; only apply the existing map")
    ap.add_argument("--apply", action="store_true",
                    help="write to the DB (upsert new brands + overwrite card brand_name). Default: dry run")
    ap.add_argument("--model", default=None, help="override settings.openai_model for the fixer LLM")
    ap.add_argument("--chunk-size", type=int, default=40, help="LLM strings per request")
    ap.add_argument("--concurrency", type=int, default=6, help="LLM concurrent requests")
    ap.add_argument("--commit-batch", type=int, default=200, help="runs per DB commit batch")
    ap.add_argument("--backup", default=str(DEFAULT_BACKUP))
    ap.add_argument("--flags", default=str(DEFAULT_FLAGS))
    args = ap.parse_args()

    run_brand_refresh(
        since_hours=args.since_hours,
        apply=args.apply,
        use_llm=not args.no_llm,
        seed_csv=args.seed_csv,
        model=args.model,
        chunk_size=args.chunk_size,
        concurrency=args.concurrency,
        commit_batch=args.commit_batch,
        backup=args.backup,
        flags=args.flags,
    )


if __name__ == "__main__":
    main()
