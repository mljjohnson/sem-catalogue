"""Pre-migration audit: staging vs seeds vs local prod backup."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from urllib.parse import quote_plus

from sqlalchemy import create_engine, text

BACKEND = Path(__file__).resolve().parents[2]
SEEDS = BACKEND / "migration" / "seeds"
sys.path.insert(0, str(BACKEND))

from app.services import db_migration as mig  # noqa: E402


def _engine(prefix: str | None = None):
    if prefix:
        host = os.environ[f"{prefix}_MYSQL_HOST"]
        port = os.environ.get(f"{prefix}_MYSQL_PORT", "3306")
        user = os.environ[f"{prefix}_MYSQL_USER"]
        password = os.environ[f"{prefix}_MYSQL_PASSWORD"]
        database = os.environ[f"{prefix}_MYSQL_DATABASE"]
    else:
        host = os.environ.get("LOCAL_MYSQL_HOST", "localhost")
        port = os.environ.get("LOCAL_MYSQL_PORT", "3306")
        user = os.environ.get("LOCAL_MYSQL_USER", "root")
        password = os.environ.get("LOCAL_MYSQL_PASSWORD", "password")
        database = os.environ["LOCAL_MYSQL_DATABASE"]
    url = (
        f"mysql+pymysql://{quote_plus(user)}:{quote_plus(password)}"
        f"@{host}:{port}/{database}"
    )
    return create_engine(url, pool_pre_ping=True)


def _tables(engine) -> set[str]:
    q = text(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_type = 'BASE TABLE'
        """
    )
    with engine.connect() as conn:
        return {r[0] for r in conn.execute(q)}


def _columns(engine) -> dict[str, dict[str, str]]:
    q = text(
        """
        SELECT table_name, column_name, column_type
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
        ORDER BY table_name, ordinal_position
        """
    )
    out: dict[str, dict[str, str]] = {}
    with engine.connect() as conn:
        for row in conn.execute(q):
            out.setdefault(row[0], {})[row[1]] = row[2]
    return out


def _count(engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT COUNT(*) FROM `{table}`")).scalar()


def _table_mb(engine, table: str) -> float:
    q = text(
        """
        SELECT ROUND((data_length + index_length) / 1024 / 1024, 2)
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = :tbl
        """
    )
    with engine.connect() as conn:
        return float(conn.execute(q, {"tbl": table}).scalar() or 0)


def _seed_manifest_rows() -> dict[str, dict]:
    out: dict[str, dict] = {}
    for scope in ("content", "sem", "ops", "new"):
        manifest_path = SEEDS / scope / "manifest.json"
        if not manifest_path.exists():
            continue
        manifest = json.loads(manifest_path.read_text())
        for t in manifest["tables"]:
            tbl = t["table"]
            files_ok = all((SEEDS / scope / df).exists() for df in t.get("data_files", []))
            schema_ok = (SEEDS / scope / t["schema_file"]).exists()
            out[tbl] = {
                "scope": scope,
                "rows": t["rows"],
                "generated_at": manifest.get("generated_at", "?")[:19],
                "data_files": len(t.get("data_files", [])),
                "files_ok": files_ok and schema_ok,
            }
    return out


def main() -> None:
    local = _engine()
    staging = _engine("STAGING")
    seed_rows = _seed_manifest_rows()

    local_tables = _tables(local)
    staging_tables = _tables(staging)
    local_cols = _columns(local)
    staging_cols = _columns(staging)

    missing_in_prod = sorted(staging_tables - local_tables)
    shared = sorted(local_tables & staging_tables)
    prod_gap = set(mig.PROD_GAP_TABLES)

    print("=" * 78)
    print("PRE-MIGRATION AUDIT")
    print("=" * 78)
    print()

    # --- 1. Missing tables ---
    print("1) NEW TABLES (in staging, missing from prod)")
    print("-" * 78)
    staging_mb = 0.0
    staging_rows_total = 0
    seed_rows_total = 0
    gaps = []
    for tbl in missing_in_prod:
        s_rows = _count(staging, tbl)
        s_mb = _table_mb(staging, tbl)
        staging_mb += s_mb
        staging_rows_total += s_rows
        in_gap = tbl in prod_gap
        seed = seed_rows.get(tbl)
        if seed:
            seed_rows_total += seed["rows"]
            row_match = seed["rows"] == s_rows
            status = "OK" if row_match and seed["files_ok"] and in_gap else "GAP"
        else:
            row_match = False
            status = "GAP"
        if status != "OK":
            gaps.append(tbl)
        seed_info = (
            f"seed={seed['rows']:,} ({seed['generated_at']})"
            if seed
            else "NO SEED"
        )
        gap_flag = "in PROD_GAP" if in_gap else "NOT IN PROD_GAP"
        match_flag = "rows match" if row_match else "ROWS MISMATCH"
        print(
            f"  [{status:3}] {tbl:<28} staging={s_rows:>8,} ({s_mb:>7.1f} MB)  "
            f"{seed_info}  {match_flag}  {gap_flag}"
        )
    print(f"  TOTAL: {len(missing_in_prod)} tables, {staging_rows_total:,} rows, {staging_mb:.1f} MB on staging")
    print()

    # --- 2. Column drift ---
    print("2) COLUMN DRIFT (shared tables — columns in staging but not prod)")
    print("-" * 78)
    drift_gaps = []
    for tbl in shared:
        missing_cols = [c for c in staging_cols[tbl] if c not in local_cols[tbl]]
        if not missing_cols:
            continue
        in_migration = tbl in mig.SHARED_COLUMN_DRIFT
        covered = (
            in_migration
            and set(missing_cols) <= set(mig.SHARED_COLUMN_DRIFT[tbl])
        )
        status = "OK" if covered else "GAP"
        if status != "OK":
            drift_gaps.append(tbl)
        mig_cols = mig.SHARED_COLUMN_DRIFT.get(tbl, [])
        print(f"  [{status}] {tbl}: missing {missing_cols}")
        print(f"         migration handles: {mig_cols or 'NOTHING'}")
    if not any(
        c for t in shared for c in staging_cols[t] if c not in local_cols.get(t, {})
    ):
        print("  (none)")
    print()

    # --- 3. Shared table row gaps ---
    print("3) SHARED TABLES — row gaps (prod has FEWER rows than staging)")
    print("-" * 78)
    row_backfill_gaps = []
    for tbl in shared:
        l_rows = _count(local, tbl)
        s_rows = _count(staging, tbl)
        if s_rows > l_rows:
            in_migration = tbl in prod_gap
            status = "OK" if in_migration else "NOT COVERED"
            if status != "OK":
                row_backfill_gaps.append((tbl, l_rows, s_rows))
            print(
                f"  [{status:11}] {tbl:<28} prod={l_rows:>8,}  staging={s_rows:>8,}  "
                f"delta={s_rows - l_rows:>+8,}"
            )
    if not row_backfill_gaps:
        print("  (no shared tables where prod has fewer rows — or all covered)")
    print()

    # --- 4. Seed freshness ---
    print("4) SEED FILES vs STAGING (prod-gap tables only)")
    print("-" * 78)
    stale = []
    for tbl in sorted(prod_gap):
        if tbl not in staging_tables:
            print(f"  [SKIP] {tbl}: not on staging")
            continue
        s_rows = _count(staging, tbl)
        seed = seed_rows.get(tbl)
        if not seed:
            print(f"  [GAP]  {tbl}: no seed manifest entry")
            stale.append(tbl)
            continue
        if seed["rows"] != s_rows:
            print(
                f"  [STALE] {tbl}: seed={seed['rows']:,} staging={s_rows:,} "
                f"(exported {seed['generated_at']})"
            )
            stale.append(tbl)
        elif not seed["files_ok"]:
            print(f"  [GAP]  {tbl}: manifest ok but files missing on disk")
            stale.append(tbl)
        else:
            print(f"  [OK]   {tbl}: {s_rows:,} rows (exported {seed['generated_at']})")
    print()

    # --- 5. Size ---
    seed_bytes = sum(p.stat().st_size for p in SEEDS.rglob("*.sql"))
    print("5) SIZE")
    print("-" * 78)
    print(f"  Staging missing tables (live MySQL):  {staging_mb:.1f} MB")
    print(f"  Seed SQL files on disk:               {seed_bytes / 1024 / 1024 / 1024:.2f} GB")
    print(f"  (SQL dumps are smaller than live DB — JSON/index overhead)")
    print()

    # --- Summary ---
    print("=" * 78)
    print("SUMMARY")
    print("=" * 78)
    ready = not gaps and not drift_gaps and not stale
    print(f"  Prod-gap tables covered:     {len(prod_gap & set(missing_in_prod))}/{len(missing_in_prod)}")
    print(f"  Seed row counts fresh:       {'YES' if not stale else f'NO — {len(stale)} stale: {stale}'}")
    print(f"  Column drift covered:        {'YES' if not drift_gaps else f'NO — {drift_gaps}'}")
    print(f"  Shared row backfill:         {'N/A (none needed)' if not row_backfill_gaps else f'NOT COVERED — {[t[0] for t in row_backfill_gaps]}'}")
    print()
    if ready and not row_backfill_gaps:
        print("  VERDICT: Safe to run one-click migration for all 19 missing tables.")
    elif ready:
        print("  VERDICT: 19-table migration is ready, BUT shared-table row gaps exist (see section 3).")
    else:
        print("  VERDICT: Re-export stale tables before migrating.")
    print()


if __name__ == "__main__":
    main()
