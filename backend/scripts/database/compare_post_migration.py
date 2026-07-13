"""Compare local DB after migration vs staging."""
from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import quote_plus

from sqlalchemy import create_engine, text

BACKEND = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(BACKEND))

from app.services.db_migration import PROD_GAP_TABLES, SHARED_COLUMN_DRIFT  # noqa: E402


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


def _tables(conn) -> set[str]:
    q = text(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_type = 'BASE TABLE'
        """
    )
    return {r[0] for r in conn.execute(q)}


def _count(conn, table: str) -> int:
    return conn.execute(text(f"SELECT COUNT(*) FROM `{table}`")).scalar()


def _columns(conn, table: str) -> set[str]:
    q = text(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
          AND table_name = :tbl
        """
    )
    return {r[0] for r in conn.execute(q, {"tbl": table})}


def main() -> None:
    local = _engine()
    staging = _engine("STAGING")

    with local.connect() as lc, staging.connect() as sc:
        local_tables = _tables(lc)
        staging_tables = _tables(sc)

        print("=" * 72)
        print("POST-MIGRATION: local vs staging")
        print(f"Local DB: {os.environ.get('LOCAL_MYSQL_DATABASE', 'sem_catalogue')}")
        print("=" * 72)
        print()

        print("19 PROD-GAP TABLES — row counts")
        print(f"{'Table':<28} {'Local':>12} {'Staging':>12} {'Status':>8}")
        print("-" * 64)
        gap_ok = True
        for tbl in PROD_GAP_TABLES:
            local_exists = tbl in local_tables
            staging_exists = tbl in staging_tables
            local_rows = _count(lc, tbl) if local_exists else None
            staging_rows = _count(sc, tbl) if staging_exists else None
            if not local_exists:
                ok = False
                status = "MISSING"
            elif local_rows == staging_rows:
                ok = True
                status = "OK"
            else:
                ok = False
                status = "MISMATCH"
            if not ok:
                gap_ok = False
            l_s = "—" if local_rows is None else f"{local_rows:,}"
            s_s = "—" if staging_rows is None else f"{staging_rows:,}"
            print(f"{tbl:<28} {l_s:>12} {s_s:>12} {status:>8}")

        print()
        print("COLUMN DRIFT — on local")
        print("-" * 64)
        drift_ok = True
        for tbl, cols in SHARED_COLUMN_DRIFT.items():
            if tbl not in local_tables:
                print(f"  [GAP] {tbl}: table missing")
                drift_ok = False
                continue
            live = _columns(lc, tbl)
            missing = [c for c in cols if c not in live]
            if missing:
                print(f"  [GAP] {tbl}: missing columns {missing}")
                drift_ok = False
            else:
                print(f"  [OK]  {tbl}: {', '.join(cols)}")

        print()
        print("SHARED TABLES — row differences (outside migration scope)")
        print("-" * 64)
        shared = sorted(local_tables & staging_tables)
        row_diffs = []
        for tbl in shared:
            if tbl in PROD_GAP_TABLES:
                continue
            l_rows = _count(lc, tbl)
            s_rows = _count(sc, tbl)
            if l_rows != s_rows:
                row_diffs.append((tbl, l_rows, s_rows, s_rows - l_rows))
                print(
                    f"  {tbl:<28} local={l_rows:>8,}  staging={s_rows:>8,}  "
                    f"delta={s_rows - l_rows:>+8,}"
                )
        if not row_diffs:
            print("  (all shared tables match)")

        print()
        print("TABLE INVENTORY")
        print("-" * 64)
        only_staging = sorted(staging_tables - local_tables)
        only_local = sorted(local_tables - staging_tables)
        print(f"  Local tables:    {len(local_tables)}")
        print(f"  Staging tables:  {len(staging_tables)}")
        if only_staging:
            print(f"  Only on staging: {only_staging}")
        if only_local:
            print(f"  Only on local:   {only_local}")

        print()
        print("=" * 72)
        print("VERDICT")
        print("=" * 72)
        if gap_ok and drift_ok:
            print("  Migration scope PERFECT: all 19 tables + column drift match staging.")
            if row_diffs:
                print("  Expected gaps remain on shared tables NOT in migration scope:")
                for tbl, l, s, d in row_diffs:
                    print(f"    - {tbl}: local {l:,} vs staging {s:,} ({d:+,})")
        else:
            print("  NOT perfect — fix gaps above before prod.")
            if not gap_ok:
                print("    - prod-gap table row counts or missing tables")
            if not drift_ok:
                print("    - column drift not applied on local")
        print()


if __name__ == "__main__":
    main()
