"""Compare table lists between local (prod dump) and staging databases."""
from __future__ import annotations

import os
from urllib.parse import quote_plus

from sqlalchemy import create_engine, text


def _engine(host: str, port: int, user: str, password: str, database: str):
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
        ORDER BY table_name
        """
    )
    with engine.connect() as conn:
        return {r[0] for r in conn.execute(q)}


def _table_meta(engine, table: str) -> dict:
    q = text(
        """
        SELECT
            table_rows,
            ROUND((data_length + index_length) / 1024 / 1024, 2) AS total_mb
        FROM information_schema.tables
        WHERE table_schema = DATABASE()
          AND table_name = :tbl
        """
    )
    with engine.connect() as conn:
        row = conn.execute(q, {"tbl": table}).mappings().one()
        exact = conn.execute(text(f"SELECT COUNT(*) FROM `{table}`")).scalar()
    est_rows = row.get("table_rows") or row.get("TABLE_ROWS") or 0
    total_mb = row.get("total_mb") or row.get("TOTAL_MB") or 0
    return {
        "est_rows": int(est_rows),
        "exact_rows": exact,
        "total_mb": float(total_mb),
    }


def main() -> None:
    local = _engine(
        host=os.environ.get("LOCAL_MYSQL_HOST", "localhost"),
        port=int(os.environ.get("LOCAL_MYSQL_PORT", "3306")),
        user=os.environ.get("LOCAL_MYSQL_USER", "root"),
        password=os.environ.get("LOCAL_MYSQL_PASSWORD", "password"),
        database=os.environ["LOCAL_MYSQL_DATABASE"],
    )
    staging = _engine(
        host=os.environ["STAGING_MYSQL_HOST"],
        port=int(os.environ.get("STAGING_MYSQL_PORT", "3306")),
        user=os.environ["STAGING_MYSQL_USER"],
        password=os.environ["STAGING_MYSQL_PASSWORD"],
        database=os.environ["STAGING_MYSQL_DATABASE"],
    )

    local_tables = _tables(local)
    staging_tables = _tables(staging)

    missing_in_prod = sorted(staging_tables - local_tables)
    only_in_prod = sorted(local_tables - staging_tables)
    shared = sorted(local_tables & staging_tables)

    print(f"Local (prod dump): {os.environ['LOCAL_MYSQL_DATABASE']} — {len(local_tables)} tables")
    print(f"Staging:           {os.environ['STAGING_MYSQL_DATABASE']} — {len(staging_tables)} tables")
    print()

    print(f"=== Missing in prod ({len(missing_in_prod)} tables) ===")
    if not missing_in_prod:
        print("  (none)")
    else:
        print(f"{'Table':<35} {'Staging rows':>14} {'Staging MB':>12}")
        print("-" * 65)
        total_mb = 0.0
        total_rows = 0
        for tbl in missing_in_prod:
            meta = _table_meta(staging, tbl)
            total_mb += meta["total_mb"]
            total_rows += meta["exact_rows"]
            print(
                f"{tbl:<35} {meta['exact_rows']:>14,} {meta['total_mb']:>12.2f}"
            )
        print("-" * 65)
        print(f"{'TOTAL':<35} {total_rows:>14,} {total_mb:>12.2f}")

    print()
    print(f"=== Only in prod dump ({len(only_in_prod)} tables) ===")
    for tbl in only_in_prod:
        print(f"  {tbl}")

    print()
    print(f"=== Shared tables ({len(shared)}) ===")
    for tbl in shared:
        print(f"  {tbl}")


if __name__ == "__main__":
    main()
