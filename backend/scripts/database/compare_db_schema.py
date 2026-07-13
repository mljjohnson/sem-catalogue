"""Diff tables and columns: local prod dump vs staging."""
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


def _columns(engine) -> dict[str, dict[str, str]]:
    """Return {table: {column: column_type}}."""
    q = text(
        """
        SELECT table_name, column_name, column_type, is_nullable, column_default, extra
        FROM information_schema.columns
        WHERE table_schema = DATABASE()
        ORDER BY table_name, ordinal_position
        """
    )
    out: dict[str, dict[str, str]] = {}
    with engine.connect() as conn:
        for row in conn.execute(q):
            tbl = row[0]
            col = row[1]
            ctype = row[2]
            nullable = row[3]
            default = row[4]
            extra = row[5] or ""
            desc = ctype
            if nullable == "NO":
                desc += " NOT NULL"
            if default is not None:
                desc += f" DEFAULT {default!r}"
            if extra:
                desc += f" {extra}"
            out.setdefault(tbl, {})[col] = desc
    return out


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

    local_cols = _columns(local)
    staging_cols = _columns(staging)

    local_tables = set(local_cols)
    staging_tables = set(staging_cols)

    missing_tables = sorted(staging_tables - local_tables)
    shared_tables = sorted(local_tables & staging_tables)

    print("=" * 72)
    print("MISSING TABLES (in staging, not in prod)")
    print("=" * 72)
    if not missing_tables:
        print("(none)")
    else:
        for tbl in missing_tables:
            cols = staging_cols[tbl]
            print(f"\n[{tbl}]  ({len(cols)} columns)")
            for col, ctype in cols.items():
                print(f"  - {col}: {ctype}")

    print()
    print("=" * 72)
    print("MISSING COLUMNS ON SHARED TABLES (in staging, not in prod)")
    print("=" * 72)
    any_missing_cols = False
    for tbl in shared_tables:
        staging_set = staging_cols[tbl]
        local_set = local_cols[tbl]
        missing = [c for c in staging_set if c not in local_set]
        if not missing:
            continue
        any_missing_cols = True
        print(f"\n[{tbl}]  ({len(missing)} missing)")
        for col in missing:
            print(f"  - {col}: {staging_set[col]}")

    if not any_missing_cols:
        print("(none)")

    print()
    print("=" * 72)
    print("SUMMARY")
    print("=" * 72)
    missing_col_count = sum(
        len([c for c in staging_cols[t] if c not in local_cols.get(t, {})])
        for t in shared_tables
    )
    staging_only_col_count = sum(len(staging_cols[t]) for t in missing_tables)
    print(f"Missing tables:              {len(missing_tables)}")
    print(f"Columns on missing tables:   {staging_only_col_count}")
    print(f"Missing columns on shared:   {missing_col_count}")
    print(f"Shared tables (no drift):    {len(shared_tables) - sum(1 for t in shared_tables if any(c not in local_cols.get(t, {}) for c in staging_cols[t]))}")


if __name__ == "__main__":
    main()
