"""Reload content_beta_runs + content_listings from bundled seeds (truncate first)."""
from __future__ import annotations

import sys

from app.services import db_migration as mig


def main() -> None:
    tables = ["content_beta_runs", "content_listings"]
    for tbl in tables:
        bundle = mig.find_table_bundle(tbl)
        if not bundle["data_files"]:
            print(f"skip {tbl}: no bundled data")
            continue
        print(f"truncate {tbl}")
        mig.execute_sql(f"TRUNCATE TABLE `{tbl}`", log=print)
        for df in bundle["data_files"]:
            path = mig._resolve_data_path(df)
            if not path:
                sys.exit(f"missing file {df}")
            print(f"load {tbl} <- {path.name}")
            mig.execute_sql_file(path, log=print)
        n = mig._row_count(mig.target_engine(), tbl)
        print(f"done {tbl}: {n:,} rows")


if __name__ == "__main__":
    main()
