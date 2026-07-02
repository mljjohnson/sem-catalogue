"""Export staging tables to migration seed SQL files.

Run on a machine that CAN reach staging RDS (e.g. your laptop over VPN)::

    cd backend
    $env:PYTHONPATH="."
    $env:STAGING_MYSQL_HOST="..."
    $env:STAGING_MYSQL_USER="..."
    $env:STAGING_MYSQL_PASSWORD="..."
    $env:STAGING_MYSQL_DATABASE="sem_catalogue"
    python scripts/database/export_migration_files.py --scope content

Output: ``backend/migration/seeds/content/``
  - manifest.json
  - {table}.schema.sql
  - {table}.data.001.sql  (split ~48MB chunks for large tables)

Commit small tables to the repo; upload large files via /admin/migration UI.
"""
from __future__ import annotations

import argparse
import os
import sys

from app.services import db_migration as mig


def main() -> None:
    parser = argparse.ArgumentParser(description="Export staging tables to SQL seed files")
    parser.add_argument("--scope", choices=sorted(mig.SCOPES), default="content")
    parser.add_argument("--tables", nargs="*", help="Optional table subset")
    parser.add_argument("--out", help="Override output directory")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-export even when seed files already exist in the output folder",
    )
    args = parser.parse_args()

    if not mig.staging_configured():
        sys.exit("Set STAGING_MYSQL_* env vars")

    from pathlib import Path

    out_path = Path(args.out) if args.out else None
    if args.scope == "all":
        manifest = mig.export_prod_gap_to_files(
            log=print,
            skip_existing=not args.force,
        )
        total_rows = manifest["total_rows"]
        print(f"\nDone: prod-gap export, {total_rows:,} rows across content/sem/ops")
        return

    manifest = mig.export_scope_to_files(
        args.scope,
        tables=args.tables,
        out_dir=out_path,
        skip_existing=not args.force,
        log=print,
    )
    total_rows = sum(t["rows"] for t in manifest["tables"])
    print(f"\nDone: {len(manifest['tables'])} tables, {total_rows:,} rows")
    print(f"Output: {mig.seeds_dir(args.scope)}")


if __name__ == "__main__":
    main()
