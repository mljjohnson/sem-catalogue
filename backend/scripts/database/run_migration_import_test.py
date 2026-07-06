"""Run bundled migration import and report peak memory (for prod-like Docker limits).

Usage — inside a 512 MB / 0.25 CPU container (matches prod ECS)::

    docker compose -f docker-compose.yml -f docker-compose.migration-test.yml run --rm \\
      backend-migration-test python scripts/database/run_migration_import_test.py \\
      --scope content --tables content_beta_runs

Or locally (no limit, but still logs RSS)::

    cd backend && PYTHONPATH=. python scripts/database/run_migration_import_test.py --scope content
"""
from __future__ import annotations

import argparse
import os
import sys
import time

try:
    import resource
except ImportError:  # Windows
    resource = None  # type: ignore[assignment]

from app.services import db_migration as mig


def _peak_rss_mb() -> float | None:
    if resource is None:
        return None
    # Linux: ru_maxrss is KB; macOS: bytes
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return usage / (1024 * 1024)
    return usage / 1024


def main() -> None:
    parser = argparse.ArgumentParser(description="Import migration seeds with memory stats")
    parser.add_argument("--scope", default="content")
    parser.add_argument("--tables", nargs="*", help="Optional table subset")
    parser.add_argument("--schema-only", action="store_true")
    parser.add_argument("--data-only", action="store_true")
    args = parser.parse_args()

    tables = mig.resolve_tables(args.scope, args.tables) if args.tables else None
    print(f"Target DB: {os.environ.get('MYSQL_DATABASE')}")
    print(f"Scope: {args.scope}")
    if tables:
        print(f"Tables: {', '.join(tables)}")
    print()

    t0 = time.time()
    lines: list[str] = []

    def log(msg: str) -> None:
        lines.append(msg)
        print(msg, flush=True)

    result = mig.apply_bundled(
        args.scope,
        tables=tables,
        schema_only=args.schema_only,
        data_only=args.data_only,
        log=log,
    )
    elapsed = time.time() - t0
    peak = _peak_rss_mb()

    print()
    print(f"Elapsed: {elapsed:.1f}s")
    if peak is not None:
        print(f"Peak process RSS: {peak:.1f} MB")
    else:
        print("Peak RSS: n/a on this OS — use `docker stats` while the container runs")
    print(f"Result: {result}")


if __name__ == "__main__":
    main()
