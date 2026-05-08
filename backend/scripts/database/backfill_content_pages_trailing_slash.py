#!/usr/bin/env python3
"""
Backfill content catalogue tables to the current normalize_url() (trailing slash on paths).

CLI wrapper for app.services.backfill_trailing_slash.run_trailing_slash_backfill.

Usage (from ``backend/`` with venv):

  python scripts/database/backfill_content_pages_trailing_slash.py
  python scripts/database/backfill_content_pages_trailing_slash.py --apply
  python scripts/database/backfill_content_pages_trailing_slash.py --apply --all-statuses

Or use the HTTP API (staging): POST /sem-api/admin/backfill-content-pages-trailing-slash
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend_dir))

from app.services.backfill_trailing_slash import run_trailing_slash_backfill  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser(
        description="Backfill content_pages / extracts / listings to trailing-slash normalize_url"
    )
    p.add_argument("--apply", action="store_true", help="Perform updates (default: preview only).")
    p.add_argument(
        "--all-statuses",
        action="store_true",
        help="Include catalogued != 1 (default: only catalogued=1).",
    )
    args = p.parse_args()
    r = run_trailing_slash_backfill(
        apply=bool(args.apply),
        catalogued_only=not bool(args.all_statuses),
    )
    print(json.dumps(r, indent=2, ensure_ascii=False))
    return 0 if r.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
