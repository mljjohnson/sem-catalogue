#!/usr/bin/env python3
"""
CLI entrypoint for fixing catalogued pages missing airtable_id.

Delegates to app.services.fix_missing_airtable_ids.run_fix_missing_airtable_ids().
Run directly: cd backend && python scripts/database/fix_all_missing_airtable_ids.py [--fix] [--batch-size=N]
"""
import os
import sys
from pathlib import Path

# Add backend to path so "app" is importable
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.fix_missing_airtable_ids import run_fix_missing_airtable_ids


if __name__ == "__main__":
    dry_run = "--fix" not in sys.argv
    batch_size = None
    for arg in sys.argv:
        if arg.startswith("--batch-size="):
            try:
                batch_size = int(arg.split("=", 1)[1])
            except ValueError:
                batch_size = None
            break

    result = run_fix_missing_airtable_ids(dry_run=dry_run, batch_size=batch_size)
    mode = "dry_run" if result.get("dry_run") else "fix"
    print(f"[fix_all_missing_airtable_ids] mode={mode} fixed={result['fixed']} not_in_airtable={result['not_in_airtable']} remaining={result['remaining']}")
    sys.exit(0)
