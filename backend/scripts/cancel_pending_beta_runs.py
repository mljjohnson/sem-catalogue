#!/usr/bin/env python3
"""Cancel all content_beta_runs whose debug.status is pending / running / queued.

Usage (from backend/):
    python scripts/cancel_pending_beta_runs.py              # dry-run, just counts
    python scripts/cancel_pending_beta_runs.py --fix        # mark as cancelled
    python scripts/cancel_pending_beta_runs.py --fix --delete  # actually DELETE the rows
"""
import argparse
import sys
from datetime import datetime
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa
from app.models.db import get_session


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fix", action="store_true", help="apply changes")
    parser.add_argument("--delete", action="store_true", help="DELETE rows (instead of marking cancelled)")
    args = parser.parse_args()

    with get_session() as session:
        count_sql = sa.text(
            "SELECT COUNT(*) FROM content_beta_runs "
            "WHERE JSON_EXTRACT(debug, '$.status') IN ('pending', 'running', 'queued')"
        )
        total = session.execute(count_sql).scalar() or 0
        print(f"Pending/running/queued rows: {total}")

        if total == 0:
            print("Nothing to do.")
            return

        if not args.fix:
            print("Dry-run only. Re-run with --fix (mark cancelled) or --fix --delete (remove rows).")
            return

        if args.delete:
            del_sql = sa.text(
                "DELETE FROM content_beta_runs "
                "WHERE JSON_EXTRACT(debug, '$.status') IN ('pending', 'running', 'queued')"
            )
            r = session.execute(del_sql)
            session.commit()
            print(f"Deleted {r.rowcount} rows.")
        else:
            upd_sql = sa.text(
                "UPDATE content_beta_runs "
                "SET debug = JSON_SET(COALESCE(debug, JSON_OBJECT()), "
                "                      '$.status', 'cancelled', "
                "                      '$.cancelled_at', :ts) "
                "WHERE JSON_EXTRACT(debug, '$.status') IN ('pending', 'running', 'queued')"
            )
            r = session.execute(upd_sql, {"ts": datetime.utcnow().isoformat()})
            session.commit()
            print(f"Marked {r.rowcount} rows as cancelled.")


if __name__ == "__main__":
    main()
