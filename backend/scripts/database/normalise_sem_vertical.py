"""Rename a vertical value in pages_sem_inventory (SEM only).

The Airtable metadata reconcile can only fix rows whose Airtable record is still
in the configured view. Rows whose record has left the view keep the old value
forever, which is what leaves ``Finserv`` and ``Financial Services`` side by side
in the vertical filter after Airtable standardised on the longer name.

Run this *after* the metadata reconcile, so the remaining rows are exactly the
ones Airtable can no longer speak for.

``content_pages`` is untouched on purpose — the content/SEO Airtable base
genuinely uses ``Finserv`` and 11.9k rows there are correct.

Usage (from backend/):
    python scripts/database/normalise_sem_vertical.py
    python scripts/database/normalise_sem_vertical.py --apply
    python scripts/database/normalise_sem_vertical.py --from "Money" --to "Financial Services" --apply
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import sqlalchemy as sa

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.core.secrets_loader import bootstrap_secrets  # noqa: E402

bootstrap_secrets()

from app.models.db import get_session  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--from", dest="src", default="Finserv", help="Current value")
    ap.add_argument("--to", dest="dst", default="Financial Services", help="Replacement")
    ap.add_argument("--apply", action="store_true", help="Write. Default is a dry run.")
    args = ap.parse_args()

    with get_session() as session:
        stats = session.execute(
            sa.text(
                """
                SELECT COUNT(*) AS rows_total,
                       COUNT(DISTINCT url) AS urls,
                       SUM(CASE WHEN airtable_id IS NOT NULL THEN 1 ELSE 0 END) AS at_linked
                  FROM pages_sem_inventory
                 WHERE vertical = :src
                """
            ),
            {"src": args.src},
        ).mappings().first()

        print(f"pages_sem_inventory rows with vertical={args.src!r}:")
        print(f"  rows            : {stats['rows_total']}")
        print(f"  distinct URLs   : {stats['urls']}")
        print(f"  with airtable_id: {stats['at_linked']}")
        print(f"\nwould set vertical={args.dst!r}")

        if not stats["rows_total"]:
            print("\nNothing to do.")
            return 0

        if not args.apply:
            print("\nDry run. Re-run with --apply to write.")
            return 0

        res = session.execute(
            sa.text(
                "UPDATE pages_sem_inventory SET vertical = :dst WHERE vertical = :src"
            ),
            {"src": args.src, "dst": args.dst},
        )
        session.commit()
        print(f"\nUpdated {res.rowcount or 0} row(s).")

        remaining = session.execute(
            sa.text("SELECT COUNT(*) FROM pages_sem_inventory WHERE vertical = :src"),
            {"src": args.src},
        ).scalar()
        print(f"Rows still on {args.src!r}: {remaining}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
