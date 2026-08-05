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
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.core.secrets_loader import bootstrap_secrets  # noqa: E402

bootstrap_secrets()

from app.services.airtable_metadata_sync import normalise_sem_vertical  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--from", dest="src", default="Finserv", help="Current value")
    ap.add_argument("--to", dest="dst", default="Financial Services", help="Replacement")
    ap.add_argument("--apply", action="store_true", help="Write. Default is a dry run.")
    args = ap.parse_args()

    result = normalise_sem_vertical(
        source=args.src,
        target=args.dst,
        apply=args.apply,
    )
    print(f"pages_sem_inventory rows with vertical={args.src!r}:")
    print(f"  rows            : {result['rows_matching']}")
    print(f"  distinct URLs   : {result['distinct_urls']}")
    print(f"  with airtable_id: {result['airtable_linked_rows']}")
    print(f"\ntarget vertical={args.dst!r}")
    print(f"updated          : {result['rows_updated']}")
    print(f"remaining source : {result['remaining_source_rows']}")
    print(result["note"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
