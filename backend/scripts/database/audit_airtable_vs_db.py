#!/usr/bin/env python3
"""
Audit utility: compare Airtable URLs vs database URLs

Outputs:
- URLs present in Airtable but missing from DB (by normalized comparison)
- URLs present in DB (Airtable-linked) but not present in Airtable feed

Normalization matches scheduled_airtable_sync_optimized.py behavior so
results align with daily sync logic.
"""

import sys
import os
from pathlib import Path
from typing import Dict, Set, Tuple, List

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
from app.services.airtable import airtable_service
import sqlalchemy as sa


def normalize_url(url: str) -> str:
    if not url:
        return ""
    u = url.lower().strip()
    # Convert https to http for stable compare
    u = u.replace("https://", "http://")
    # Remove trailing slash
    u = u.rstrip("/")
    # Ensure www for forbes.com
    if u.startswith("http://forbes.com"):
        u = u.replace("http://forbes.com", "http://www.forbes.com")
    return u


def build_airtable_lookup() -> Tuple[Dict[str, str], int, List[str]]:
    records = airtable_service.fetch_all_records()
    # Map normalized -> first original
    lookup: Dict[str, str] = {}
    # Track all originals per normalized to report all eliminated entries (including identical duplicates)
    all_by_norm: Dict[str, List[str]] = {}
    raw_count = 0
    eliminated: List[str] = []
    for r in records:
        orig = r.get("landing_page")
        if not orig:
            continue
        raw_count += 1
        key = normalize_url(orig)
        all_by_norm.setdefault(key, []).append(orig)
        if key not in lookup:
            lookup[key] = orig
    # Build eliminated list: all duplicates beyond the first for each normalized key
    for key, originals in all_by_norm.items():
        if len(originals) > 1:
            # Keep the first as canonical; report the rest as eliminated
            eliminated.extend(originals[1:])
    return lookup, raw_count, eliminated


def build_db_lookup() -> Tuple[Set[str], Set[str]]:
    with get_session() as session:
        rows_with_id = session.execute(sa.text(
            "SELECT url FROM pages_sem_inventory WHERE airtable_id IS NOT NULL"
        )).fetchall()
        rows_all = session.execute(sa.text(
            "SELECT url FROM pages_sem_inventory"
        )).fetchall()
    db_with_id = {normalize_url(r[0]) for r in rows_with_id if r and r[0]}
    db_all = {normalize_url(r[0]) for r in rows_all if r and r[0]}
    return db_with_id, db_all


def main() -> int:
    print("Auditing Airtable vs DB URLs (normalized compare)...")
    at, at_raw_count, eliminated = build_airtable_lookup()
    db_with_id, db_all = build_db_lookup()

    at_set = set(at.keys())
    missing_in_db = sorted(at_set - db_with_id)

    print(f"Airtable URLs (raw, post-filter): {at_raw_count}")
    print(f"Airtable total (unique, normalized): {len(at_set)} | DB (airtable-linked) total: {len(db_with_id)} | DB (all) total: {len(db_all)}")
    print(f"Eliminated by normalization de-duplication: {len(eliminated)}")
    for u in eliminated[:200]:
        print(f" - {u}")
    if len(eliminated) > 200:
        print(f" ... and {len(eliminated) - 200} more")
    print(f"Missing in DB (no matching row at all): {len(sorted(at_set - db_all))}")
    print(f"Missing in DB (linked): {len(missing_in_db)}")
    for u in missing_in_db[:200]:
        print(f" - {at[u]}")
    if len(missing_in_db) > 200:
        print(f" ... and {len(missing_in_db) - 200} more")

    # URLs present in DB (any) but not in Airtable
    extra_in_db = sorted(db_all - at_set)
    print(f"\nPresent in DB (any) but not in Airtable: {len(extra_in_db)}")
    for u in extra_in_db[:200]:
        print(f" - {u}")
    if len(extra_in_db) > 200:
        print(f" ... and {len(extra_in_db) - 200} more")

    # URLs present in DB (any), but missing airtable_id
    present_but_unlinked = sorted((db_all & at_set) - db_with_id)
    print(f"\nPresent in DB but missing airtable_id (needs backfill): {len(present_but_unlinked)}")
    for u in present_but_unlinked[:200]:
        print(f" - {at[u] if u in at else u}")
    if len(present_but_unlinked) > 200:
        print(f" ... and {len(present_but_unlinked) - 200} more")

    return 0


if __name__ == "__main__":
    sys.exit(main())


