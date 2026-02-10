#!/usr/bin/env python3
"""
Fix ALL pages that are catalogued but missing airtable_id
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
import sqlalchemy as sa
from app.services.airtable import airtable_service
from loguru import logger


def normalize_url(url: str) -> str:
    """Normalize URL for comparison."""
    if not url:
        return ""
    url = url.lower().strip()
    url = url.replace("https://", "http://")
    url = url.rstrip("/")
    if url.startswith("http://forbes.com"):
        url = url.replace("http://forbes.com", "http://www.forbes.com")
    return url


def fix_all_missing_airtable_ids(dry_run: bool = True, batch_size: int | None = None):
    """
    Fix catalogued pages that are missing airtable_id, in small chunks.

    - Only updates existing rows (no inserts)
    - Updates: airtable_id, vertical, primary_category
    - Processes at most `batch_size` rows per run (default from env or 200)
    """
    print("\n" + "=" * 80)
    print("🔧 FIXING CATALOGUED PAGES MISSING AIRTABLE_ID (BATCHED)")
    print("=" * 80 + "\n")

    if dry_run:
        print("🔍 DRY RUN MODE - No changes will be made\n")
    else:
        print("⚠️  LIVE MODE - Changes will be applied\n")

    if batch_size is None:
        # Allow override via env, default to 200 rows per run
        batch_size = int(os.getenv("FIX_AIRTABLE_BATCH_SIZE", "200"))

    print(f"📏 Batch size: {batch_size} rows per run\n")

    # Get a count and a limited batch of catalogued pages without airtable_id
    with get_session() as session:
        total_missing = (
            session.execute(
                sa.text(
                    """
                    SELECT COUNT(*) 
                    FROM pages_sem_inventory
                    WHERE catalogued = 1 
                      AND airtable_id IS NULL
                    """
                )
            ).scalar()
            or 0
        )

        print(f"🗄️  Total catalogued pages without airtable_id: {total_missing}")

        db_records = session.execute(
            sa.text(
                """
                SELECT url, page_id
                FROM pages_sem_inventory
                WHERE catalogued = 1 
                  AND airtable_id IS NULL
                ORDER BY last_seen DESC
                LIMIT :limit
                """
            ),
            {"limit": batch_size},
        ).fetchall()

    print(f"✅ Loaded {len(db_records)} records in this batch\n")

    if not db_records:
        print("🎉 No pages need fixing in this batch!")
        return {"fixed": 0, "not_in_airtable": 0, "remaining": int(total_missing)}

    # Fetch Airtable records
    print("📡 Fetching Airtable records...")
    airtable_records = airtable_service.fetch_all_records()

    # Build Airtable lookup
    airtable_by_url: dict[str, dict] = {}
    for record in airtable_records:
        url = record.get("landing_page")
        if url:
            normalized = normalize_url(url)
            airtable_by_url[normalized] = {
                "original_url": url,
                "airtable_id": record.get("airtable_record_id"),
                # We intentionally do NOT touch page_status in the DB from this script
                "vertical": record.get("vertical"),
                "category": record.get("primary_category"),
            }

    print(f"✅ Built lookup for {len(airtable_by_url)} Airtable URLs\n")

    # Process each page in this batch
    print("🔄 Processing pages in current batch...\n")

    fixed = 0
    not_in_airtable = 0

    with get_session() as session:
        for i, (url, page_id) in enumerate(db_records, 1):
            normalized = normalize_url(url)

            if normalized in airtable_by_url:
                at_data = airtable_by_url[normalized]

                if not dry_run:
                    # Update the database
                    url_clean = url.rstrip("/")
                    result = session.execute(
                        sa.text(
                            """
                            UPDATE pages_sem_inventory
                            SET airtable_id      = :airtable_id,
                                vertical         = :vertical,
                                primary_category = :category
                            WHERE url = :url OR url = :url_with_slash
                            """
                        ),
                        {
                            "airtable_id": at_data["airtable_id"],
                            "vertical": at_data["vertical"],
                            "category": at_data["category"],
                            "url": url_clean,
                            "url_with_slash": url_clean + "/",
                        },
                    )

                    if result.rowcount > 0:
                        fixed += result.rowcount
                        if fixed % 100 == 0:
                            session.commit()
                            print(f"   ✓ Fixed {fixed} rows so far")
                else:
                    # Dry run - just count
                    fixed += 1
                    if fixed % 100 == 0:
                        print(f"   [DRY RUN] Would fix {fixed} rows so far")
            else:
                not_in_airtable += 1
                if not_in_airtable <= 5:
                    print(f"   ⚠️  Not in Airtable: {url}")

        if not dry_run:
            session.commit()

    # Summary for this batch
    print("\n" + "=" * 80)
    print("📊 BATCH RESULTS")
    print("=" * 80 + "\n")

    if dry_run:
        print(f"[DRY RUN] Would fix {fixed} rows in this batch")
    else:
        print(f"✅ Fixed {fixed} rows in this batch")

    print(f"⚠️  {not_in_airtable} URLs not in Airtable (skipped)")
    remaining_after = max(int(total_missing) - len(db_records), 0)
    print(f"📉 Estimated remaining missing rows after this batch: {remaining_after}")
    print()

    if dry_run and fixed > 0:
        print("To apply these fixes, run:")
        print("   python scripts/database/fix_all_missing_airtable_ids.py --fix")
    elif not dry_run:
        print("✅ Batch complete. Run again to process the next batch if remaining > 0.")

    return {
        "fixed": int(fixed),
        "not_in_airtable": int(not_in_airtable),
        "remaining": int(remaining_after),
        "batch_size": int(batch_size),
        "batch_processed": len(db_records),
        "total_missing_before": int(total_missing),
    }


if __name__ == "__main__":
    dry_run = "--fix" not in sys.argv

    # Optional CLI arg: --batch-size N
    batch_size = None
    for arg in sys.argv:
        if arg.startswith("--batch-size="):
            try:
                batch_size = int(arg.split("=", 1)[1])
            except ValueError:
                batch_size = None

    fix_all_missing_airtable_ids(dry_run=dry_run, batch_size=batch_size)






