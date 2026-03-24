#!/usr/bin/env python3
"""
One-time backfill: extract item_id from S3 HTML and update page_ai_extracts.data.

Usage:
  cd backend
  python scripts/backfill_item_ids.py                    # dry run, sample 10 URLs
  python scripts/backfill_item_ids.py --limit 100       # process up to 100
  python scripts/backfill_item_ids.py --fix             # actually update DB

Fetches HTML from S3 for each URL in page_ai_extracts, enriches listings with item_id,
and updates the extract's data JSON.
"""
import argparse
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from sqlalchemy import select
from loguru import logger

from app.models.db import get_session
from app.models.tables import PageAIExtract
from app.utils.s3_utils import fetch_html_from_s3
from app.utils.item_id_extract import enrich_extract_data


def main(limit: int = 10, fix: bool = False) -> None:
    with get_session() as session:
        # Get extracts, ordered by page_id then id desc (fetch extra for deduping)
        stmt = (
            select(PageAIExtract)
            .order_by(PageAIExtract.page_id, PageAIExtract.id.desc())
            .limit((limit or 1000) * 5)  # enough rows to dedupe to 'limit' unique page_ids
        )
        all_rows = list(session.execute(stmt).scalars().all())

        # Dedupe: keep only latest per page_id
        seen = set()
        unique = []
        for rec in all_rows:
            if rec.page_id not in seen:
                seen.add(rec.page_id)
                unique.append(rec)
            if limit and len(unique) >= limit:
                break

        mode = "fix" if fix else "dry-run"
        print(f"\n{'='*80}")
        print(f" BACKFILL ITEM_ID ({mode})")
        print(f"{'='*80}\n")
        print(f"Processing {len(unique)} extracts (limit={limit or 'all'})\n")

        updated = 0
        no_html = 0
        no_change = 0
        errors = 0

        for rec in unique:
            data = rec.data or {}
            listings = data.get("listings", [])
            other_promos = data.get("other_promotions", [])
            if not listings and not other_promos:
                continue

            html, _ = fetch_html_from_s3(rec.url)
            if not html:
                no_html += 1
                logger.debug(f"No S3 HTML for {rec.url}")
                continue

            try:
                enriched_data = enrich_extract_data(html, data)
                enriched_listings = enriched_data.get("listings", [])
                enriched_promos = enriched_data.get("other_promotions", [])
                orig_listings = data.get("listings", [])
                orig_promos = data.get("other_promotions", [])
                added = sum(1 for a, b in zip(orig_listings, enriched_listings) if (a.get("item_id") or "") != (b.get("item_id") or ""))
                added += sum(1 for a, b in zip(orig_promos, enriched_promos) if (a.get("item_id") or "") != (b.get("item_id") or ""))
                if added == 0 and all((li.get("item_id") or "") == "" for li in enriched_listings) and all((p.get("item_id") or "") == "" for p in enriched_promos):
                    no_change += 1
                    continue

                if fix:
                    rec.data = enriched_data
                    session.commit()
                    updated += 1
                    print(f"  Updated {rec.id} | {rec.url[:60]}... | +{added} item_ids")
                else:
                    updated += 1
                    print(f"  [DRY] Would update {rec.id} | {rec.url[:60]}... | +{added} item_ids")
            except Exception as e:
                errors += 1
                logger.warning(f"Error {rec.id} {rec.url}: {e}")

        print(f"\n{'='*80}")
        print(f" RESULTS")
        print(f"{'='*80}")
        print(f"  Would update / Updated: {updated}")
        print(f"  No S3 HTML: {no_html}")
        print(f"  No item_ids found: {no_change}")
        print(f"  Errors: {errors}")
        if not fix and updated:
            print(f"\n  Run with --fix to apply changes.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Backfill item_id into page_ai_extracts from S3 HTML")
    p.add_argument("--limit", type=int, default=10, help="Max extracts to process (default 10)")
    p.add_argument("--fix", action="store_true", help="Actually update DB (default is dry-run)")
    args = p.parse_args()
    main(limit=args.limit, fix=args.fix)
