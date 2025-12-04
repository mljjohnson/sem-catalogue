#!/usr/bin/env python3
"""
Compute final list/count of URLs to recatalogue by combining:

1) URLs with data-url affiliate issues (from dataurl_affiliate_issues_*.csv)
2) Base URLs whose affiliate_link sets / query params differ from ?check=b
   (from compare_checkb_affiliate_links_*.csv with has_difference=True)
3) URLs that have Airtable IDs but NO AI extract at all
   (pages_sem_inventory.airtable_id IS NOT NULL and no row in page_ai_extracts)

Outputs:
  - Console summary of counts per bucket and final union size
  - Combined CSV: backend/data/exports/recatalogue_urls_union_YYYYMMDD_HHMMSS.csv
"""

import sys
import csv
from pathlib import Path
from typing import Set

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from loguru import logger
from datetime import datetime

from app.models.db import get_session
from app.models.tables import PageSEMInventory, PageAIExtract
from sqlalchemy import exists


def load_dataurl_issue_urls(exports_dir: Path) -> Set[str]:
    """
    Load URLs from the latest dataurl_affiliate_issues_*.csv file.
    """
    pattern = "dataurl_affiliate_issues_*.csv"
    files = sorted(exports_dir.glob(pattern))
    if not files:
        logger.warning(f"No files matching {pattern} in {exports_dir}")
        return set()

    latest = files[-1]
    logger.info(f"Using data-url issues file: {latest.name}")

    urls: Set[str] = set()
    with latest.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            url = row.get("url")
            if url:
                urls.add(url.strip())

    return urls


def load_base_urls_with_differences(exports_dir: Path) -> Set[str]:
    """
    Load base URLs from the latest compare_checkb_affiliate_links_*.csv file
    where has_difference == True.
    """
    pattern = "compare_checkb_affiliate_links_*.csv"
    files = sorted(exports_dir.glob(pattern))
    if not files:
        logger.warning(f"No files matching {pattern} in {exports_dir}")
        return set()

    latest = files[-1]
    logger.info(f"Using compare_checkb file: {latest.name}")

    base_urls: Set[str] = set()
    with latest.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            has_diff = str(row.get("has_difference", "")).lower() == "true"
            if not has_diff:
                continue
            url = row.get("base_url")
            if url:
                base_urls.add(url.strip())

    return base_urls


def load_urls_with_no_ai_extract() -> Set[str]:
    """
    Load URLs from DB where:
      - airtable_id IS NOT NULL
      - there is NO corresponding PageAIExtract.page_id
    """
    urls: Set[str] = set()
    with get_session() as session:
        q = (
            session.query(PageSEMInventory.url)
            .filter(
                PageSEMInventory.airtable_id.isnot(None),
                ~exists().where(PageAIExtract.page_id == PageSEMInventory.page_id),
            )
        )
        for (url,) in q.all():
            if url:
                urls.add(url.strip())

    return urls


def main() -> None:
    exports_dir = backend_dir / "data" / "exports"
    exports_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 80)
    print(" Compute union of URLs to recatalogue")
    print("=" * 80)

    # 1) Data-url issue URLs
    dataurl_urls = load_dataurl_issue_urls(exports_dir)
    print(f"\n📊 Bucket 1: data-url issues")
    print(f"   • URLs with data-url affiliate issues: {len(dataurl_urls)}")

    # 2) Base URLs with affiliate / query-param differences vs ?check=b
    base_urls_with_diff = load_base_urls_with_differences(exports_dir)
    print(f"\n📊 Bucket 2: base vs ?check=b differences")
    print(f"   • Base URLs with affiliate_link/query-param differences: {len(base_urls_with_diff)}")

    # 3) URLs in DB with Airtable ID but no AI extract
    urls_no_extract = load_urls_with_no_ai_extract()
    print("\n📊 Bucket 3: no AI extract present")
    print(f"   • URLs with Airtable ID but no AI extract: {len(urls_no_extract)}")

    # Unions and overlaps
    union_all = dataurl_urls | base_urls_with_diff | urls_no_extract
    print("\n📊 Unions & overlaps")
    print(f"   • TOTAL unique URLs to recatalogue (union of all 3 buckets): {len(union_all)}")

    # For context, overlaps
    overlap_1_2 = dataurl_urls & base_urls_with_diff
    overlap_1_3 = dataurl_urls & urls_no_extract
    overlap_2_3 = base_urls_with_diff & urls_no_extract
    overlap_all = dataurl_urls & base_urls_with_diff & urls_no_extract

    print(f"   • Overlap (Bucket1 ∩ Bucket2): {len(overlap_1_2)}")
    print(f"   • Overlap (Bucket1 ∩ Bucket3): {len(overlap_1_3)}")
    print(f"   • Overlap (Bucket2 ∩ Bucket3): {len(overlap_2_3)}")
    print(f"   • Overlap (Bucket1 ∩ Bucket2 ∩ Bucket3): {len(overlap_all)}")

    # Export combined list to CSV for Airtable / recatalogue input
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path = exports_dir / f"recatalogue_urls_union_{ts}.csv"
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["url"])
        for url in sorted(union_all):
            writer.writerow([url])

    print(f"\n💾 Combined URL list written to: {out_path}")

    # Also write JSON list for /utils/recataloguer-ondemand-list
    static_dir = backend_dir / "data" / "static"
    static_dir.mkdir(parents=True, exist_ok=True)
    json_path = static_dir / "recatalogue_ondemand_urls.json"
    import json as _json
    with json_path.open("w", encoding="utf-8") as jf:
        _json.dump({"urls": sorted(union_all)}, jf, indent=2)
    print(f"💾 JSON URL list written to: {json_path}")

    print("\n" + "=" * 80)
    print(" DONE")
    print("=" * 80)


if __name__ == "__main__":
    main()


