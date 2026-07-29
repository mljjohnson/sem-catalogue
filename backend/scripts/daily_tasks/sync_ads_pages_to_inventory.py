"""
Sync recent Google Ads landing pages into pages_sem_inventory.

Some pages receive Google Ads traffic (recorded in page_publish_status /
page_ads_traffic by scripts.sync_google_ads_backfill) but are missing from the
primary SEM catalogue (pages_sem_inventory). This script finds those missing
pages within a recent traffic window and inserts them as uncatalogued rows
(catalogued=0, status_code=0) so the existing SEM cataloguer picks them up.

Cataloguing itself is a separate step — after inserting, run:

    cd backend && ../.venv/bin/python -m app.tools.process_uncatalogued --count <N> --concurrency <C>

or pass --catalogue to this script to chain it automatically.

Matching is done on the canonical normalized URL. page_publish_status stores a
canonical url_normalized (written by app.services.url_normalize.normalize_url).
Because some inventory rows have a NULL url_normalized (e.g. rows added by
scripts/database/add_url.py, which never populated it), we build the "already
known" set by BOTH reading stored url_normalized values AND re-normalizing every
distinct inventory url in Python. That makes the anti-join robust regardless of
how a page originally entered the inventory.

Examples:
    # Dry run — report what WOULD be inserted for the last 30 days
    cd backend && ../.venv/bin/python -m scripts.daily_tasks.sync_ads_pages_to_inventory --days 30 --dry-run

    # Insert missing pages (last 30 days) then catalogue them
    cd backend && ../.venv/bin/python -m scripts.daily_tasks.sync_ads_pages_to_inventory --days 30 --catalogue --concurrency 5
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import List, Optional
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from sqlalchemy import text  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.services.url_normalize import normalize_url  # noqa: E402


# Publisher domains the SEM catalogue actually covers (same set the
# brand-coverage report recognises). Google Ads landing_page_view also contains
# external advertiser destination URLs (e.g. carshieldplans.com,
# offers.selecthomewarranty.com) which are NOT Forbes SEM pages and shouldn't be
# catalogued — so by default we only ingest pages on these hosts.
KNOWN_PUBLISHER_HOSTS = (
    "forbes.com",
    "forbeshealth.com",
    "expertise.com",
    "dollargeek.com",
    "usatoday.com",
)


def _p(msg: str) -> None:
    print(f"[ads_pages_sync] {msg}", flush=True)


def is_forbes_network(url: str) -> bool:
    """True if the URL's host is one of the SEM catalogue's publisher domains."""
    host = (urlparse(url).netloc or "").lower()
    return any(host == d or host.endswith("." + d) for d in KNOWN_PUBLISHER_HOSTS)


def derive_vertical(url: str) -> Optional[str]:
    """Best-effort vertical from the URL path (mirrors scripts/database/add_url.py).

    Left NULL when unknown — the SEM extraction can still populate it.
    """
    u = (url or "").lower()
    if "/health/" in u or "forbeshealth.com" in u:
        return "Health"
    if "/advisor/" in u:
        return "Money"
    return None


def load_existing_normalized_urls() -> set:
    """Every canonical URL already represented in pages_sem_inventory.

    Combines stored url_normalized values with a fresh Python normalization of
    every distinct raw url, so rows with a NULL url_normalized still count as
    "known" and don't get re-inserted as duplicates.
    """
    existing: set = set()
    with get_session() as session:
        for (nrm,) in session.execute(text(
            "SELECT DISTINCT url_normalized FROM pages_sem_inventory WHERE url_normalized IS NOT NULL"
        )).all():
            if nrm:
                existing.add(nrm)
        raw_urls = [r[0] for r in session.execute(text(
            "SELECT DISTINCT url FROM pages_sem_inventory WHERE url IS NOT NULL"
        )).all()]
    for u in raw_urls:
        n = normalize_url(u)
        if n:
            existing.add(n)
    return existing


def is_listicle_path(url: str) -> bool:
    """True if the URL path contains SEM listicle segment ``/l/``."""
    return "/l/" in (url or "").lower()


def find_missing_ads_pages(days: int, *, include_external: bool = False) -> List[dict]:
    """Recent Google Ads landing pages that are absent from pages_sem_inventory.

    By default only pages on KNOWN_PUBLISHER_HOSTS with a ``/l/`` path are
    returned (SEM direct-adds are listicle-only). Pass include_external=True to
    also return external advertiser destinations (still require ``/l/``).
    Returns dicts sorted by total_clicks desc (highest-value pages first).
    """
    cutoff = date.today() - timedelta(days=days)
    existing = load_existing_normalized_urls()
    _p(f"inventory knows {len(existing)} distinct canonical URLs")

    with get_session() as session:
        rows = session.execute(text(
            """
            SELECT url_normalized, first_traffic_date, last_traffic_date, total_clicks
            FROM page_publish_status
            WHERE last_traffic_date >= :cutoff
              AND url_normalized IS NOT NULL
            ORDER BY total_clicks DESC
            """
        ), {"cutoff": cutoff}).mappings().all()

    missing: List[dict] = []
    skipped_external = 0
    skipped_non_listicle = 0
    for r in rows:
        nrm = r["url_normalized"]
        if not nrm or nrm in existing:
            continue
        if not include_external and not is_forbes_network(nrm):
            skipped_external += 1
            continue
        if not is_listicle_path(nrm):
            skipped_non_listicle += 1
            continue
        missing.append({
            "url_normalized": nrm,
            "first_traffic_date": r["first_traffic_date"],
            "last_traffic_date": r["last_traffic_date"],
            "total_clicks": int(r["total_clicks"] or 0),
        })
    extra = []
    if skipped_external:
        extra.append(f"skipped {skipped_external} external/non-publisher pages")
    if skipped_non_listicle:
        extra.append(f"skipped {skipped_non_listicle} non-/l/ pages")
    _p(
        f"{len(rows)} pages with traffic since {cutoff}; {len(missing)} missing from inventory"
        + (f" ({'; '.join(extra)})" if extra else "")
    )
    return missing


def insert_missing_pages(missing: List[dict], *, dry_run: bool = False) -> List[str]:
    """Insert missing pages as uncatalogued rows. Returns the new page_ids."""
    if not missing:
        _p("nothing to insert")
        return []

    today = date.today()
    with get_session() as session:
        max_id = session.execute(text(
            "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) "
            "FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
        )).scalar() or 0

        params = []
        page_ids = []
        for i, m in enumerate(missing, start=1):
            pid = f"unified_{max_id + i:06d}"
            page_ids.append(pid)
            url = m["url_normalized"]  # already the canonical form the inventory uses
            params.append({
                "page_id": pid,
                "url": url,
                "canonical_url": url,
                "url_normalized": url,
                "status_code": 0,
                "catalogued": 0,
                "vertical": derive_vertical(url),
                "brand_list": "[]",
                "product_list": "[]",
                "first_seen": today,
                "last_seen": today,
            })

        if dry_run:
            _p(f"DRY RUN — would insert {len(params)} rows "
               f"(page_ids {page_ids[0]}..{page_ids[-1]})")
            for m in missing[:10]:
                _p(f"  would add: {m['url_normalized']}  (clicks={m['total_clicks']})")
            if len(missing) > 10:
                _p(f"  ... and {len(missing) - 10} more")
            return page_ids

        session.execute(text(
            """
            INSERT INTO pages_sem_inventory
                (page_id, url, canonical_url, url_normalized, status_code, catalogued,
                 vertical, brand_list, product_list, first_seen, last_seen)
            VALUES
                (:page_id, :url, :canonical_url, :url_normalized, :status_code, :catalogued,
                 :vertical, :brand_list, :product_list, :first_seen, :last_seen)
            """
        ), params)
        session.commit()

    _p(f"inserted {len(page_ids)} uncatalogued pages (page_ids {page_ids[0]}..{page_ids[-1]})")
    return page_ids


async def _catalogue(count: int, concurrency: int) -> None:
    from app.tools.process_uncatalogued import process_uncatalogued
    _p(f"cataloguing up to {count} uncatalogued pages (concurrency={concurrency}) ...")
    await process_uncatalogued(count=count, concurrency=concurrency)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--days", type=int, default=30,
                   help="Traffic recency window in days (default: 30)")
    p.add_argument("--limit", type=int, default=None,
                   help="Cap number of missing pages inserted (highest-clicks first)")
    p.add_argument("--dry-run", action="store_true",
                   help="Report what would be inserted; write nothing")
    p.add_argument("--catalogue", action="store_true",
                   help="After inserting, run the SEM cataloguer on the new rows")
    p.add_argument("--concurrency", type=int, default=5,
                   help="Cataloguer concurrency when --catalogue is set")
    p.add_argument("--include-external", action="store_true",
                   help="Also ingest non-publisher (external advertiser) landing pages")
    args = p.parse_args()

    missing = find_missing_ads_pages(args.days, include_external=args.include_external)
    if args.limit is not None:
        missing = missing[: args.limit]
        _p(f"limited to {len(missing)} pages")

    page_ids = insert_missing_pages(missing, dry_run=args.dry_run)

    if args.catalogue and not args.dry_run and page_ids:
        import asyncio
        # process_uncatalogued grabs all catalogued=0 rows with status_code in
        # (0,200); the only other qualifying backlog is tiny, so this catalogues
        # essentially just the pages we inserted.
        asyncio.run(_catalogue(count=len(page_ids), concurrency=args.concurrency))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
