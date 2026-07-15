#!/usr/bin/env python3
"""
Check for updated URLs from Crawler GraphQL and Partner Hub list-pages APIs.
Marks URLs that exist in our SEM inventory for recataloguing.

Eligible rows: Airtable-linked pages OR catalogued direct-add pages (no airtable_id).
Uncatalogued non-Airtable rows are excluded so half-added junk does not enter the loop.

- Deduplicates by canonical normalize_url; uses the DB's stored URL string for INSERT/WHERE.
- Tracks whether each URL was flagged by crawler, partner_hub, or both (in stats + logs).
"""
import sys
from pathlib import Path
from datetime import datetime, timedelta
from collections import defaultdict

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.crawler_graphql import crawler_graphql_service
from app.services.partner_hubs_fetch import (
    fetch_partner_hub_updates_for_window,
    filter_partner_pages_last_modified_on_crawler_days,
)
from app.models.db import get_session
from app.core.config import settings
from app.services.task_logger import log_task_execution
from app.utils.canonical import normalize_url
from app.utils.safe_log import redact_partner_hub_access_in_text
import sqlalchemy as sa
from loguru import logger


def check_updated_urls(days: int = 1):
    """
    Check crawler + Partner Hubs for URLs updated in the last N days (same window as before:
    crawler uses each of the last `days` calendar days as lastModified prefix, excluding today).

    Partner Hubs: fetch pages modified on/after the oldest day in that window, then keep only
    rows whose lastModifiedDate is exactly on one of those same calendar days (not today), so
    consecutive daily runs do not re-list "yesterday + today" overlap.
    """
    logger.info(f"Checking crawler + Partner Hubs for updates in last {days} day(s)...")

    # --- Crawler (existing multi-site behavior) ---
    site_names = [
        "health",
        "advisor",
        "home",
        "usat",
        "ca",
        "au",
        "it",
        "india",
        "de",
        "uk",
        "betting",
        "expertise",
        "casino",
        "rba",
        "dream-advisor",
    ]
    updated_pages = []
    for i in range(days):
        date = (datetime.now() - timedelta(days=i + 1)).strftime("%Y-%m-%d")
        for site in site_names:
            try:
                pages = crawler_graphql_service.get_updated_pages(date=date, site_name=site)
                updated_pages.extend(pages)
            except Exception as e:
                logger.error(f"Failed fetching updates for site={site} date={date}: {e}")
    logger.info(f"Found {len(updated_pages)} updated page rows from crawler")

    # --- Partner Hubs ---
    ph_token = settings.partners_hub_access_token
    partner_pages = []
    partner_hub_skipped = False
    partner_hub_skip_reason = None
    if not ph_token:
        partner_hub_skipped = True
        partner_hub_skip_reason = "PARTNERS_HUB_ACCESS_TOKEN not set"
        logger.warning(f"Partner Hubs: skipped — {partner_hub_skip_reason}")
    else:
        oldest_day = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
        try:
            raw_ph = fetch_partner_hub_updates_for_window(
                ph_token, since_yyyy_mm_dd=oldest_day, date_field="lastModifiedDate"
            )
            partner_pages = filter_partner_pages_last_modified_on_crawler_days(
                raw_ph, days=days, date_field="lastModifiedDate"
            )
            logger.info(
                f"Partner Hubs: {len(partner_pages)} pages with lastModified on crawler window "
                f"({days} day(s) before today only; {len(raw_ph)} after since>={oldest_day})"
            )
        except Exception as e:
            partner_hub_skipped = True
            partner_hub_skip_reason = redact_partner_hub_access_in_text(str(e))
            logger.error(
                "Partner Hubs fetch failed: {}",
                redact_partner_hub_access_in_text(str(e)),
            )

    # --- DB: normalized URL -> canonical DB url string (one row per norm; prefer latest last_seen) ---
    with get_session() as session:
        db_rows = session.execute(
            sa.text(
                """
                SELECT url, last_seen
                FROM pages_sem_inventory
                WHERE (airtable_id IS NOT NULL OR catalogued = 1)
                  AND url IS NOT NULL AND url != ''
                """
            )
        ).fetchall()

    norm_to_db_url: dict[str, str] = {}
    norm_to_last_seen: dict[str, datetime] = {}
    for url, last_seen in db_rows:
        n = normalize_url(url)
        if not n:
            continue
        ls = last_seen
        if isinstance(ls, datetime):
            pass
        elif hasattr(ls, "year"):
            ls = datetime.combine(ls, datetime.min.time())
        else:
            ls = datetime.min
        if n not in norm_to_db_url or ls > norm_to_last_seen.get(n, datetime.min):
            norm_to_db_url[n] = url
            norm_to_last_seen[n] = ls

    db_norms = set(norm_to_db_url.keys())
    logger.info(
        f"Found {len(db_norms)} unique normalized URLs in SEM inventory "
        f"(Airtable-linked or catalogued direct-add)"
    )

    # --- Map normalized URL -> which API(s) flagged it (in DB) ---
    sources_by_norm: dict[str, set] = defaultdict(set)
    crawler_in_db_norms: set[str] = set()
    ph_in_db_norms: set[str] = set()

    for page in updated_pages:
        url = page.get("url", "") or ""
        n = normalize_url(url)
        if n and n in db_norms:
            sources_by_norm[n].add("crawler")
            crawler_in_db_norms.add(n)

    for page in partner_pages:
        url = (page.get("production_url") or page.get("url") or "").strip()
        n = normalize_url(url)
        if n and n in db_norms:
            sources_by_norm[n].add("partner_hub")
            ph_in_db_norms.add(n)

    # Unique DB URLs to process (deduped across crawler + PH)
    norms_ordered = sorted(sources_by_norm.keys())
    urls_to_recatalogue = [norm_to_db_url[n] for n in norms_ordered]

    both_norms = {n for n, src in sources_by_norm.items() if src == {"crawler", "partner_hub"}}
    crawler_only_norms = crawler_in_db_norms - ph_in_db_norms
    ph_only_norms = ph_in_db_norms - crawler_in_db_norms

    normal_urls_to_recatalogue = [u for u in urls_to_recatalogue if "?check=b" not in u]
    cms_variant_urls_to_recatalogue = [u for u in urls_to_recatalogue if "?check=b" in u]

    # Not in DB (for logging only; keep separate lists for crawler vs PH)
    urls_not_in_db_crawler = []
    for page in updated_pages:
        url = page.get("url", "") or ""
        n = normalize_url(url)
        if n and n not in db_norms:
            urls_not_in_db_crawler.append(url)

    urls_not_in_db_ph = []
    for page in partner_pages:
        url = (page.get("production_url") or page.get("url") or "").strip()
        n = normalize_url(url)
        if n and n not in db_norms:
            urls_not_in_db_ph.append(url)

    normal_not_db_cr = [u for u in urls_not_in_db_crawler if "?check=b" not in u]
    cms_not_db_cr = [u for u in urls_not_in_db_crawler if "?check=b" in u]
    normal_not_db_ph = [u for u in urls_not_in_db_ph if "?check=b" not in u]
    cms_not_db_ph = [u for u in urls_not_in_db_ph if "?check=b" in u]

    logger.info(
        f"Unique URLs in DB to recatalogue (deduped): {len(urls_to_recatalogue)} "
        f"(crawler-only: {len(crawler_only_norms)}, partner_hub-only: {len(ph_only_norms)}, both: {len(both_norms)})"
    )

    if urls_to_recatalogue:
        print(f"\n📋 Updated URLs from CRAWLER (in DB, before merge): {len(crawler_in_db_norms)} unique")
        _print_url_sample(
            [norm_to_db_url[n] for n in sorted(crawler_in_db_norms)],
            label_normal="Normal",
            label_cms="CMS variant",
        )
        print(f"\n📋 Updated URLs from PARTNER HUBS (in DB, before merge): {len(ph_in_db_norms)} unique")
        _print_url_sample(
            [norm_to_db_url[n] for n in sorted(ph_in_db_norms)],
            label_normal="Normal",
            label_cms="CMS variant",
        )
        if both_norms:
            print(f"\n🔗 Flagged by BOTH crawler and Partner Hubs ({len(both_norms)} unique):")
            for n in sorted(both_norms)[:10]:
                print(f"      - {norm_to_db_url[n]}")
            if len(both_norms) > 10:
                print(f"      ... and {len(both_norms) - 10} more")

    if not urls_to_recatalogue:
        return {
            "checked": len(updated_pages) + len(partner_pages),
            "crawler_pages_checked": len(updated_pages),
            "partner_hub_pages_checked": len(partner_pages),
            "partner_hub_skipped": partner_hub_skipped,
            "partner_hub_skip_reason": partner_hub_skip_reason,
            "found_in_db": 0,
            "found_in_db_normal": 0,
            "found_in_db_cms_variant": 0,
            "from_crawler_only": len(crawler_only_norms),
            "from_partner_hub_only": len(ph_only_norms),
            "from_both_sources": len(both_norms),
            "not_found_in_db_crawler": len(urls_not_in_db_crawler),
            "not_found_in_db_partner_hub": len(urls_not_in_db_ph),
            "marked_for_recatalogue": 0,
            "marked_direct_add": 0,
            "marked_direct_add_urls": [],
            "marked_normal": 0,
            "marked_cms_variant": 0,
            "marked_from_crawler_only": 0,
            "marked_from_partner_hub_only": 0,
            "marked_from_both_sources": 0,
            "skipped_recently_catalogued": 0,
            "skipped_already_pending": 0,
            "updated_urls": [],
        }

    # --- Mark for recatalogue (same INSERT logic; URL is DB-canonical) ---
    marked_count = 0
    marked_direct_add_urls: list[str] = []
    marked_normal_urls = []
    marked_cms_variant_urls = []
    marked_from_crawler = 0
    marked_from_partner_hub = 0
    marked_from_both = 0
    skipped_recently_catalogued = 0
    skipped_already_pending = 0

    today = datetime.now().date()
    with get_session() as session:
        for db_url in urls_to_recatalogue:
            n = normalize_url(db_url)
            srcs = sources_by_norm.get(n, set())
            try:
                latest = session.execute(
                    sa.text(
                        """
                    SELECT page_id, canonical_url, primary_category, vertical,
                           airtable_id, page_status
                    FROM pages_sem_inventory
                    WHERE url = :url
                    ORDER BY last_seen DESC
                    LIMIT 1
                    """
                    ),
                    {"url": db_url},
                ).fetchone()

                if not latest:
                    continue

                page_id, canonical_url, category, vertical, airtable_id, page_status = latest

                catalogued_today = session.execute(
                    sa.text(
                        """
                    SELECT id FROM pages_sem_inventory
                    WHERE url = :url
                    AND catalogued = 1
                    AND DATE(last_seen) = :today
                    """
                    ),
                    {"url": db_url, "today": today},
                ).fetchone()

                if catalogued_today:
                    skipped_recently_catalogued += 1
                    continue

                # Any uncatalogued row for this URL = already queued (not only "created today").
                # Otherwise each new day inserts another row → duplicate UI rows for the same URL.
                already_pending = session.execute(
                    sa.text(
                        """
                    SELECT id FROM pages_sem_inventory
                    WHERE url = :url
                    AND catalogued = 0
                    LIMIT 1
                    """
                    ),
                    {"url": db_url},
                ).fetchone()

                if already_pending:
                    skipped_already_pending += 1
                    continue

                session.execute(
                    sa.text(
                        """
                    INSERT INTO pages_sem_inventory
                    (page_id, url, canonical_url, status_code, catalogued,
                     primary_category, vertical, airtable_id, page_status,
                     first_seen, last_seen, has_coupons, has_promotions, brand_list, product_list)
                    VALUES (:page_id, :url, :canonical_url, 0, 0,
                            :category, :vertical, :airtable_id, :page_status,
                            :today, :today, 0, 0, '[]', '[]')
                    """
                    ),
                    {
                        "page_id": page_id,
                        "url": db_url,
                        "canonical_url": canonical_url or db_url,
                        "category": category,
                        "vertical": vertical,
                        "airtable_id": airtable_id,
                        "page_status": page_status,
                        "today": today,
                    },
                )
                marked_count += 1
                if not airtable_id:
                    marked_direct_add_urls.append(db_url)
                if "?check=b" in db_url:
                    marked_cms_variant_urls.append(db_url)
                else:
                    marked_normal_urls.append(db_url)

                if srcs == {"crawler", "partner_hub"}:
                    marked_from_both += 1
                elif "crawler" in srcs:
                    marked_from_crawler += 1
                elif "partner_hub" in srcs:
                    marked_from_partner_hub += 1

            except Exception as e:
                logger.error(f"Failed to mark {db_url} for recatalogue: {e}")

        session.commit()

    print(f"\n{'='*80}")
    print(f"✅ CRAWLER + PARTNER HUBS UPDATE CHECK COMPLETE")
    print(f"{'='*80}")
    print(f"📊 Summary:")
    print(f"   • Crawler page rows checked: {len(updated_pages)}")
    print(f"   • Partner Hub page rows checked: {len(partner_pages)}")
    if partner_hub_skipped:
        print(f"   • Partner Hubs: SKIPPED ({partner_hub_skip_reason})")
    print(f"   • Unique URLs in DB to recatalogue (deduped): {len(urls_to_recatalogue)}")
    print(f"      - From crawler only: {len(crawler_only_norms)}")
    print(f"      - From Partner Hubs only: {len(ph_only_norms)}")
    print(f"      - From both APIs: {len(both_norms)}")
    print(f"      - Normal URLs: {len(normal_urls_to_recatalogue)}")
    print(f"      - CMS variant URLs: {len(cms_variant_urls_to_recatalogue)}")
    print(f"   • Crawler updates NOT in DB: {len(urls_not_in_db_crawler)}")
    print(f"   • Partner Hub updates NOT in DB: {len(urls_not_in_db_ph)}")
    print(f"   • URLs marked for recataloguing (new rows): {marked_count}")
    print(f"      - Direct add (no Airtable): {len(marked_direct_add_urls)}")
    print(f"      - Normal: {len(marked_normal_urls)} | CMS variant: {len(marked_cms_variant_urls)}")
    print(f"      - Marked (source=crawler only): {marked_from_crawler}")
    print(f"      - Marked (source=partner_hub only): {marked_from_partner_hub}")
    print(f"      - Marked (source=both): {marked_from_both}")
    print(f"   • Skipped (already catalogued today): {skipped_recently_catalogued}")
    print(f"   • Skipped (already pending): {skipped_already_pending}")
    print(f"{'='*80}\n")

    logger.info(
        f"✅ Marked {marked_count} URLs for recataloguing | "
        f"PH skipped={partner_hub_skipped} | deduped_in_db={len(urls_to_recatalogue)}"
    )

    return {
        "checked": len(updated_pages) + len(partner_pages),
        "crawler_pages_checked": len(updated_pages),
        "partner_hub_pages_checked": len(partner_pages),
        "partner_hub_skipped": partner_hub_skipped,
        "partner_hub_skip_reason": partner_hub_skip_reason,
        "found_in_db": len(urls_to_recatalogue),
        "found_in_db_normal": len(normal_urls_to_recatalogue),
        "found_in_db_cms_variant": len(cms_variant_urls_to_recatalogue),
        "from_crawler_only": len(crawler_only_norms),
        "from_partner_hub_only": len(ph_only_norms),
        "from_both_sources": len(both_norms),
        "not_found_in_db_crawler": len(urls_not_in_db_crawler),
        "not_found_in_db_partner_hub": len(urls_not_in_db_ph),
        "not_found_in_db": len(urls_not_in_db_crawler) + len(urls_not_in_db_ph),
        "not_found_in_db_normal": len(normal_not_db_cr) + len(normal_not_db_ph),
        "not_found_in_db_cms_variant": len(cms_not_db_cr) + len(cms_not_db_ph),
        "marked_for_recatalogue": marked_count,
        "marked_direct_add": len(marked_direct_add_urls),
        "marked_direct_add_urls": marked_direct_add_urls,
        "marked_normal": len(marked_normal_urls),
        "marked_cms_variant": len(marked_cms_variant_urls),
        "marked_from_crawler_only": marked_from_crawler,
        "marked_from_partner_hub_only": marked_from_partner_hub,
        "marked_from_both_sources": marked_from_both,
        "skipped_recently_catalogued": skipped_recently_catalogued,
        "skipped_already_pending": skipped_already_pending,
        # Keep lists for backward compatibility; may be large — orchestrator/metrics use counts primarily
        "updated_urls": urls_to_recatalogue,
        "updated_urls_found_in_db": urls_to_recatalogue,
        "updated_urls_not_in_db": urls_not_in_db_crawler + urls_not_in_db_ph,
    }


def _print_url_sample(urls: list[str], label_normal: str, label_cms: str, preview: int = 5) -> None:
    normal = [u for u in urls if "?check=b" not in u]
    cms = [u for u in urls if "?check=b" in u]
    if normal:
        print(f"   📄 {label_normal} ({len(normal)}):")
        for u in normal[:preview]:
            print(f"      - {u}")
        if len(normal) > preview:
            print(f"      ... and {len(normal) - preview} more")
    if cms:
        print(f"   🆕 {label_cms} ({len(cms)}):")
        for u in cms[:preview]:
            print(f"      - {u}")
        if len(cms) > preview:
            print(f"      ... and {len(cms) - preview} more")


async def main():
    """Main entry point"""
    with log_task_execution("check_updated_urls") as task_log:
        result = check_updated_urls(days=7)
        task_log.update_stats(result)
        logger.info(f"✅ Check complete: {result}")
        return result


if __name__ == "__main__":
    import asyncio

    asyncio.run(main())
