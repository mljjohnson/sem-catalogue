#!/usr/bin/env python3
"""
Check for updated URLs from Crawler GraphQL and Partner Hub list-pages APIs.
Marks URLs that exist in our SEM inventory for recataloguing.

Also fans out to Content: intersects the same updated-URL set with
``content_pages`` and enqueues pending ``content_beta_runs`` (engine=deterministic,
source=crawler) for matching pages that are not already pending/running.

Eligible SEM rows: Airtable-linked pages OR catalogued direct-add pages (no airtable_id).
Uncatalogued non-Airtable rows are excluded so half-added junk does not enter the loop.

- Deduplicates by canonical normalize_url; uses the DB's stored URL string for INSERT/WHERE.
- Tracks whether each URL was flagged by crawler, partner_hub, or both (in stats + logs).
"""
from __future__ import annotations

import sys
import uuid
from pathlib import Path
from datetime import datetime, timedelta
from collections import defaultdict
from typing import Any

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.crawler_graphql import crawler_graphql_service
from app.services.partner_hubs_fetch import (
    fetch_partner_hub_updates_for_window,
    filter_partner_pages_last_modified_on_crawler_days,
)
from app.models.db import get_session
from app.models.tables import ContentBetaRun
from app.core.config import settings
from app.services.task_logger import log_task_execution
from app.utils.canonical import normalize_url
from app.utils.safe_log import redact_partner_hub_access_in_text
import sqlalchemy as sa
from loguru import logger


_ENGINE = "deterministic"


def _status_json_path(dialect: str) -> str:
    if dialect == "mysql":
        return "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.status'))"
    return "json_extract(content_beta_runs.debug, '$.status')"


def _already_pending_content_urls(session, urls: list[str]) -> set[str]:
    """URLs that already have a pending/running deterministic content_beta_runs row."""
    if not urls:
        return set()
    dialect = session.bind.dialect.name
    st = _status_json_path(dialect)
    found: set[str] = set()
    for i in range(0, len(urls), 500):
        chunk = urls[i : i + 500]
        sel = sa.text(
            f"SELECT DISTINCT url FROM content_beta_runs "
            f"WHERE engine = :e AND {st} IN ('pending', 'running') AND url IN :urls"
        ).bindparams(sa.bindparam("urls", expanding=True))
        rows = session.execute(sel, {"e": _ENGINE, "urls": chunk}).all()
        found.update(r.url for r in rows)
    return found


def _content_norms() -> set[str]:
    """Normalized URLs present in content_pages inventory."""
    with get_session() as session:
        rows = session.execute(
            sa.text("SELECT DISTINCT url FROM content_pages WHERE url IS NOT NULL AND url != ''")
        ).fetchall()
    out: set[str] = set()
    for (url,) in rows:
        n = normalize_url(url)
        if n:
            out.add(n)
    return out


def _split_not_in_sem_by_content(urls: list[str], content_norms: set[str]) -> dict[str, Any]:
    """Classify SEM-missing update URLs by whether they exist in content_pages."""
    # Dedupe by normalized form, keep first-seen display URL.
    seen: dict[str, str] = {}
    for url in urls:
        n = normalize_url(url or "")
        if n and n not in seen:
            seen[n] = url
    all_missing = [seen[n] for n in sorted(seen)]
    in_content: list[str] = []
    in_neither: list[str] = []
    for n, url in sorted(seen.items()):
        if n in content_norms:
            in_content.append(url)
        else:
            in_neither.append(url)
    return {
        "missing_from_sem": len(seen),
        "missing_from_sem_urls": all_missing,
        "missing_from_sem_in_content": len(in_content),
        "missing_from_sem_in_content_urls": in_content,
        "missing_from_both": len(in_neither),
        "missing_from_both_urls": in_neither,
    }


def _pack_a3_stats(*, sem: dict[str, Any], content: dict[str, Any]) -> dict[str, Any]:
    """Nest A3 stats as SEM then Content; keep flat SEM mark keys for metrics/daily."""
    return {
        # Order matters for UI: SEM first, then Content.
        "sem": sem,
        "content": content,
        # Flat aliases — metrics.py reads these on stats["crawler"]
        "marked_for_recatalogue": sem.get("marked_for_recatalogue", 0),
        "marked_normal": sem.get("marked_standard", 0),
        "marked_cms_variant": sem.get("marked_cms_variant", 0),
        "marked_direct_add": sem.get("marked_direct_add", 0),
        "marked_direct_add_urls": sem.get("marked_direct_add_urls", []),
    }


def _enqueue_content_crawler_runs(updated_norms: set[str]) -> dict:
    """Intersect crawler/PH updated norms with content_pages; enqueue pending runs.

    Mirrors ``_enqueue_catalogue_runs`` field defaults but tags source=\"crawler\".
    Skips URLs that already have a pending/running deterministic run.
    Skips Inventory exclusion rules / auto dead-redirect / manual blocks.
    """
    empty = {
        "updated_unique_seen": len(updated_norms),
        "found_in_content": 0,
        "found_in_content_urls": [],
        "not_in_content": len(updated_norms),
        "content_marked_for_recatalogue": 0,
        "content_marked_urls": [],
        "content_skipped_already_pending": 0,
        "content_skipped_excluded": 0,
    }
    if not updated_norms:
        return empty

    from app.services.exclusions import excluded_urls

    with get_session() as session:
        content_rows = session.execute(
            sa.text("SELECT DISTINCT url FROM content_pages WHERE url IS NOT NULL AND url != ''")
        ).fetchall()

        # Prefer the DB-stored URL string; map by normalized form.
        norm_to_content_url: dict[str, str] = {}
        for (url,) in content_rows:
            n = normalize_url(url)
            if n and n not in norm_to_content_url:
                norm_to_content_url[n] = url

        matching_urls = [
            norm_to_content_url[n]
            for n in sorted(updated_norms)
            if n in norm_to_content_url
        ]
        blocked = excluded_urls(session)
        skipped_excluded = sum(1 for u in matching_urls if u in blocked)
        matching_urls = [u for u in matching_urls if u not in blocked]

        base = {
            "updated_unique_seen": len(updated_norms),
            "found_in_content": len(matching_urls) + skipped_excluded,
            "found_in_content_urls": matching_urls,
            "not_in_content": len(updated_norms) - (len(matching_urls) + skipped_excluded),
            "content_skipped_excluded": skipped_excluded,
        }
        if not matching_urls:
            logger.info(
                "Content fan-out: 0 eligible content_pages "
                f"(skipped_excluded={skipped_excluded})"
            )
            return {
                **base,
                "content_marked_for_recatalogue": 0,
                "content_marked_urls": [],
                "content_skipped_already_pending": 0,
            }

        already = _already_pending_content_urls(session, matching_urls)
        skipped = len(already)
        to_insert = [u for u in matching_urls if u not in already]
        if not to_insert:
            logger.info(
                f"Content fan-out: {len(matching_urls)} match(es), "
                f"all already pending/running (skipped={skipped}, "
                f"skipped_excluded={skipped_excluded})"
            )
            return {
                **base,
                "content_marked_for_recatalogue": 0,
                "content_marked_urls": [],
                "content_skipped_already_pending": skipped,
            }

        now = datetime.utcnow()
        queued_at = now.isoformat()
        batch_token = uuid.uuid4().hex
        payload = [
            {
                "url": url,
                "run_at": now,
                "engine": _ENGINE,
                "model_name": "deterministic-v1",
                "contexts_sent": 0,
                "cards_returned": 0,
                "cards": [],
                "debug": {
                    "status": "pending",
                    "engine": _ENGINE,
                    "queued_at": queued_at,
                    "source": "crawler",
                    "batch_token": batch_token,
                },
            }
            for url in to_insert
        ]
        session.execute(sa.insert(ContentBetaRun), payload)
        session.commit()

        dialect = session.bind.dialect.name
        tok = (
            "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.batch_token'))"
            if dialect == "mysql"
            else "json_extract(content_beta_runs.debug, '$.batch_token')"
        )
        created = [
            r.url
            for r in session.execute(
                sa.text(f"SELECT url FROM content_beta_runs WHERE {tok} = :tok"),
                {"tok": batch_token},
            ).all()
        ]

    logger.info(
        f"Content fan-out: marked {len(created)} for recatalogue "
        f"(skipped_already_pending={skipped}, skipped_excluded={skipped_excluded}, "
        f"matched={len(matching_urls)})"
    )
    return {
        **base,
        "content_marked_for_recatalogue": len(created),
        "content_marked_urls": created,
        "content_skipped_already_pending": skipped,
    }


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

    # All updated norms from crawler + PH (before SEM / Content inventory filters)
    crawler_updated_norms: set[str] = set()
    ph_updated_norms: set[str] = set()
    for page in updated_pages:
        n = normalize_url(page.get("url", "") or "")
        if n:
            crawler_updated_norms.add(n)
    for page in partner_pages:
        url = (page.get("production_url") or page.get("url") or "").strip()
        n = normalize_url(url)
        if n:
            ph_updated_norms.add(n)
    all_updated_norms = crawler_updated_norms | ph_updated_norms
    updated_both_apis = crawler_updated_norms & ph_updated_norms
    updated_crawler_only = crawler_updated_norms - ph_updated_norms
    updated_ph_only = ph_updated_norms - crawler_updated_norms

    # --- DB: normalized URL -> canonical DB url string (one row per norm; prefer latest last_seen) ---
    from app.services.exclusions import dead_status_sql_tuple

    dead_csv = ",".join(str(c) for c in dead_status_sql_tuple())
    with get_session() as session:
        db_rows = session.execute(
            sa.text(
                f"""
                SELECT url, last_seen
                FROM pages_sem_inventory
                WHERE (airtable_id IS NOT NULL OR catalogued = 1)
                  AND url IS NOT NULL AND url != ''
                  AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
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

    # Content fan-out runs even when SEM has nothing to mark.
    content_stats = _enqueue_content_crawler_runs(all_updated_norms)
    content_norms = _content_norms()
    not_in_sem_split = _split_not_in_sem_by_content(
        urls_not_in_db_crawler + urls_not_in_db_ph, content_norms
    )

    content_section = {
        "updated_unique_seen": content_stats.get(
            "updated_unique_seen", len(all_updated_norms)
        ),
        "found_in_content": content_stats.get("found_in_content", 0),
        "found_in_content_urls": content_stats.get("found_in_content_urls", []),
        "not_in_content": content_stats.get("not_in_content", 0),
        "marked_for_recatalogue": content_stats.get("content_marked_for_recatalogue", 0),
        "marked_urls": content_stats.get("content_marked_urls", []),
        "skipped_already_pending": content_stats.get(
            "content_skipped_already_pending", 0
        ),
    }

    # Unique missing-from-SEM counts by source API (deduped norms)
    missing_crawler_norms = {
        normalize_url(u) for u in urls_not_in_db_crawler if normalize_url(u or "")
    }
    missing_ph_norms = {
        normalize_url(u) for u in urls_not_in_db_ph if normalize_url(u or "")
    }

    sem_base = {
        "crawler_pages_checked": len(updated_pages),
        "partner_hub_pages_checked": len(partner_pages),
        "partner_hubs_skipped": partner_hub_skipped,
        "partner_hubs_skip_reason": partner_hub_skip_reason,
        "updated_unique_total": len(all_updated_norms),
        "updated_from_crawler": len(crawler_updated_norms),
        "updated_from_partner_hub": len(ph_updated_norms),
        "updated_seen_in_both_apis": len(updated_both_apis),
        "updated_crawler_only": len(updated_crawler_only),
        "updated_partner_hub_only": len(updated_ph_only),
        "missing_from_sem_via_crawler": len(missing_crawler_norms),
        "missing_from_sem_via_partner_hub": len(missing_ph_norms),
        **not_in_sem_split,
    }

    if not urls_to_recatalogue:
        return _pack_a3_stats(
            sem={
                **sem_base,
                "updated_and_in_sem": 0,
                "updated_and_in_sem_standard": 0,
                "updated_and_in_sem_cms_variant": 0,
                "marked_for_recatalogue": 0,
                "marked_standard": 0,
                "marked_cms_variant": 0,
                "marked_direct_add": 0,
                "marked_direct_add_urls": [],
                "skipped_catalogued_today": 0,
                "skipped_already_pending": 0,
                "urls_to_recatalogue": [],
            },
            content=content_section,
        )

    # --- Mark for recatalogue (batched; avoid N×3 round-trips to remote MySQL) ---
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
    print(
        f"\nMarking {len(urls_to_recatalogue)} SEM URL(s) for recatalogue "
        f"(batched DB lookups) ...",
        flush=True,
    )
    logger.info(f"Marking {len(urls_to_recatalogue)} URLs for recatalogue (batched)")

    with get_session() as session:
        # Latest inventory row per URL (by last_seen)
        latest_by_url: dict[str, Any] = {}
        for i in range(0, len(urls_to_recatalogue), 500):
            chunk = urls_to_recatalogue[i : i + 500]
            rows = session.execute(
                sa.text(
                    """
                    SELECT t.page_id, t.url, t.canonical_url, t.primary_category,
                           t.vertical, t.airtable_id, t.page_status
                    FROM pages_sem_inventory t
                    INNER JOIN (
                        SELECT url, MAX(last_seen) AS max_ls
                        FROM pages_sem_inventory
                        WHERE url IN :urls
                        GROUP BY url
                    ) m ON t.url = m.url AND t.last_seen = m.max_ls
                    WHERE t.url IN :urls
                    """
                ).bindparams(sa.bindparam("urls", expanding=True)),
                {"urls": chunk},
            ).fetchall()
            for r in rows:
                # Prefer first if duplicate last_seen ties
                if r.url not in latest_by_url:
                    latest_by_url[r.url] = r

        # URLs already catalogued today
        catalogued_today_urls: set[str] = set()
        for i in range(0, len(urls_to_recatalogue), 500):
            chunk = urls_to_recatalogue[i : i + 500]
            rows = session.execute(
                sa.text(
                    """
                    SELECT DISTINCT url FROM pages_sem_inventory
                    WHERE url IN :urls AND catalogued = 1 AND DATE(last_seen) = :today
                    """
                ).bindparams(sa.bindparam("urls", expanding=True)),
                {"urls": chunk, "today": today},
            ).fetchall()
            catalogued_today_urls.update(r.url for r in rows)

        # URLs already pending (uncatalogued row exists)
        already_pending_urls: set[str] = set()
        for i in range(0, len(urls_to_recatalogue), 500):
            chunk = urls_to_recatalogue[i : i + 500]
            rows = session.execute(
                sa.text(
                    """
                    SELECT DISTINCT url FROM pages_sem_inventory
                    WHERE url IN :urls AND catalogued = 0
                    """
                ).bindparams(sa.bindparam("urls", expanding=True)),
                {"urls": chunk},
            ).fetchall()
            already_pending_urls.update(r.url for r in rows)

        inserts: list[dict] = []
        for db_url in urls_to_recatalogue:
            n = normalize_url(db_url)
            srcs = sources_by_norm.get(n, set())
            latest = latest_by_url.get(db_url)
            if not latest:
                continue
            if db_url in catalogued_today_urls:
                skipped_recently_catalogued += 1
                continue
            if db_url in already_pending_urls:
                skipped_already_pending += 1
                continue

            inserts.append(
                {
                    "page_id": latest.page_id,
                    "url": db_url,
                    "canonical_url": latest.canonical_url or db_url,
                    "category": latest.primary_category,
                    "vertical": latest.vertical,
                    "airtable_id": latest.airtable_id,
                    "page_status": latest.page_status,
                    "today": today,
                }
            )
            marked_count += 1
            if not latest.airtable_id:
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

        insert_sql = sa.text(
            """
            INSERT INTO pages_sem_inventory
            (page_id, url, canonical_url, status_code, catalogued,
             primary_category, vertical, airtable_id, page_status,
             first_seen, last_seen, has_coupons, has_promotions, brand_list, product_list)
            VALUES (:page_id, :url, :canonical_url, 0, 0,
                    :category, :vertical, :airtable_id, :page_status,
                    :today, :today, 0, 0, '[]', '[]')
            """
        )
        for i in range(0, len(inserts), 200):
            chunk = inserts[i : i + 200]
            session.execute(insert_sql, chunk)
            print(f"  inserted mark rows {min(i + len(chunk), len(inserts))}/{len(inserts)}", flush=True)

        session.commit()

    print(
        f"Mark done: marked={marked_count} "
        f"skipped_catalogued_today={skipped_recently_catalogued} "
        f"skipped_already_pending={skipped_already_pending}",
        flush=True,
    )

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
    print(f"   • Crawler updates NOT in SEM: {len(urls_not_in_db_crawler)}")
    print(f"   • Partner Hub updates NOT in SEM: {len(urls_not_in_db_ph)}")
    print(
        f"   • Missing from SEM but in Content: {not_in_sem_split['missing_from_sem_in_content']} | "
        f"missing from both: {not_in_sem_split['missing_from_both']}"
    )
    print(f"   • URLs marked for SEM recataloguing (new rows): {marked_count}")
    print(f"      - Direct add (no Airtable): {len(marked_direct_add_urls)}")
    print(
        f"      - Standard: {len(marked_normal_urls)} | "
        f"CMS variant (?check=b): {len(marked_cms_variant_urls)}"
    )
    print(f"   • Skipped (already catalogued today): {skipped_recently_catalogued}")
    print(f"   • Skipped (already pending): {skipped_already_pending}")
    print(f"   • Content marked for recatalogue: {content_section['marked_for_recatalogue']}")
    print(f"   • Content skipped (already pending): {content_section['skipped_already_pending']}")
    print(f"{'='*80}\n")

    logger.info(
        f"✅ Marked {marked_count} URLs for recataloguing | "
        f"PH skipped={partner_hub_skipped} | deduped_in_db={len(urls_to_recatalogue)} | "
        f"content_marked={content_section['marked_for_recatalogue']} | "
        f"missing_from_sem_in_content={not_in_sem_split['missing_from_sem_in_content']}"
    )

    return _pack_a3_stats(
        sem={
            **sem_base,
            "updated_and_in_sem": len(urls_to_recatalogue),
            "updated_and_in_sem_standard": len(normal_urls_to_recatalogue),
            "updated_and_in_sem_cms_variant": len(cms_variant_urls_to_recatalogue),
            "marked_for_recatalogue": marked_count,
            "marked_standard": len(marked_normal_urls),
            "marked_cms_variant": len(marked_cms_variant_urls),
            "marked_direct_add": len(marked_direct_add_urls),
            "marked_direct_add_urls": marked_direct_add_urls,
            "skipped_catalogued_today": skipped_recently_catalogued,
            "skipped_already_pending": skipped_already_pending,
            "urls_to_recatalogue": urls_to_recatalogue,
        },
        content=content_section,
    )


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
