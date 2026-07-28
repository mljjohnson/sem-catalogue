"""Mark explicit URL lists for content (and optional SEM) recatalogue on this DB.

Used by ``POST /content-api/admin/mark-urls-for-recatalogue``.

Prod cannot reach staging — callers upload the URL lists built locally, then
this service:

  * sets ``content_pages.catalogued = 0`` for URLs already on this DB
  * optionally inserts missing ``content_pages`` rows (``airtable_id`` NULL
    direct-adds) so they enter Content Catalogue + A3 content fan-out
  * optionally enqueues pending ``source=crawler`` runs for daily C1
  * optionally schedules in-process deterministic extraction (``run_now``)
  * optionally inserts a new SEM ``pages_sem_inventory`` version row for
    ``/l/`` refresh — preserves ``airtable_id`` when the URL already exists;
    brand-new URLs are direct-adds (``airtable_id`` NULL) for B1 + dashboard
    ``inventory_scope=manual|all``
"""
from __future__ import annotations

import hashlib
from datetime import date
from typing import Any, Callable, Optional

from sqlalchemy import bindparam, text

from app.models.db import get_session
from app.services.exclusions import excluded_urls, fields_match_exclusion, load_rules


def _page_id_for_url(url: str) -> str:
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def _next_unified_page_id(session) -> str:
    max_id = session.execute(
        text(
            "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) "
            "FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
        )
    ).scalar()
    return f"unified_{(int(max_id or 0) + 1):06d}"


def _norm_urls(urls: list[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for u in urls or []:
        s = (u or "").strip()
        if not s or s in seen:
            continue
        seen.add(s)
        out.append(s)
    return out


def run_mark_urls_for_recatalogue(
    *,
    urls: list[str],
    apply: bool = False,
    enqueue_crawler: bool = False,
    run_now: bool = False,
    insert_missing_pages: bool = True,
    skip_excluded: bool = True,
    sem_refresh_urls: Optional[list[str]] = None,
    sample_limit: int = 30,
    enqueue_fn: Optional[Callable[[list[str]], dict[str, Any]]] = None,
    schedule_fn: Optional[Callable[[list[dict[str, Any]]], None]] = None,
) -> dict[str, Any]:
    """Dry-run or apply mark + optional enqueue for an explicit URL list."""
    urls = _norm_urls(urls)
    sem_urls = _norm_urls(sem_refresh_urls)
    sample_limit = max(0, min(int(sample_limit), 200))

    skipped_excluded = 0
    skipped_excluded_missing = 0
    with get_session() as session:
        rules = load_rules(session) if skip_excluded else []
        blocked: set[str] = set()
        if skip_excluded:
            blocked = excluded_urls(session)
            before = len(urls)
            urls = [u for u in urls if u not in blocked]
            skipped_excluded = before - len(urls)

        present: set[str] = set()
        for i in range(0, len(urls), 400):
            batch = urls[i : i + 400]
            if not batch:
                continue
            rows = session.execute(
                text("SELECT url FROM content_pages WHERE url IN :urls").bindparams(
                    bindparam("urls", expanding=True)
                ),
                {"urls": batch},
            ).fetchall()
            present.update(r[0] for r in rows if r[0])

        to_flip = [u for u in urls if u in present]
        missing_raw = [u for u in urls if u not in present]

        # URL-only rule matches (e.g. /advisory-board/) for pages not yet in DB —
        # excluded_urls only covers rows already on content_pages.
        missing: list[str] = []
        if skip_excluded and rules:
            for u in missing_raw:
                if fields_match_exclusion(url=u, rules=rules, check_auto_status=False):
                    skipped_excluded_missing += 1
                else:
                    missing.append(u)
        else:
            missing = list(missing_raw)

        would_flip = 0
        if to_flip:
            for i in range(0, len(to_flip), 400):
                batch = to_flip[i : i + 400]
                would_flip += int(
                    session.execute(
                        text(
                            "SELECT COUNT(*) FROM content_pages "
                            "WHERE url IN :urls AND catalogued != 0"
                        ).bindparams(bindparam("urls", expanding=True)),
                        {"urls": batch},
                    ).scalar()
                    or 0
                )

        # SEM dry-run classification (DB only — Airtable not queried here).
        sem_already_in_db = 0
        sem_new_direct_add = 0
        sem_new_urls: list[str] = []
        for url in sem_urls:
            row = session.execute(
                text(
                    """
                    SELECT id, airtable_id FROM pages_sem_inventory
                    WHERE url = :url OR canonical_url = :url
                    ORDER BY id DESC LIMIT 1
                    """
                ),
                {"url": url},
            ).mappings().first()
            if row:
                sem_already_in_db += 1
            else:
                sem_new_direct_add += 1
                sem_new_urls.append(url)

        preview = {
            "apply": bool(apply),
            "enqueue_crawler": bool(enqueue_crawler),
            "run_now": bool(run_now),
            "insert_missing_pages": bool(insert_missing_pages),
            "skip_excluded": bool(skip_excluded),
            "counts": {
                "input_after_dedupe": len(urls) + skipped_excluded,
                "skipped_excluded": skipped_excluded,
                "skipped_excluded_missing": skipped_excluded_missing,
                "eligible": len(urls),
                "present_on_content_pages": len(present),
                "missing_from_content_pages": len(missing),
                "would_mark_catalogued_0": would_flip,
                "would_insert_content_direct_add": len(missing) if insert_missing_pages else 0,
                "sem_refresh_urls": len(sem_urls),
                "sem_already_in_db": sem_already_in_db,
                "sem_new_direct_add": sem_new_direct_add,
            },
            "sample": urls[:sample_limit],
            "sample_missing": missing[:sample_limit],
            "sample_sem_new": sem_new_urls[:sample_limit],
        }

        if not apply:
            return {
                **preview,
                "marked": 0,
                "inserted_pages": 0,
                "sem_rows_inserted": 0,
                "sem_direct_adds_created": 0,
                "message": (
                    "Dry-run only. Pass apply=true to set catalogued=0 "
                    "(+ insert_missing_pages / enqueue_crawler / run_now / sem_refresh_urls). "
                    "Missing content URLs become airtable_id NULL direct-adds; "
                    "new SEM URLs likewise. After catalogue, A3 page-updates + dashboards include them."
                ),
            }

        marked = 0
        for i in range(0, len(to_flip), 400):
            batch = to_flip[i : i + 400]
            r = session.execute(
                text(
                    "UPDATE content_pages SET catalogued = 0 "
                    "WHERE url IN :urls AND catalogued != 0"
                ).bindparams(bindparam("urls", expanding=True)),
                {"urls": batch},
            )
            marked += int(r.rowcount or 0)

        inserted_pages = 0
        if insert_missing_pages:
            today = date.today()
            for url in missing:
                session.execute(
                    text(
                        """
                        INSERT INTO content_pages
                          (page_id, url, canonical_url, status_code, catalogued,
                           first_seen, last_seen, has_promotions, fpo_count,
                           product_card_count, carousel_card_count, excluded,
                           airtable_id)
                        VALUES
                          (:page_id, :url, :url, 200, 0,
                           :today, :today, 0, 0, 0, 0, 0,
                           NULL)
                        """
                    ),
                    {"page_id": _page_id_for_url(url), "url": url, "today": today},
                )
                inserted_pages += 1

        sem_rows = 0
        sem_direct_adds_created = 0
        today = date.today()
        for url in sem_urls:
            row = session.execute(
                text(
                    """
                    SELECT page_id, url, canonical_url, status_code, vertical,
                           primary_category, brand, channel, team, department,
                           page_status, airtable_id
                    FROM pages_sem_inventory
                    WHERE url = :url OR canonical_url = :url
                    ORDER BY id DESC LIMIT 1
                    """
                ),
                {"url": url},
            ).mappings().first()
            if not row:
                # Brand-new to SEM inventory → direct-add (no Airtable link).
                session.execute(
                    text(
                        """
                        INSERT INTO pages_sem_inventory
                          (page_id, url, canonical_url, status_code, catalogued,
                           brand_list, product_list, first_seen, last_seen, airtable_id)
                        VALUES
                          (:page_id, :url, :url, 0, 0, '[]', '[]', :today, :today, NULL)
                        """
                    ),
                    {
                        "page_id": _next_unified_page_id(session),
                        "url": url,
                        "today": today,
                    },
                )
                sem_direct_adds_created += 1
            else:
                # Refresh / recatalogue version — keep Airtable link when present.
                session.execute(
                    text(
                        """
                        INSERT INTO pages_sem_inventory
                          (page_id, url, canonical_url, status_code, catalogued,
                           brand_list, product_list, first_seen, last_seen,
                           vertical, primary_category, brand, channel, team,
                           department, page_status, airtable_id)
                        VALUES
                          (:page_id, :url, :canonical_url, :status_code, 0,
                           '[]', '[]', :today, :today,
                           :vertical, :primary_category, :brand, :channel, :team,
                           :department, :page_status, :airtable_id)
                        """
                    ),
                    {
                        "page_id": row["page_id"],
                        "url": row["url"] or url,
                        "canonical_url": row["canonical_url"] or url,
                        "status_code": row["status_code"] or 0,
                        "today": today,
                        "vertical": row.get("vertical"),
                        "primary_category": row.get("primary_category"),
                        "brand": row.get("brand"),
                        "channel": row.get("channel"),
                        "team": row.get("team"),
                        "department": row.get("department"),
                        "page_status": row.get("page_status"),
                        "airtable_id": row.get("airtable_id"),
                    },
                )
            sem_rows += 1

        session.commit()

    queue_result: dict[str, Any] = {}
    # Enqueue after commit so C1 / in-process see catalogued=0 pages.
    enqueue_urls = list(urls)
    if insert_missing_pages:
        # Newly inserted missing URLs must be included (they were in ``urls``
        # already; rebuild from to_flip + missing after exclusion filter).
        enqueue_urls = list(dict.fromkeys([*to_flip, *missing]))

    if run_now and enqueue_fn and schedule_fn:
        queue_result = enqueue_fn(enqueue_urls)
        schedule_fn(queue_result.get("runs") or [])
        queue_result["scheduled_in_backend"] = True
    elif enqueue_crawler and enqueue_fn:
        queue_result = enqueue_fn(enqueue_urls)
        queue_result["queued_for_daily_c1"] = True

    return {
        **preview,
        "marked": marked,
        "inserted_pages": inserted_pages,
        "sem_rows_inserted": sem_rows,
        "sem_direct_adds_created": sem_direct_adds_created,
        "queued": int(queue_result.get("queued") or 0),
        "queue": queue_result,
        "message": (
            f"Marked {marked} content page(s) catalogued=0; "
            f"inserted {inserted_pages} content direct-add(s); "
            f"SEM refresh rows {sem_rows} "
            f"({sem_direct_adds_created} new direct-add); "
            f"queued {int(queue_result.get('queued') or 0)}."
        ),
    }
