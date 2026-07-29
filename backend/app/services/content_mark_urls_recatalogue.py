"""Mark explicit URL lists for content (and optional SEM) recatalogue on this DB.

Used by ``POST /content-api/admin/mark-urls-for-recatalogue``.

Prod cannot reach staging — callers upload the URL lists built locally, then
this service:

  * optionally revives JO-200 pages stuck on dead/redirect ``status_code``
  * sets ``content_pages.catalogued = 0`` for URLs already on this DB
  * optionally inserts missing ``content_pages`` rows (``airtable_id`` NULL)
  * optionally enqueues pending ``source=crawler`` runs for daily C1
  * optionally schedules in-process deterministic extraction (``run_now``)
  * optionally inserts a new SEM ``pages_sem_inventory`` version row
"""
from __future__ import annotations

import hashlib
from datetime import date
from typing import Any, Callable, Optional

from sqlalchemy import bindparam, select, text

from app.models.db import get_session
from app.models.tables import ContentPage
from app.services.exclusions import (
    AUTO_EXCLUDED_STATUS_CODES,
    exclusion_meta,
    excluded_urls,
    fields_match_exclusion,
    load_rules,
)
from app.services.url_normalize import normalize_url as _normalize_sem_url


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
    revive_dead_status: bool = False,
    sem_refresh_urls: Optional[list[str]] = None,
    sample_limit: int = 30,
    enqueue_fn: Optional[Callable[[list[str]], dict[str, Any]]] = None,
    schedule_fn: Optional[Callable[[list[dict[str, Any]]], None]] = None,
) -> dict[str, Any]:
    """Dry-run or apply mark + optional enqueue for an explicit URL list.

    ``revive_dead_status``: for input URLs excluded **only** because
    ``status_code`` is dead/redirect (JO said 200, our DB still has 301/404/…),
    set ``status_code=200``. Mark/enqueue is then **scoped** to those revived
    URLs that still lack usable det cards, plus any other input URLs that are
    present, not excluded, and have no usable cards — **not** the full JO list.
    Does **not** revive calculator / methodology / advisory-board / manual.
    """
    urls = _norm_urls(urls)
    sem_urls = _norm_urls(sem_refresh_urls)
    sample_limit = max(0, min(int(sample_limit), 200))
    input_count = len(urls)

    skipped_excluded = 0
    skipped_excluded_missing = 0
    would_revive: list[str] = []
    revived = 0
    revive_already_usable = 0
    scoped_to_revive_gap = False

    with get_session() as session:
        rules = load_rules(session)

        if revive_dead_status and urls:
            for i in range(0, len(urls), 400):
                batch = urls[i : i + 400]
                pages = session.execute(
                    select(ContentPage).where(ContentPage.url.in_(batch))
                ).scalars().all()
                for page in pages:
                    meta = exclusion_meta(page, rules)
                    if not meta.get("excluded") or meta.get("source") != "status":
                        continue
                    if page.status_code not in AUTO_EXCLUDED_STATUS_CODES:
                        continue
                    would_revive.append(page.url)
                    if apply:
                        page.status_code = 200
                        revived += 1
            if apply and would_revive:
                session.flush()

        if skip_excluded:
            blocked = excluded_urls(session)
            before = len(urls)
            urls = [u for u in urls if u not in blocked]
            skipped_excluded = before - len(urls)

        # When reviving JO stale-dead pages, do not re-catalogue every eligible
        # URL in the upload (that would flip ~13k already-usable pages).
        if revive_dead_status:
            from app.services.content_catalogue_gap_sync import (
                _usable_det_urls,
                target_engine,
            )

            usable = _usable_det_urls(target_engine())
            revive_set = set(would_revive)
            revive_already_usable = sum(1 for u in would_revive if u in usable)
            revive_need_cards = [u for u in would_revive if u not in usable]
            # Non-excluded input URLs that still have no usable det cards
            # (e.g. the 1 JO gap page already on content_pages).
            no_cards = [u for u in urls if u not in usable and u not in revive_set]
            urls = list(dict.fromkeys([*revive_need_cards, *no_cards]))
            scoped_to_revive_gap = True

        present: set[str] = set()
        for i in range(0, len(urls), 400):
            batch = urls[i : i + 400]
            if not batch:
                continue
            rows = session.execute(
                text("SELECT url FROM content_pages WHERE url IN :urls").bindparams(
                    bindparam("urls", expanding=True),
                ),
                {"urls": batch},
            ).fetchall()
            present.update(r[0] for r in rows if r[0])

        # Revived URLs are always on content_pages (we loaded them from there).
        if revive_dead_status:
            present.update(would_revive)

        to_flip = [u for u in urls if u in present]
        missing_raw = [u for u in urls if u not in present]

        missing: list[str] = []
        if skip_excluded:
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

        sem_already_in_db = 0
        sem_new_direct_add = 0
        sem_skipped_non_listicle = 0
        sem_new_urls: list[str] = []
        sem_urls_eligible: list[str] = []
        for url in sem_urls:
            if "/l/" not in url.lower():
                sem_skipped_non_listicle += 1
                continue
            sem_urls_eligible.append(url)
            nrm = _normalize_sem_url(url) or url
            row = session.execute(
                text(
                    """
                    SELECT id, airtable_id FROM pages_sem_inventory
                    WHERE url = :url OR canonical_url = :url
                       OR url = :nrm OR canonical_url = :nrm
                       OR url_normalized = :nrm
                    ORDER BY id DESC LIMIT 1
                    """
                ),
                {"url": url, "nrm": nrm},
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
            "revive_dead_status": bool(revive_dead_status),
            "scoped_to_revive_gap": scoped_to_revive_gap,
            "counts": {
                "input_after_dedupe": input_count,
                "would_revive_dead_status": len(would_revive),
                "revive_already_usable": revive_already_usable,
                "revive_need_catalogue": len(would_revive) - revive_already_usable,
                "revived_dead_status": revived if apply else 0,
                "skipped_excluded": skipped_excluded,
                "skipped_excluded_missing": skipped_excluded_missing,
                "eligible": len(urls),
                "present_on_content_pages": len(to_flip),
                "missing_from_content_pages": len(missing),
                "would_mark_catalogued_0": would_flip,
                "would_insert_content_direct_add": len(missing) if insert_missing_pages else 0,
                "sem_refresh_urls": len(sem_urls),
                "sem_skipped_non_listicle": sem_skipped_non_listicle,
                "sem_already_in_db": sem_already_in_db,
                "sem_new_direct_add": sem_new_direct_add,
            },
            "sample": urls[:sample_limit],
            "sample_missing": missing[:sample_limit],
            "sample_revive_dead_status": would_revive[:sample_limit],
            "sample_sem_new": sem_new_urls[:sample_limit],
        }

        if not apply:
            scope_note = (
                " With revive_dead_status, mark/enqueue is scoped to revived "
                "pages lacking usable cards plus other no-cards gap URLs "
                "(not the full eligible JO list)."
                if scoped_to_revive_gap
                else ""
            )
            return {
                **preview,
                "marked": 0,
                "inserted_pages": 0,
                "sem_rows_inserted": 0,
                "sem_direct_adds_created": 0,
                "message": (
                    "Dry-run only. Pass apply=true (+ revive_dead_status to clear "
                    "stale dead status on JO-200 pages). Calculators/methodology "
                    f"stay skipped when skip_excluded=true.{scope_note}"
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
        for url in sem_urls_eligible:
            nrm = _normalize_sem_url(url) or url
            row = session.execute(
                text(
                    """
                    SELECT page_id, url, canonical_url, status_code, vertical,
                           primary_category, brand, channel, team, department,
                           page_status, airtable_id
                    FROM pages_sem_inventory
                    WHERE url = :url OR canonical_url = :url
                       OR url = :nrm OR canonical_url = :nrm
                       OR url_normalized = :nrm
                    ORDER BY id DESC LIMIT 1
                    """
                ),
                {"url": url, "nrm": nrm},
            ).mappings().first()
            if not row:
                store_url = nrm or url
                session.execute(
                    text(
                        """
                        INSERT INTO pages_sem_inventory
                          (page_id, url, canonical_url, url_normalized, status_code,
                           catalogued, brand_list, product_list, first_seen, last_seen,
                           airtable_id)
                        VALUES
                          (:page_id, :url, :url, :url_normalized, 0, 0, '[]', '[]',
                           :today, :today, NULL)
                        """
                    ),
                    {
                        "page_id": _next_unified_page_id(session),
                        "url": store_url,
                        "url_normalized": store_url,
                        "today": today,
                    },
                )
                sem_direct_adds_created += 1
            else:
                store_url = row["url"] or nrm or url
                store_canonical = row["canonical_url"] or store_url
                store_nrm = _normalize_sem_url(store_url) or store_url
                session.execute(
                    text(
                        """
                        INSERT INTO pages_sem_inventory
                          (page_id, url, canonical_url, url_normalized, status_code,
                           catalogued, brand_list, product_list, first_seen, last_seen,
                           vertical, primary_category, brand, channel, team,
                           department, page_status, airtable_id)
                        VALUES
                          (:page_id, :url, :canonical_url, :url_normalized, :status_code,
                           0, '[]', '[]', :today, :today,
                           :vertical, :primary_category, :brand, :channel, :team,
                           :department, :page_status, :airtable_id)
                        """
                    ),
                    {
                        "page_id": row["page_id"],
                        "url": store_url,
                        "canonical_url": store_canonical,
                        "url_normalized": store_nrm,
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
    enqueue_urls = list(dict.fromkeys([*to_flip, *missing])) if insert_missing_pages else list(urls)

    # Enqueue in this worker; scheduling (asyncio.create_task) must happen on the
    # request event loop — callers pass schedule_fn=None when running via
    # asyncio.to_thread and schedule after the thread returns.
    if run_now and enqueue_fn:
        queue_result = enqueue_fn(enqueue_urls)
        if schedule_fn:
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
        "enqueue_urls": enqueue_urls if apply else [],
        "message": (
            f"Revived {revived} dead-status page(s); "
            f"marked {marked} catalogued=0; "
            f"inserted {inserted_pages} content direct-add(s); "
            f"SEM refresh rows {sem_rows}; "
            f"queued {int(queue_result.get('queued') or 0)}."
        ),
    }
