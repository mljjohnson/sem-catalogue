"""Deterministic content cataloguing for the daily-task orchestrator (Phase C1).

Collects uncatalogued content_pages URLs plus pending crawler-sourced
content_beta_runs, ensures pending rows exist, then drains them via
``_run_batch_extraction`` (self-contained — no FastAPI dispatcher required).
"""
from __future__ import annotations

import sys
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

import sqlalchemy as sa
from loguru import logger
from sqlalchemy import select

from app.models.db import get_session
from app.models.tables import ContentBetaRun, ContentPage


_ENGINE = "deterministic"


def _status_json_path(dialect: str) -> str:
    if dialect == "mysql":
        return "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.status'))"
    return "json_extract(content_beta_runs.debug, '$.status')"


def _source_json_path(dialect: str) -> str:
    if dialect == "mysql":
        return "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.source'))"
    return "json_extract(content_beta_runs.debug, '$.source')"


def _collect_uncatalogued_urls(session) -> list[str]:
    """``content_pages`` rows not yet catalogued (``catalogued=0``).

    New Airtable inserts land with ``catalogued=0``; extraction sets ``1`` (or
    ``2`` on failure) via ``_persist_page_catalogued`` when a run finishes.
    Page updates are handled separately via A3 → ``source=crawler`` pending runs.

    Skips Inventory exclusion rules / auto dead-redirect / manual blocks so
    calculators & co. are never drained by C1.
    """
    from app.services.exclusions import apply_not_excluded, load_rules

    rules = load_rules(session)
    q = (
        select(ContentPage.url)
        .where(ContentPage.url.isnot(None))
        .where(ContentPage.url != "")
        .where(ContentPage.catalogued == 0)
        .order_by(ContentPage.url.asc())
    )
    q = apply_not_excluded(q, session, rules)
    rows = session.execute(q).all()
    return [r.url for r in rows if r.url]


def _collect_pending_crawler_urls(session) -> list[str]:
    """Pending ContentBetaRun URLs tagged source=crawler for the deterministic engine.

    Drops URLs that match current exclusion rules / dead status so C1 does not
    re-extract calculators or redirects that were enqueued before filtering.
    """
    from app.services.exclusions import excluded_urls

    dialect = session.bind.dialect.name
    st = _status_json_path(dialect)
    src = _source_json_path(dialect)
    sel = sa.text(
        f"SELECT DISTINCT url FROM content_beta_runs "
        f"WHERE engine = :e AND {st} = 'pending' AND {src} = 'crawler' "
        f"AND url IS NOT NULL AND url != ''"
    )
    urls = [r.url for r in session.execute(sel, {"e": _ENGINE}).all() if r.url]
    if not urls:
        return []
    blocked = excluded_urls(session)
    return [u for u in urls if u not in blocked]


def _in_flight_urls(session, urls: list[str]) -> set[str]:
    """URLs with a pending or running deterministic content_beta_runs row."""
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
        found.update(r.url for r in session.execute(sel, {"e": _ENGINE, "urls": chunk}).all())
    return found


def _pending_jobs_by_url(session, urls: list[str]) -> dict[str, int]:
    """Map url -> oldest pending deterministic run id."""
    if not urls:
        return {}
    dialect = session.bind.dialect.name
    st = _status_json_path(dialect)
    out: dict[str, int] = {}
    for i in range(0, len(urls), 500):
        chunk = urls[i : i + 500]
        sel = sa.text(
            f"SELECT id, url FROM content_beta_runs "
            f"WHERE engine = :e AND {st} = 'pending' AND url IN :urls "
            f"ORDER BY id ASC"
        ).bindparams(sa.bindparam("urls", expanding=True))
        for r in session.execute(sel, {"e": _ENGINE, "urls": chunk}).all():
            if r.url not in out:
                out[r.url] = r.id
    return out


def _insert_pending_runs(session, urls: list[str]) -> list[dict[str, Any]]:
    """Insert pending ContentBetaRun rows (source=daily). Returns [{id, url}, ...]."""
    if not urls:
        return []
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
                "source": "daily",
                "batch_token": batch_token,
            },
        }
        for url in urls
    ]
    session.execute(sa.insert(ContentBetaRun), payload)
    session.commit()

    dialect = session.bind.dialect.name
    tok = (
        "JSON_UNQUOTE(JSON_EXTRACT(content_beta_runs.debug, '$.batch_token'))"
        if dialect == "mysql"
        else "json_extract(content_beta_runs.debug, '$.batch_token')"
    )
    return [
        {"id": r.id, "url": r.url}
        for r in session.execute(
            sa.text(f"SELECT id, url FROM content_beta_runs WHERE {tok} = :tok"),
            {"tok": batch_token},
        ).all()
    ]


async def process_content_deterministic(
    *,
    max_urls: int | None = None,
    concurrency: int = 10,
    include_pending_crawler: bool = True,
    include_uncatalogued: bool = True,
) -> dict:
    """Catalogue content URLs via the deterministic beta engine.

    Returns a JSON-able stats dict for task_log.
    """
    # Import here to avoid circular imports at module load time.
    from app.api.routes_content_beta import _run_batch_extraction  # noqa: E402

    crawler_urls: list[str] = []
    uncatalogued_urls: list[str] = []
    seen: set[str] = set()

    with get_session() as session:
        # Crawler-pending first (updated today / refresh), then uncatalogued backlog (new).
        if include_pending_crawler:
            for u in _collect_pending_crawler_urls(session):
                if u not in seen:
                    seen.add(u)
                    crawler_urls.append(u)
        if include_uncatalogued:
            for u in _collect_uncatalogued_urls(session):
                if u not in seen:
                    seen.add(u)
                    uncatalogued_urls.append(u)

    urls = crawler_urls + uncatalogued_urls
    if max_urls is not None and max_urls >= 0:
        urls = urls[:max_urls]
        # Recompute buckets after cap (crawler-first order preserved).
        crawler_set = set(crawler_urls)
        n_refresh = sum(1 for u in urls if u in crawler_set)
        n_new = len(urls) - n_refresh
    else:
        n_refresh = len(crawler_urls)
        n_new = len(uncatalogued_urls)

    print("\n" + "=" * 80)
    print("C1: CONTENT DETERMINISTIC — URL BREAKDOWN")
    print("=" * 80)
    print(f"Total URLs to process:     {len(urls)}")
    print(f"  • Refresh (crawler A3):  {n_refresh}")
    print(f"  • New (uncatalogued):    {n_new}")
    print(f"Concurrency:               {concurrency}")
    print(f"Engine:                    {_ENGINE}")
    if max_urls is not None:
        print(f"Cap (max_urls):            {max_urls}")
    print("=" * 80 + "\n")

    logger.info(
        f"[process_content_deterministic] collected {len(urls)} URL(s) "
        f"(refresh/crawler={n_refresh}, new/uncatalogued={n_new}, "
        f"max_urls={max_urls})"
    )

    inserted = 0
    reused_pending = 0
    jobs: list[dict[str, Any]] = []

    with get_session() as session:
        in_flight = _in_flight_urls(session, urls)
        pending_ids = _pending_jobs_by_url(session, urls)
        to_insert: list[str] = []
        for url in urls:
            if url in pending_ids:
                reused_pending += 1
                jobs.append({"id": pending_ids[url], "url": url})
            elif url in in_flight:
                # Already running — leave it alone (do not insert a duplicate).
                reused_pending += 1
            else:
                to_insert.append(url)

        created = _insert_pending_runs(session, to_insert)
        inserted = len(created)
        jobs.extend(created)

    print(
        f"Jobs ready: {len(jobs)} "
        f"(new run rows inserted={inserted}, reused pending/in-flight={reused_pending})"
    )
    logger.info(
        f"[process_content_deterministic] jobs={len(jobs)} "
        f"inserted={inserted} reused_pending={reused_pending} concurrency={concurrency}"
    )

    if jobs:
        print(f"Starting batch extraction: {len(jobs)} jobs, concurrency={concurrency} ...")
        await _run_batch_extraction(jobs, concurrency, engine=_ENGINE)
        print(f"Batch extraction finished ({len(jobs)} jobs handed off).")
    else:
        print("No jobs to run.")

    return {
        "total_urls": len(urls),
        "from_crawler_refresh": n_refresh,
        "from_uncatalogued_new": n_new,
        "inserted": inserted,
        "reused_pending": reused_pending,
        "completed_via_batch": len(jobs),
        "concurrency": concurrency,
        "engine": _ENGINE,
    }
