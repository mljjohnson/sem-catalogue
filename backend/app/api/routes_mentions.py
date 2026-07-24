"""Editorial brand/product mentions API — discrete vertical slice.

POST /mentions-api/extract      — run one URL through the mentions pipeline, persist, return detail
POST /mentions-api/batch        — enqueue many URLs; fan out with bounded concurrency (fire-and-forget)
GET  /mentions-api/batch/{id}   — live progress for a batch enqueued above
GET  /mentions-api/runs         — recent run summaries
GET  /mentions-api/runs/{id}    — single run detail (mentions + brand rollup)

Kept deliberately separate from the catalogue routes; the only touch on the
existing codebase is the two include_router lines in main.py.
"""
from __future__ import annotations

import asyncio
import threading
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse
from loguru import logger
from pydantic import BaseModel
from sqlalchemy import case, func, select
from sqlalchemy.orm import aliased

from app.api.routes_content_beta import _apply_region_filter_pages
from app.core.config import settings
from app.mentions.extract_mentions import extract_mentions
from app.models.db import engine, get_session
from app.models.mentions import Mention, MentionRun
from app.models.tables import ContentPage
from app.services.exclusions import apply_not_excluded

router = APIRouter(prefix="/mentions-api", tags=["mentions"])

# ── lazy table creation (NOT wired into main.py's startup path) ──────────────

_tables_ready = False
_tables_lock = threading.Lock()


def ensure_mention_tables() -> None:
    global _tables_ready
    if _tables_ready:
        return
    with _tables_lock:
        if _tables_ready:
            return
        from app.models.tables import Base  # noqa: PLC0415

        from app.models.mentions import MentionBlockedPhrase, MentionBrand  # noqa: PLC0415

        Base.metadata.create_all(
            engine,
            tables=[
                MentionRun.__table__,
                Mention.__table__,
                MentionBrand.__table__,
                MentionBlockedPhrase.__table__,
            ],
            checkfirst=True,
        )
        _tables_ready = True
        logger.info("[mentions] mention_runs / mentions tables ensured")


# ── serialisation helpers ─────────────────────────────────────────────────────

_MENTION_FIELDS = (
    "kind", "brand_name", "product_name", "item_id", "brand_id",
    "surface_text", "seg_idx", "char_start", "char_end", "snippet",
    "block_type", "container_type", "container_title", "heading_context",
    "link_url", "link_type", "link_text", "match_method", "confidence",
    "source_type",
)


def _mention_row_to_dict(m: Mention) -> Dict[str, Any]:
    d = {f: getattr(m, f) for f in _MENTION_FIELDS}
    d["id"] = m.id
    return d


def _brand_rollup(
    mentions: List[Dict[str, Any]],
    occurrences: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Aggregate mentions per brand for the summary strip in the UI.

    When the run carries occurrence counts (debug["occurrences"], computed at
    extract time by re-matching every surface across the whole page), those
    are THE numbers shown — a brand mentioned 14 times on the page says 14,
    even if the pipeline catalogued 3 distinct contexts. Mention rows remain
    the evidence/detail. Older runs without occurrences fall back to row
    counts.
    """
    occ_brands: Dict[str, int] = (occurrences or {}).get("brands") or {}
    occ_products: Dict[str, int] = (occurrences or {}).get("products") or {}
    by_brand: Dict[str, Dict[str, Any]] = {}
    for m in mentions:
        brand = m.get("brand_name") or "(unknown)"
        agg = by_brand.setdefault(
            brand,
            {
                "brand_name": brand,
                "mentions": 0,
                "products": set(),
                "product_counts": {},
                "methods": set(),
                "linked": 0,
            },
        )
        agg["mentions"] += 1
        if m.get("product_name"):
            agg["products"].add(m["product_name"])
            pc = agg["product_counts"]
            pc[m["product_name"]] = pc.get(m["product_name"], 0) + 1
        agg["methods"].add(m.get("match_method"))
        if m.get("link_url"):
            agg["linked"] += 1
    out = []
    for agg in by_brand.values():
        brand = agg["brand_name"]
        out.append(
            {
                "brand_name": brand,
                "mentions": occ_brands.get(brand, agg["mentions"]),
                "products": sorted(agg["products"]),
                # on-page occurrences per product (fallback: catalogued rows)
                "product_counts": {
                    p: occ_products.get(p, n) for p, n in agg["product_counts"].items()
                },
                "methods": sorted(x for x in agg["methods"] if x),
                "linked": agg["linked"],
            }
        )
    out.sort(key=lambda a: -a["mentions"])
    return out


def _occurrence_total(debug: Optional[Dict[str, Any]], fallback: int) -> int:
    occ = (debug or {}).get("occurrences") or {}
    total = occ.get("total")
    return total if isinstance(total, int) and total > 0 else fallback


def _run_summary(run: MentionRun, mention_count: int) -> Dict[str, Any]:
    debug = run.debug or {}
    return {
        "id": run.id,
        "url": run.url,
        "status": run.status,
        "source": run.source,
        "created_at": run.created_at.isoformat() if run.created_at else None,
        "duration_ms": run.duration_ms,
        "mention_count": mention_count,
        "mentions_lexicon": debug.get("mentions_lexicon"),
        "mentions_llm": debug.get("mentions_llm"),
        "segments_out": debug.get("segments_out"),
        "error": debug.get("error"),
    }


# ── endpoints ─────────────────────────────────────────────────────────────────


class ExtractRequest(BaseModel):
    url: str
    use_llm: bool = True
    force_live: bool = False
    model: Optional[str] = None


async def extract_and_persist(
    url: str,
    *,
    use_llm: bool = True,
    force_live: bool = False,
    model: Optional[str] = None,
) -> Dict[str, Any]:
    """Run one URL through the mentions pipeline and persist the run + rows.

    Shared by the single-URL endpoint and scripts/run_mentions_batch.py so
    behaviour never diverges. Returns the full detail payload.

    DB sessions are deliberately short-scoped: the extraction runs with
    session=None (extract_mentions borrows brief connections for its cached
    lexicon load and rare learn-writes), and we only check out a connection
    here for the final persist. Holding one open through the ~90s LLM wait
    capped batch concurrency at the pool size and left VPN'd connections
    exposed for the whole extraction.
    """
    try:
        result = await extract_mentions(
            url,
            use_llm=use_llm,
            force_live=force_live,
            model_override=model,
            session=None,
        )
    except Exception as e:  # noqa: BLE001
        # The pipeline RAISED rather than returning a clean {"status": "failed"}
        # dict — e.g. fetch_html's `RuntimeError("SCRAPINGBEE_API_KEY not
        # configured")`, an S3/credential error, or an OpenAI failure. Without
        # this guard the exception propagated out to the batch runner's _one(),
        # which counted the item as "fail" but persisted NO MentionRun row — so
        # the dashboard classified the URL as "untried" (no run) and the error
        # was lost to the ephemeral in-memory batch. Synthesise a failed result
        # so the code below writes a durable, inspectable failed run instead.
        logger.exception("extract_and_persist: pipeline raised | url={}", url)
        result = {
            "url": url,
            "status": "failed",
            "source": None,
            "error": f"{type(e).__name__}: {str(e)[:280]}",
            "segments": [],
            "mentions": [],
            "debug": {"exception": type(e).__name__},
            "duration_ms": None,
        }

    debug = dict(result.get("debug") or {})
    if result["status"] == "failed":
        debug["error"] = result.get("error")

    with get_session() as session:
        run = MentionRun(
            url=url,
            status=result["status"],
            source=result.get("source"),
            created_at=datetime.utcnow(),
            duration_ms=result.get("duration_ms"),
            segments=result.get("segments"),
            debug=debug,
        )
        session.add(run)
        session.flush()  # get run.id

        for m in result.get("mentions") or []:
            session.add(Mention(run_id=run.id, **{f: m.get(f) for f in _MENTION_FIELDS}))
        session.commit()

        mentions = result.get("mentions") or []
        return {
            **_run_summary(run, _occurrence_total(debug, len(mentions))),
            "error": result.get("error"),
            "debug": debug,
            "mentions": mentions,
            "brands": _brand_rollup(mentions, debug.get("occurrences")),
        }


@router.post("/extract")
async def extract(req: ExtractRequest) -> Dict[str, Any]:
    url = (req.url or "").strip()
    if not url.startswith("http"):
        raise HTTPException(status_code=400, detail="url must start with http(s)")
    ensure_mention_tables()
    return await extract_and_persist(
        url, use_llm=req.use_llm, force_live=req.force_live, model=req.model,
    )


# ── batch cataloguing ─────────────────────────────────────────────────────────
#
# Same trigger-and-forget UX as the content catalogue's /todo/catalogue: the
# request enqueues a batch and returns immediately with a batch_id; one
# background task fans the URLs out with bounded concurrency (each page still
# goes through extract_and_persist, so a single run and a batch run write
# identical rows). Progress is polled from GET /batch/{id}.
#
# Progress is in-process (single ECS task on staging) — but the durable output
# is the MentionRun rows themselves, so a restart mid-batch loses only the
# progress view: completed pages are saved and re-triggering skips them.

# Hard ceiling so a caller-supplied concurrency can't spawn an unbounded burst.
# extract_and_persist no longer holds a DB connection through the LLM wait, so
# this is bounded by OpenAI throughput, not the connection pool.
_MENTIONS_BATCH_PROC_CAP = 40
_mentions_proc_sem = asyncio.Semaphore(_MENTIONS_BATCH_PROC_CAP)

_BATCHES: Dict[str, Dict[str, Any]] = {}
_BATCHES_LOCK = threading.Lock()
_MAX_BATCH_ITEMS_RETURNED = 2000


class BatchRequest(BaseModel):
    urls: List[str]
    concurrency: int = 8
    use_llm: bool = True
    force_live: bool = False
    model: Optional[str] = None
    skip_complete: bool = True  # skip URLs that already have a complete run


def _complete_urls(urls: List[str]) -> set:
    """Trailing-slash-normalised set of the given URLs that already have a
    complete MentionRun — used to skip re-work on re-trigger."""
    keys = {(u or "").rstrip("/") for u in urls}
    if not keys:
        return set()
    with get_session() as session:
        done = {
            (u or "").rstrip("/")
            for (u,) in session.query(MentionRun.url)
            .filter(MentionRun.status == "complete")
            .all()
        }
    return {k for k in keys if k in done}


async def _run_mentions_batch(batch_id: str) -> None:
    batch = _BATCHES.get(batch_id)
    if not batch:
        return
    inner_sem = asyncio.Semaphore(max(1, batch["concurrency"]))
    use_llm = batch["_use_llm"]
    force_live = batch["_force_live"]
    model = batch["_model"]

    async def _one(item: Dict[str, Any]) -> None:
        async with _mentions_proc_sem:
            async with inner_sem:
                item["state"] = "running"
                t0 = datetime.utcnow()
                try:
                    res = await extract_and_persist(
                        item["url"], use_llm=use_llm, force_live=force_live, model=model,
                    )
                    status = res.get("status") or "failed"
                    item["run_id"] = res.get("id")
                    item["mention_count"] = res.get("mention_count")
                    item["error"] = res.get("error")
                    ok = status == "complete"
                    item["state"] = "done" if ok else "failed"
                except Exception as e:  # noqa: BLE001
                    ok = False
                    item["state"] = "failed"
                    item["error"] = str(e)[:300]
                item["secs"] = round((datetime.utcnow() - t0).total_seconds(), 1)
                batch["done"] += 1
                batch["ok" if ok else "fail"] += 1

    try:
        await asyncio.gather(*(_one(it) for it in batch["items"]), return_exceptions=True)
    finally:
        batch["status"] = "complete"
        batch["finished_at"] = datetime.utcnow().isoformat()


def _batch_progress(batch: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": batch["id"],
        "status": batch["status"],
        "total": batch["total"],
        "done": batch["done"],
        "ok": batch["ok"],
        "fail": batch["fail"],
        "skipped_complete": batch["skipped_complete"],
        "concurrency": batch["concurrency"],
        "started_at": batch["started_at"],
        "finished_at": batch["finished_at"],
        "items": [
            {k: it[k] for k in ("url", "state", "run_id", "mention_count", "error", "secs")}
            for it in batch["items"][:_MAX_BATCH_ITEMS_RETURNED]
        ],
    }


def _start_batch(
    urls: List[str],
    *,
    concurrency: int = 8,
    use_llm: bool = True,
    force_live: bool = False,
    model: Optional[str] = None,
    skip_complete: bool = True,
) -> Dict[str, Any]:
    """Create an in-memory batch, schedule it, and return its progress dict.

    Shared by POST /batch (ad-hoc URL paste) and POST /sections/catalogue-remaining
    (dashboard-scoped enqueue). Dedupes + normalises URLs and, when
    ``skip_complete``, drops URLs that already have a complete MentionRun so a
    re-trigger only processes outstanding work.
    """
    ensure_mention_tables()
    # Dedupe (preserve order) and keep only http(s) URLs.
    seen: set = set()
    cleaned: List[str] = []
    for raw in urls or []:
        u = (raw or "").strip()
        if not u.startswith("http"):
            continue
        key = u.rstrip("/")
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(u)

    skipped = 0
    if skip_complete and cleaned:
        done_keys = _complete_urls(cleaned)
        if done_keys:
            kept = [u for u in cleaned if u.rstrip("/") not in done_keys]
            skipped = len(cleaned) - len(kept)
            cleaned = kept

    batch_id = uuid.uuid4().hex
    batch: Dict[str, Any] = {
        "id": batch_id,
        "status": "running" if cleaned else "complete",
        "total": len(cleaned),
        "done": 0,
        "ok": 0,
        "fail": 0,
        "skipped_complete": skipped,
        "concurrency": max(1, min(concurrency, _MENTIONS_BATCH_PROC_CAP)),
        "started_at": datetime.utcnow().isoformat(),
        "finished_at": datetime.utcnow().isoformat() if not cleaned else None,
        "items": [
            {"url": u, "state": "pending", "run_id": None,
             "mention_count": None, "error": None, "secs": None}
            for u in cleaned
        ],
        "_use_llm": use_llm,
        "_force_live": force_live,
        "_model": model,
    }
    with _BATCHES_LOCK:
        _BATCHES[batch_id] = batch
        # Bound memory: keep only the most recent handful of batches.
        if len(_BATCHES) > 20:
            for stale in sorted(_BATCHES, key=lambda k: _BATCHES[k]["started_at"])[:-20]:
                _BATCHES.pop(stale, None)

    if cleaned:
        asyncio.create_task(_run_mentions_batch(batch_id))
        logger.info(
            f"[mentions] scheduled batch {batch_id} urls={len(cleaned)} "
            f"skipped_complete={skipped} concurrency={batch['concurrency']}"
        )
    return _batch_progress(batch)


@router.post("/batch")
async def batch_extract(req: BatchRequest) -> Dict[str, Any]:
    """Enqueue a batch of URLs and process them concurrently in the background.

    Returns immediately with a batch_id; poll GET /batch/{id} for progress.
    """
    if not any((u or "").strip().startswith("http") for u in (req.urls or [])):
        raise HTTPException(status_code=400, detail="no valid http(s) URLs supplied")
    return _start_batch(
        req.urls,
        concurrency=req.concurrency,
        use_llm=req.use_llm,
        force_live=req.force_live,
        model=req.model,
        skip_complete=req.skip_complete,
    )


@router.get("/batch/{batch_id}")
def batch_status(batch_id: str) -> Dict[str, Any]:
    batch = _BATCHES.get(batch_id)
    if not batch:
        raise HTTPException(status_code=404, detail="unknown or expired batch id")
    return _batch_progress(batch)


# ---------------------------------------------------------------------------
# Section-coverage dashboard (mirrors /workspace-api/sections but for mentions)
#
# Coverage is driven off the SAME ContentPage inventory the content catalogue
# uses, but "done" means: this URL has a MentionRun with status='complete'.
# Status model is purely existence-based, so the counts map onto the workspace
# frontend's status groups as:  untried/failed -> "To do", catalogued -> done.
# ---------------------------------------------------------------------------

# Ask before enqueuing a very large scope (each page is a ~90s LLM run).
_MENTIONS_CONFIRM_THRESHOLD = 150


def _mention_status_exprs():
    """Subqueries + a CASE expr classifying each ContentPage URL as
    ``catalogued`` (has a complete run) / ``failed`` (has runs, none complete) /
    ``untried`` (no runs) against the mentions pipeline."""
    complete_sq = (
        select(MentionRun.url.label("url"))
        .where(MentionRun.status == "complete")
        .group_by(MentionRun.url)
        .subquery()
    )
    any_sq = (
        select(MentionRun.url.label("url"))
        .group_by(MentionRun.url)
        .subquery()
    )
    status_expr = case(
        (complete_sq.c.url.isnot(None), "catalogued"),
        (any_sq.c.url.isnot(None), "failed"),
        else_="untried",
    ).label("status")
    return complete_sq, any_sq, status_expr


def _subfolder_expr():
    """SQL expression → the URL *subfolder*: the first meaningful path segment,
    with the ``advisor/`` and region (``uk/``/``ca/``/``au/``) prefixes stripped.
    Handles both URL shapes in the inventory:
      ``.../forbes.com/advisor/credit-cards/best/...``      → ``credit-cards``
      ``.../forbes.com/advisor/uk/car-insurance/...``       → ``car-insurance``
      ``.../forbes.com/health/hearing-aids/best-...``       → ``health``
    Region-agnostic (the region filter is applied separately), so it works for
    region='all' too."""
    u = ContentPage.url
    # Host-relative path, query string dropped: "advisor/uk/car-insurance/..." etc.
    rel = func.substring_index(func.substring_index(u, "forbes.com/", -1), "?", 1)
    # Strip a leading "advisor/" (8 chars).
    rel2 = case((rel.like("advisor/%"), func.substring(rel, 9)), else_=rel)
    # Strip a leading region code "uk/"/"ca/"/"au/" (3 chars).
    rel3 = case(
        (rel2.like("uk/%"), func.substring(rel2, 4)),
        (rel2.like("ca/%"), func.substring(rel2, 4)),
        (rel2.like("au/%"), func.substring(rel2, 4)),
        else_=rel2,
    )
    return func.substring_index(rel3, "/", 1)


def _mention_section_counts(
    session, *, region: str, group_by: str = "vertical",
) -> Dict[tuple, Dict[str, Any]]:
    """GROUP BY (<grouping>, status) rollup for the dashboard.

    ``group_by='vertical'`` → one bucket per (vertical, page_type).
    ``group_by='subfolder'`` → one bucket per URL subfolder (credit-cards,
    banking, mortgages, ...)."""
    complete_sq, any_sq, status_expr = _mention_status_exprs()
    by_subfolder = group_by == "subfolder"
    sub_expr = _subfolder_expr().label("subfolder")

    if by_subfolder:
        group_cols = [sub_expr]
        sel = [sub_expr]
    else:
        group_cols = [ContentPage.vertical, ContentPage.page_type]
        sel = [
            ContentPage.vertical.label("vertical"),
            ContentPage.page_type.label("page_type"),
        ]

    q = (
        select(
            *sel,
            status_expr,
            func.count().label("n"),
            func.min(ContentPage.url).label("sample_url"),
        )
        .select_from(ContentPage)
        .join(any_sq, any_sq.c.url == ContentPage.url, isouter=True)
        .join(complete_sq, complete_sq.c.url == ContentPage.url, isouter=True)
    )
    q = _apply_region_filter_pages(q, region)
    q = apply_not_excluded(q, session)
    q = q.group_by(*group_cols, status_expr)

    out: Dict[tuple, Dict[str, Any]] = {}
    for r in session.execute(q).all():
        if by_subfolder:
            sub = r.subfolder or ""
            key = ("__sub__", sub)
            init = {"vertical": None, "page_type": None, "subfolder": sub}
        else:
            key = (r.vertical or "", r.page_type or "")
            init = {"vertical": r.vertical, "page_type": r.page_type, "subfolder": None}
        b = out.get(key)
        if b is None:
            b = {**init, "sample_url": r.sample_url, "counts": {"catalogued": 0, "failed": 0, "untried": 0}}
            out[key] = b
        b["counts"][r.status] = b["counts"].get(r.status, 0) + int(r.n)
        if not b.get("sample_url"):
            b["sample_url"] = r.sample_url
    return out


@router.get("/sections")
def list_sections(
    region: str = Query("us"),
    group_by: str = Query("vertical"),
) -> Dict[str, Any]:
    """Dashboard rollup with mentions-coverage status counts. Same response
    shape as /workspace-api/sections so the frontend components can be reused.

    ``group_by='vertical'`` (default) → one entry per (vertical, page_type).
    ``group_by='subfolder'`` → one entry per URL subfolder (credit-cards,
    banking, ...), so a run can be scoped to a whole site subfolder."""
    ensure_mention_tables()
    group_by = "subfolder" if (group_by or "").strip().lower() == "subfolder" else "vertical"
    by_subfolder = group_by == "subfolder"
    with get_session() as session:
        buckets = _mention_section_counts(session, region=region, group_by=group_by)

    sections: List[Dict[str, Any]] = []
    for _key, b in buckets.items():
        counts = b["counts"]
        total = sum(counts.values())
        if by_subfolder:
            sub = b["subfolder"] or "—"
            section = {
                "key": f"sub␟{sub}",
                "vertical": None,
                "page_type": None,
                "subfolder": b["subfolder"],
                "label": f"/{sub}/" if b["subfolder"] else "—",
                "process": {"section_slug": sub, "prompt_route": "mentions", "base_only": True},
            }
        else:
            section = {
                "key": f"{b['vertical'] or ''}␟{b['page_type'] or ''}",
                "vertical": b["vertical"],
                "page_type": b["page_type"],
                "subfolder": None,
                "label": " · ".join([b["vertical"] or "—", b["page_type"] or "—"]),
                "process": {
                    "section_slug": b["vertical"] or b["page_type"] or "mentions",
                    "prompt_route": "mentions",
                    "base_only": True,
                },
            }
        section.update({
            "target": 0,
            "total_pages": total,
            "goldens": 0,
            "progress": 0.0,
            "status_counts": counts,
        })
        sections.append(section)

    # Least-covered first so outstanding work floats to the top.
    def _covered(s: Dict[str, Any]) -> float:
        c = s["status_counts"]
        return c.get("catalogued", 0) / s["total_pages"] if s["total_pages"] else 0.0
    sections.sort(key=lambda s: (_covered(s), -s["total_pages"], s["label"]))

    catalogued_total = sum(s["status_counts"].get("catalogued", 0) for s in sections)
    return {
        "target": 0,
        "region": region,
        "engine": "mentions",
        "group_by": group_by,
        "totals": {
            "sections": len(sections),
            "pages": sum(s["total_pages"] for s in sections),
            "goldens": 0,
            "catalogued": catalogued_total,
        },
        "sections": sections,
    }


def _scope_urls(
    session, *, region: str, vertical: Optional[str], page_type: Optional[str],
    subfolder: Optional[str], remaining_only: bool,
) -> List[str]:
    """URLs in the given scope. When ``remaining_only`` drop URLs that already
    have a complete MentionRun (the untried + previously-failed set)."""
    complete_sq, _any_sq, _status = _mention_status_exprs()
    q = select(ContentPage.url).select_from(ContentPage)
    if remaining_only:
        q = q.join(complete_sq, complete_sq.c.url == ContentPage.url, isouter=True)
        q = q.where(complete_sq.c.url.is_(None))
    q = _apply_region_filter_pages(q, region)
    q = apply_not_excluded(q, session)
    if subfolder is not None:
        q = q.where(_subfolder_expr() == subfolder)
    if vertical is not None:
        q = q.where(ContentPage.vertical == (vertical or None) if vertical else ContentPage.vertical.is_(None))
    if page_type is not None:
        q = q.where(ContentPage.page_type == (page_type or None) if page_type else ContentPage.page_type.is_(None))
    return [u for (u,) in session.execute(q).all() if u]


class CatalogueRemainingRequest(BaseModel):
    region: str = "us"
    vertical: Optional[str] = None
    page_type: Optional[str] = None
    subfolder: Optional[str] = None
    mode: str = "remaining"      # "remaining" (untried+failed) | "all" (re-catalogue)
    confirm: bool = False
    concurrency: int = 8
    use_llm: bool = True
    model: Optional[str] = None


@router.post("/sections/catalogue-remaining")
async def catalogue_remaining(body: CatalogueRemainingRequest) -> Dict[str, Any]:
    """Enqueue a mentions batch for a dashboard scope (region / vertical /
    sub-section). ``mode='remaining'`` processes only untried+failed pages;
    ``mode='all'`` re-catalogues every page in scope. Large scopes require a
    confirm round-trip (each page is a ~90s LLM run)."""
    ensure_mention_tables()
    region = (body.region or "us").strip().lower()
    mode = "all" if (body.mode or "remaining").strip().lower() == "all" else "remaining"
    with get_session() as session:
        urls = _scope_urls(
            session,
            region=region,
            vertical=body.vertical,
            page_type=body.page_type,
            subfolder=body.subfolder,
            remaining_only=(mode == "remaining"),
        )

    remaining = len(urls)
    if remaining == 0:
        return {"queued": 0, "remaining": 0, "mode": mode, "needs_confirm": False, "batch_id": None}

    if remaining > _MENTIONS_CONFIRM_THRESHOLD and not body.confirm:
        return {"queued": 0, "remaining": remaining, "mode": mode, "needs_confirm": True, "batch_id": None}

    progress = _start_batch(
        urls,
        concurrency=body.concurrency,
        use_llm=body.use_llm,
        force_live=(mode == "all"),
        model=body.model,
        # In "all" mode we deliberately re-run complete pages, so don't skip them.
        skip_complete=(mode == "remaining"),
    )
    return {
        "queued": progress["total"],
        "remaining": remaining,
        "mode": mode,
        "needs_confirm": False,
        "batch_id": progress["id"],
    }


@router.get("/sections/detail")
def section_detail(
    region: str = Query("us"),
    vertical: Optional[str] = Query(None),
    page_type: Optional[str] = Query(None),
    subfolder: Optional[str] = Query(None),
) -> Dict[str, Any]:
    """Per-page rows for one sub-section, each tagged with its mentions status
    and latest run id — powers the dashboard drill-down."""
    ensure_mention_tables()
    latest_run_sq = (
        select(
            MentionRun.url.label("url"),
            func.max(MentionRun.id).label("max_id"),
        )
        .group_by(MentionRun.url)
        .subquery()
    )
    latest_complete_sq = (
        select(
            MentionRun.url.label("url"),
            func.max(MentionRun.id).label("max_id"),
        )
        .where(MentionRun.status == "complete")
        .group_by(MentionRun.url)
        .subquery()
    )
    LR = aliased(MentionRun)  # latest run of any outcome
    CR = aliased(MentionRun)  # latest complete run

    with get_session() as session:
        q = (
            select(
                ContentPage.page_id,
                ContentPage.url,
                ContentPage.vertical,
                ContentPage.page_type,
                ContentPage.primary_category,
                LR.id.label("latest_run_id"),
                LR.status.label("latest_status"),
                CR.id.label("complete_run_id"),
                CR.created_at.label("complete_at"),
            )
            .select_from(ContentPage)
            .join(latest_run_sq, latest_run_sq.c.url == ContentPage.url, isouter=True)
            .join(LR, LR.id == latest_run_sq.c.max_id, isouter=True)
            .join(latest_complete_sq, latest_complete_sq.c.url == ContentPage.url, isouter=True)
            .join(CR, CR.id == latest_complete_sq.c.max_id, isouter=True)
        )
        q = _apply_region_filter_pages(q, region)
        q = apply_not_excluded(q, session)
        if subfolder is not None:
            q = q.where(_subfolder_expr() == subfolder)
        if vertical is not None:
            q = q.where(ContentPage.vertical == (vertical or None) if vertical else ContentPage.vertical.is_(None))
        if page_type is not None:
            q = q.where(ContentPage.page_type == (page_type or None) if page_type else ContentPage.page_type.is_(None))
        rows = session.execute(q).all()

    pages: List[Dict[str, Any]] = []
    for r in rows:
        if r.complete_run_id is not None:
            status = "catalogued"
        elif r.latest_run_id is not None:
            status = "failed"
        else:
            status = "untried"
        pages.append({
            "page_id": r.page_id,
            "url": r.url,
            "vertical": r.vertical,
            "page_type": r.page_type,
            "primary_category": r.primary_category,
            "status": status,
            "run_id": r.complete_run_id or r.latest_run_id,
            "latest_run_id": r.latest_run_id,
        })
    pages.sort(key=lambda p: (p["status"] != "untried", p["url"]))
    return {"region": region, "vertical": vertical, "page_type": page_type, "subfolder": subfolder, "pages": pages}


@router.get("/runs")
def list_runs(limit: int = Query(default=25, ge=1, le=200)) -> Dict[str, Any]:
    ensure_mention_tables()
    with get_session() as session:
        runs: List[MentionRun] = (
            session.query(MentionRun).order_by(MentionRun.id.desc()).limit(limit).all()
        )
        if not runs:
            return {"runs": []}
        ids = [r.id for r in runs]
        counts: Dict[int, int] = {}
        for run_id, in session.query(Mention.run_id).filter(Mention.run_id.in_(ids)).all():
            counts[run_id] = counts.get(run_id, 0) + 1
        return {
            "runs": [
                _run_summary(r, _occurrence_total(r.debug, counts.get(r.id, 0)))
                for r in runs
            ]
        }


@router.get("/by-url")
def get_latest_by_url(url: str = Query(...)) -> Dict[str, Any]:
    """Latest completed run for a URL (trailing-slash tolerant).

    Used by the SEM page report to show editorial mentions alongside the
    catalogued components. 404 = no mention run yet (caller shows a CTA).
    """
    ensure_mention_tables()
    url = (url or "").strip()
    candidates = {url, url.rstrip("/"), url.rstrip("/") + "/"}
    with get_session() as session:
        run = (
            session.query(MentionRun)
            .filter(MentionRun.url.in_(list(candidates)), MentionRun.status == "complete")
            .order_by(MentionRun.id.desc())
            .first()
        )
        if run is None:
            raise HTTPException(status_code=404, detail="no mention run for this url")
        rows: List[Mention] = (
            session.query(Mention)
            .filter(Mention.run_id == run.id)
            .order_by(Mention.seg_idx, Mention.char_start)
            .all()
        )
        mentions = [_mention_row_to_dict(m) for m in rows]
        return {
            **_run_summary(run, _occurrence_total(run.debug, len(mentions))),
            "mentions": mentions,
            "brands": _brand_rollup(mentions, (run.debug or {}).get("occurrences")),
        }


@router.get("/runs/{run_id}")
def get_run(run_id: int) -> Dict[str, Any]:
    ensure_mention_tables()
    with get_session() as session:
        run = session.query(MentionRun).filter(MentionRun.id == run_id).first()
        if run is None:
            raise HTTPException(status_code=404, detail="run not found")
        rows: List[Mention] = (
            session.query(Mention)
            .filter(Mention.run_id == run_id)
            .order_by(Mention.seg_idx, Mention.char_start)
            .all()
        )
        mentions = [_mention_row_to_dict(m) for m in rows]
        return {
            **_run_summary(run, _occurrence_total(run.debug, len(mentions))),
            "debug": run.debug,
            "mentions": mentions,
            "brands": _brand_rollup(mentions, (run.debug or {}).get("occurrences")),
        }


@router.get("/runs/{run_id}/highlight", response_class=HTMLResponse)
async def get_run_highlight(run_id: int) -> HTMLResponse:
    """Archived page HTML with every mention wrapped in a coloured <mark>.

    Mention offsets index into flattened segment text, not raw HTML, so the
    highlighter re-matches each mention's surface string inside the document's
    text nodes instead (see app/mentions/highlight.py). HTML comes from the S3
    archive (same fetch path as the run itself), scripts stripped, <base>
    injected — rendered by the frontend inside a sandboxed iframe.
    """
    from app.mentions.highlight import highlight_html  # noqa: PLC0415
    from app.mentions.lexicon import load_blocked_phrases  # noqa: PLC0415
    from app.utils.s3_utils import ARCHIVE_ERROR, ARCHIVE_HIT, fetch_html_from_s3_ex  # noqa: PLC0415

    ensure_mention_tables()
    with get_session() as session:
        run = session.query(MentionRun).filter(MentionRun.id == run_id).first()
        if run is None:
            raise HTTPException(status_code=404, detail="run not found")
        if run.status != "complete":
            raise HTTPException(status_code=409, detail=f"run status is {run.status}")
        url = run.url
        rows: List[Mention] = (
            session.query(Mention)
            .filter(Mention.run_id == run_id)
            .order_by(Mention.seg_idx, Mention.char_start)
            .all()
        )
        mentions = [_mention_row_to_dict(m) for m in rows]
        # Colour parity: marks must use the SAME brand→colour order as the
        # sidebar, which maps colours by rollup index (occurrence-desc).
        occ = (run.debug or {}).get("occurrences")
        brand_order = [b["brand_name"] for b in _brand_rollup(mentions, occ)]
        # Blocked phrases (LLM-audit-learned): the marker must honour the same
        # collisions the pipeline skipped ("United" in "United States").
        blocked_phrases = load_blocked_phrases(session)

    # S3 archive ONLY — never fall back to a live ScrapingBee render here.
    # The audit view must show the stable archived snapshot; a live refetch
    # returns a DIFFERENT page each time (mid-JS consent banners, the capture
    # tool's own viewport styles frozen in) and silently swaps what the user
    # is auditing. A missing/broken archive is an error to surface, not paper
    # over.
    #
    # One resilience exception: a local disk copy of the SAME snapshot. The
    # .env AWS session token (ASIA*) expires after a few hours, which used to
    # 502 every highlight view mid-audit. On each S3 hit we mirror the bytes
    # to backend/.cache/s3_snapshots/; on ARCHIVE_ERROR (expired creds,
    # network) we serve that mirror. A genuine MISS still errors — the cache
    # never papers over an absent archive.
    import asyncio  # noqa: PLC0415
    import hashlib  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    cache_dir = Path(__file__).resolve().parents[2] / ".cache" / "s3_snapshots"
    cache_file = cache_dir / (hashlib.sha1(url.encode("utf-8")).hexdigest() + ".html")

    s3_html, _last_modified, archive_status, archive_detail = await asyncio.to_thread(
        fetch_html_from_s3_ex, url
    )
    if archive_status == ARCHIVE_HIT and s3_html:
        try:
            cache_dir.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(s3_html, encoding="utf-8")
        except OSError as e:  # cache is best-effort only
            logger.warning(f"[mentions] snapshot cache write failed: {e}")
    elif archive_status == ARCHIVE_ERROR and cache_file.exists():
        s3_html = cache_file.read_text(encoding="utf-8")
        logger.warning(
            f"[mentions] S3 archive unreachable ({archive_detail}); serving local "
            f"snapshot mirror for run={run_id}"
        )
    else:
        raise HTTPException(
            status_code=502,
            detail=(
                f"no S3 snapshot for this URL (archive_status={archive_status}"
                + (f", {archive_detail}" if archive_detail else "")
                + ") — highlight renders the archived page only, re-archive the URL first"
            ),
        )

    highlighted, n_marks = highlight_html(
        s3_html, url, mentions,
        brand_order=brand_order, blocked_phrases=blocked_phrases,
    )
    logger.info(f"[mentions] highlight run={run_id} marks={n_marks} mentions={len(mentions)}")
    return HTMLResponse(content=highlighted)
