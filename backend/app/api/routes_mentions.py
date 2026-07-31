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
import gzip
import json
import os
import re
import tempfile
import threading
import uuid
from datetime import date, datetime
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, unquote, urljoin, urlparse

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse
from loguru import logger
from pydantic import BaseModel
from sqlalchemy import case, collate, func, select
from sqlalchemy.orm import aliased

from app.api.routes_content_beta import _apply_region_filter_pages, _persist_page_http_status
from app.core.config import settings
from app.crawler.scrape import forbes_status_check
from app.mentions.extract_mentions import extract_mentions
from app.models.db import engine, get_session
from app.models.mentions import Mention, MentionRun, MentionRunSnapshot
from app.models.tables import ContentPage
from app.services.exclusions import apply_not_excluded
from app.utils.canonical import normalize_url, page_id_from_canonical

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
                MentionRunSnapshot.__table__,
                Mention.__table__,
                MentionBrand.__table__,
                MentionBlockedPhrase.__table__,
            ],
            checkfirst=True,
        )
        _tables_ready = True
        logger.info("[mentions] mention_runs / mentions tables ensured")


def _persist_run_snapshot(run_id: int, html: str, resolved_url: Optional[str]) -> None:
    """Store the run's fetched HTML (gzipped) so the highlight/audit view can
    render it without a second, request-time S3 read. Best-effort: never let a
    snapshot failure affect the run that already committed.
    """
    if not html:
        return
    try:
        blob = gzip.compress(html.encode("utf-8", errors="ignore"), compresslevel=6)
        with get_session() as session:
            # run_id is the PK; merge keeps a re-catalogue of the same run
            # idempotent instead of raising on a duplicate key.
            session.merge(
                MentionRunSnapshot(
                    run_id=run_id,
                    html_gz=blob,
                    byte_len=len(html),
                    resolved_url=resolved_url,
                    created_at=datetime.utcnow(),
                )
            )
            session.commit()
        logger.info(
            f"[mentions] snapshot stored run={run_id} "
            f"html_bytes={len(html)} gz_bytes={len(blob)}"
        )
    except Exception as e:  # noqa: BLE001 — snapshot is best-effort
        logger.warning(f"[mentions] snapshot store failed run={run_id}: {e}")


def _load_run_snapshot(run_id: int) -> Optional[str]:
    """Return the HTML snapshot persisted for a run, or None if there isn't one
    (older runs) or it can't be read. Callers fall back to the S3 archive.
    """
    try:
        with get_session() as session:
            row = (
                session.query(MentionRunSnapshot)
                .filter(MentionRunSnapshot.run_id == run_id)
                .first()
            )
            if row is None or not row.html_gz:
                return None
            return gzip.decompress(row.html_gz).decode("utf-8", errors="ignore")
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[mentions] snapshot load failed run={run_id}: {e}")
        return None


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
        "mentions_found": debug.get("mentions_found"),
        "segments_out": debug.get("segments_out"),
        "error": debug.get("error"),
    }


# ── endpoints ─────────────────────────────────────────────────────────────────


class ExtractRequest(BaseModel):
    url: str
    use_llm: bool = True
    force_live: bool = False
    model: Optional[str] = None


# ── pre-extraction status heal (301/404 self-heal) ──────────────────────────
#
# The mentions inventory is scoped off content_pages, filtered by
# apply_not_excluded (which drops rows whose status_code is a redirect/gone).
# But content_pages.status_code is only as fresh as the last Airtable crawl:
# when Forbes moves a URL (e.g. /credit-cards/ → /financial-services/) the row
# still reads 200/NULL, slips through the exclusion filter, and then fails at
# fetch time as a 301/404 — polluting the "failed" bucket and re-entering every
# "catalogue remaining" batch. That is exactly the friction being fixed here.
#
# So before extracting we run the FREE forbes_status_check (zero ScrapingBee
# credits) and act on what the live web says NOW:
#   • 2xx  → refresh the stored status to 200 and extract as normal.
#   • 3xx  → follow the redirect chain to its destination; persist the source's
#            real status + canonical; if the destination is a live 200 that we
#            don't yet catalogue, INSERT it into content_pages so it enters the
#            inventory (Airtable sync is upsert-only, so this is safe); SKIP the
#            source (no MentionRun written — it can't be catalogued at that URL).
#   • 404/410 (or other 4xx except 403) → persist the dead status and SKIP.
#   • 403 / 0 (network) / 5xx → transient or anti-bot; fall through to the
#            normal extraction path, which has its own fetch resilience.
# Skipped URLs get their content_pages.status_code updated, so the exclusion
# filter drops them from scope on the next pass — the set self-heals.

_REDIRECT_CODES = frozenset({301, 302, 303, 307, 308})
_MAX_REDIRECT_HOPS = 5


def _url_key(u: str) -> str:
    return (u or "").rstrip("/")


def _consent_target(u: str) -> Optional[str]:
    """Forbes fronts every page with a cookie-consent gateway
    (``/consent/ketch/?toURL=<real page>``). Our internal status-checker has no
    consent cookie, so live pages redirect (302) to this gate and the gate URL
    itself returns 200 — checking it naively would mistake the gate for the
    page. If ``u`` is a consent-gate URL, return the wrapped ``toURL`` (the real
    destination); else None."""
    try:
        p = urlparse(u)
        if "forbes.com" in p.netloc and p.path.startswith("/consent"):
            qs = parse_qs(p.query)
            to = qs.get("toURL") or qs.get("tourl")
            if to:
                return unquote(to[0])
    except Exception:  # noqa: BLE001
        pass
    return None


def _is_dead_target(u: str) -> bool:
    """A consent gate whose toURL points at Forbes' 404 template
    (``/fdc/404-home.html``) means the requested page is genuinely gone."""
    s = u or ""
    return "/fdc/404" in s or "404-home" in s


async def _resolve_redirect_chain(
    source_url: str, first_location: str,
) -> tuple[Optional[str], Optional[int]]:
    """Follow a redirect chain from ``source_url`` (whose first hop pointed at
    ``first_location``) to its final destination, transparently unwrapping the
    Forbes cookie-consent gateway.

    Returns (final_url, final_status):
      * (dest, 200)  — dest is live (reached directly, or the consent gate wraps
                       exactly this page, meaning it's live behind the cookie wall)
      * (dest, 404)  — the chain resolves to Forbes' 404 template
      * (dest, None) — chain looped or exceeded the hop cap without resolving
    Locations may be relative, so each hop is urljoin'd against the current URL.
    """
    dest = urljoin(source_url, first_location)
    seen = {_url_key(source_url)}
    for _ in range(_MAX_REDIRECT_HOPS):
        # If we're pointed at the consent gateway, unwrap to the real target.
        target = _consent_target(dest)
        if target is not None:
            if _is_dead_target(target):
                return dest, 404
            dest = target
        if _url_key(dest) in seen:
            # Looped back to a page we already passed through — it's the live
            # destination (the consent gate merely guards it).
            return dest, 200
        seen.add(_url_key(dest))
        status, location = await forbes_status_check(dest)
        if status in _REDIRECT_CODES and location:
            ct = _consent_target(location)
            if ct is not None:
                if _is_dead_target(ct):
                    return dest, 404
                if _url_key(ct) == _url_key(dest):
                    # Consent gate wraps this very page → it's live.
                    return dest, 200
                dest = ct
                continue
            dest = urljoin(dest, location)
            continue
        return dest, status
    return dest, None  # too many hops


def _insert_destination_if_missing(dest_url: str, status_code: int) -> bool:
    """Insert a redirect destination into content_pages if it isn't already
    there. Returns True if a row was inserted.

    Only called for live (2xx) destinations. Mirrors the Airtable sync insert
    shape (page_id from canonical, status_code, catalogued=0, count defaults) so
    the new row is indistinguishable from a synced one and is immediately
    eligible for cataloguing. Safe because Airtable sync is upsert-only and
    never deletes rows it didn't create.
    """
    norm = normalize_url(dest_url)
    if not norm:
        return False
    try:
        with get_session() as session:
            existing = session.execute(
                select(ContentPage.id).where(ContentPage.url == norm).limit(1)
            ).scalar_one_or_none()
            if existing is not None:
                return False
            session.add(ContentPage(
                page_id=page_id_from_canonical(norm),
                url=norm,
                canonical_url=norm,
                status_code=int(status_code),
                catalogued=0,
                first_seen=date.today(),
                last_seen=date.today(),
                fpo_count=0,
                product_card_count=0,
                carousel_card_count=0,
                has_promotions=False,
                excluded=False,
            ))
            session.commit()
            logger.info(f"[mentions:heal] inserted redirect destination {norm} (status={status_code})")
            return True
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[mentions:heal] could not insert destination {dest_url}: {e}")
        return False


async def heal_url_status(url: str) -> Dict[str, Any]:
    """Live status pre-check + self-heal for one URL, run before extraction.

    Returns a dict:
      action        : "extract" (proceed) | "skip" (don't catalogue this URL)
      reason        : "live" | "redirected" | "dead" | "unreachable"
      status        : first-hop HTTP status from forbes_status_check (0 = network fail)
      final_url     : redirect destination (redirects only), else None
      final_status  : destination's HTTP status (redirects only), else None
      dest_inserted : True if a new content_pages row was created for the dest
      note          : short human string for the batch item / logs
    """
    status, location = await forbes_status_check(url)

    # 2xx — live. Refresh stored status (self-heals a stale non-200) and extract.
    if 200 <= status < 300:
        _persist_page_http_status(url, status)
        return {"action": "extract", "reason": "live", "status": status,
                "final_url": None, "final_status": None, "dest_inserted": False,
                "note": f"live {status}"}

    # 3xx — follow to destination, persist, maybe seed the inventory, then skip.
    if status in _REDIRECT_CODES and location:
        final_url, final_status = await _resolve_redirect_chain(url, location)
        _persist_page_http_status(url, status, canonical_url=final_url)
        dest_inserted = False
        if final_status is not None and 200 <= final_status < 300 and final_url:
            dest_inserted = _insert_destination_if_missing(final_url, final_status)
        note = f"{status} → {final_url or '?'}"
        if final_status:
            note += f" ({final_status})"
        if dest_inserted:
            note += " [added to inventory]"
        return {"action": "skip", "reason": "redirected", "status": status,
                "final_url": final_url, "final_status": final_status,
                "dest_inserted": dest_inserted, "note": note}

    # 4xx (except 403) — gone. Persist the dead status and skip.
    if 400 <= status < 500 and status != 403:
        _persist_page_http_status(url, status)
        return {"action": "skip", "reason": "dead", "status": status,
                "final_url": None, "final_status": None, "dest_inserted": False,
                "note": f"dead {status}"}

    # 403 (anti-bot), 0 (network error), 5xx (transient) — don't trust as
    # durable; fall through to the normal extraction path.
    reason = "unreachable" if status == 0 else "live"
    return {"action": "extract", "reason": reason, "status": status,
            "final_url": None, "final_status": None, "dest_inserted": False,
            "note": f"status {status}"}


async def extract_and_persist(
    url: str,
    *,
    use_llm: bool = True,
    force_live: bool = False,
    model: Optional[str] = None,
    heal: bool = True,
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

    When ``heal`` (default), a free live status pre-check runs first. If the URL
    now redirects or is gone, we self-heal the inventory (persist status, seed
    the redirect destination) and return a ``status='skipped'`` result WITHOUT
    writing a MentionRun — the page can't be catalogued at that URL and a run
    row would just re-classify it as "failed" forever. The exclusion filter
    drops it from scope next pass. Callers distinguish this via ``status``.
    """
    if heal:
        outcome = await heal_url_status(url)
        if outcome["action"] == "skip":
            logger.info("[mentions] skip {} — {}", url, outcome["note"])
            return {
                "id": None,
                "url": url,
                "status": "skipped",
                "skip_reason": outcome["reason"],
                "heal": outcome,
                "error": outcome["note"],
                "mention_count": 0,
                "mentions": [],
                "brands": [],
                "debug": {"heal": outcome},
            }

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

    # The LLM is now the SOLE detector — a run whose LLM call FAILED found
    # nothing, so it is not a clean success no matter how few/many rows landed.
    # Persisting it as "complete" would (a) hide the failure and (b) supersede a
    # prior good run with an empty one. Downgrade to failed so the batch reports
    # it honestly and retries, and the latest COMPLETE run (what snapshots + the
    # UI read) stays the last good one.
    if result["status"] == "complete" and debug.get("llm_error"):
        result["status"] = "failed"
        result["error"] = f"LLM detection failed ({debug['llm_error']}) — not persisted as complete"
        debug["error"] = result["error"]
        debug["llm_failed"] = True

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
        run_id = run.id
        summary = _run_summary(run, _occurrence_total(debug, len(mentions)))

    # Persist the fetched HTML so the highlight/audit view renders the EXACT
    # bytes this run catalogued, without a second request-time S3 read (which
    # 502'd on staging when the serving task role couldn't read prod-fa-crawler).
    # After the run has committed and outside its session — a snapshot hiccup
    # must never roll back a good run.
    if result["status"] == "complete":
        _persist_run_snapshot(run_id, result.get("html") or "", result.get("resolved_url"))

    return {
        **summary,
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

# ── durable batch manifest (progress survives a backend reload/restart) ──────
#
# _BATCHES is in-memory, so `uvicorn --reload` (fires on every code save during
# local dev) wipes it AND kills the in-flight extraction task — and the polling
# frontend's GET /batch/{id} then 404s, so "the progress tracker is just gone".
# The completed WORK survives as MentionRun rows; only the live view dies.
#
# So at batch start we drop a tiny manifest (id -> urls + params) to a temp
# file. If GET /batch/{id} misses the in-memory dict, we rebuild the progress
# view from that manifest + the durable MentionRun rows, and (if any URLs are
# still outstanding) reschedule just those — the tracker reappears with real
# numbers and the run continues instead of the user having to re-trigger.
# Temp-file scope is deliberate: it survives --reload (same machine) which is
# the actual dev pain; a full container redeploy loses it, which is fine because
# re-triggering already skips completed URLs.
_MANIFEST_DIR = os.path.join(tempfile.gettempdir(), "sem_mentions_batches")
_MANIFEST_KEEP = 50


def _manifest_path(batch_id: str) -> str:
    return os.path.join(_MANIFEST_DIR, f"{batch_id}.json")


def _write_manifest(batch: Dict[str, Any]) -> None:
    """Persist the immutable batch definition (urls + params). Best-effort."""
    try:
        os.makedirs(_MANIFEST_DIR, exist_ok=True)
        with open(_manifest_path(batch["id"]), "w", encoding="utf-8") as f:
            json.dump({
                "id": batch["id"],
                "urls": [it["url"] for it in batch["items"]],
                "concurrency": batch["concurrency"],
                "skipped_complete": batch["skipped_complete"],
                "started_at": batch["started_at"],
                "use_llm": batch["_use_llm"],
                "force_live": batch["_force_live"],
                "model": batch["_model"],
            }, f)
        # Prune oldest manifests so the temp dir can't grow without bound.
        files = sorted(
            (os.path.join(_MANIFEST_DIR, n) for n in os.listdir(_MANIFEST_DIR)
             if n.endswith(".json")),
            key=os.path.getmtime,
        )
        for stale in files[:-_MANIFEST_KEEP]:
            try:
                os.remove(stale)
            except OSError:
                pass
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[mentions] could not write batch manifest {batch.get('id')}: {e}")


def _rebuild_batch_from_manifest(batch_id: str) -> Optional[Dict[str, Any]]:
    """Reconstruct a batch dict from its manifest + the durable MentionRun rows.

    Returns the batch dict (also registered nowhere here — caller inserts it),
    or None if there's no manifest for this id. Per URL: latest run complete ->
    done; latest run failed -> failed; no run -> pending (re-runnable). Heal
    "skipped" URLs write no run, so they reconstruct as pending and get a cheap
    re-heal on resume — correct, just not free."""
    path = _manifest_path(batch_id)
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            man = json.load(f)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[mentions] unreadable manifest {batch_id}: {e}")
        return None

    urls: List[str] = man.get("urls") or []
    # Match runs by trailing-slash-normalised key (runs store the URL as passed).
    variants: set = set()
    for u in urls:
        k = (u or "").rstrip("/")
        variants.update({u, k, k + "/"})
    latest: Dict[str, MentionRun] = {}
    if variants:
        with get_session() as session:
            for run in (
                session.query(MentionRun)
                .filter(MentionRun.url.in_(list(variants)))
                .order_by(MentionRun.created_at)
                .all()
            ):
                latest[(run.url or "").rstrip("/")] = run  # ascending → last wins

    items: List[Dict[str, Any]] = []
    ok = fail = 0
    for u in urls:
        run = latest.get((u or "").rstrip("/"))
        if run is None:
            items.append({"url": u, "state": "pending", "run_id": None,
                          "mention_count": None, "error": None, "secs": None,
                          "skip_reason": None})
        elif run.status == "complete":
            ok += 1
            items.append({"url": u, "state": "done", "run_id": run.id,
                          "mention_count": _occurrence_total(run.debug, 0) or None,
                          "error": None, "secs": None, "skip_reason": None})
        else:
            fail += 1
            items.append({"url": u, "state": "failed", "run_id": run.id,
                          "mention_count": None,
                          "error": (run.debug or {}).get("error"),
                          "secs": None, "skip_reason": None})

    has_pending = any(it["state"] == "pending" for it in items)
    return {
        "id": batch_id,
        "status": "running" if has_pending else "complete",
        "total": len(urls),
        "done": ok + fail,
        "ok": ok,
        "fail": fail,
        "skipped": 0,
        "skipped_complete": man.get("skipped_complete", 0),
        "concurrency": man.get("concurrency", 8),
        "started_at": man.get("started_at"),
        "finished_at": None if has_pending else datetime.utcnow().isoformat(),
        "items": items,
        "_use_llm": man.get("use_llm", True),
        "_force_live": man.get("force_live", False),
        "_model": man.get("model"),
        "_resumed": True,
    }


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
        # On a post-reload resume the batch is rebuilt with some items already
        # terminal (done/failed/skipped from durable runs); only re-run pending.
        if item.get("state") in ("done", "failed", "skipped"):
            return
        async with _mentions_proc_sem:
            async with inner_sem:
                item["state"] = "running"
                t0 = datetime.utcnow()
                bucket = "fail"  # which counter to bump: ok | fail | skipped
                try:
                    res = await extract_and_persist(
                        item["url"], use_llm=use_llm, force_live=force_live, model=model,
                    )
                    status = res.get("status") or "failed"
                    item["run_id"] = res.get("id")
                    item["mention_count"] = res.get("mention_count")
                    item["error"] = res.get("error")
                    if status == "complete":
                        item["state"] = "done"
                        bucket = "ok"
                    elif status == "skipped":
                        # Redirect/dead URL — self-healed, not a real failure.
                        item["state"] = "skipped"
                        item["skip_reason"] = res.get("skip_reason")
                        bucket = "skipped"
                    else:
                        item["state"] = "failed"
                except Exception as e:  # noqa: BLE001
                    item["state"] = "failed"
                    item["error"] = str(e)[:300]
                item["secs"] = round((datetime.utcnow() - t0).total_seconds(), 1)
                batch["done"] += 1
                batch[bucket] += 1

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
        "skipped": batch.get("skipped", 0),  # redirect/dead URLs healed mid-batch
        "skipped_complete": batch["skipped_complete"],
        "concurrency": batch["concurrency"],
        "started_at": batch["started_at"],
        "finished_at": batch["finished_at"],
        "items": [
            {k: it.get(k) for k in
             ("url", "state", "run_id", "mention_count", "error", "secs", "skip_reason")}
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
        "skipped": 0,  # redirect/dead URLs self-healed during the run
        "skipped_complete": skipped,
        "concurrency": max(1, min(concurrency, _MENTIONS_BATCH_PROC_CAP)),
        "started_at": datetime.utcnow().isoformat(),
        "finished_at": datetime.utcnow().isoformat() if not cleaned else None,
        "items": [
            {"url": u, "state": "pending", "run_id": None,
             "mention_count": None, "error": None, "secs": None, "skip_reason": None}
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
        _write_manifest(batch)  # durable so progress survives a backend reload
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
async def batch_status(batch_id: str) -> Dict[str, Any]:
    batch = _BATCHES.get(batch_id)
    if batch:
        return _batch_progress(batch)

    # Miss = the backend reloaded/restarted and wiped the in-memory batch (the
    # classic "progress tracker vanished on refresh"). Rebuild it from the
    # durable manifest + MentionRun rows, register it so subsequent polls are
    # cheap in-memory hits, and if any URLs are still outstanding, reschedule
    # just those so the run continues instead of the user re-triggering.
    with _BATCHES_LOCK:
        batch = _BATCHES.get(batch_id)  # re-check under lock (avoid double-resume)
        if batch is None:
            rebuilt = _rebuild_batch_from_manifest(batch_id)
            if rebuilt is None:
                raise HTTPException(status_code=404, detail="unknown or expired batch id")
            _BATCHES[batch_id] = rebuilt
            batch = rebuilt
            if batch["status"] == "running":
                pending = sum(1 for it in batch["items"] if it["state"] == "pending")
                asyncio.create_task(_run_mentions_batch(batch_id))
                logger.info(
                    f"[mentions] resumed batch {batch_id} after reload; "
                    f"pending={pending} done={batch['done']}"
                )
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
    # Whether to re-fetch pages live via ScrapingBee. Default None preserves the
    # historical behaviour (mode='all' went live). Set force_live=False on an
    # 'all' re-catalogue to re-run extraction against the EXISTING S3 archive
    # instead: zero ScrapingBee credits and byte-identical to what the highlight
    # view audits. This is the right choice when the re-run is driven by an
    # extraction-logic fix (e.g. mark-tolerant matching) rather than stale content.
    force_live: Optional[bool] = None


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

    force_live = body.force_live if body.force_live is not None else (mode == "all")
    progress = _start_batch(
        urls,
        concurrency=body.concurrency,
        use_llm=body.use_llm,
        force_live=force_live,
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
    status: Optional[str] = Query(
        None, description="filter to one coverage status: catalogued | failed | untried"
    ),
) -> Dict[str, Any]:
    """Per-page rows for one sub-section, each tagged with its mentions status
    and latest run id — powers the dashboard drill-down.

    With no vertical/page_type/subfolder scope this returns every page in the
    region, so ``status=failed`` yields a region-wide list of failed URLs — the
    fast "show me everything that's broken" view the dashboard toolbar uses."""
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
                LR.debug.label("latest_debug"),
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

    status_filter = (status or "").strip().lower() or None
    pages: List[Dict[str, Any]] = []
    counts = {"catalogued": 0, "failed": 0, "untried": 0}
    for r in rows:
        if r.complete_run_id is not None:
            page_status = "catalogued"
        elif r.latest_run_id is not None:
            page_status = "failed"
        else:
            page_status = "untried"
        counts[page_status] += 1
        if status_filter is not None and page_status != status_filter:
            continue
        # Surface the failure reason inline so the dashboard can show it without a
        # second round-trip per row (the latest run's debug.error).
        error = None
        if page_status == "failed":
            dbg = r.latest_debug if isinstance(r.latest_debug, dict) else {}
            error = dbg.get("error") or dbg.get("llm_error")
        pages.append({
            "page_id": r.page_id,
            "url": r.url,
            "vertical": r.vertical,
            "page_type": r.page_type,
            "primary_category": r.primary_category,
            "status": page_status,
            "error": error,
            "run_id": r.complete_run_id or r.latest_run_id,
            "latest_run_id": r.latest_run_id,
        })
    pages.sort(key=lambda p: (p["status"] != "untried", p["url"]))
    return {
        "region": region,
        "vertical": vertical,
        "page_type": page_type,
        "subfolder": subfolder,
        "status": status_filter,
        "counts": counts,
        "pages": pages,
    }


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


# ── catalogue review ─────────────────────────────────────────────────────────
# Reviewing 2,107 brand names and 5,192 product names as one flat list is
# hopeless. Measured against the corpus, the review job is really three jobs
# with different answers, so the endpoint exposes them as separate scopes:
#
#   duplicates — the SAME thing spelled two ways ("Bank of America" /
#                "Bank Of America", "Air France-KLM" / "Air France / KLM").
#                58 brand clusters, 353 product clusters. Mechanical: pick a
#                canonical. No judgement needed.
#   singletons — names appearing on exactly ONE page. 62% of brands, 68% of
#                products. This is where the junk lives ("Mobile banking",
#                "Congress", "Allegiantair.com") mixed with genuine one-offs.
#                Needs human judgement, and it is the only scope that does.
#   all        — everything, frequency-ordered. Sanity-checking the head.

_MARKS_STRIP_RE = re.compile(r"[®™℠*^†‡]")
_APOSTROPHE_RE = re.compile(r"[’'`]")
_SEPARATOR_RE = re.compile(r"[/\-&+]")
_NON_KEY_RE = re.compile(r"[^a-z0-9 ]+")
_WS_RE = re.compile(r"\s+")


def _cluster_key(name: str) -> str:
    """Key that collapses spelling variants of one name but NOT distinct names.

    Deliberately preserves a TRAILING '+': Disney/Disney+, ESPN/ESPN+,
    CLEAR/CLEAR+ and LifeMiles/LifeMiles+ are different products, and an
    earlier version of this normaliser merged them — a false "duplicate" is
    worse than a missed one because it invites a bad merge.

    Everything else that only ever varies decoratively is flattened: case,
    trademark marks, apostrophes ("Dunkin'" / "Dunkin’" / "Dunkin"), and
    inter-word separators ("Air France-KLM" / "Air France / KLM" /
    "Air France KLM"; "Fine Hotels + Resorts" / "Fine Hotels & Resorts").
    """
    s = _MARKS_STRIP_RE.sub("", name or "").strip()
    trailing_plus = s.endswith("+")
    s = _APOSTROPHE_RE.sub("", s)
    s = _SEPARATOR_RE.sub(" ", s)
    s = _NON_KEY_RE.sub(" ", s.lower())
    s = _WS_RE.sub(" ", s).strip()
    return f"{s}+" if trailing_plus else s


@router.get("/catalogue")
def review_catalogue(
    kind: str = Query("brand", pattern="^(brand|product)$"),
    scope: str = Query("all", pattern="^(all|singletons|duplicates)$"),
    q: Optional[str] = Query(None),
    sort: str = Query("mentions", pattern="^(mentions|pages|name)$"),
    limit: int = Query(default=200, ge=1, le=2000),
    offset: int = Query(default=0, ge=0),
) -> Dict[str, Any]:
    """Distinct brand/product names in the mentions corpus, with the evidence
    needed to judge each one: how often it was seen, on how many pages, and a
    real snippet + page to click through to.

    Counts are over mention ROWS (catalogued editorial contexts), not
    occurrences — this view is for auditing the name list itself, so what
    matters is how many times the extractor asserted the name.
    """
    ensure_mention_tables()
    col = Mention.brand_name if kind == "brand" else Mention.product_name

    with get_session() as session:
        # MySQL's default collation is case-INSENSITIVE, so a plain GROUP BY
        # silently folds 'Bilt'/'BILT' and 'Bank of America'/'Bank Of America'
        # into one arbitrarily-spelled row — hiding 41 brand names and 3 of
        # every 4 duplicate clusters from the very person trying to review
        # them. Group on the binary collation so casing variants stay visible.
        name_col = col
        if session.bind is not None and session.bind.dialect.name == "mysql":
            name_col = collate(col, "utf8mb4_bin")

        agg = (
            session.query(
                name_col.label("name"),
                func.count(Mention.id).label("mentions"),
                func.count(func.distinct(Mention.run_id)).label("pages"),
                func.min(Mention.id).label("sample_id"),
            )
            .filter(col.isnot(None), col != "")
            .group_by(name_col)
            .all()
        )
        if not agg:
            return {"kind": kind, "scope": scope, "total": 0, "totals": {}, "items": []}

        # Cluster in Python: the key needs the trailing-'+' rule above, which
        # is not expressible in portable SQL.
        clusters: Dict[str, List[Any]] = {}
        for row in agg:
            clusters.setdefault(_cluster_key(row.name), []).append(row)

        totals = {
            "distinct": len(agg),
            "singletons": sum(1 for r in agg if r.pages == 1),
            "duplicate_clusters": sum(1 for v in clusters.values() if len(v) > 1),
            "duplicate_names": sum(len(v) for v in clusters.values() if len(v) > 1),
        }

        rows = list(agg)
        if scope == "singletons":
            rows = [r for r in rows if r.pages == 1]
        elif scope == "duplicates":
            rows = [r for r in rows if len(clusters[_cluster_key(r.name)]) > 1]
        if q:
            needle = q.strip().lower()
            rows = [r for r in rows if needle in (r.name or "").lower()]

        if sort == "name":
            rows.sort(key=lambda r: (r.name or "").lower())
        elif sort == "pages":
            rows.sort(key=lambda r: (-r.pages, -r.mentions, (r.name or "").lower()))
        else:
            rows.sort(key=lambda r: (-r.mentions, (r.name or "").lower()))
        # Duplicates are only reviewable side by side, so keep a cluster intact
        # and order clusters by their combined weight.
        if scope == "duplicates":
            rows.sort(key=lambda r: (
                _cluster_key(r.name),
            ))
            rows.sort(key=lambda r: -sum(
                x.mentions for x in clusters[_cluster_key(r.name)]
            ))

        total = len(rows)
        page_rows = rows[offset : offset + limit]

        # One round trip for the evidence of just the page we return.
        sample_ids = [r.sample_id for r in page_rows]
        samples: Dict[int, Any] = {}
        if sample_ids:
            for m, run_url in (
                session.query(Mention, MentionRun.url)
                .join(MentionRun, MentionRun.id == Mention.run_id)
                .filter(Mention.id.in_(sample_ids))
                .all()
            ):
                samples[m.id] = {
                    "snippet": m.snippet,
                    "surface_text": m.surface_text,
                    "run_id": m.run_id,
                    "url": run_url,
                    "brand_name": m.brand_name,
                }

        items = []
        for r in page_rows:
            key = _cluster_key(r.name)
            siblings = clusters[key]
            s = samples.get(r.sample_id) or {}
            items.append({
                "name": r.name,
                "mentions": int(r.mentions),
                "pages": int(r.pages),
                "cluster_key": key,
                "cluster_size": len(siblings),
                "cluster_variants": (
                    sorted(
                        ({"name": x.name, "mentions": int(x.mentions),
                          "pages": int(x.pages)} for x in siblings),
                        key=lambda d: -d["mentions"],
                    )
                    if len(siblings) > 1 else []
                ),
                "sample_surface": s.get("surface_text"),
                "sample_snippet": s.get("snippet"),
                "sample_run_id": s.get("run_id"),
                "sample_url": s.get("url"),
                # For products, which brand the extractor filed it under.
                "brand_name": s.get("brand_name") if kind == "product" else None,
            })

    return {
        "kind": kind,
        "scope": scope,
        "sort": sort,
        "q": q,
        "total": total,
        "totals": totals,
        "limit": limit,
        "offset": offset,
        "items": items,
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

    # HTML source, in preference order:
    #
    #   1. The snapshot persisted AT RUN TIME (mention_run_snapshots) — the exact
    #      bytes this run catalogued. This is the audit-faithful source and it
    #      needs no request-time S3 access, so it renders regardless of whether
    #      the SERVING task's IAM role can read prod-fa-crawler. (That gap is why
    #      the highlight view 502'd on staging while the run itself succeeded via
    #      its ScrapingBee fallback.)
    #
    #   2. Fallback for OLDER runs with no stored snapshot: the S3 archive, read
    #      the same way as before. Never a live ScrapingBee refetch — the audit
    #      view must show the captured page, not a fresh one that drifts each
    #      view. A local disk mirror covers expired local creds (ASIA* tokens);
    #      a genuine MISS still errors rather than papering over an absent page.
    snapshot_html = _load_run_snapshot(run_id)
    if snapshot_html is not None:
        s3_html = snapshot_html
    else:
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
                    f"no snapshot for this run and no S3 archive "
                    f"(archive_status={archive_status}"
                    + (f", {archive_detail}" if archive_detail else "")
                    + ") — re-catalogue the URL to store a fresh snapshot"
                ),
            )

    highlighted, n_marks = highlight_html(
        s3_html, url, mentions,
        brand_order=brand_order, blocked_phrases=blocked_phrases,
    )
    logger.info(f"[mentions] highlight run={run_id} marks={n_marks} mentions={len(mentions)}")
    return HTMLResponse(content=highlighted)
