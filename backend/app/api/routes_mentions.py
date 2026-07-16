"""Editorial brand/product mentions API — discrete vertical slice.

POST /mentions-api/extract      — run one URL through the mentions pipeline, persist, return detail
GET  /mentions-api/runs         — recent run summaries
GET  /mentions-api/runs/{id}    — single run detail (mentions + brand rollup)

Kept deliberately separate from the catalogue routes; the only touch on the
existing codebase is the two include_router lines in main.py.
"""
from __future__ import annotations

import threading
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import HTMLResponse
from loguru import logger
from pydantic import BaseModel

from app.mentions.extract_mentions import extract_mentions
from app.models.db import engine, get_session
from app.models.mentions import Mention, MentionRun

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


@router.post("/extract")
async def extract(req: ExtractRequest) -> Dict[str, Any]:
    url = (req.url or "").strip()
    if not url.startswith("http"):
        raise HTTPException(status_code=400, detail="url must start with http(s)")
    ensure_mention_tables()

    with get_session() as session:
        result = await extract_mentions(
            url,
            use_llm=req.use_llm,
            force_live=req.force_live,
            model_override=req.model,
            session=session,
        )

        debug = dict(result.get("debug") or {})
        if result["status"] == "failed":
            debug["error"] = result.get("error")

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
    from app.crawler.scrape import fetch_html  # noqa: PLC0415
    from app.mentions.highlight import highlight_html  # noqa: PLC0415
    from app.mentions.lexicon import load_blocked_phrases  # noqa: PLC0415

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

    meta: Dict[str, Any] = {}
    status_code, html, resolved_url = await fetch_html(url, render_js=True, force_live=False, meta=meta)
    if status_code >= 400 or not html:
        raise HTTPException(status_code=502, detail=f"could not refetch page html (http {status_code})")

    highlighted, n_marks = highlight_html(
        html, resolved_url or url, mentions,
        brand_order=brand_order, blocked_phrases=blocked_phrases,
    )
    logger.info(f"[mentions] highlight run={run_id} marks={n_marks} mentions={len(mentions)}")
    return HTMLResponse(content=highlighted)
