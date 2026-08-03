import asyncio
import logging
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Body, Request, Header, Depends
from pydantic import BaseModel
from sqlalchemy import func, select

from app.crawler.scrape import fetch_html, fetch_screenshot
from app.ai.extract import extract_with_openai
from app.ai.extract_sem_deterministic import extract_sem_deterministic
import sqlalchemy as sa

from app.ai.compare_sem_engines import compare_extracts
from app.ai.process import process_url
from app.core.config import settings
from app.models.db import get_session
from app.utils.canonical import normalize_url
from app.models.tables import PageAIExtract, PageSEMInventory, PageView, SemEngineTrial
from app.utils.user_auth import extract_user_info


logger = logging.getLogger(__name__)

router = APIRouter(prefix="/ai")


@router.post("/extract")
async def ai_extract(
    url: Optional[str] = Body(default=None),
    html: Optional[str] = Body(default=None),
    engine: Optional[str] = Body(default=None),
):
    """One-off SEM extraction (no DB writes).

    engine: "llm" (default) or "deterministic" (pure-DOM, no OpenAI call,
    no screenshot — useful for previewing the deterministic categoriser).
    """
    # Live-only like the SEM cataloguer, so a preview can't disagree with
    # what the daily run will see because the archive is stale.
    live_only = bool(settings.sem_fetch_live_only)
    if not html:
        if not url:
            return {"error": "Provide url or html"}
        html_status, html, _ = await fetch_html(url, render_js=True, force_live=live_only)
        if html_status >= 400 or not html:
            html_status, html2, _ = await fetch_html(url, render_js=False, force_live=live_only)
            if html2:
                html = html2
    engine = (engine or "llm").strip().lower()
    if engine == "deterministic":
        data = await extract_sem_deterministic(url or "", html or "")
        return {
            "meta": {
                "url": url,
                "engine": "deterministic",
                "html_success": bool(html),
                "screenshot_success": False,
                "html_bytes": len(html or ""),
                "screenshot_bytes": 0,
            },
            "data": data,
        }
    screenshot = None
    if url:
        try:
            screenshot = await fetch_screenshot(url, render_js=True, force_live=live_only)
        except Exception:
            screenshot = None
    data = await extract_with_openai(url or "", html or "", screenshot)
    return {
        "meta": {
            "url": url,
            "engine": "llm",
            "html_success": bool(html),
            "screenshot_success": bool(screenshot),
            "html_bytes": len(html or ""),
            "screenshot_bytes": len(screenshot or b"") if screenshot else 0,
        },
        "data": data,
    }


@router.post("/process")
async def ai_process(
    urls: list[str] = Body(default=[]),
    engine: Optional[str] = Body(default=None),
):
    if not urls:
        return {"error": "Provide at least one URL"}
    results = []
    for u in urls:
        try:
            res = await process_url(u, engine=engine)
            results.append({"url": u, "ok": True, "result": res})
        except Exception as e:
            results.append({"url": u, "ok": False, "error": str(e)})
    return {"results": results}


class CatalogueOnDemandRequest(BaseModel):
    urls: list[str] = []
    force: bool = False
    # Extraction engine: "llm" | "deterministic" | "auto" (None = env default)
    engine: Optional[str] = None
    # Optional metadata to set for catalogued pages (fill manually; no Airtable lookup)
    airtable_id: Optional[str] = None
    page_status: Optional[str] = None
    vertical: Optional[str] = None
    primary_category: Optional[str] = None
    channel: Optional[str] = None
    team: Optional[str] = None
    brand: Optional[str] = None


def _apply_on_demand_metadata(url: str, metadata: dict) -> None:
    """Update pages_sem_inventory with provided metadata for the given URL."""
    if not metadata:
        return
    norm_url = normalize_url(url)
    url_with_slash = norm_url.rstrip("/") + "/"
    with get_session() as session:
        session.execute(
            sa.text("""
                UPDATE pages_sem_inventory
                SET airtable_id = COALESCE(:airtable_id, airtable_id),
                    page_status = COALESCE(:page_status, page_status),
                    vertical = COALESCE(:vertical, vertical),
                    primary_category = COALESCE(:primary_category, primary_category),
                    channel = COALESCE(:channel, channel),
                    team = COALESCE(:team, team),
                    brand = COALESCE(:brand, brand)
                WHERE url = :url OR url = :url_with_slash
            """),
            {
                "airtable_id": metadata.get("airtable_id"),
                "page_status": metadata.get("page_status"),
                "vertical": metadata.get("vertical"),
                "primary_category": metadata.get("primary_category"),
                "channel": metadata.get("channel"),
                "team": metadata.get("team"),
                "brand": metadata.get("brand"),
                "url": norm_url.rstrip("/"),
                "url_with_slash": url_with_slash,
            },
        )
        session.commit()


@router.post("/catalogue/on-demand")
async def catalogue_on_demand(body: CatalogueOnDemandRequest):
    """
    On-demand catalogue run for the given URLs.

    - **urls**: List of URLs to catalogue (e.g. ["https://example.com/page1", ...])
    - **force**: If true, recatalogue even if the URL is already catalogued. If false, skip URLs already in the database.
    - **engine**: "llm" (OpenAI, default), "deterministic" (pure-DOM, no OpenAI/screenshot), or "auto" (deterministic first, LLM fallback when zero listings). Omit to use the SEM_EXTRACT_ENGINE env default.
    - **airtable_id**, **page_status**, **vertical**, **primary_category**, **channel**, **team**, **brand**: Optional metadata to set for catalogued pages. Fill these manually; no Airtable lookup is performed.

    Processes each URL through the full pipeline: fetch HTML, screenshot, LLM extraction, save to DB.
    Returns per-URL results with status and page_id when successful.

    Example request:
    ```json
    {
      "urls": ["https://www.forbes.com/health/l/best-anti-aging-treatments/"],
      "force": true,
      "airtable_id": "recXXX",
      "page_status": "Active",
      "vertical": "Health",
      "primary_category": "Best Anti-Aging Treatments"
    }
    ```
    """
    urls = [u.strip() for u in (body.urls or []) if isinstance(u, str) and u.strip()]
    if not urls:
        return {"error": "Provide at least one URL", "results": []}

    metadata = {}
    if body.airtable_id is not None:
        metadata["airtable_id"] = body.airtable_id
    if body.page_status is not None:
        metadata["page_status"] = body.page_status
    if body.vertical is not None:
        metadata["vertical"] = body.vertical
    if body.primary_category is not None:
        metadata["primary_category"] = body.primary_category
    if body.channel is not None:
        metadata["channel"] = body.channel
    if body.team is not None:
        metadata["team"] = body.team
    if body.brand is not None:
        metadata["brand"] = body.brand

    results = []
    for u in urls:
        try:
            res = await process_url(u, skip_if_exists=not body.force, engine=body.engine)
            if metadata:
                _apply_on_demand_metadata(u, metadata)
            results.append({
                "url": u,
                "ok": True,
                "result": res,
                "page_id": res.get("page_id"),
                "status": res.get("status"),
                "skipped": res.get("skipped", False),
            })
        except Exception as e:
            results.append({"url": u, "ok": False, "error": str(e)})
    return {
        "total": len(results),
        "success": sum(1 for r in results if r.get("ok")),
        "failed": sum(1 for r in results if not r.get("ok")),
        "results": results,
    }


@router.get("/extracts/{page_id}/history")
async def list_extract_history(page_id: str):
    """List every historical AI extract for a page_id, newest first.

    Used by the Page Details UI to populate a date dropdown so users can
    navigate to older snapshots of the same page (e.g. to find when a brand
    was first added or removed from brand_list).
    """
    with get_session() as session:
        from app.models.tables import PageSEMInventory  # noqa: WPS433
        inventory = (
            session.execute(
                select(PageSEMInventory)
                .where(PageSEMInventory.page_id == page_id)
                .order_by(PageSEMInventory.last_seen.desc())
                .limit(1)
            ).scalars().first()
        )

        # Primary lookup: by page_id
        rows = (
            session.execute(
                select(PageAIExtract.id, PageAIExtract.created_at, PageAIExtract.url)
                .where(PageAIExtract.page_id == page_id)
                .order_by(PageAIExtract.id.desc())
            ).all()
        )

        # Fallback: lookup by URL if page_id strategy returned nothing
        # (mirrors the strategy used in get_latest_extract).
        if not rows and inventory:
            from app.utils.canonical import normalize_url  # noqa: WPS433
            normalized_url = normalize_url(inventory.url)
            rows = (
                session.execute(
                    select(PageAIExtract.id, PageAIExtract.created_at, PageAIExtract.url)
                    .where(PageAIExtract.url == normalized_url)
                    .order_by(PageAIExtract.id.desc())
                ).all()
            )
            if not rows and inventory.url != normalized_url:
                rows = (
                    session.execute(
                        select(PageAIExtract.id, PageAIExtract.created_at, PageAIExtract.url)
                        .where(PageAIExtract.url == inventory.url)
                        .order_by(PageAIExtract.id.desc())
                    ).all()
                )

        return {
            "page_id": page_id,
            "url": inventory.url if inventory else None,
            "items": [
                {"extract_id": r.id, "created_at": r.created_at, "url": r.url}
                for r in rows
            ],
        }


@router.get("/extracts/{page_id}")
async def get_latest_extract(
    page_id: str,
    request: Request,
    extract_id: int | None = None,
    authorization: str | None = Header(None),
    user_info: dict = Depends(extract_user_info)
):
    """Return an AI extract for a page.

    By default returns the LATEST extract for the page_id. If extract_id is
    passed, returns that specific historical extract (still constrained to the
    given page_id for safety).
    """
    with get_session() as session:
        # First check if page exists in inventory
        from app.models.tables import PageSEMInventory
        inventory = (
            session.execute(
                select(PageSEMInventory).where(PageSEMInventory.page_id == page_id).order_by(PageSEMInventory.last_seen.desc()).limit(1)
            ).scalars().first()
        )

        if not inventory:
            return {"error": "Page not found"}

        # If a specific extract_id was requested, fetch that — but still scope to
        # the page_id we were asked about so URLs can't be guessed.
        if extract_id is not None:
            latest = (
                session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.id == extract_id)
                    .limit(1)
                ).scalars().first()
            )
            # If the requested extract's page_id doesn't match, ignore it
            # (could be a stale tab; fall through to latest).
            if latest and latest.page_id != page_id:
                latest = None
        else:
            latest = None

        # Check if it has been catalogued - Strategy 1: Look up by page_id (primary method)
        if latest is None:
            latest = (
                session.execute(
                    select(PageAIExtract).where(PageAIExtract.page_id == page_id).order_by(PageAIExtract.id.desc()).limit(1)
                ).scalars().first()
            )
        
        # Strategy 2: Fallback to URL lookup if no extract found by page_id
        # This handles cases where page_id differs between pages_sem_inventory and page_ai_extracts
        # (e.g., Airtable-synced ?check=b URLs with unified_XXXXXX page_id vs canonical hash page_id)
        if not latest:
            from app.utils.canonical import normalize_url
            normalized_url = normalize_url(inventory.url)
            # Try normalized URL first (PageAIExtract.url is always normalized)
            latest = (
                session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.url == normalized_url)
                    .order_by(PageAIExtract.id.desc())
                    .limit(1)
                ).scalars().first()
            )
            # If still not found, try original URL as fallback
            if not latest and inventory.url != normalized_url:
                latest = (
                    session.execute(
                        select(PageAIExtract)
                        .where(PageAIExtract.url == inventory.url)
                        .order_by(PageAIExtract.id.desc())
                        .limit(1)
                    ).scalars().first()
                )
        
        # Track page view with user information
        try:
            # Get user info from the dependency
            user_email = user_info.get("email")
            user_name = user_info.get("name")
            
            # Get user agent
            user_agent = request.headers.get("User-Agent")
            
            # Create page view record
            page_view = PageView(
                page_id=page_id,
                user_email=user_email,
                user_name=user_name,
                user_agent=user_agent
            )
            session.add(page_view)
            session.commit()
        except Exception as e:
            # Log error but don't fail the request if tracking fails
            import logging
            logger = logging.getLogger(__name__)
            logger.warning(f"Failed to track page view for {page_id}: {e}")
            session.rollback()
        
        
        # Strategy 2: Fallback to URL lookup if no extract found by page_id
        # This handles cases where page_id differs between pages_sem_inventory and page_ai_extracts
        # (e.g., Airtable-synced ?check=b URLs with unified_XXXXXX page_id vs canonical hash page_id)
        if not latest:
            from app.utils.canonical import normalize_url
            normalized_url = normalize_url(inventory.url)
            # Try normalized URL first (PageAIExtract.url is always normalized)
            latest = (
                session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.url == normalized_url)
                    .order_by(PageAIExtract.id.desc())
                    .limit(1)
                ).scalars().first()
            )
            # If still not found, try original URL as fallback
            if not latest and inventory.url != normalized_url:
                latest = (
                    session.execute(
                        select(PageAIExtract)
                        .where(PageAIExtract.url == inventory.url)
                        .order_by(PageAIExtract.id.desc())
                        .limit(1)
                    ).scalars().first()
                )
        
        # Track page view with user information
        try:
            # Get user info from the dependency
            user_email = user_info.get("email")
            user_name = user_info.get("name")
            
            # Get user agent
            user_agent = request.headers.get("User-Agent")
            
            # Create page view record
            page_view = PageView(
                page_id=page_id,
                user_email=user_email,
                user_name=user_name,
                user_agent=user_agent
            )
            session.add(page_view)
            session.commit()
        except Exception as e:
            # Log error but don't fail the request if tracking fails
            import logging
            logger = logging.getLogger(__name__)
            logger.warning(f"Failed to track page view for {page_id}: {e}")
            session.rollback()
        
        if not latest:
            return {
                "error": "not_catalogued",
                "message": "This page exists but has not been catalogued yet",
                "page_id": page_id,
                "url": inventory.url,
                "catalogued": inventory.catalogued,
                "page_status": inventory.page_status,
                "last_seen": inventory.last_seen.isoformat() if inventory.last_seen else None,
            }
        
        return {
            "page_id": latest.page_id,
            "extract_id": latest.id,
            "url": latest.url,
            "created_at": latest.created_at,
            "html_bytes": latest.html_bytes,
            "screenshot_bytes": latest.screenshot_bytes,
            "fetch_source": latest.fetch_source,
            "data": latest.data,
            "last_seen": inventory.last_seen.isoformat() if inventory and inventory.last_seen else None,
        }


@router.get("/extracts/{page_id}/views")
async def get_page_views(
    page_id: str,
    limit: int = 50,
    offset: int = 0
):
    """
    Get list of users who have viewed a specific page.
    Returns paginated list of page views with user information.
    """
    with get_session() as session:
        # Check if page exists
        from app.models.tables import PageSEMInventory
        inventory = (
            session.execute(
                select(PageSEMInventory).where(PageSEMInventory.page_id == page_id).limit(1)
            ).scalars().first()
        )
        
        if not inventory:
            return {"error": "Page not found"}
        
        # Get page views
        views_query = (
            select(PageView)
            .where(PageView.page_id == page_id)
            .order_by(PageView.viewed_at.desc())
            .limit(limit)
            .offset(offset)
        )
        
        views = session.execute(views_query).scalars().all()
        
        # Get total count
        from sqlalchemy import func
        total_query = select(func.count(PageView.id)).where(PageView.page_id == page_id)
        total = session.execute(total_query).scalar() or 0
        
        return {
            "page_id": page_id,
            "url": inventory.url,
            "views": [
                {
                    "id": view.id,
                    "user_email": view.user_email,
                    "user_name": view.user_name,
                    "viewed_at": view.viewed_at.isoformat() if view.viewed_at else None,
                }
                for view in views
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
        }


@router.get("/page-views/all")
async def get_all_page_views(
    page_id: Optional[str] = None,
    user_email: Optional[str] = None,
    limit: int = 100,
    offset: int = 0
):
    """
    Get all page views across all pages with optional filtering.
    Returns paginated list of all page views.
    """
    with get_session() as session:
        from sqlalchemy import func
        from app.models.tables import PageSEMInventory
        
        # Build query with optional filters
        views_query = select(PageView)
        
        if page_id:
            views_query = views_query.where(PageView.page_id == page_id)
        
        if user_email:
            views_query = views_query.where(PageView.user_email == user_email)
        
        # Get total count before pagination
        count_query = select(func.count(PageView.id))
        if page_id:
            count_query = count_query.where(PageView.page_id == page_id)
        if user_email:
            count_query = count_query.where(PageView.user_email == user_email)
        
        total = session.execute(count_query).scalar() or 0
        
        # Apply ordering and pagination
        views_query = views_query.order_by(PageView.viewed_at.desc()).limit(limit).offset(offset)
        views = session.execute(views_query).scalars().all()
        
        # Get page URLs for each view
        page_ids = list(set([view.page_id for view in views]))
        page_urls = {}
        
        # Handle special page_ids (like "dashboard")
        special_page_ids = {"dashboard": "Dashboard (Main Page)"}
        
        # Filter out special page_ids from database lookup
        real_page_ids = [pid for pid in page_ids if pid not in special_page_ids]
        
        if real_page_ids:
            pages_result = session.execute(
                select(PageSEMInventory.page_id, PageSEMInventory.url)
                .where(PageSEMInventory.page_id.in_(real_page_ids))
            ).all()
            page_urls = {row[0]: row[1] for row in pages_result}
        
        # Add special page URLs
        for special_id, special_url in special_page_ids.items():
            if special_id in page_ids:
                page_urls[special_id] = special_url
        
        return {
            "views": [
                {
                    "id": view.id,
                    "page_id": view.page_id,
                    "page_url": page_urls.get(view.page_id, "Unknown"),
                    "user_email": view.user_email,
                    "user_name": view.user_name,
                    "viewed_at": view.viewed_at.isoformat() if view.viewed_at else None,
                }
                for view in views
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
        }


# ---------------------------------------------------------------------------
# Engine trials: deterministic-vs-LLM comparison harness
# ---------------------------------------------------------------------------
# Flow: GET /ai/trials/sample picks a varied set of already-LLM-catalogued
# pages -> POST /ai/trials/run creates pending SemEngineTrial rows and runs
# the deterministic engine on each in a background task -> the diff
# (compare_sem_engines.compare_extracts) is stored on the row -> humans
# review + verdict in the /sem/engine-trials UI. Trials never write to
# page_ai_extracts.

_TRIAL_CONCURRENCY = 3
_VALID_VERDICTS = {"det_ok", "det_wrong", "llm_wrong", "both_wrong", "unsure"}


def _is_llm_extract(row: PageAIExtract) -> bool:
    try:
        return (row.data or {}).get("engine") != "deterministic"
    except Exception:
        return True


def _latest_llm_extract_row(session, page_id: str, url: str) -> Optional[PageAIExtract]:
    """Latest LLM-produced extract: page_id first, URL fallback (mirrors
    get_latest_extract), skipping any deterministic-engine extracts."""
    candidates = (
        session.execute(
            select(PageAIExtract)
            .where(PageAIExtract.page_id == page_id)
            .order_by(PageAIExtract.id.desc())
            .limit(10)
        ).scalars().all()
    )
    for row in candidates:
        if _is_llm_extract(row):
            return row
    if url:
        normalized = normalize_url(url)
        for u in dict.fromkeys([normalized, url]):
            candidates = (
                session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.url == u)
                    .order_by(PageAIExtract.id.desc())
                    .limit(10)
                ).scalars().all()
            )
            for row in candidates:
                if _is_llm_extract(row):
                    return row
    return None


async def _run_single_trial(trial_id: int, force_live: bool) -> None:
    with get_session() as session:
        trial = session.get(SemEngineTrial, trial_id)
        if not trial or trial.status != "pending":
            return
        page_id, url = trial.page_id, trial.url
    try:
        with get_session() as session:
            llm_row = _latest_llm_extract_row(session, page_id, url)
            llm_data = dict(llm_row.data or {}) if llm_row else None
            llm_id = llm_row.id if llm_row else None
            llm_created = llm_row.created_at if llm_row else None
        if not llm_data:
            raise RuntimeError("No LLM extract found for this page")
        status_code, html, _ = await fetch_html(url, render_js=True, force_live=force_live)
        if status_code >= 400 or not html:
            raise RuntimeError(f"HTML fetch failed (status {status_code})")
        det = await extract_sem_deterministic(url, html)
        comparison = compare_extracts(det, llm_data)
        with get_session() as session:
            trial = session.get(SemEngineTrial, trial_id)
            if not trial:
                return
            trial.status = "complete"
            trial.error = None
            trial.det_data = det
            trial.comparison = comparison
            trial.score = comparison.get("score")
            trial.llm_extract_id = llm_id
            trial.llm_extract_created_at = str(llm_created) if llm_created else None
            session.commit()
    except Exception as e:  # noqa: BLE001
        logger.exception(f"Engine trial {trial_id} failed for {url}")
        with get_session() as session:
            trial = session.get(SemEngineTrial, trial_id)
            if trial:
                trial.status = "failed"
                trial.error = str(e)[:2000]
                session.commit()


async def _run_trials_background(trial_ids: list[int], force_live: bool) -> None:
    """ONE background task fanning out internally (FastAPI runs multiple
    add_task calls sequentially, so we gather with a semaphore instead)."""
    sem = asyncio.Semaphore(_TRIAL_CONCURRENCY)

    async def one(tid: int) -> None:
        async with sem:
            try:
                await _run_single_trial(tid, force_live)
            except Exception:  # noqa: BLE001
                logger.exception(f"Engine trial {tid} crashed")

    await asyncio.gather(*(one(t) for t in trial_ids))


@router.get("/trials/sample")
async def trials_sample(per_vertical: int = 3, exclude_trialled: bool = True):
    """Suggest a varied trial sample: for each vertical, the top-session
    catalogued 200-status pages, preferring distinct template_types.
    Returns candidates only — nothing is run until POST /ai/trials/run."""
    per_vertical = max(1, min(per_vertical, 20))
    with get_session() as session:
        latest_ids = (
            select(func.max(PageSEMInventory.id))
            .group_by(PageSEMInventory.page_id)
            .scalar_subquery()
        )
        rows = session.execute(
            select(
                PageSEMInventory.page_id,
                PageSEMInventory.url,
                PageSEMInventory.vertical,
                PageSEMInventory.primary_category,
                PageSEMInventory.template_type,
                PageSEMInventory.sessions,
            )
            .where(PageSEMInventory.id.in_(latest_ids))
            .where(PageSEMInventory.catalogued == 1)
            .where(PageSEMInventory.status_code == 200)
            .order_by(func.coalesce(PageSEMInventory.sessions, 0).desc())
        ).all()
        trialled: set[str] = set()
        if exclude_trialled:
            trialled = {r[0] for r in session.execute(select(SemEngineTrial.page_id)).all()}

    by_vertical: dict[str, list] = {}
    for r in rows:
        if r.page_id in trialled:
            continue
        by_vertical.setdefault(r.vertical or "(none)", []).append(r)

    items = []
    for vertical in sorted(by_vertical):
        cands = by_vertical[vertical]
        picked: list = []
        seen_templates: set[str] = set()
        # Pass 1: distinct template_types (rows are already sessions-desc)
        for r in cands:
            if len(picked) >= per_vertical:
                break
            t = r.template_type or ""
            if t in seen_templates:
                continue
            seen_templates.add(t)
            picked.append(r)
        # Pass 2: top up with remaining highest-session pages
        if len(picked) < per_vertical:
            chosen = {r.page_id for r in picked}
            for r in cands:
                if len(picked) >= per_vertical:
                    break
                if r.page_id not in chosen:
                    picked.append(r)
        for r in picked:
            items.append({
                "page_id": r.page_id,
                "url": r.url,
                "vertical": r.vertical,
                "primary_category": r.primary_category,
                "template_type": r.template_type,
                "sessions": r.sessions,
            })
    return {"count": len(items), "items": items}


class TrialsRunRequest(BaseModel):
    page_ids: list[str] = []
    urls: list[str] = []
    # True = skip the S3 HTML archive and fetch live via ScrapingBee. Fresher
    # HTML but costs credits; archived HTML is usually close enough and the
    # LLM extract is typically older anyway.
    force_live: bool = False


@router.post("/trials/run")
async def trials_run(body: TrialsRunRequest, background_tasks: BackgroundTasks):
    """Create pending trial rows for the given pages and run the deterministic
    engine on each in the background, diffing against the latest LLM extract."""
    page_ids = [p.strip() for p in (body.page_ids or []) if isinstance(p, str) and p.strip()]
    urls = [u.strip() for u in (body.urls or []) if isinstance(u, str) and u.strip()]
    if not page_ids and not urls:
        return {"error": "Provide page_ids or urls", "created": []}

    created = []
    errors = []
    seen: set[str] = set()
    with get_session() as session:
        def _latest_inventory(where_clause):
            return (
                session.execute(
                    select(PageSEMInventory)
                    .where(where_clause)
                    .order_by(PageSEMInventory.id.desc())
                    .limit(1)
                ).scalars().first()
            )

        targets = []
        for pid in page_ids:
            inv = _latest_inventory(PageSEMInventory.page_id == pid)
            if not inv:
                errors.append({"page_id": pid, "error": "Page not found in inventory"})
                continue
            targets.append(inv)
        for u in urls:
            norm = normalize_url(u)
            variants = list(dict.fromkeys([norm, norm.rstrip("/"), norm.rstrip("/") + "/", u]))
            inv = _latest_inventory(PageSEMInventory.url.in_(variants))
            if not inv:
                errors.append({"url": u, "error": "URL not found in inventory"})
                continue
            targets.append(inv)

        for inv in targets:
            if inv.page_id in seen:
                continue
            seen.add(inv.page_id)
            trial = SemEngineTrial(
                page_id=inv.page_id,
                url=inv.url,
                vertical=inv.vertical,
                primary_category=inv.primary_category,
                template_type=inv.template_type,
                status="pending",
            )
            session.add(trial)
            session.flush()
            created.append({"trial_id": trial.id, "page_id": inv.page_id, "url": inv.url})
        session.commit()

    if created:
        background_tasks.add_task(
            _run_trials_background, [c["trial_id"] for c in created], body.force_live
        )
    return {"created": created, "errors": errors, "total": len(created)}


def _trial_summary_row(t: SemEngineTrial) -> dict:
    comp = t.comparison or {}
    return {
        "id": t.id,
        "created_at": t.created_at.isoformat() if t.created_at else None,
        "page_id": t.page_id,
        "url": t.url,
        "vertical": t.vertical,
        "primary_category": t.primary_category,
        "template_type": t.template_type,
        "status": t.status,
        "error": t.error,
        "score": t.score,
        "verdict": t.verdict,
        "verdict_by": t.verdict_by,
        "llm_extract_id": t.llm_extract_id,
        "llm_extract_created_at": t.llm_extract_created_at,
        "det_listing_count": comp.get("det_listing_count"),
        "llm_listing_count": comp.get("llm_listing_count"),
        "matched_count": comp.get("matched_count"),
        "metrics": comp.get("metrics"),
    }


@router.get("/trials")
async def list_trials(
    limit: int = 100,
    offset: int = 0,
    vertical: Optional[str] = None,
    verdict: Optional[str] = None,
    status: Optional[str] = None,
):
    limit = max(1, min(limit, 500))
    with get_session() as session:
        q = select(SemEngineTrial)
        cq = select(func.count(SemEngineTrial.id))
        if vertical:
            q = q.where(SemEngineTrial.vertical == vertical)
            cq = cq.where(SemEngineTrial.vertical == vertical)
        if verdict:
            q = q.where(SemEngineTrial.verdict == verdict)
            cq = cq.where(SemEngineTrial.verdict == verdict)
        if status:
            q = q.where(SemEngineTrial.status == status)
            cq = cq.where(SemEngineTrial.status == status)
        total = session.execute(cq).scalar() or 0
        rows = (
            session.execute(q.order_by(SemEngineTrial.id.desc()).limit(limit).offset(offset))
            .scalars().all()
        )
        # Aggregate summary over the FULL filtered set (cheap columns only)
        agg_q = select(SemEngineTrial.status, SemEngineTrial.score, SemEngineTrial.verdict)
        if vertical:
            agg_q = agg_q.where(SemEngineTrial.vertical == vertical)
        if verdict:
            agg_q = agg_q.where(SemEngineTrial.verdict == verdict)
        if status:
            agg_q = agg_q.where(SemEngineTrial.status == status)
        agg_rows = session.execute(agg_q).all()
        verticals = [
            v for (v,) in session.execute(
                select(SemEngineTrial.vertical).distinct().order_by(SemEngineTrial.vertical)
            ).all() if v
        ]

    scores = [r.score for r in agg_rows if r.score is not None]
    status_counts: dict[str, int] = {}
    verdict_counts: dict[str, int] = {}
    for r in agg_rows:
        status_counts[r.status] = status_counts.get(r.status, 0) + 1
        if r.verdict:
            verdict_counts[r.verdict] = verdict_counts.get(r.verdict, 0) + 1
    reviewed = sum(verdict_counts.values())
    summary = {
        "total": len(agg_rows),
        "status_counts": status_counts,
        "verdict_counts": verdict_counts,
        "avg_score": round(sum(scores) / len(scores), 3) if scores else None,
        "reviewed": reviewed,
        "det_ok_rate": round(verdict_counts.get("det_ok", 0) / reviewed, 3) if reviewed else None,
    }
    return {
        "total": total,
        "limit": limit,
        "offset": offset,
        "items": [_trial_summary_row(t) for t in rows],
        "summary": summary,
        "verticals": verticals,
    }


@router.get("/trials/{trial_id}")
async def get_trial(trial_id: int):
    with get_session() as session:
        trial = session.get(SemEngineTrial, trial_id)
        if not trial:
            return {"error": "Trial not found"}
        llm_data = None
        if trial.llm_extract_id:
            llm_row = session.get(PageAIExtract, trial.llm_extract_id)
            llm_data = llm_row.data if llm_row else None
        out = _trial_summary_row(trial)
        out.update({
            "det_data": trial.det_data,
            "llm_data": llm_data,
            "comparison": trial.comparison,
            "verdict_notes": trial.verdict_notes,
        })
        return out


@router.post("/trials/{trial_id}/verdict")
async def set_trial_verdict(
    trial_id: int,
    verdict: Optional[str] = Body(default=None),
    notes: Optional[str] = Body(default=None),
    user_info: dict = Depends(extract_user_info),
):
    """Record the human verdict for a trial. verdict=null clears it."""
    if verdict is not None and verdict not in _VALID_VERDICTS:
        return {"error": f"verdict must be one of {sorted(_VALID_VERDICTS)} or null"}
    with get_session() as session:
        trial = session.get(SemEngineTrial, trial_id)
        if not trial:
            return {"error": "Trial not found"}
        trial.verdict = verdict
        trial.verdict_notes = notes
        trial.verdict_by = user_info.get("email") if verdict else None
        session.commit()
        return {
            "ok": True,
            "trial_id": trial.id,
            "verdict": trial.verdict,
            "verdict_notes": trial.verdict_notes,
            "verdict_by": trial.verdict_by,
        }

