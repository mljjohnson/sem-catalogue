from typing import Optional

from fastapi import APIRouter, Body, Request, Header, Depends
from pydantic import BaseModel
from sqlalchemy import select

from app.crawler.scrape import fetch_html, fetch_screenshot
from app.ai.extract import extract_with_openai
import sqlalchemy as sa

from app.ai.process import process_url
from app.models.db import get_session
from app.utils.canonical import normalize_url
from app.models.tables import PageAIExtract, PageView
from app.utils.user_auth import extract_user_info


router = APIRouter(prefix="/ai")


@router.post("/extract")
async def ai_extract(url: Optional[str] = Body(default=None), html: Optional[str] = Body(default=None)):
    if not html:
        if not url:
            return {"error": "Provide url or html"}
        html_status, html, _ = await fetch_html(url, render_js=True)
        if html_status >= 400 or not html:
            html_status, html2, _ = await fetch_html(url, render_js=False)
            if html2:
                html = html2
    screenshot = None
    if url:
        try:
            screenshot = await fetch_screenshot(url, render_js=True)
        except Exception:
            screenshot = None
    data = await extract_with_openai(url or "", html or "", screenshot)
    return {
        "meta": {
            "url": url,
            "html_success": bool(html),
            "screenshot_success": bool(screenshot),
            "html_bytes": len(html or ""),
            "screenshot_bytes": len(screenshot or b"") if screenshot else 0,
        },
        "data": data,
    }


@router.post("/process")
async def ai_process(urls: list[str] = Body(default=[])):
    if not urls:
        return {"error": "Provide at least one URL"}
    results = []
    for u in urls:
        try:
            res = await process_url(u)
            results.append({"url": u, "ok": True, "result": res})
        except Exception as e:
            results.append({"url": u, "ok": False, "error": str(e)})
    return {"results": results}


class CatalogueOnDemandRequest(BaseModel):
    urls: list[str] = []
    force: bool = False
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
            res = await process_url(u, skip_if_exists=not body.force)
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


@router.get("/extracts/{page_id}")
async def get_latest_extract(
    page_id: str,
    request: Request,
    authorization: str | None = Header(None),
    user_info: dict = Depends(extract_user_info)
):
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
        
        # Check if it has been catalogued - Strategy 1: Look up by page_id (primary method)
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
            "url": latest.url,
            "created_at": latest.created_at,
            "html_bytes": latest.html_bytes,
            "screenshot_bytes": latest.screenshot_bytes,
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


