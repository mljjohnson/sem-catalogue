from typing import List, Optional, Any
import os
import json
import urllib.request
import subprocess
from datetime import datetime

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse, JSONResponse
import io
import csv
import sqlalchemy as sa
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from app.models.db import get_session, engine
from app.models.tables import PageSEMInventory, PageView, PageAIExtract
from sqlalchemy import select
from pydantic import BaseModel

from app.services.airtable import airtable_service
from app.api.routes_ai import router as ai_router
from app.api.data_gaps import router as data_gaps_router
from app.api.task_logs import router as task_logs_router
from app.api.metrics import router as metrics_router
from app.api.routes_utils import router as utils_router
from app.services.pages import query_pages
from app.utils.user_auth import extract_user_info
from fastapi import Request, Header, Depends

from app.core.config import settings

router = APIRouter()


@router.get("/healthz")
def health() -> dict:
    return {"status": "ok"}


class AdminFilter(BaseModel):
    field: str
    op: str = "eq"  # eq, contains, lt, lte, gt, gte, in
    value: Any


class AdminOrder(BaseModel):
    field: str
    direction: str = "asc"  # asc or desc


class AdminQueryRequest(BaseModel):
    columns: Optional[List[str]] = None
    filters: Optional[List[AdminFilter]] = None
    order_by: Optional[List[AdminOrder]] = None
    limit: int = 200
    offset: int = 0


def _normalize_airtable_url(url: str) -> str:
    """
    Match the normalization logic used in scheduled_airtable_sync_optimized.normalize_url.

    - Ensures scheme (defaults to https from Airtable input)
    - For comparison, always forces 'http' scheme
    - Strips all query params except ?check=b
    - Ensures www.forbes.com prefix
    """
    if not url:
        return ""

    from urllib.parse import urlparse, urlunparse, parse_qs

    url = url.strip()
    if not url.startswith(("http://", "https://")):
        url = "https://" + url

    parsed = urlparse(url)

    query_params = parse_qs(parsed.query)
    has_check_b = "check" in query_params and query_params["check"] == ["b"]

    if has_check_b:
        new_query = "check=b"
    else:
        new_query = ""

    normalized = urlunparse(
        (
            "http",
            parsed.netloc.lower(),
            parsed.path.rstrip("/"),
            "",
            new_query,
            "",
        )
    )

    if normalized.startswith("http://forbes.com"):
        normalized = normalized.replace("http://forbes.com", "http://www.forbes.com")

    return normalized


@router.get("/v1/diag/db-dump")
def download_db_dump():
    """
    Stream a full MySQL database dump as a .sql download.

    This uses the configured MYSQL_* environment variables (or DATABASE_URL fallback)
    to build a mysqldump command and streams stdout back to the client.

    NOTE: This endpoint assumes `mysqldump` is installed in the container.
    """
    # Prefer explicit MySQL env vars so we don't have to parse DATABASE_URL
    host = settings.mysql_host or os.getenv("MYSQL_HOST")
    user = settings.mysql_user or os.getenv("MYSQL_USER")
    password = settings.mysql_password or os.getenv("MYSQL_PASSWORD")
    database = settings.mysql_database or os.getenv("MYSQL_DATABASE")
    port = settings.mysql_port or os.getenv("MYSQL_PORT") or 3306

    # If explicit MySQL pieces are missing, fall back to DATABASE_URL parsing
    if not all([host, user, password, database]) and settings.database_url:
        try:
            url = sa.engine.make_url(settings.database_url)
            host = host or url.host
            port = port or url.port or 3306
            user = user or (url.username or "")
            password = password or (url.password or "")
            database = database or (url.database or "")
        except Exception:
            # Ignore parsing errors; we'll handle missing pieces below
            pass

    if not all([host, user, password, database]):
        return JSONResponse(
            status_code=500,
            content={
                "error": "Database credentials are not fully configured for dump. "
                         "Need MYSQL_HOST, MYSQL_USER, MYSQL_PASSWORD, MYSQL_DATABASE "
                         "or a parseable DATABASE_URL.",
            },
        )

    # Build mysqldump command
    cmd = [
        "mysqldump",
        "-h",
        str(host),
        "-P",
        str(port),
        "-u",
        str(user),
        f"-p{password}",
        str(database),
    ]

    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=8192,
        )
    except FileNotFoundError:
        return JSONResponse(
            status_code=500,
            content={
                "error": "mysqldump binary not found in container PATH. "
                         "Install MySQL client tools in the ECS image."
            },
        )

    def stream():
        assert proc.stdout is not None
        for chunk in iter(lambda: proc.stdout.read(8192), b""):
            yield chunk
        # Ensure process finishes and capture any errors for logging
        stderr = proc.stderr.read().decode("utf-8") if proc.stderr else ""
        proc.wait()
        if proc.returncode != 0:
            # Yield an SQL comment with the error so user sees something meaningful
            err_msg = f"-- mysqldump failed with return code {proc.returncode}: {stderr}\n"
            yield err_msg.encode("utf-8")

    ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
    filename = f"sem_catalogue_dump_{ts}.sql"

    return StreamingResponse(
        stream(),
        media_type="application/sql",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"'
        },
    )


@router.post("/admin/query")
def admin_query(
    payload: AdminQueryRequest,
    user_info: dict = Depends(extract_user_info),
):
    """
    Read-only query endpoint for admin UI.

    - Only queries the pages_sem_inventory table
    - Validates requested columns and filters against an allowlist
    - Enforces a maximum LIMIT to avoid accidental full-table scans
    """
    if not user_info.get("authorized"):
        return JSONResponse(status_code=403, content={"error": "Forbidden"})

    max_limit = 1000
    limit = max(1, min(payload.limit, max_limit))
    offset = max(0, payload.offset or 0)

    # Whitelist of allowed columns from PageSEMInventory
    mapper = sa.inspect(PageSEMInventory)
    allowed_columns = {
        "id",
        "page_id",
        "url",
        "canonical_url",
        "status_code",
        "primary_category",
        "vertical",
        "template_type",
        "has_coupons",
        "has_promotions",
        "brand_list",
        "product_list",
        "first_seen",
        "last_seen",
        "sessions",
        "airtable_id",
        "channel",
        "team",
        "brand",
        "catalogued",
        "page_status",
    }

    def get_column(name: str):
        if name not in allowed_columns:
            raise ValueError(f"Column '{name}' is not allowed")
        return getattr(PageSEMInventory, name)

    # Determine selected columns
    if payload.columns:
        try:
            cols = [get_column(c) for c in payload.columns]
        except ValueError as e:
            return JSONResponse(status_code=400, content={"error": str(e)})
    else:
        # Default to a sensible subset
        default_cols = [
            "page_id",
            "url",
            "primary_category",
            "vertical",
            "status_code",
            "has_coupons",
            "has_promotions",
            "sessions",
            "page_status",
            "last_seen",
        ]
        cols = [get_column(c) for c in default_cols]

    # Build base query
    stmt = sa.select(*cols)

    # Apply filters
    if payload.filters:
        for f in payload.filters:
            try:
                col = get_column(f.field)
            except ValueError as e:
                return JSONResponse(status_code=400, content={"error": str(e)})

            op = (f.op or "eq").lower()
            val = f.value

            if op == "eq":
                cond = col == val
            elif op == "contains":
                # Use ILIKE for string columns, fallback to eq otherwise
                if str(col.type).lower().startswith(("varchar", "text", "string")):
                    cond = col.ilike(f"%{val}%")
                else:
                    cond = col == val
            elif op == "lt":
                cond = col < val
            elif op == "lte":
                cond = col <= val
            elif op == "gt":
                cond = col > val
            elif op == "gte":
                cond = col >= val
            elif op == "in":
                if not isinstance(val, list):
                    return JSONResponse(
                        status_code=400,
                        content={"error": f"Filter 'in' for field '{f.field}' requires a list value"},
                    )
                cond = col.in_(val)
            else:
                return JSONResponse(
                    status_code=400,
                    content={"error": f"Unsupported operator '{f.op}' for field '{f.field}'"},
                )

            stmt = stmt.where(cond)

    # Apply ordering
    if payload.order_by:
        order_clauses = []
        for o in payload.order_by:
            try:
                col = get_column(o.field)
            except ValueError as e:
                return JSONResponse(status_code=400, content={"error": str(e)})
            if (o.direction or "asc").lower() == "desc":
                order_clauses.append(col.desc())
            else:
                order_clauses.append(col.asc())
        if order_clauses:
            stmt = stmt.order_by(*order_clauses)

    # Add pagination
    stmt = stmt.limit(limit).offset(offset)

    # Total count (without limit/offset)
    count_stmt = sa.select(sa.func.count()).select_from(PageSEMInventory.__table__)

    with engine.connect() as conn:
        rows = conn.execute(stmt).all()
        total = conn.execute(count_stmt).scalar_one()

    # Serialize rows as list-of-dicts in the same column order
    col_names = [c.key for c in cols]
    data_rows = [dict(zip(col_names, row)) for row in rows]

    return {
        "columns": col_names,
        "rows": data_rows,
        "total": total,
        "limit": limit,
        "offset": offset,
    }


@router.get("/admin/airtable-missing-urls")
def admin_airtable_missing_urls(
    user_info: dict = Depends(extract_user_info),
):
    """
    Compare Airtable URLs against pages_sem_inventory and show which ones are missing.

    - Looks at both landing_page and new_cms_url (check=b variant)
    - Normalizes URLs using the same logic as the crawler
    - Returns lists of URLs that exist in Airtable but not in the SEM DB
    """
    if not user_info.get("authorized"):
        return JSONResponse(status_code=403, content={"error": "Forbidden"})

    if airtable_service is None:
        return JSONResponse(
            status_code=500,
            content={"error": "Airtable service not configured (AIRTABLE_PAT missing)"},
        )

    # Fetch Airtable records
    records = airtable_service.fetch_all_records()

    landing_norm_to_original: dict[str, str] = {}
    cms_norm_to_original: dict[str, str] = {}

    for rec in records:
        lp = rec.get("landing_page")
        if isinstance(lp, str) and lp.strip():
            n = _normalize_airtable_url(lp.strip())
            landing_norm_to_original.setdefault(n, lp.strip())

        # Only treat CMS URLs as valid when new_cms_variant flag is True,
        # mirroring scheduled_airtable_sync_optimized.py
        if rec.get("new_cms_variant", False):
            cms = rec.get("new_cms_url")
            if isinstance(cms, str) and cms.strip():
                n = _normalize_airtable_url(cms.strip())
                cms_norm_to_original.setdefault(n, cms.strip())

    # Load distinct URLs from DB
    with get_session() as session:
        db_urls = session.execute(
            select(PageSEMInventory.url).distinct()
        ).scalars().all()

    # Normalize DB URLs using the same algorithm as Airtable sync script
    db_norm_set = {_normalize_airtable_url(str(u)) for u in db_urls if u}

    missing_landing_norm = [
        n for n in landing_norm_to_original.keys() if n not in db_norm_set
    ]
    missing_cms_norm = [
        n for n in cms_norm_to_original.keys() if n not in db_norm_set
    ]

    missing_landing = [landing_norm_to_original[n] for n in missing_landing_norm]
    missing_cms = [cms_norm_to_original[n] for n in missing_cms_norm]

    return {
        "total_airtable_records": len(records),
        "airtable_landing_urls": len(landing_norm_to_original),
        "airtable_new_cms_urls": len(cms_norm_to_original),
        "db_distinct_urls": len(db_norm_set),
        "missing_landing_count": len(missing_landing),
        "missing_new_cms_count": len(missing_cms),
        "missing_landing_urls": missing_landing,
        "missing_new_cms_urls": missing_cms,
    }


def _normalize_airtable_url(url: str) -> str:
    """
    Normalize URL for comparison (same logic as scheduled_airtable_sync_optimized.py).
    Preserves ?check=b query parameter but strips all other query parameters.
    Handles URLs without scheme (e.g., from Airtable: www.forbes.com/...)
    """
    if not url:
        return ""
    
    from urllib.parse import urlparse, urlunparse, parse_qs
    
    # If URL doesn't have a scheme (https:// or http://), add https://
    url = url.strip()
    if not url.startswith(('http://', 'https://')):
        url = 'https://' + url
    
    # Parse URL
    parsed = urlparse(url)
    
    # Check if ?check=b is present
    has_check_b = False
    query_params = parse_qs(parsed.query)
    if 'check' in query_params and query_params['check'] == ['b']:
        has_check_b = True
    
    # Rebuild URL with only ?check=b if it was present
    if has_check_b:
        new_query = 'check=b'
    else:
        new_query = ''
    
    # Reconstruct URL with normalized components
    normalized = urlunparse((
        'http',  # Always use http for comparison
        parsed.netloc.lower(),
        parsed.path.rstrip('/'),
        '',  # params
        new_query,  # query (only ?check=b if present)
        ''  # fragment
    ))
    
    # Ensure www. prefix for forbes.com
    if normalized.startswith('http://forbes.com'):
        normalized = normalized.replace('http://forbes.com', 'http://www.forbes.com')
    
    return normalized


@router.get("/admin/pages-no-ai-extracts")
async def get_pages_without_ai_extracts(
    user_info: dict = Depends(extract_user_info)
):
    """
    Find all Airtable URLs that have NO AI extracts, using the same approach as the listing page.
    
    The listing page (query_pages) matches AI extracts by page_id ONLY (no URL fallback).
    This endpoint:
    1. Only checks URLs that exist in Airtable (landing_page + new_cms_url where new_cms_variant=True)
    2. Gets latest record per page_id (same as listing: catalogued=1, airtable_id IS NOT NULL, MAX(id))
    3. Filters to only pages whose URL matches an Airtable URL
    4. Checks AI extracts using page_id matching ONLY (same as listing page, no URL fallback)
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )
    
    if airtable_service is None:
        return JSONResponse(
            status_code=500,
            content={"error": "Airtable service not configured (AIRTABLE_PAT missing)"},
        )
    
    # Fetch Airtable records
    records = airtable_service.fetch_all_records()
    
    # Collect all Airtable URLs (normalized -> original mapping)
    airtable_urls_norm_to_original: dict[str, str] = {}
    
    for rec in records:
        # Always include landing_page
        lp = rec.get("landing_page")
        if isinstance(lp, str) and lp.strip():
            n = _normalize_airtable_url(lp.strip())
            airtable_urls_norm_to_original.setdefault(n, lp.strip())
        
        # Include new_cms_url only if new_cms_variant is True
        if rec.get("new_cms_variant", False):
            cms = rec.get("new_cms_url")
            if isinstance(cms, str) and cms.strip():
                n = _normalize_airtable_url(cms.strip())
                airtable_urls_norm_to_original.setdefault(n, cms.strip())
    
    with get_session() as session:
        from sqlalchemy import func
        
        # Match exactly how query_pages determines the latest URL shown in UI:
        # Get the latest catalogued record per page_id (where airtable_id IS NOT NULL)
        latest_subq = (
            select(
                PageSEMInventory.page_id,
                func.max(PageSEMInventory.id).label('max_id')
            )
            .where(PageSEMInventory.catalogued == 1)
            .where(PageSEMInventory.airtable_id.isnot(None))
            .group_by(PageSEMInventory.page_id)
            .subquery()
        )
        
        # Get all latest records (same as what UI shows)
        all_latest_records = session.execute(
            select(
                PageSEMInventory.page_id,
                PageSEMInventory.url,
                PageSEMInventory.primary_category,
                PageSEMInventory.vertical
            )
            .join(
                latest_subq,
                sa.and_(
                    PageSEMInventory.page_id == latest_subq.c.page_id,
                    PageSEMInventory.id == latest_subq.c.max_id
                )
            )
        ).all()
        
        # Filter to only pages whose URL matches an Airtable URL
        # Normalize DB URLs for comparison
        airtable_norm_set = set(airtable_urls_norm_to_original.keys())
        pages_to_check = []
        
        for row in all_latest_records:
            page_id, url, category, vertical = row
            # Normalize the DB URL using the same function as Airtable
            db_url_norm = _normalize_airtable_url(url)
            # Only include if this URL exists in Airtable
            if db_url_norm in airtable_norm_set:
                pages_to_check.append((page_id, url, category, vertical))
        
        # Check each page using the SAME approach as listing page (page_id ONLY, no URL fallback)
        pages_without_extracts = []
        pages_with_extracts = 0
        
        for page_id, url, category, vertical in pages_to_check:
            # Same as listing page: only check by page_id (no URL fallback)
            latest_extract = session.execute(
                select(PageAIExtract)
                .where(PageAIExtract.page_id == page_id)
                .order_by(PageAIExtract.id.desc())
                .limit(1)
            ).scalars().first()
            
            # If no extract found by page_id, mark as missing (same as listing page behavior)
            if not latest_extract:
                pages_without_extracts.append({
                    "page_id": page_id,
                    "url": url,
                    "primary_category": category,
                    "vertical": vertical,
                })
            else:
                pages_with_extracts += 1
        
        return {
            "total_airtable_urls": len(airtable_urls_norm_to_original),
            "total_pages_matching_airtable": len(pages_to_check),
            "pages_with_ai_extracts": pages_with_extracts,
            "pages_without_ai_extracts_count": len(pages_without_extracts),
            "pages_without_ai_extracts": pages_without_extracts,
        }


@router.get("/admin/pages-empty-brands-products")
async def get_pages_with_empty_brands_products(
    user_info: dict = Depends(extract_user_info)
):
    """
    Find all URLs where the latest record has both brand_list and product_list empty (0 brands, 0 products).
    Groups by URL (not page_id) and checks the latest record for each URL.
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )
    
    with get_session() as session:
        from sqlalchemy import func
        
        # Get the latest record for each URL (by max id per URL)
        latest_subq = (
            select(
                PageSEMInventory.url,
                func.max(PageSEMInventory.id).label('max_id')
            )
            .group_by(PageSEMInventory.url)
            .subquery()
        )
        
        # Get all latest records per URL
        all_latest = session.execute(
            select(
                PageSEMInventory.url,
                PageSEMInventory.page_id,
                PageSEMInventory.primary_category,
                PageSEMInventory.vertical,
                PageSEMInventory.brand_list,
                PageSEMInventory.product_list
            )
            .join(
                latest_subq,
                sa.and_(
                    PageSEMInventory.url == latest_subq.c.url,
                    PageSEMInventory.id == latest_subq.c.max_id
                )
            )
        ).all()
        
        # Filter for URLs where the latest record has empty brands AND empty products
        empty_both = []
        for row in all_latest:
            url, page_id, category, vertical, brand_list, product_list = row
            
            # Check if both are empty
            # brand_list and product_list are JSON columns, could be None, [], or empty list
            brands_empty = (
                brand_list is None or 
                (isinstance(brand_list, list) and len(brand_list) == 0) or
                brand_list == []
            )
            products_empty = (
                product_list is None or 
                (isinstance(product_list, list) and len(product_list) == 0) or
                product_list == []
            )
            
            if brands_empty and products_empty:
                empty_both.append({
                    "url": url,
                    "page_id": page_id,
                    "primary_category": category,
                    "vertical": vertical,
                    "brand_count": 0,
                    "product_count": 0,
                })
        
        return {
            "total_unique_urls_checked": len(all_latest),
            "urls_empty_brands_products_count": len(empty_both),
            "urls_empty_brands_products": empty_both,
        }


@router.post("/track/dashboard")
async def track_dashboard_view(
    request: Request,
    authorization: str | None = Header(None),
    user_info: dict = Depends(extract_user_info)
):
    """Track dashboard views for analytics."""
    try:
        # Get user info from the dependency
        user_email = user_info.get("email")
        user_name = user_info.get("name")
        
        # Get user agent
        user_agent = request.headers.get("User-Agent")
        
        # Create dashboard view record (using special page_id for dashboard)
        with get_session() as session:
            dashboard_view = PageView(
                page_id="dashboard",  # Special identifier for dashboard
                user_email=user_email,
                user_name=user_name,
                user_agent=user_agent
            )
            session.add(dashboard_view)
            session.commit()
        
        return {"status": "tracked"}
    except Exception as e:
        # Log error but don't fail the request if tracking fails
        import logging
        logger = logging.getLogger(__name__)
        logger.warning(f"Failed to track dashboard view: {e}")
        return {"status": "error", "message": str(e)}

# Mount AI routes
router.include_router(ai_router)
router.include_router(data_gaps_router)
router.include_router(task_logs_router)
router.include_router(metrics_router)
router.include_router(utils_router)


@router.get("/pages")
def list_pages(
    coupons: Optional[bool] = None,
    promotions: Optional[bool] = None,
    brands: Optional[List[str]] = Query(default=None),
    products: Optional[List[str]] = Query(default=None),
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    template_type: Optional[str] = None,
    status: Optional[int] = 200,
    publisher: Optional[str] = None,
    search: Optional[str] = None,
    affiliate_search: Optional[str] = None,
    page_status: Optional[str] = None,
    page_groups: Optional[List[str]] = Query(default=None),
    limit: int = 50,
    offset: int = 0,
    sort: Optional[str] = "page_id:asc",
):
    with get_session() as session:
        items, total = query_pages(
            session,
            coupons=coupons,
            promotions=promotions,
            brands=brands,
            products=products,
            primary_category=primary_category,
            vertical=vertical,
            template_type=template_type,
            status=status,
            publisher=publisher,
            search=search,
            affiliate_search=affiliate_search,
            page_status=page_status,
            page_groups=page_groups,
            limit=limit,
            offset=offset,
            sort=sort,
        )
        return {"items": items, "total": total, "limit": limit, "offset": offset}


@router.get("/pages/export.csv")
def export_pages_csv(
    coupons: Optional[bool] = None,
    promotions: Optional[bool] = None,
    brands: Optional[List[str]] = Query(default=None),
    products: Optional[List[str]] = Query(default=None),
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    template_type: Optional[str] = None,
    status: Optional[int] = 200,
    publisher: Optional[str] = None,
    search: Optional[str] = None,
    affiliate_search: Optional[str] = None,
    page_status: Optional[str] = None,
    page_groups: Optional[List[str]] = Query(default=None),
    sort: Optional[str] = "page_id:asc",
):
    with get_session() as session:
        items, _ = query_pages(
            session,
            coupons=coupons,
            promotions=promotions,
            brands=brands,
            products=products,
            primary_category=primary_category,
            vertical=vertical,
            template_type=template_type,
            status=status,
            publisher=publisher,
            search=search,
            affiliate_search=affiliate_search,
            page_status=page_status,
            page_groups=page_groups,
            limit=100000,
            offset=0,
            sort=sort,
        )
    buf = io.StringIO()
    writer = csv.DictWriter(
        buf,
        fieldnames=[
            "url",
            "canonical_url",
            "primary_category",
            "vertical",
            "has_coupons",
            "brand_list",
            "brand_positions",
            "product_list",
            "product_positions",
            "status_code",
            "sessions",
        ],
    )
    writer.writeheader()
    for it in items:
        try:
            # Ensure brand_list and product_list are lists (handle None)
            brand_list = it.get("brand_list", []) or []
            product_list = it.get("product_list", []) or []
            
            writer.writerow(
                {
                    "url": it.get("url") or "",
                    "canonical_url": it.get("canonical_url") or "",
                    "primary_category": it.get("primary_category") or "",
                    "vertical": it.get("vertical") or "",
                    "has_coupons": it.get("has_coupons") or 0,
                    "brand_list": ",".join(str(b) for b in brand_list),
                    "brand_positions": it.get("brand_positions") or "",
                    "product_list": ",".join(str(p) for p in product_list),
                    "product_positions": it.get("product_positions") or "",
                    "status_code": it.get("status_code") or 0,
                    "sessions": it.get("sessions") or 0,
                }
            )
        except Exception as e:
            # Log error but continue with other rows
            import logging
            logger = logging.getLogger(__name__)
            logger.warning(f"Failed to write CSV row for URL {it.get('url', 'unknown')}: {e}")
            # Still try to write a row with basic info
            try:
                writer.writerow(
                    {
                        "url": it.get("url") or "",
                        "canonical_url": it.get("canonical_url") or "",
                        "primary_category": it.get("primary_category") or "",
                        "vertical": it.get("vertical") or "",
                        "has_coupons": "",
                        "brand_list": "",
                        "brand_positions": "",
                        "product_list": "",
                        "product_positions": "",
                        "status_code": it.get("status_code") or 0,
                        "sessions": it.get("sessions") or 0,
                    }
                )
            except Exception:
                pass  # Skip this row entirely if even basic write fails
    buf.seek(0)
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=pages.csv"})


@router.get("/brands")
def list_brands():
    # Placeholder: will read normalized brands from DB
    return {"brands": []}


@router.get("/page-groups")
def list_page_groups():
    """Get list of all page groups with page counts."""
    with get_session() as session:
        result = session.execute(sa.text("""
            SELECT group_name, COUNT(DISTINCT page_id) as page_count
            FROM page_group_links
            GROUP BY group_name
            ORDER BY group_name ASC
        """))
        
        groups = [{"name": row[0], "count": row[1]} for row in result]
        return {"page_groups": groups}


@router.get("/facets")
def get_facets():
    with get_session() as session:
        rows = session.execute(select(PageSEMInventory)).scalars().all()
        brands_set: set[str] = set()
        cats_set: set[str] = set()
        verts_set: set[str] = set()
        for r in rows:
            try:
                for b in (r.brand_list or []):
                    if b:
                        brands_set.add(str(b))
            except Exception:
                pass
            if r.primary_category:
                cats_set.add(r.primary_category)
            if r.vertical:
                verts_set.add(r.vertical)
        return {
            "brands": sorted(brands_set),
            "primary_categories": sorted(cats_set),
            "verticals": sorted(verts_set),
        }




# === ECS & S3 Diagnostics (drop-in) ==========================================

def _ok(fn):
    try:
        return {"ok": True, "data": fn()}
    except (BotoCoreError, ClientError) as e:
        code = ""
        msg = str(e)
        try:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", msg)
        except Exception:
            pass
        return {"ok": False, "error": f"{type(e).__name__}: {code} {msg}".strip()}
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


@router.get("/v1/diag/aws")
async def aws_diag():
    """
    Shows whether ECS task-role credentials are injected and who STS says we are.
    (Does NOT print raw keys.)
    """
    rel = os.getenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
    full = os.getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI")
    url = f"http://169.254.170.2{rel}" if rel else (full or None)

    ecs_creds = {"ok": False, "error": "No ECS credentials URI env var set"}
    if url:
        try:
            with urllib.request.urlopen(url, timeout=2) as r:
                data = json.loads(r.read().decode())
            ecs_creds = {
                "ok": True,
                "url": url,
                "payload": {
                    k: ("***" if k in {"AccessKeyId", "SecretAccessKey", "Token"} else v)
                    for k, v in data.items()
                },
            }
        except Exception as e:
            ecs_creds = {"ok": False, "error": str(e)}

    s = boto3.session.Session()
    creds = s.get_credentials()
    provider = getattr(creds, "method", None) if creds else None

    sts = boto3.client("sts", config=Config(connect_timeout=2, read_timeout=3, retries={"max_attempts": 2, "mode": "standard"}))
    who = _ok(lambda: sts.get_caller_identity())

    return {
        "env": {
            "AWS_REGION": "set" if os.getenv("AWS_REGION") else "unset",
            "AWS_DEFAULT_REGION": "set" if os.getenv("AWS_DEFAULT_REGION") else "unset",
            "AWS_PROFILE": "set" if os.getenv("AWS_PROFILE") else "unset",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI": "set" if rel else "unset",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI": "set" if full else "unset",
            "AWS_ACCESS_KEY_ID": "set" if os.getenv("AWS_ACCESS_KEY_ID") else "unset",
            "AWS_SECRET_ACCESS_KEY": "set" if os.getenv("AWS_SECRET_ACCESS_KEY") else "unset",
            "AWS_SESSION_TOKEN": "set" if os.getenv("AWS_SESSION_TOKEN") else "unset",
        },
        "boto3": {
            "session_region": s.region_name,
            "credentials_present": bool(creds),
            "provider": provider,  # expect "iam-role" on ECS
        },
        "ecs_credentials_endpoint": ecs_creds,
        "sts_get_caller_identity": who,
    }


@router.get("/v1/diag/s3")
async def s3_diag(
    bucket: str = Query("prod-fa-crawler"),
    prefix: str = Query("www.forbes.com/advisor/", description="Prefix to list"),
    max_keys: int = Query(5, ge=1, le=100),
    region_name: str = Query("us-east-1"),
):
    """
    Lists a few keys under a prefix and HEAD/GETs the first one.
    Use to distinguish 'NoCredentials' vs 'AccessDenied' vs 'OK'.
    """
    cfg = Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 3, "mode": "standard"})
    s3 = boto3.client("s3", region_name=region_name, config=cfg)

    out = {"bucket": bucket, "prefix": prefix, "region": region_name}
    out["list_objects_v2"] = _ok(lambda: s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=max_keys))

    contents = out["list_objects_v2"].get("data", {}).get("Contents") if out["list_objects_v2"].get("ok") else None
    if contents:
        key = contents[0]["Key"]
        out["first_key"] = key
        out["head_object"] = _ok(lambda: s3.head_object(Bucket=bucket, Key=key))
        out["get_object_sm"] = _ok(lambda: {"ContentLength": s3.get_object(Bucket=bucket, Key=key)["ContentLength"]})
    else:
        out["first_key"] = None

    return out


@router.get("/v1/diag/s3-head")
async def s3_head(
    bucket: str = Query("prod-fa-crawler"),
    key: str = Query(..., description="S3 key to HEAD"),
    region_name: str = Query("us-east-1"),
):
    """HEAD a specific S3 object."""
    cfg = Config(connect_timeout=3, read_timeout=5, retries={"max_attempts": 3, "mode": "standard"})
    s3 = boto3.client("s3", region_name=region_name, config=cfg)
    return _ok(lambda: s3.head_object(Bucket=bucket, Key=key))

