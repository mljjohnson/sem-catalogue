from typing import List, Optional, Any
import os
import json
import urllib.request
import subprocess
from datetime import datetime
from pathlib import Path
import sys
from typing import List, Optional, Any
import os
import json
import urllib.request
import subprocess
from datetime import datetime
from pathlib import Path
import sys

from fastapi import APIRouter, Query, BackgroundTasks, File, UploadFile
from fastapi.responses import StreamingResponse, JSONResponse
from fastapi import APIRouter, Query, BackgroundTasks, File, UploadFile
from fastapi.responses import StreamingResponse, JSONResponse
import io
import csv
import sqlalchemy as sa
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import sqlalchemy as sa
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from app.models.db import get_session, engine
from app.models.tables import PageSEMInventory, PageView, PageAIExtract
from app.models.db import get_session, engine
from app.models.tables import PageSEMInventory, PageView, PageAIExtract
from sqlalchemy import select
from pydantic import BaseModel

from app.services.airtable import airtable_service
from app.services.fix_missing_airtable_ids import run_fix_missing_airtable_ids, parse_airtable_from_file
from app.services.crawler_graphql import crawler_graphql_service
from pydantic import BaseModel

from app.services.airtable import airtable_service
from app.services.fix_missing_airtable_ids import run_fix_missing_airtable_ids, parse_airtable_from_file
from app.services.crawler_graphql import crawler_graphql_service
from app.api.routes_ai import router as ai_router
from app.api.partner_hubs import router as partner_hubs_router
from app.api.data_gaps import router as data_gaps_router
from app.api.task_logs import router as task_logs_router
from app.api.metrics import router as metrics_router
from app.api.routes_utils import router as utils_router
from app.api.products import router as products_router
from app.api.adoption import router as adoption_router
from app.api.data_gaps import router as data_gaps_router
from app.api.task_logs import router as task_logs_router
from app.api.metrics import router as metrics_router
from app.api.routes_utils import router as utils_router
from app.api.products import router as products_router
from app.api.adoption import router as adoption_router
from app.api.backfill_prodcat import router as backfill_prodcat_router
from app.api.brand_coverage import router as brand_coverage_router
from app.services.pages import query_pages
from app.utils.user_auth import extract_user_info
from fastapi import Request, Header, Depends

from app.core.config import settings
import logging
from app.utils.user_auth import extract_user_info
from fastapi import Request, Header, Depends

from app.core.config import settings
import logging

router = APIRouter()


@router.get("/healthz")
def health() -> dict:
    return {"status": "ok"}


@router.get("/crawler/url-info")
def crawler_url_info(
    url: str = Query(..., description="URL to look up (e.g. https://www.forbes.com/health/l/best-anti-aging-treatments)"),
    site_name: Optional[str] = Query(None, description="Crawler siteName (health, advisor, home, etc.). Auto-inferred from URL if omitted."),
):
    """
    Get last updated date/time for a URL from the crawler (Method 2: by URL).

    Returns:
    - last_modified_date: When Forbes last modified the article
    - crawl_date: When the crawler last saved it to S3
    - published_date: Original publish date
    - html_path: S3 path to archived HTML (if available)
    """
    if not settings.crawler_api_token:
        return JSONResponse(
            status_code=503,
            content={"error": "Crawler API not configured (CRAWLER_API_TOKEN missing)"},
        )
    result = crawler_graphql_service.get_url_last_updated(url, site_name=site_name)
    if result is None:
        return JSONResponse(
            status_code=404,
            content={"error": "URL not found in crawler", "url": url},
        )
    return result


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
    background_tasks: BackgroundTasks,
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

    # Run heavy job in background to avoid gateway timeouts
    background_tasks.add_task(_run_admin_airtable_missing_urls_job)
    return {"status": "triggered"}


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
    background_tasks: BackgroundTasks,
    user_info: dict = Depends(extract_user_info),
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
    
    # Run heavy job in background to avoid gateway timeouts
    background_tasks.add_task(_run_pages_no_ai_extracts_job)
    return {"status": "triggered"}


@router.get("/admin/pages-empty-brands-products")
async def get_pages_with_empty_brands_products(
    background_tasks: BackgroundTasks,
    user_info: dict = Depends(extract_user_info),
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
    
    # Run heavy job in background to avoid gateway timeouts
    background_tasks.add_task(_run_pages_empty_brands_products_job)
    return {"status": "triggered"}


def _run_admin_airtable_missing_urls_job() -> None:
    """
    Background job for /admin/airtable-missing-urls.
    Logs summary to application logs instead of returning payload to client.
    """
    try:
        records = airtable_service.fetch_all_records()

        landing_norm_to_original: dict[str, str] = {}
        cms_norm_to_original: dict[str, str] = {}

        for rec in records:
            lp = rec.get("landing_page")
            if isinstance(lp, str) and lp.strip():
                n = _normalize_airtable_url(lp.strip())
                landing_norm_to_original.setdefault(n, lp.strip())

            if rec.get("new_cms_variant", False):
                cms = rec.get("new_cms_url")
                if isinstance(cms, str) and cms.strip():
                    n = _normalize_airtable_url(cms.strip())
                    cms_norm_to_original.setdefault(n, cms.strip())

        with get_session() as session:
            db_urls = session.execute(
                select(PageSEMInventory.url).distinct()
            ).scalars().all()

        db_norm_set = {_normalize_airtable_url(str(u)) for u in db_urls if u}

        missing_landing_norm = [
            n for n in landing_norm_to_original.keys() if n not in db_norm_set
        ]
        missing_cms_norm = [
            n for n in cms_norm_to_original.keys() if n not in db_norm_set
        ]

        print(
            "[admin_airtable_missing_urls] "
            f"total_airtable={len(records)}, "
            f"landing={len(landing_norm_to_original)}, "
            f"cms={len(cms_norm_to_original)}, "
            f"db_urls={len(db_norm_set)}, "
            f"missing_landing={len(missing_landing_norm)}, "
            f"missing_cms={len(missing_cms_norm)}"
        )
    except Exception as e:
        print(f"[admin_airtable_missing_urls] ERROR: {e}")


def _run_pages_no_ai_extracts_job() -> None:
    """
    Background job for /admin/pages-no-ai-extracts.
    Logs summary to application logs instead of returning payload to client.
    """
    try:
        records = airtable_service.fetch_all_records()

        airtable_urls_norm_to_original: dict[str, str] = {}
        for rec in records:
            lp = rec.get("landing_page")
            if isinstance(lp, str) and lp.strip():
                n = _normalize_airtable_url(lp.strip())
                airtable_urls_norm_to_original.setdefault(n, lp.strip())

            if rec.get("new_cms_variant", False):
                cms = rec.get("new_cms_url")
                if isinstance(cms, str) and cms.strip():
                    n = _normalize_airtable_url(cms.strip())
                    airtable_urls_norm_to_original.setdefault(n, cms.strip())

        with get_session() as session:
            from sqlalchemy import func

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

            airtable_norm_set = set(airtable_urls_norm_to_original.keys())
            pages_to_check = []

            for row in all_latest_records:
                page_id, url, category, vertical = row
                db_url_norm = _normalize_airtable_url(url)
                if db_url_norm in airtable_norm_set:
                    pages_to_check.append((page_id, url, category, vertical))

            pages_without_extracts = 0
            pages_with_extracts = 0

            for page_id, url, category, vertical in pages_to_check:
                latest_extract = session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.page_id == page_id)
                    .order_by(PageAIExtract.id.desc())
                    .limit(1)
                ).scalars().first()

                if not latest_extract:
                    pages_without_extracts += 1
                else:
                    pages_with_extracts += 1

        print(
            "[pages_no_ai_extracts] "
            f"airtable_urls={len(airtable_urls_norm_to_original)}, "
            f"pages_matching_airtable={len(pages_to_check)}, "
            f"with_extracts={pages_with_extracts}, "
            f"without_extracts={pages_without_extracts}"
        )
    except Exception as e:
        print(f"[pages_no_ai_extracts] ERROR: {e}")


def _run_pages_empty_brands_products_job() -> None:
    """
    Background job for /admin/pages-empty-brands-products.
    Logs summary to application logs instead of returning payload to client.
    """
    try:
        with get_session() as session:
            from sqlalchemy import func

            latest_subq = (
                select(
                    PageSEMInventory.url,
                    func.max(PageSEMInventory.id).label('max_id')
                )
                .group_by(PageSEMInventory.url)
                .subquery()
            )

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

            empty_both = 0
            for row in all_latest:
                url, page_id, category, vertical, brand_list, product_list = row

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
                    empty_both += 1

        print(
            "[pages_empty_brands_products] "
            f"urls_checked={len(all_latest)}, urls_empty_both={empty_both}"
        )
    except Exception as e:
        print(f"[pages_empty_brands_products] ERROR: {e}")


def _run_ensure_all_airtable_in_db_script(fix: bool = False) -> None:
    """
    Background runner for scripts/database/ensure_all_airtable_in_db.py.

    This uses the existing CLI script so we don't duplicate complex logic.
    All output goes to the application logs / ECS task logs.
    """
    try:
        backend_root = Path(__file__).resolve().parents[2]
        script_path = backend_root / "scripts" / "database" / "ensure_all_airtable_in_db.py"

        # Use the same Python executable as the running app (venv-aware)
        cmd = [sys.executable or "python", str(script_path)]
        if fix:
            cmd.append("--fix")

        print(f"[ensure_all_airtable_in_db] Starting script: {' '.join(cmd)} (cwd={backend_root})")

        # Force UTF-8 stdio in the child so emoji/Unicode prints don't crash on Windows consoles
        env = os.environ.copy()
        env.setdefault("PYTHONIOENCODING", "utf-8")

        proc = subprocess.Popen(
            cmd,
            cwd=str(backend_root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )

        # Stream output safely as UTF-8, ignoring malformed bytes so we never crash on encoding
        assert proc.stdout is not None
        for raw_line in iter(proc.stdout.readline, b""):
            try:
                line = raw_line.decode("utf-8", errors="replace").rstrip()
            except Exception:
                # Fallback: best-effort decode
                line = raw_line.decode(errors="replace").rstrip()
            print(f"[ensure_all_airtable_in_db] {line}")

        proc.wait()
        print(f"[ensure_all_airtable_in_db] Script finished with return code {proc.returncode}")
    except Exception as e:
        print(f"[ensure_all_airtable_in_db] ERROR running ensure_all_airtable_in_db.py: {e}")


def _run_backfill_item_ids_from_excel_script(excel_path: str, fix: bool = False) -> None:
    """
    Background runner for scripts/backfill_item_ids_from_excel.py.

    This uses the existing CLI script so we don't duplicate complex logic.
    The Excel path must be accessible inside the backend container.
    """
    try:
        backend_root = Path(__file__).resolve().parents[2]
        script_path = backend_root / "scripts" / "backfill_item_ids_from_excel.py"

        cmd = [sys.executable or "python", str(script_path), excel_path]
        if fix:
            cmd.append("--fix")

        print(
            f"[backfill_item_ids_from_excel] Starting script: {' '.join(cmd)} "
            f"(cwd={backend_root}, excel={excel_path})"
        )

        env = os.environ.copy()
        env.setdefault("PYTHONIOENCODING", "utf-8")

        proc = subprocess.Popen(
            cmd,
            cwd=str(backend_root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )

        assert proc.stdout is not None
        for raw_line in iter(proc.stdout.readline, b""):
            try:
                line = raw_line.decode("utf-8", errors="replace").rstrip()
            except Exception:
                line = raw_line.decode(errors="replace").rstrip()
            print(f"[backfill_item_ids_from_excel] {line}")

        proc.wait()
        print(
            "[backfill_item_ids_from_excel] Script finished "
            f"with return code {proc.returncode}"
        )
    except Exception as e:
        print(f"[backfill_item_ids_from_excel] ERROR: {e}")


@router.post("/admin/ensure-all-airtable-in-db")
async def ensure_all_airtable_in_db_endpoint(
    background_tasks: BackgroundTasks,
    fix: bool = Query(False, description="If true, run with --fix to update DB; otherwise dry-run only."),
    user_info: dict = Depends(extract_user_info),
):
    """
    Trigger the ensure_all_airtable_in_db.py script as a background job.

    - Dry-run mode (fix=false): analysis only, no DB changes.
      Equivalent to:
          cd backend && python scripts/database/ensure_all_airtable_in_db.py

    - Fix mode (fix=true): actually updates existing rows to backfill
      airtable_id, primary_category, and vertical.
      Equivalent to:
          cd backend && python scripts/database/ensure_all_airtable_in_db.py --fix

    In both cases this endpoint immediately returns {"status": "triggered"}
    and progress is visible in the application logs.
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )

    background_tasks.add_task(_run_ensure_all_airtable_in_db_script, fix)
    return {"status": "triggered", "mode": "fix" if fix else "dry_run"}


@router.post("/admin/fix-all-missing-airtable-ids")
def fix_all_missing_airtable_ids_endpoint(
    fix: bool = Query(False, description="If true, update DB; otherwise dry-run only."),
    batch_size: Optional[int] = Query(None, description="Max rows per run (default from env or 200)."),
    file: Optional[UploadFile] = File(None, description="Optional Excel (.xlsx, .xls) or CSV export from Airtable. When provided, uses this instead of fetching from Airtable API (avoids memory load)."),
    user_info: dict = Depends(extract_user_info),
):
    """
    Run fix logic in-process: backfill airtable_id, vertical, primary_category
    for catalogued pages that are missing them. Only updates existing rows (no inserts).

    Executes synchronously when the API is hit and returns the result as JSON.
    - fix=false: dry-run, no DB changes.
    - fix=true: apply updates for one batch.
    - file: optional Airtable export (Excel/CSV). When provided, reads from file instead
      of calling Airtable API. Avoids memory issues in ECS.
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )

    airtable_records = None
    if file and file.filename:
        try:
            content = file.file.read()
            airtable_records = parse_airtable_from_file(content, file.filename)
        except ValueError as e:
            return JSONResponse(status_code=400, content={"error": str(e)})

    try:
        result = run_fix_missing_airtable_ids(
            dry_run=not fix,
            batch_size=batch_size,
            airtable_records=airtable_records,
        )
        if airtable_records is not None:
            result["source"] = "file"
        return result
    except Exception as e:
        logging.exception("fix-all-missing-airtable-ids failed")
        return JSONResponse(
            status_code=500,
            content={"error": str(e), "type": type(e).__name__},
        )


@router.post("/admin/backfill-item-ids-from-excel")
async def backfill_item_ids_from_excel_endpoint(
    background_tasks: BackgroundTasks,
    fix: bool = Query(
        False,
        description="If true, run backfill with --fix to update DB; otherwise dry-run only.",
    ),
    file: UploadFile = File(
        ...,
        description=(
            "Excel file with columns like item_id, product_name, brand_name, "
            "affiliate_url, page_url. Matches "
            "scripts/backfill_item_ids_from_excel.py expectations."
        ),
    ),
    user_info: dict = Depends(extract_user_info),
):
    """
    Trigger the backfill_item_ids_from_excel.py script as a background job.

    - You upload the Excel file via this endpoint.
    - The API saves it on the server and runs the existing CLI script
      against the production database.
    - fix=false: analysis only (script dry-run, no DB updates).
    - fix=true: script runs with --fix and updates item_id in page_ai_extracts.

    This immediately returns {"status": "triggered"} and progress goes
    to the application logs (same pattern as other admin maintenance jobs).
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."},
        )

    if not file or not file.filename:
        return JSONResponse(
            status_code=400,
            content={"error": "Excel file is required"},
        )

    try:
        backend_root = Path(__file__).resolve().parents[2]
        uploads_dir = backend_root / "data" / "uploads"
        uploads_dir.mkdir(parents=True, exist_ok=True)

        suffix = Path(file.filename).suffix or ".xlsx"
        ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
        dest_path = uploads_dir / f"backfill_item_ids_{ts}{suffix}"

        content = await file.read()
        dest_path.write_bytes(content)
    except Exception as e:
        logging.exception("Failed to save uploaded Excel for backfill_item_ids")
        return JSONResponse(
            status_code=500,
            content={"error": f"Failed to save uploaded file: {e}"},
        )

    background_tasks.add_task(
        _run_backfill_item_ids_from_excel_script, str(dest_path), fix
    )
    return {
        "status": "triggered",
        "mode": "fix" if fix else "dry_run",
        "file": dest_path.name,
    }


@router.get("/admin/missing-airtable-summary")
async def missing_airtable_summary(
    user_info: dict = Depends(extract_user_info),
):
    """
    Lightweight summary of how many rows/URLs are missing airtable_id.

    This is fast and safe to call from Swagger to verify the impact
    of running ensure_all_airtable_in_db (dry-run or fix).
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )

    with get_session() as session:
        # Total rows missing airtable_id
        total_rows = session.execute(
            sa.text("SELECT COUNT(*) FROM pages_sem_inventory WHERE airtable_id IS NULL")
        ).scalar() or 0

        # Distinct URLs missing airtable_id
        distinct_urls = session.execute(
            sa.text("SELECT COUNT(DISTINCT url) FROM pages_sem_inventory WHERE airtable_id IS NULL")
        ).scalar() or 0

        # Sample a few rows to sanity-check
        sample = session.execute(
            sa.text(
                """
                SELECT page_id, url, status_code, catalogued, page_status, primary_category, vertical
                FROM pages_sem_inventory
                WHERE airtable_id IS NULL
                ORDER BY last_seen DESC
                LIMIT 10
                """
            )
        ).fetchall()

    sample_items = [
        {
            "page_id": row[0],
            "url": row[1],
            "status_code": row[2],
            "catalogued": row[3],
            "page_status": row[4],
            "primary_category": row[5],
            "vertical": row[6],
        }
        for row in sample
    ]

    return {
        "rows_missing_airtable_id": int(total_rows),
        "distinct_urls_missing_airtable_id": int(distinct_urls),
        "sample_missing_airtable": sample_items,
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
    background_tasks: BackgroundTasks,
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

    # Run heavy job in background to avoid gateway timeouts
    background_tasks.add_task(_run_admin_airtable_missing_urls_job)
    return {"status": "triggered"}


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
    background_tasks: BackgroundTasks,
    user_info: dict = Depends(extract_user_info),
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
    
    # Run heavy job in background to avoid gateway timeouts
    background_tasks.add_task(_run_pages_no_ai_extracts_job)
    return {"status": "triggered"}


@router.get("/admin/pages-empty-brands-products")
async def get_pages_with_empty_brands_products(
    background_tasks: BackgroundTasks,
    user_info: dict = Depends(extract_user_info),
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
    
    # Run heavy job in background to avoid gateway timeouts
    background_tasks.add_task(_run_pages_empty_brands_products_job)
    return {"status": "triggered"}


def _run_admin_airtable_missing_urls_job() -> None:
    """
    Background job for /admin/airtable-missing-urls.
    Logs summary to application logs instead of returning payload to client.
    """
    try:
        records = airtable_service.fetch_all_records()

        landing_norm_to_original: dict[str, str] = {}
        cms_norm_to_original: dict[str, str] = {}

        for rec in records:
            lp = rec.get("landing_page")
            if isinstance(lp, str) and lp.strip():
                n = _normalize_airtable_url(lp.strip())
                landing_norm_to_original.setdefault(n, lp.strip())

            if rec.get("new_cms_variant", False):
                cms = rec.get("new_cms_url")
                if isinstance(cms, str) and cms.strip():
                    n = _normalize_airtable_url(cms.strip())
                    cms_norm_to_original.setdefault(n, cms.strip())

        with get_session() as session:
            db_urls = session.execute(
                select(PageSEMInventory.url).distinct()
            ).scalars().all()

        db_norm_set = {_normalize_airtable_url(str(u)) for u in db_urls if u}

        missing_landing_norm = [
            n for n in landing_norm_to_original.keys() if n not in db_norm_set
        ]
        missing_cms_norm = [
            n for n in cms_norm_to_original.keys() if n not in db_norm_set
        ]

        print(
            "[admin_airtable_missing_urls] "
            f"total_airtable={len(records)}, "
            f"landing={len(landing_norm_to_original)}, "
            f"cms={len(cms_norm_to_original)}, "
            f"db_urls={len(db_norm_set)}, "
            f"missing_landing={len(missing_landing_norm)}, "
            f"missing_cms={len(missing_cms_norm)}"
        )
    except Exception as e:
        print(f"[admin_airtable_missing_urls] ERROR: {e}")


def _run_pages_no_ai_extracts_job() -> None:
    """
    Background job for /admin/pages-no-ai-extracts.
    Logs summary to application logs instead of returning payload to client.
    """
    try:
        records = airtable_service.fetch_all_records()

        airtable_urls_norm_to_original: dict[str, str] = {}
        for rec in records:
            lp = rec.get("landing_page")
            if isinstance(lp, str) and lp.strip():
                n = _normalize_airtable_url(lp.strip())
                airtable_urls_norm_to_original.setdefault(n, lp.strip())

            if rec.get("new_cms_variant", False):
                cms = rec.get("new_cms_url")
                if isinstance(cms, str) and cms.strip():
                    n = _normalize_airtable_url(cms.strip())
                    airtable_urls_norm_to_original.setdefault(n, cms.strip())

        with get_session() as session:
            from sqlalchemy import func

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

            airtable_norm_set = set(airtable_urls_norm_to_original.keys())
            pages_to_check = []

            for row in all_latest_records:
                page_id, url, category, vertical = row
                db_url_norm = _normalize_airtable_url(url)
                if db_url_norm in airtable_norm_set:
                    pages_to_check.append((page_id, url, category, vertical))

            pages_without_extracts = 0
            pages_with_extracts = 0

            for page_id, url, category, vertical in pages_to_check:
                latest_extract = session.execute(
                    select(PageAIExtract)
                    .where(PageAIExtract.page_id == page_id)
                    .order_by(PageAIExtract.id.desc())
                    .limit(1)
                ).scalars().first()

                if not latest_extract:
                    pages_without_extracts += 1
                else:
                    pages_with_extracts += 1

        print(
            "[pages_no_ai_extracts] "
            f"airtable_urls={len(airtable_urls_norm_to_original)}, "
            f"pages_matching_airtable={len(pages_to_check)}, "
            f"with_extracts={pages_with_extracts}, "
            f"without_extracts={pages_without_extracts}"
        )
    except Exception as e:
        print(f"[pages_no_ai_extracts] ERROR: {e}")


def _run_pages_empty_brands_products_job() -> None:
    """
    Background job for /admin/pages-empty-brands-products.
    Logs summary to application logs instead of returning payload to client.
    """
    try:
        with get_session() as session:
            from sqlalchemy import func

            latest_subq = (
                select(
                    PageSEMInventory.url,
                    func.max(PageSEMInventory.id).label('max_id')
                )
                .group_by(PageSEMInventory.url)
                .subquery()
            )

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

            empty_both = 0
            for row in all_latest:
                url, page_id, category, vertical, brand_list, product_list = row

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
                    empty_both += 1

        print(
            "[pages_empty_brands_products] "
            f"urls_checked={len(all_latest)}, urls_empty_both={empty_both}"
        )
    except Exception as e:
        print(f"[pages_empty_brands_products] ERROR: {e}")


def _run_ensure_all_airtable_in_db_script(fix: bool = False) -> None:
    """
    Background runner for scripts/database/ensure_all_airtable_in_db.py.

    This uses the existing CLI script so we don't duplicate complex logic.
    All output goes to the application logs / ECS task logs.
    """
    try:
        backend_root = Path(__file__).resolve().parents[2]
        script_path = backend_root / "scripts" / "database" / "ensure_all_airtable_in_db.py"

        # Use the same Python executable as the running app (venv-aware)
        cmd = [sys.executable or "python", str(script_path)]
        if fix:
            cmd.append("--fix")

        print(f"[ensure_all_airtable_in_db] Starting script: {' '.join(cmd)} (cwd={backend_root})")

        # Force UTF-8 stdio in the child so emoji/Unicode prints don't crash on Windows consoles
        env = os.environ.copy()
        env.setdefault("PYTHONIOENCODING", "utf-8")

        proc = subprocess.Popen(
            cmd,
            cwd=str(backend_root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )

        # Stream output safely as UTF-8, ignoring malformed bytes so we never crash on encoding
        assert proc.stdout is not None
        for raw_line in iter(proc.stdout.readline, b""):
            try:
                line = raw_line.decode("utf-8", errors="replace").rstrip()
            except Exception:
                # Fallback: best-effort decode
                line = raw_line.decode(errors="replace").rstrip()
            print(f"[ensure_all_airtable_in_db] {line}")

        proc.wait()
        print(f"[ensure_all_airtable_in_db] Script finished with return code {proc.returncode}")
    except Exception as e:
        print(f"[ensure_all_airtable_in_db] ERROR running ensure_all_airtable_in_db.py: {e}")


def _run_backfill_item_ids_from_excel_script(excel_path: str, fix: bool = False) -> None:
    """
    Background runner for scripts/backfill_item_ids_from_excel.py.

    This uses the existing CLI script so we don't duplicate complex logic.
    The Excel path must be accessible inside the backend container.
    """
    try:
        backend_root = Path(__file__).resolve().parents[2]
        script_path = backend_root / "scripts" / "backfill_item_ids_from_excel.py"

        cmd = [sys.executable or "python", str(script_path), excel_path]
        if fix:
            cmd.append("--fix")

        print(
            f"[backfill_item_ids_from_excel] Starting script: {' '.join(cmd)} "
            f"(cwd={backend_root}, excel={excel_path})"
        )

        env = os.environ.copy()
        env.setdefault("PYTHONIOENCODING", "utf-8")

        proc = subprocess.Popen(
            cmd,
            cwd=str(backend_root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )

        assert proc.stdout is not None
        for raw_line in iter(proc.stdout.readline, b""):
            try:
                line = raw_line.decode("utf-8", errors="replace").rstrip()
            except Exception:
                line = raw_line.decode(errors="replace").rstrip()
            print(f"[backfill_item_ids_from_excel] {line}")

        proc.wait()
        print(
            "[backfill_item_ids_from_excel] Script finished "
            f"with return code {proc.returncode}"
        )
    except Exception as e:
        print(f"[backfill_item_ids_from_excel] ERROR: {e}")


@router.post("/admin/ensure-all-airtable-in-db")
async def ensure_all_airtable_in_db_endpoint(
    background_tasks: BackgroundTasks,
    fix: bool = Query(False, description="If true, run with --fix to update DB; otherwise dry-run only."),
    user_info: dict = Depends(extract_user_info),
):
    """
    Trigger the ensure_all_airtable_in_db.py script as a background job.

    - Dry-run mode (fix=false): analysis only, no DB changes.
      Equivalent to:
          cd backend && python scripts/database/ensure_all_airtable_in_db.py

    - Fix mode (fix=true): actually updates existing rows to backfill
      airtable_id, primary_category, and vertical.
      Equivalent to:
          cd backend && python scripts/database/ensure_all_airtable_in_db.py --fix

    In both cases this endpoint immediately returns {"status": "triggered"}
    and progress is visible in the application logs.
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )

    background_tasks.add_task(_run_ensure_all_airtable_in_db_script, fix)
    return {"status": "triggered", "mode": "fix" if fix else "dry_run"}


@router.post("/admin/fix-all-missing-airtable-ids")
def fix_all_missing_airtable_ids_endpoint(
    fix: bool = Query(False, description="If true, update DB; otherwise dry-run only."),
    batch_size: Optional[int] = Query(None, description="Max rows per run (default from env or 200)."),
    file: Optional[UploadFile] = File(None, description="Optional Excel (.xlsx, .xls) or CSV export from Airtable. When provided, uses this instead of fetching from Airtable API (avoids memory load)."),
    user_info: dict = Depends(extract_user_info),
):
    """
    Run fix logic in-process: backfill airtable_id, vertical, primary_category
    for catalogued pages that are missing them. Only updates existing rows (no inserts).

    Executes synchronously when the API is hit and returns the result as JSON.
    - fix=false: dry-run, no DB changes.
    - fix=true: apply updates for one batch.
    - file: optional Airtable export (Excel/CSV). When provided, reads from file instead
      of calling Airtable API. Avoids memory issues in ECS.
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )

    airtable_records = None
    if file and file.filename:
        try:
            content = file.file.read()
            airtable_records = parse_airtable_from_file(content, file.filename)
        except ValueError as e:
            return JSONResponse(status_code=400, content={"error": str(e)})

    try:
        result = run_fix_missing_airtable_ids(
            dry_run=not fix,
            batch_size=batch_size,
            airtable_records=airtable_records,
        )
        if airtable_records is not None:
            result["source"] = "file"
        return result
    except Exception as e:
        logging.exception("fix-all-missing-airtable-ids failed")
        return JSONResponse(
            status_code=500,
            content={"error": str(e), "type": type(e).__name__},
        )


@router.post("/admin/backfill-item-ids-from-excel")
async def backfill_item_ids_from_excel_endpoint(
    background_tasks: BackgroundTasks,
    fix: bool = Query(
        False,
        description="If true, run backfill with --fix to update DB; otherwise dry-run only.",
    ),
    file: UploadFile = File(
        ...,
        description=(
            "Excel file with columns like item_id, product_name, brand_name, "
            "affiliate_url, page_url. Matches "
            "scripts/backfill_item_ids_from_excel.py expectations."
        ),
    ),
    user_info: dict = Depends(extract_user_info),
):
    """
    Trigger the backfill_item_ids_from_excel.py script as a background job.

    - You upload the Excel file via this endpoint.
    - The API saves it on the server and runs the existing CLI script
      against the production database.
    - fix=false: analysis only (script dry-run, no DB updates).
    - fix=true: script runs with --fix and updates item_id in page_ai_extracts.

    This immediately returns {"status": "triggered"} and progress goes
    to the application logs (same pattern as other admin maintenance jobs).
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."},
        )

    if not file or not file.filename:
        return JSONResponse(
            status_code=400,
            content={"error": "Excel file is required"},
        )

    try:
        backend_root = Path(__file__).resolve().parents[2]
        uploads_dir = backend_root / "data" / "uploads"
        uploads_dir.mkdir(parents=True, exist_ok=True)

        suffix = Path(file.filename).suffix or ".xlsx"
        ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
        dest_path = uploads_dir / f"backfill_item_ids_{ts}{suffix}"

        content = await file.read()
        dest_path.write_bytes(content)
    except Exception as e:
        logging.exception("Failed to save uploaded Excel for backfill_item_ids")
        return JSONResponse(
            status_code=500,
            content={"error": f"Failed to save uploaded file: {e}"},
        )

    background_tasks.add_task(
        _run_backfill_item_ids_from_excel_script, str(dest_path), fix
    )
    return {
        "status": "triggered",
        "mode": "fix" if fix else "dry_run",
        "file": dest_path.name,
    }


@router.get("/admin/missing-airtable-summary")
async def missing_airtable_summary(
    user_info: dict = Depends(extract_user_info),
):
    """
    Lightweight summary of how many rows/URLs are missing airtable_id.

    This is fast and safe to call from Swagger to verify the impact
    of running ensure_all_airtable_in_db (dry-run or fix).
    """
    if not user_info.get("authorized"):
        return JSONResponse(
            status_code=403,
            content={"error": "Unauthorized. Admin access required."}
        )

    with get_session() as session:
        # Total rows missing airtable_id
        total_rows = session.execute(
            sa.text("SELECT COUNT(*) FROM pages_sem_inventory WHERE airtable_id IS NULL")
        ).scalar() or 0

        # Distinct URLs missing airtable_id
        distinct_urls = session.execute(
            sa.text("SELECT COUNT(DISTINCT url) FROM pages_sem_inventory WHERE airtable_id IS NULL")
        ).scalar() or 0

        # Sample a few rows to sanity-check
        sample = session.execute(
            sa.text(
                """
                SELECT page_id, url, status_code, catalogued, page_status, primary_category, vertical
                FROM pages_sem_inventory
                WHERE airtable_id IS NULL
                ORDER BY last_seen DESC
                LIMIT 10
                """
            )
        ).fetchall()

    sample_items = [
        {
            "page_id": row[0],
            "url": row[1],
            "status_code": row[2],
            "catalogued": row[3],
            "page_status": row[4],
            "primary_category": row[5],
            "vertical": row[6],
        }
        for row in sample
    ]

    return {
        "rows_missing_airtable_id": int(total_rows),
        "distinct_urls_missing_airtable_id": int(distinct_urls),
        "sample_missing_airtable": sample_items,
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
router.include_router(partner_hubs_router)
router.include_router(data_gaps_router)
router.include_router(task_logs_router)
router.include_router(metrics_router)
router.include_router(utils_router)
router.include_router(products_router)
router.include_router(adoption_router)
router.include_router(backfill_prodcat_router)
router.include_router(brand_coverage_router)
router.include_router(data_gaps_router)
router.include_router(task_logs_router)
router.include_router(metrics_router)
router.include_router(utils_router)
router.include_router(products_router)
router.include_router(adoption_router)


@router.get("/pages")
def list_pages(
    coupons: Optional[bool] = None,
    promotions: Optional[bool] = None,
    brands: Optional[List[str]] = Query(default=None),
    products: Optional[List[str]] = Query(default=None),
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    template_type: Optional[str] = None,
    status: Optional[int] = None,
    publisher: Optional[str] = None,
    search: Optional[str] = None,
    affiliate_search: Optional[str] = None,
    item_id: Optional[str] = None,
    page_status: Optional[str] = None,
    page_groups: Optional[List[str]] = Query(default=None),
    department: Optional[str] = None,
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
            item_id=item_id,
            page_status=page_status,
            page_groups=page_groups,
            department=department,
            limit=limit,
            offset=offset,
            sort=sort,
        )
        return {"items": items, "total": total, "limit": limit, "offset": offset}


def _excel_csv_text_cell(value: str) -> str:
    """Prepend TAB so Excel keeps the cell as text.

    Comma-separated numeric IDs (e.g. item_ids) are otherwise parsed as one
    number: commas become thousands separators and long integers lose precision,
    producing mangled values like 1,66,44,39,14,76,38,72,00,00,00,00,000.
    """
    if not value:
        return ""
    return "\t" + value


@router.get("/pages/export.csv")
def export_pages_csv(
    coupons: Optional[bool] = None,
    promotions: Optional[bool] = None,
    brands: Optional[List[str]] = Query(default=None),
    products: Optional[List[str]] = Query(default=None),
    primary_category: Optional[str] = None,
    vertical: Optional[str] = None,
    template_type: Optional[str] = None,
    status: Optional[int] = None,
    publisher: Optional[str] = None,
    search: Optional[str] = None,
    affiliate_search: Optional[str] = None,
    item_id: Optional[str] = None,
    page_status: Optional[str] = None,
    page_groups: Optional[List[str]] = Query(default=None),
    department: Optional[str] = None,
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
            item_id=item_id,
            page_status=page_status,
            department=department,
            page_groups=page_groups,
            limit=100000,
            offset=0,
            sort=sort,
        )
    buf = io.BytesIO()
    buf.write(b"\xef\xbb\xbf")  # UTF-8 BOM so Excel opens with correct encoding
    text_buf = io.StringIO()
    writer = csv.DictWriter(
        text_buf,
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
            "item_ids",
            "status_code",
            "sessions",
        ],
    )
    writer.writeheader()
    for it in items:
        try:
            brand_list = it.get("brand_list", []) or []
            product_list = it.get("product_list", []) or []
            item_ids = it.get("item_ids", []) or []

            writer.writerow(
                {
                    "url": it.get("url") or "",
                    "canonical_url": it.get("canonical_url") or "",
                    "primary_category": it.get("primary_category") or "",
                    "vertical": it.get("vertical") or "",
                    "has_coupons": it.get("has_coupons") or 0,
                    "brand_list": _excel_csv_text_cell(
                        ",".join(str(b) for b in brand_list)
                    ),
                    "brand_positions": it.get("brand_positions") or "",
                    "product_list": _excel_csv_text_cell(
                        ",".join(str(p) for p in product_list)
                    ),
                    "product_positions": it.get("product_positions") or "",
                    "item_ids": _excel_csv_text_cell(
                        ",".join(str(i) for i in item_ids)
                    ),
                    "status_code": it.get("status_code") or 0,
                    "sessions": it.get("sessions") or 0,
                }
            )
        except Exception as e:
            import logging
            logger = logging.getLogger(__name__)
            logger.warning(f"Failed to write CSV row for URL {it.get('url', 'unknown')}: {e}")
    buf.write(text_buf.getvalue().encode("utf-8"))
    buf.seek(0)
    return StreamingResponse(iter([buf.getvalue()]), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": "attachment; filename=pages.csv"})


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
        depts_set: set[str] = set()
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
            dept = getattr(r, "department", None)
            if dept:
                depts_set.add(dept)
        return {
            "brands": sorted(brands_set),
            "primary_categories": sorted(cats_set),
            "verticals": sorted(verts_set),
            "departments": sorted(depts_set),
        }


_SYNC_METADATA_STATE: dict = {"running": False, "result": None}


def _run_sync_airtable_metadata_job(fix: bool) -> None:
    """
    Bulk-update channel / team / brand / department / vertical / primary_category /
    page_status on pages_sem_inventory rows from latest Airtable data.

    Strategy:
      1) Fetch all Airtable records (one network burst).
      2) Bulk SELECT all DB rows with airtable_id IS NOT NULL.
      3) Compare in memory; group rows that need the same change set.
      4) Batch UPDATE by id IN (...).
    """
    fields_we_write = ["channel", "team", "brand", "department", "vertical", "primary_category", "page_status"]
    # Department in Airtable is a linked record (returns rec... IDs). Translate
    # known IDs to human names so the dropdown shows "SEM" instead of "recTV...".
    DEPARTMENT_ID_TO_NAME = {
        "recNKvTfYOsDyN8s8": "Native",
        "recTVSs3oAYQNgaI6": "SEM",
        "recMINfuQEUmvAAuG": "Social",
    }

    _SYNC_METADATA_STATE["running"] = True
    _SYNC_METADATA_STATE["result"] = None
    print(f"[sync_airtable_metadata] start fix={fix}")
    try:
        records = airtable_service.fetch_all_records()
        print(f"[sync_airtable_metadata] fetched {len(records)} Airtable records")
        for rec in records:
            dept = rec.get("department")
            if isinstance(dept, str) and dept.startswith("rec"):
                rec["department"] = DEPARTMENT_ID_TO_NAME.get(dept, dept)

        airtable_by_id: dict = {}
        skipped_no_id = 0
        for rec in records:
            at_id = rec.get("airtable_record_id")
            if not at_id:
                skipped_no_id += 1
                continue
            airtable_by_id[at_id] = {f: rec.get(f) for f in fields_we_write}

        with get_session() as session:
            db_rows = session.execute(
                sa.text(
                    "SELECT id, airtable_id, channel, team, brand, department, vertical, primary_category, page_status "
                    "FROM pages_sem_inventory WHERE airtable_id IS NOT NULL"
                )
            ).fetchall()
            print(f"[sync_airtable_metadata] scanned {len(db_rows)} DB rows with airtable_id")

            rows_changed_per_field = {f: 0 for f in fields_we_write}
            rows_with_changes = 0
            updates_applied = 0

            BATCH = 500
            buffer: dict[tuple, list[int]] = {}

            def flush_buffer():
                nonlocal updates_applied
                if not buffer:
                    return
                for change_tuple, ids in buffer.items():
                    if not ids:
                        continue
                    changes = dict(change_tuple)
                    set_clause = ", ".join(f"{f} = :{f}" for f in changes)
                    in_placeholders = ", ".join(f":id_{i}" for i in range(len(ids)))
                    params = {**changes, **{f"id_{i}": v for i, v in enumerate(ids)}}
                    sql = f"UPDATE pages_sem_inventory SET {set_clause} WHERE id IN ({in_placeholders})"
                    res = session.execute(sa.text(sql), params)
                    updates_applied += res.rowcount or 0
                session.commit()
                buffer.clear()

            for row in db_rows:
                row_id = row[0]
                at_id = row[1]
                meta = airtable_by_id.get(at_id)
                if not meta:
                    continue

                changes = {}
                for idx, f in enumerate(fields_we_write, start=2):  # offset matches SELECT order
                    new_v = meta.get(f)
                    old_v = row[idx]
                    if new_v is not None and (old_v or "") != (new_v or ""):
                        changes[f] = new_v

                if not changes:
                    continue

                rows_with_changes += 1
                for f in changes:
                    rows_changed_per_field[f] += 1

                if fix:
                    key = tuple(sorted(changes.items()))
                    buffer.setdefault(key, []).append(row_id)
                    if sum(len(v) for v in buffer.values()) >= BATCH:
                        flush_buffer()

            if fix:
                flush_buffer()

            result = {
                "status": "applied" if fix else "dry_run",
                "airtable_records": len(records),
                "skipped_no_airtable_id": skipped_no_id,
                "db_rows_scanned": len(db_rows),
                "rows_with_changes": rows_with_changes,
                "rows_actually_updated": updates_applied,
                "rows_changed_per_field": rows_changed_per_field,
            }
            print(f"[sync_airtable_metadata] done: {result}")
            _SYNC_METADATA_STATE["result"] = result
    except Exception as e:
        print(f"[sync_airtable_metadata] ERROR: {e}")
        _SYNC_METADATA_STATE["result"] = {"status": "error", "error": str(e)}
    finally:
        _SYNC_METADATA_STATE["running"] = False


@router.post("/admin/sync-airtable-metadata")
def sync_airtable_metadata(
    background_tasks: BackgroundTasks,
    fix: bool = Query(False, description="If true, apply updates. If false, dry run only."),
    user_info: dict = Depends(extract_user_info),
):
    """
    Pull every Airtable record and update channel / team / brand / department
    (plus vertical, primary_category, page_status) on matching pages_sem_inventory rows.

    Runs as a background job — returns immediately. Poll /admin/sync-airtable-metadata/status
    for progress and final result.
    """
    if not user_info.get("authorized"):
        return JSONResponse(status_code=403, content={"error": "Unauthorized. Admin access required."})
    if airtable_service is None:
        return JSONResponse(status_code=500, content={"error": "Airtable service is not configured (missing AIRTABLE_PAT)."})
    if _SYNC_METADATA_STATE.get("running"):
        return {"status": "already_running"}

    background_tasks.add_task(_run_sync_airtable_metadata_job, fix)
    return {"status": "triggered", "mode": "fix" if fix else "dry_run"}


@router.get("/admin/sync-airtable-metadata/status")
def sync_airtable_metadata_status():
    return {"running": _SYNC_METADATA_STATE.get("running", False), "result": _SYNC_METADATA_STATE.get("result")}


@router.get("/admin/airtable-field-sample")
def airtable_field_sample():
    """Debug helper: return the raw field names present in the first ~5 Airtable records."""
    if airtable_service is None:
        return JSONResponse(status_code=500, content={"error": "Airtable service is not configured"})
    try:
        rows = airtable_service.table.all(view=airtable_service.view_id, max_records=5)
    except Exception as e:
        return JSONResponse(status_code=500, content={"error": str(e)})
    samples = []
    all_keys: set[str] = set()
    for r in rows:
        fields = r.get("fields", {})
        all_keys.update(fields.keys())
        samples.append({"id": r.get("id"), "field_keys": sorted(fields.keys())})
    return {"all_field_names_seen": sorted(all_keys), "samples": samples}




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

