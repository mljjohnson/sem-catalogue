from typing import List, Optional
import os
import json
import urllib.request

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse
import io
import csv
import sqlalchemy as sa
import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from app.models.db import get_session
from app.models.tables import PageSEMInventory, PageView
from sqlalchemy import select
from app.api.routes_ai import router as ai_router
from app.api.data_gaps import router as data_gaps_router
from app.api.task_logs import router as task_logs_router
from app.api.metrics import router as metrics_router
from app.api.routes_utils import router as utils_router
from app.services.pages import query_pages
from app.utils.user_auth import extract_user_info
from fastapi import Request, Header, Depends

router = APIRouter()


@router.get("/healthz")
def health() -> dict:
    return {"status": "ok"}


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

