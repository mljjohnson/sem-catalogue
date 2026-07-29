"""
Adoption tracking API - aggregates page_views by time period with filters.
"""
from datetime import date, datetime, timedelta
from typing import Optional, Literal

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import func, select, or_, desc

from app.models.db import get_session
from app.models.tables import PageView

router = APIRouter(prefix="/adoption", tags=["adoption"])

# Development users to exclude when filter is enabled
DEV_USERS = ["Marcus Johnson", "Siddharthan Sembiyan", "Caitlin Hathaway"]

# Hours saved per page view: 10 min = 0.167 hours
HOURS_PER_VIEW = 0.167

# Friendly labels for known app routes (Next.js pathname, without /catalogue basePath).
ROUTE_LABELS: dict[str, str] = {
    "/": "Catalogue home",
    "/sem": "SEM Catalogue",
    "/sem-catalogue": "SEM Catalogue (legacy)",
    "/content": "Catalogued content",
    "/content-beta": "Catalogued content (legacy)",
    "/content/workspace-det": "Cataloguing workspace",
    "/content/workspace": "Cataloguing workspace (LLM)",
    "/page-views": "Page views dashboard",
    "/daily-tasks": "Daily tasks",
    "/admin": "Admin",
    "/admin/users": "Admins",
    "/admin/scripts": "Script runner",
    "/admin/migration": "DB migration",
    "/data-gaps": "Data gaps",
    "/task-logs": "Task logs",
    "/reports/brand-coverage": "Brand coverage report",
}


def _page_label(route_path: str | None, page_id: str) -> str:
    """Human-readable page label for adoption tables."""
    if route_path:
        if route_path in ROUTE_LABELS:
            return ROUTE_LABELS[route_path]
        if route_path.startswith("/sem-catalogue"):
            return ROUTE_LABELS["/sem-catalogue"]
        if route_path.startswith("/content-beta"):
            return ROUTE_LABELS["/content-beta"]
        return route_path
    if page_id == "dashboard":
        return ROUTE_LABELS["/sem"]
    if page_id.startswith("route:"):
        path = page_id.removeprefix("route:")
        if path in ROUTE_LABELS:
            return ROUTE_LABELS[path]
        if path.startswith("/sem-catalogue"):
            return ROUTE_LABELS["/sem-catalogue"]
        if path.startswith("/content-beta"):
            return ROUTE_LABELS["/content-beta"]
        return path
    return f"SEM page ({page_id[:12]}…)" if len(page_id) > 12 else f"SEM page ({page_id})"


def _catalogue_surface(route_path: str | None, page_id: str) -> str:
    """Classify a page view as sem, content, or other (e.g. per-page SEM detail)."""
    if route_path:
        if route_path.startswith("/content") or route_path.startswith("/content-beta"):
            return "content"
        if route_path.startswith("/sem") or route_path.startswith("/sem-catalogue"):
            return "sem"
    if page_id == "dashboard":
        return "sem"
    pid = page_id or ""
    if pid.startswith("route:/content") or pid.startswith("route:/content-beta"):
        return "content"
    if pid.startswith("route:/sem") or pid.startswith("route:/sem-catalogue"):
        return "sem"
    return "other"


def _route_prefix_clauses(prefix: str) -> list:
    """SQL OR clauses for catalogue surface filters (/sem includes legacy paths)."""
    prefix = prefix.rstrip("/") or "/"
    if prefix == "/sem":
        return [
            PageView.route_path.like("/sem%"),
            PageView.route_path.like("/sem-catalogue%"),
            PageView.page_id == "dashboard",
            PageView.page_id.like("route:/sem%"),
            PageView.page_id.like("route:/sem-catalogue%"),
        ]
    if prefix == "/content":
        return [
            PageView.route_path.like("/content%"),
            PageView.route_path.like("/content-beta%"),
            PageView.page_id.like("route:/content%"),
            PageView.page_id.like("route:/content-beta%"),
        ]
    return [PageView.route_path.like(f"{prefix}%")]


def _apply_common_filters(
    q,
    *,
    start_dt: datetime | None,
    end_dt: datetime | None,
    user_name: str | None,
    exclude_dev_users: bool,
    route_prefix: str | None = None,
):
    if start_dt is not None:
        q = q.where(PageView.viewed_at >= start_dt)
    if end_dt is not None:
        q = q.where(PageView.viewed_at <= end_dt)
    if user_name and user_name.strip():
        q = q.where(PageView.user_name == user_name.strip())
    if exclude_dev_users and DEV_USERS:
        q = q.where(or_(
            PageView.user_name.is_(None),
            ~PageView.user_name.in_(DEV_USERS),
        ))
    if route_prefix and route_prefix.strip():
        clauses = _route_prefix_clauses(route_prefix.strip())
        q = q.where(or_(*clauses))
    return q


def _date_range_filter(date_range: str):
    """Return (start_dt, end_dt) or (None, None) for all-time."""
    now = datetime.utcnow()
    if date_range == "7d":
        start = now - timedelta(days=7)
        return start, now
    if date_range == "month":
        start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        return start, now
    if date_range == "3m":
        start = now - timedelta(days=90)
        return start, now
    if date_range == "6m":
        start = now - timedelta(days=180)
        return start, now
    if date_range == "year":
        start = datetime(now.year - 1, 1, 1)
        end = datetime(now.year - 1, 12, 31, 23, 59, 59)
        return start, end
    # all
    return None, None


@router.get("/data")
async def get_adoption_data(
    granularity: Literal["daily", "weekly", "monthly"] = Query("weekly"),
    date_range: Literal["7d", "month", "3m", "6m", "year", "all"] = Query("3m"),
    user_name: Optional[str] = Query(None, description="Filter by specific user"),
    exclude_dev_users: bool = Query(False, description="Exclude development users"),
    route_prefix: Optional[str] = Query(
        None,
        description="Filter by catalogue surface: /sem or /content",
    ),
):
    """
    Get adoption tracking data aggregated by time period.
    Returns time series + summary stats + unique users list.
    """
    start_dt, end_dt = _date_range_filter(date_range)

    with get_session() as session:
        base = select(PageView.viewed_at, PageView.user_name).select_from(PageView)
        base = _apply_common_filters(
            base,
            start_dt=start_dt,
            end_dt=end_dt,
            user_name=user_name,
            exclude_dev_users=exclude_dev_users,
            route_prefix=route_prefix,
        )
        rows = session.execute(base).fetchall()

    # Aggregate in Python for portability
    from collections import defaultdict

    period_data = defaultdict(lambda: {"pages_viewed": 0, "unique_users": set(), "hours_saved": 0.0})

    for viewed_at, uname in rows:
        if viewed_at is None:
            continue
        dt = viewed_at if isinstance(viewed_at, datetime) else datetime.fromisoformat(str(viewed_at))

        if granularity == "daily":
            key = dt.strftime("%b %d, %y")
        elif granularity == "weekly":
            # Week starting Monday
            start = dt - timedelta(days=dt.weekday())
            key = start.strftime("%b %d, %y")
        else:  # monthly
            key = dt.strftime("%b-%y")

        period_data[key]["pages_viewed"] += 1
        if uname and str(uname).strip():
            period_data[key]["unique_users"].add(str(uname).strip())
        period_data[key]["hours_saved"] += HOURS_PER_VIEW

    # Sort periods chronologically
    def _parse_key(k):
        try:
            if granularity == "monthly":
                return datetime.strptime(k, "%b-%y")
            return datetime.strptime(k, "%b %d, %y")
        except Exception:
            return datetime.min

    sorted_keys = sorted(period_data.keys(), key=_parse_key)

    time_series = [
        {
            "period": k,
            "pagesViewed": period_data[k]["pages_viewed"],
            "uniqueUsers": len(period_data[k]["unique_users"]),
            "hoursSaved": round(period_data[k]["hours_saved"], 1),
        }
        for k in sorted_keys
    ]

    # Summary stats
    total_pages = sum(p["pages_viewed"] for p in period_data.values())
    all_users = set()
    for p in period_data.values():
        all_users.update(p["unique_users"])
    total_hours = sum(p["hours_saved"] for p in period_data.values())
    num_periods = len(period_data) or 1
    avg_per_period = round(total_pages / num_periods, 1) if num_periods else 0

    # Unique users list (for dropdown) - same window/surface, no user filter
    with get_session() as session:
        users_q = select(PageView.user_name).where(PageView.user_name.isnot(None)).distinct()
        users_q = _apply_common_filters(
            users_q,
            start_dt=start_dt,
            end_dt=end_dt,
            user_name=None,
            exclude_dev_users=exclude_dev_users,
            route_prefix=route_prefix,
        )
        user_rows = session.execute(users_q).fetchall()
    unique_users_list = sorted({str(r[0]).strip() for r in user_rows if r[0] and str(r[0]).strip()})

    return {
        "timeSeries": time_series,
        "summary": {
            "totalPageViews": total_pages,
            "uniqueUsers": len(all_users),
            "hoursSaved": round(total_hours, 1),
            "avgPageViewsPerPeriod": avg_per_period,
        },
        "uniqueUsersList": unique_users_list,
    }


@router.get("/events")
async def get_adoption_events(
    date_range: Literal["7d", "month", "3m", "6m", "year", "all"] = Query("3m"),
    user_name: Optional[str] = Query(None, description="Filter by specific user"),
    exclude_dev_users: bool = Query(False, description="Exclude development users"),
    route_prefix: Optional[str] = Query(None, description="Filter routes starting with this path, e.g. /content"),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """Recent page-view events with user and page/route for the adoption dashboard."""
    start_dt, end_dt = _date_range_filter(date_range)

    with get_session() as session:
        count_q = select(func.count(PageView.id))
        count_q = _apply_common_filters(
            count_q,
            start_dt=start_dt,
            end_dt=end_dt,
            user_name=user_name,
            exclude_dev_users=exclude_dev_users,
            route_prefix=route_prefix,
        )
        total = int(session.execute(count_q).scalar() or 0)

        rows_q = select(PageView)
        rows_q = _apply_common_filters(
            rows_q,
            start_dt=start_dt,
            end_dt=end_dt,
            user_name=user_name,
            exclude_dev_users=exclude_dev_users,
            route_prefix=route_prefix,
        )
        rows = session.execute(
            rows_q.order_by(desc(PageView.viewed_at)).limit(limit).offset(offset)
        ).scalars().all()

    items = [
        {
            "id": row.id,
            "viewedAt": row.viewed_at.isoformat() if row.viewed_at else None,
            "userName": row.user_name,
            "userEmail": row.user_email,
            "routePath": row.route_path,
            "pageId": row.page_id,
            "pageLabel": _page_label(row.route_path, row.page_id),
            "surface": _catalogue_surface(row.route_path, row.page_id),
        }
        for row in rows
    ]

    return {"items": items, "total": total, "limit": limit, "offset": offset}


@router.get("/page-breakdown")
async def get_adoption_page_breakdown(
    date_range: Literal["7d", "month", "3m", "6m", "year", "all"] = Query("3m"),
    user_name: Optional[str] = Query(None),
    exclude_dev_users: bool = Query(False),
    route_prefix: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=200),
):
    """Top viewed pages/routes in the selected window."""
    start_dt, end_dt = _date_range_filter(date_range)

    with get_session() as session:
        q = select(
            PageView.route_path,
            PageView.page_id,
            func.count(PageView.id).label("views"),
            func.count(func.distinct(PageView.user_email)).label("unique_users"),
        ).select_from(PageView)
        q = _apply_common_filters(
            q,
            start_dt=start_dt,
            end_dt=end_dt,
            user_name=user_name,
            exclude_dev_users=exclude_dev_users,
            route_prefix=route_prefix,
        )
        q = q.group_by(PageView.route_path, PageView.page_id)
        q = q.order_by(desc("views")).limit(limit)
        rows = session.execute(q).all()

    items = [
        {
            "routePath": route_path,
            "pageId": page_id,
            "pageLabel": _page_label(route_path, page_id),
            "views": int(views or 0),
            "uniqueUsers": int(unique_users or 0),
        }
        for route_path, page_id, views, unique_users in rows
    ]
    return {"items": items}


# ─── Cross-tool export (mi-homepage /adoption dashboard) ─────────────────────
#
# Standardized ToolAdoption payload consumed by the mi-homepage dashboard at
# https://(staging.)marketplaceinnovate.co/adoption.
#
# Shape MUST match `ToolAdoption` in mi-homepage/lib/adoption/types.ts.
#
# Reuses the same PageView table the existing /sem-api/adoption/data endpoint
# queries, with HOURS_PER_VIEW kept consistent so this card's hours-saved
# matches what users see on the per-tool page.

_MI_SLUG = "sem-catalogue"


def _mi_range_to_from(range_: str) -> Optional[datetime]:
    """Translate mi-homepage range tokens to a UTC datetime lower bound."""
    days = {"7d": 7, "30d": 30, "90d": 90, "365d": 365}.get(range_)
    if days is None:
        return None
    return datetime.utcnow() - timedelta(days=days)


def _mi_bucket_key(dt: datetime, granularity: str) -> str:
    """Return an ISO yyyy-mm-dd key for the period dt falls into."""
    if granularity == "daily":
        return dt.date().isoformat()
    if granularity == "weekly":
        monday = dt - timedelta(days=dt.weekday())
        return monday.date().isoformat()
    # monthly → first of the month
    return dt.replace(day=1).date().isoformat()


def _mi_summarise(trend: list[dict], *, unit: Optional[str] = None,
                  total_override: Optional[float] = None) -> dict:
    """Build a MetricSummary. deltaPct uses naive halving to match mi-homepage's mock."""
    total = total_override if total_override is not None else sum(p["value"] for p in trend)
    mid = len(trend) // 2
    a = sum(p["value"] for p in trend[:mid])
    b = sum(p["value"] for p in trend[mid:])
    delta_pct = None if a == 0 else ((b - a) / a) * 100.0
    out: dict = {"total": total, "trend": trend}
    if unit is not None:
        out["unit"] = unit
    if delta_pct is not None:
        out["deltaPct"] = round(delta_pct, 1)
    return out


@router.get("/mi-export")
async def adoption_mi_export(
    range: Literal["7d", "30d", "90d", "365d", "all"] = Query("30d"),
    granularity: Literal["daily", "weekly", "monthly"] = Query("daily"),
    hideDevUsers: bool = Query(True, alias="hideDevUsers"),
    route_prefix: Optional[str] = Query(
        None,
        description="Limit to app routes under this path, e.g. /sem or /content",
    ),
    slug: Optional[str] = Query(
        None,
        description="Tool slug echoed in the response (default: sem-catalogue)",
    ),
):
    """Return sem-catalogue adoption data in the ToolAdoption shape.

    Aggregates rows from `page_views`, with per-period totals (events,
    unique users, hours saved) and a leaderboard of the top 25 users in the
    selected window. Pass route_prefix to scope to SEM (/sem) or content
    (/content) surfaces within the catalogue app.
    """
    cutoff = _mi_range_to_from(range)
    export_slug = slug.strip() if slug and slug.strip() else _MI_SLUG

    with get_session() as session:
        q = select(PageView.viewed_at, PageView.user_name, PageView.user_email)
        if cutoff is not None:
            q = q.where(PageView.viewed_at >= cutoff)
        if hideDevUsers and DEV_USERS:
            q = q.where(or_(
                PageView.user_name.is_(None),
                ~PageView.user_name.in_(DEV_USERS),
            ))
        q = _apply_common_filters(
            q,
            start_dt=None,
            end_dt=None,
            user_name=None,
            exclude_dev_users=False,
            route_prefix=route_prefix,
        )
        rows = session.execute(q).fetchall()

    # Bucket the raw rows in Python so granularity logic stays in one place
    # and matches the FE expectations (ISO date keys, Monday-aligned weeks).
    period_events: dict[str, int] = {}
    period_users:  dict[str, set] = {}
    leaderboard:   dict[str, dict] = {}
    distinct_users: set[str] = set()

    for viewed_at, user_name, user_email in rows:
        if viewed_at is None:
            continue
        dt = viewed_at if isinstance(viewed_at, datetime) else datetime.fromisoformat(str(viewed_at))
        key = _mi_bucket_key(dt, granularity)
        period_events[key] = period_events.get(key, 0) + 1
        period_users.setdefault(key, set())

        # Use email as the identity key when available, fall back to name —
        # mirrors the leaderboard's per-user dedupe.
        user_key = (user_email or user_name or "").strip()
        if user_key:
            period_users[key].add(user_key)
            distinct_users.add(user_key)
            row = leaderboard.setdefault(user_key, {
                "name": (user_name or user_key.split("@")[0] or "Unknown").strip(),
                "email": (user_email or "").strip(),
                "primary": 0,
                "lastEventAt": None,
            })
            row["primary"] += 1
            last = row["lastEventAt"]
            iso = dt.isoformat()
            if last is None or iso > last:
                row["lastEventAt"] = iso

    sorted_keys = sorted(period_events.keys())
    primary_trend = [{"date": k, "value": period_events[k]}              for k in sorted_keys]
    users_trend   = [{"date": k, "value": len(period_users.get(k, ()))}  for k in sorted_keys]
    # Hours-saved per period uses the same HOURS_PER_VIEW constant the
    # existing /adoption/data endpoint uses, so the per-tool page and the
    # homepage agree to the decimal.
    hours_trend   = [{"date": k, "value": round(period_events[k] * HOURS_PER_VIEW, 1)}
                     for k in sorted_keys]

    total_events = sum(period_events.values())
    total_hours  = round(total_events * HOURS_PER_VIEW, 1)
    total_users  = len(distinct_users)

    leaderboard_rows = sorted(
        leaderboard.values(),
        key=lambda r: r["primary"],
        reverse=True,
    )[:25]
    # Mirror lastEventAt into lastSeenAt — sem-catalogue doesn't distinguish
    # the two today (every event IS a page view).
    for r in leaderboard_rows:
        r["lastSeenAt"] = r["lastEventAt"]

    return {
        "slug":         export_slug,
        "range":        range,
        "granularity":  granularity,
        "hideDevUsers": hideDevUsers,
        "primary":      _mi_summarise(primary_trend, unit="page views",
                                      total_override=total_events),
        "hoursSaved":   _mi_summarise(hours_trend, unit="h",
                                      total_override=total_hours),
        "uniqueUsers":  _mi_summarise(users_trend, total_override=total_users),
        "leaderboard":  leaderboard_rows,
    }
