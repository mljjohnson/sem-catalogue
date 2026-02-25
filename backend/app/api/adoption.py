"""
Adoption tracking API - aggregates page_views by time period with filters.
"""
from datetime import datetime, timedelta
from typing import Optional, Literal

from fastapi import APIRouter, Query
from sqlalchemy import select, or_

from app.models.db import get_session
from app.models.tables import PageView

router = APIRouter(prefix="/adoption", tags=["adoption"])

# Development users to exclude when filter is enabled
DEV_USERS = ["Marcus Johnson", "Siddharthan Sembiyan", "Caitlin Hathaway"]

# Hours saved per page view: 10 min = 0.167 hours
HOURS_PER_VIEW = 0.167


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
):
    """
    Get adoption tracking data aggregated by time period.
    Returns time series + summary stats + unique users list.
    """
    with get_session() as session:
        # Base query
        base = select(PageView.viewed_at, PageView.user_name).select_from(PageView)

        # Date range
        start_dt, end_dt = _date_range_filter(date_range)
        if start_dt is not None:
            base = base.where(PageView.viewed_at >= start_dt)
        if end_dt is not None:
            base = base.where(PageView.viewed_at <= end_dt)

        # User filter
        if user_name and user_name.strip():
            base = base.where(PageView.user_name == user_name.strip())

        # Exclude dev users
        if exclude_dev_users and DEV_USERS:
            base = base.where(
                or_(
                    PageView.user_name.is_(None),
                    ~PageView.user_name.in_(DEV_USERS),
                )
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

    # Unique users list (for dropdown) - use same date range and exclude_dev, but not user filter
    with get_session() as session:
        users_q = select(PageView.user_name).where(PageView.user_name.isnot(None)).distinct()
        if start_dt:
            users_q = users_q.where(PageView.viewed_at >= start_dt)
        if end_dt:
            users_q = users_q.where(PageView.viewed_at <= end_dt)
        if exclude_dev_users and DEV_USERS:
            users_q = users_q.where(~PageView.user_name.in_(DEV_USERS))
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
