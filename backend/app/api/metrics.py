import json
import os
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import sqlalchemy as sa
from fastapi import APIRouter, Query

from app.models.db import get_session


router = APIRouter()


def _parse_date(s: Optional[str]) -> date:
    if not s:
        return date.today()
    return datetime.fromisoformat(s).date()


@router.get("/metrics/zero-brands-urls")
def get_zero_brands_urls(status_code: Optional[int] = Query(default=None, description="Filter by status code (200, 404, etc.)")) -> Dict[str, Any]:
    """Get all URLs with zero brands (empty brand_list)."""
    with get_session() as session:
        # Detect database dialect
        dialect = session.bind.dialect.name  # type: ignore[attr-defined]
        
        # Build query based on dialect
        if dialect == "sqlite":
            # SQLite: Check if brand_list is '[]' or NULL
            brand_condition = "(p1.brand_list = '[]' OR p1.brand_list IS NULL OR p1.brand_list = 'null')"
        else:
            # MySQL: Use JSON_LENGTH function
            brand_condition = "(JSON_LENGTH(COALESCE(p1.brand_list, '[]')) = 0 OR p1.brand_list IS NULL)"
        
        # Build status code filter
        status_filter = ""
        if status_code is not None:
            status_filter = f"AND p1.status_code = {status_code}"
        
        query_sql = f"""
            SELECT 
                p1.page_id,
                p1.url,
                p1.first_seen,
                p1.last_seen,
                p1.primary_category,
                p1.vertical,
                p1.page_status,
                p1.status_code
            FROM pages_sem_inventory p1
            INNER JOIN (
                SELECT page_id, MAX(id) as max_id
                FROM pages_sem_inventory
                WHERE catalogued = 1
                  AND airtable_id IS NOT NULL
                GROUP BY page_id
            ) p2 ON p1.page_id = p2.page_id AND p1.id = p2.max_id
            WHERE {brand_condition}
              AND p1.catalogued = 1
              AND p1.airtable_id IS NOT NULL
              {status_filter}
            ORDER BY p1.last_seen DESC, p1.first_seen DESC
        """
        
        rows = session.execute(sa.text(query_sql)).fetchall()
        
        urls = []
        for row in rows:
            # Handle date conversion - might be date object or string
            first_seen = row[2]
            if first_seen and hasattr(first_seen, 'isoformat'):
                first_seen = first_seen.isoformat()
            elif first_seen and isinstance(first_seen, str):
                first_seen = first_seen  # Already a string
            else:
                first_seen = None
            
            last_seen = row[3]
            if last_seen and hasattr(last_seen, 'isoformat'):
                last_seen = last_seen.isoformat()
            elif last_seen and isinstance(last_seen, str):
                last_seen = last_seen  # Already a string
            else:
                last_seen = None
            
            urls.append({
                "page_id": row[0],
                "url": row[1],
                "first_seen": first_seen,
                "last_seen": last_seen,
                "primary_category": row[4],
                "vertical": row[5],
                "page_status": row[6],
                "status_code": row[7],
            })
        
    return {
        "total": len(urls),
        "urls": urls,
    }


def _session_coverage_counts() -> Dict[str, int]:
    """Latest inventory row per page_id (Airtable-linked): BQ matched vs NA (sessions NULL)."""
    with get_session() as session:
        row = session.execute(
            sa.text(
                """
                SELECT
                  SUM(CASE WHEN p1.sessions IS NOT NULL THEN 1 ELSE 0 END) AS matched,
                  SUM(CASE WHEN p1.sessions IS NULL THEN 1 ELSE 0 END) AS na_count,
                  COUNT(*) AS total
                FROM pages_sem_inventory p1
                INNER JOIN (
                  SELECT page_id, MAX(id) AS max_id
                  FROM pages_sem_inventory
                  WHERE airtable_id IS NOT NULL
                  GROUP BY page_id
                ) p2 ON p1.page_id = p2.page_id AND p1.id = p2.max_id
                WHERE p1.airtable_id IS NOT NULL
                """
            )
        ).first()
        if not row:
            return {"matched_in_bq": 0, "not_in_bq_na": 0, "total_airtable_latest": 0}
        return {
            "matched_in_bq": int(row[0] or 0),
            "not_in_bq_na": int(row[1] or 0),
            "total_airtable_latest": int(row[2] or 0),
        }


@router.get("/metrics/dates")
def get_metric_dates(limit: int = Query(default=60, le=365)) -> Dict[str, Any]:
    """Return distinct dates that have task runs, most recent first."""
    with get_session() as session:
        rows = session.execute(
            sa.text(
                """
                SELECT DISTINCT DATE(started_at) AS d
                FROM task_logs
                ORDER BY d DESC
                LIMIT :limit
                """
            ),
            {"limit": limit},
        ).fetchall()
    return {"dates": [r[0].isoformat() for r in rows]}


# Static BigQuery dataset/table/domain mapping
BIGQUERY_DATASETS = [
    {"property": "advisor", "dataset": "fm_advisor_reporting", "table": "00_reports_fm_adv_page_views", "domain": "forbes.com"},
    {"property": "home", "dataset": "fm_home_reporting", "table": "00_reports_fm_hom_page_views", "domain": "forbes.com"},
    {"property": "health", "dataset": "fm_health_reporting", "table": "00_reports_fm_hea_page_views", "domain": "forbes.com"},
    {"property": "betting", "dataset": "fm_betting_reporting", "table": "00_reports_fm_bet_page_views", "domain": "forbes.com"},
    {"property": "dollargeek", "dataset": "fm_dollargeek_tracking", "table": "fm_dol_ga_page_views", "domain": "dollargeek.com"},
    {"property": "expertise", "dataset": "fm_expertise_tracking", "table": "fm_exp_ga_page_views", "domain": "expertise.com"},
]


@router.get("/metrics/bigquery-status")
def get_bigquery_status() -> Dict[str, Any]:
    """
    BigQuery status for sessions sync.

    IMPORTANT: This endpoint is snapshot-only. It does NOT query BigQuery on-demand.
    It reports configured sources plus the latest successful sync time from task_logs.
    """
    from app.services.bigquery_page_views import (
        bq_sessions_use_gold_source,
        sessions_bigquery_project_id,
        sessions_sync_service_account_email,
    )

    last_partition_dates: List[Dict[str, Any]] = []
    error: Optional[str] = None
    query_project_id = sessions_bigquery_project_id()
    sessions_source = "gold" if bq_sessions_use_gold_source() else "silver"
    service_account_email = sessions_sync_service_account_email()

    # Dataset metadata comes from config/env only (no live BQ call).
    if bq_sessions_use_gold_source():
        datasets: List[Dict[str, Any]] = [dict(p) for p in BIGQUERY_DATASETS]
    else:
        table = os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views").strip().strip("`")
        parts = table.split(".")
        datasets = [
            {
                "property": "silver",
                "dataset": parts[1] if len(parts) >= 2 else "",
                "table": parts[2] if len(parts) >= 3 else table,
                "domain": "sessions sync (event_date window)",
            }
        ]

    # Last run snapshot: most recent successful sessions sync task.
    with get_session() as session:
        row = session.execute(
            sa.text(
                """
                SELECT completed_at
                FROM task_logs
                WHERE task_name IN ('sessions_sync', 'sync_sessions_from_bigquery')
                  AND status = 'completed'
                  AND completed_at IS NOT NULL
                ORDER BY completed_at DESC
                LIMIT 1
                """
            )
        ).fetchone()
    latest_sync_completed_at = row[0] if row else None
    latest_sync_str = (
        latest_sync_completed_at.isoformat() if hasattr(latest_sync_completed_at, "isoformat")
        else (str(latest_sync_completed_at) if latest_sync_completed_at is not None else None)
    )

    if bq_sessions_use_gold_source():
        last_partition_dates = [
            {
                "property": p["property"],
                "last_partition_date": latest_sync_str,
                "date_column": "last_successful_sync_at",
            }
            for p in BIGQUERY_DATASETS
        ]
    else:
        last_partition_dates = [
            {
                "property": "silver",
                "last_partition_date": latest_sync_str,
                "date_column": "last_successful_sync_at",
            }
        ]

    session_coverage = _session_coverage_counts()

    return {
        "datasets": datasets,
        "last_partition_dates": last_partition_dates,
        "error": error,
        "query_project_id": query_project_id,
        "sessions_source": sessions_source,
        "service_account_email": service_account_email,
        "session_coverage": session_coverage,
    }


@router.get("/metrics/urls-not-in-bq")
def get_urls_not_in_bq() -> Dict[str, Any]:
    """Latest Airtable-linked row per page where sessions is NULL (path not in BQ aggregate / NA)."""
    with get_session() as session:
        rows = session.execute(
            sa.text(
                """
                SELECT
                  p1.page_id,
                  p1.url,
                  p1.page_status,
                  p1.first_seen,
                  p1.last_seen,
                  p1.status_code
                FROM pages_sem_inventory p1
                INNER JOIN (
                  SELECT page_id, MAX(id) AS max_id
                  FROM pages_sem_inventory
                  WHERE airtable_id IS NOT NULL
                  GROUP BY page_id
                ) p2 ON p1.page_id = p2.page_id AND p1.id = p2.max_id
                WHERE p1.airtable_id IS NOT NULL
                  AND p1.sessions IS NULL
                ORDER BY p1.url
                """
            )
        ).fetchall()

    urls: List[Dict[str, Any]] = []
    for row in rows:
        first_seen = row[3]
        if first_seen and hasattr(first_seen, "isoformat"):
            first_seen = first_seen.isoformat()
        last_seen = row[4]
        if last_seen and hasattr(last_seen, "isoformat"):
            last_seen = last_seen.isoformat()
        urls.append(
            {
                "page_id": row[0],
                "url": row[1],
                "page_status": row[2],
                "first_seen": first_seen if isinstance(first_seen, str) else None,
                "last_seen": last_seen if isinstance(last_seen, str) else None,
                "status_code": row[5],
            }
        )

    return {"total": len(urls), "urls": urls}


@router.get("/metrics/daily")
def get_daily_metrics(d: Optional[str] = Query(default=None)) -> Dict[str, Any]:
    """Aggregate metrics for a given day from task_logs and pages_sem_inventory."""
    day = _parse_date(d)

    with get_session() as session:
        # Task runs for the day
        task_rows = session.execute(
            sa.text(
                """
                SELECT id, task_name, started_at, completed_at, status, stats
                FROM task_logs
                WHERE DATE(started_at) = :day
                ORDER BY started_at ASC
                """
            ),
            {"day": day},
        ).fetchall()

        task_runs: List[Dict[str, Any]] = []
        for r in task_rows:
            task_runs.append(
                {
                    "id": r[0],
                    "task_name": r[1],
                    "started_at": r[2].isoformat() if r[2] else None,
                    "completed_at": r[3].isoformat() if r[3] else None,
                    "status": r[4],
                    "stats": r[5],
                }
            )

        # Aggregate "New Pages" from Airtable sync stats across all runs for the day
        # If multiple runs happened, sum the new_urls from all runs
        # Check both direct airtable_sync runs and daily_tasks_orchestrator runs (which have nested airtable stats)
        # NOTE: "New Pages" only counts new URLs from Airtable, NOT crawler updates.
        # Crawler updates are tracked separately in the crawler task stats as "updated_urls"
        new_pages_from_airtable = 0
        new_pages_normal = 0
        new_pages_cms_variant = 0
        cms_variant_records_count = 0
        has_airtable_run = False
        crawler_updated_count = 0
        crawler_updated_normal = 0
        crawler_updated_cms_variant = 0
        crawler_updated_direct_add = 0
        crawler_updated_direct_add_urls: list[str] = []
        has_crawler_run = False
        
        def _parse_stats(stats_val):
            """Parse stats from string or dict."""
            if isinstance(stats_val, str):
                try:
                    return json.loads(stats_val)
                except:
                    return {}
            return stats_val if isinstance(stats_val, dict) else {}

        def _merge_url_lists(existing: list[str], new_urls) -> list[str]:
            if not isinstance(new_urls, list):
                return existing
            seen = set(existing)
            for url in new_urls:
                if isinstance(url, str) and url and url not in seen:
                    existing.append(url)
                    seen.add(url)
            return existing
        
        for run in task_runs:
            if not run.get("stats"):
                continue
                
            stats = _parse_stats(run["stats"])
            
            # Direct airtable_sync task
            if run["task_name"] == "airtable_sync":
                has_airtable_run = True
                new_urls = stats.get("new_urls", 0)
                if isinstance(new_urls, (int, float)):
                    new_pages_from_airtable += int(new_urls)
                # Extract CMS variant breakdown
                new_normal = stats.get("new_urls_normal", 0)
                new_cms = stats.get("new_urls_cms_variant", 0)
                cms_records = stats.get("cms_variant_records", 0)
                if isinstance(new_normal, (int, float)):
                    new_pages_normal += int(new_normal)
                if isinstance(new_cms, (int, float)):
                    new_pages_cms_variant += int(new_cms)
                if isinstance(cms_records, (int, float)):
                    cms_variant_records_count = max(cms_variant_records_count, int(cms_records))
            
            # Or from orchestrator (nested stats)
            elif run["task_name"] == "daily_tasks_orchestrator" and "airtable" in stats:
                has_airtable_run = True
                airtable_stats = stats["airtable"]
                if isinstance(airtable_stats, dict):
                    new_urls = airtable_stats.get("new_urls", 0)
                    if isinstance(new_urls, (int, float)):
                        new_pages_from_airtable += int(new_urls)
                    # Extract CMS variant breakdown
                    new_normal = airtable_stats.get("new_urls_normal", 0)
                    new_cms = airtable_stats.get("new_urls_cms_variant", 0)
                    cms_records = airtable_stats.get("cms_variant_records", 0)
                    if isinstance(new_normal, (int, float)):
                        new_pages_normal += int(new_normal)
                    if isinstance(new_cms, (int, float)):
                        new_pages_cms_variant += int(new_cms)
                    if isinstance(cms_records, (int, float)):
                        cms_variant_records_count = max(cms_variant_records_count, int(cms_records))
            
            # Crawler updates - check direct check_updated_urls task
            if run["task_name"] == "check_updated_urls":
                has_crawler_run = True
                marked = stats.get("marked_for_recatalogue", 0)
                if isinstance(marked, (int, float)):
                    crawler_updated_count += int(marked)
                # Extract CMS variant breakdown
                marked_normal = stats.get("marked_normal", 0)
                marked_cms = stats.get("marked_cms_variant", 0)
                if isinstance(marked_normal, (int, float)):
                    crawler_updated_normal += int(marked_normal)
                if isinstance(marked_cms, (int, float)):
                    crawler_updated_cms_variant += int(marked_cms)
                marked_direct_add = stats.get("marked_direct_add", 0)
                if isinstance(marked_direct_add, (int, float)):
                    crawler_updated_direct_add += int(marked_direct_add)
                crawler_updated_direct_add_urls = _merge_url_lists(
                    crawler_updated_direct_add_urls,
                    stats.get("marked_direct_add_urls", []),
                )
            
            # Or from orchestrator (nested stats)
            elif run["task_name"] == "daily_tasks_orchestrator" and "crawler" in stats:
                has_crawler_run = True
                crawler_stats = stats["crawler"]
                if isinstance(crawler_stats, dict):
                    # Nested A3 shape: mark counts live under sem / sem_recatalogue
                    # (flat aliases also kept for older readers).
                    sem_mark = crawler_stats.get("sem") or crawler_stats.get(
                        "sem_recatalogue"
                    )
                    mark_src = (
                        sem_mark
                        if isinstance(sem_mark, dict)
                        else crawler_stats
                    )
                    # New key marked_standard; fall back to marked_normal
                    if "marked_standard" in mark_src and "marked_normal" not in mark_src:
                        mark_src = {
                            **mark_src,
                            "marked_normal": mark_src.get("marked_standard", 0),
                        }
                    marked = mark_src.get("marked_for_recatalogue", 0)
                    if isinstance(marked, (int, float)):
                        crawler_updated_count += int(marked)
                    # Extract CMS variant breakdown
                    marked_normal = mark_src.get("marked_normal", 0)
                    marked_cms = mark_src.get("marked_cms_variant", 0)
                    if isinstance(marked_normal, (int, float)):
                        crawler_updated_normal += int(marked_normal)
                    if isinstance(marked_cms, (int, float)):
                        crawler_updated_cms_variant += int(marked_cms)
                    marked_direct_add = mark_src.get("marked_direct_add", 0)
                    if isinstance(marked_direct_add, (int, float)):
                        crawler_updated_direct_add += int(marked_direct_add)
                    crawler_updated_direct_add_urls = _merge_url_lists(
                        crawler_updated_direct_add_urls,
                        mark_src.get("marked_direct_add_urls", []),
                    )

        # Inventory deltas
        inv_counts = session.execute(
            sa.text(
                """
                SELECT
                  SUM(CASE WHEN DATE(first_seen) = :day THEN 1 ELSE 0 END) AS new_pages_db,
                  SUM(CASE WHEN DATE(last_seen) = :day AND catalogued = 1 THEN 1 ELSE 0 END) AS catalogued_today,
                  SUM(CASE WHEN DATE(last_seen) = :day AND status_code = 200 THEN 1 ELSE 0 END) AS sc_200,
                  SUM(CASE WHEN DATE(last_seen) = :day AND status_code BETWEEN 300 AND 399 THEN 1 ELSE 0 END) AS sc_3xx,
                  SUM(CASE WHEN DATE(last_seen) = :day AND status_code = 404 THEN 1 ELSE 0 END) AS sc_404,
                  SUM(CASE WHEN airtable_id IS NOT NULL AND sessions IS NULL THEN 1 ELSE 0 END) AS airtable_has_null_sessions
                FROM pages_sem_inventory
                """
            ),
            {"day": day},
        ).first()
        
        # Count pages with zero brands (only latest catalogued records)
        # brand_list is JSON, so we check if it's empty array [] or NULL
        dialect = session.bind.dialect.name  # type: ignore[attr-defined]
        
        if dialect == "sqlite":
            brand_condition = "(p1.brand_list = '[]' OR p1.brand_list IS NULL OR p1.brand_list = 'null')"
        else:
            brand_condition = "(JSON_LENGTH(COALESCE(p1.brand_list, '[]')) = 0 OR p1.brand_list IS NULL)"
        
        zero_brands_count = session.execute(
            sa.text(
                f"""
                SELECT COUNT(DISTINCT p1.page_id)
                FROM pages_sem_inventory p1
                INNER JOIN (
                    SELECT page_id, MAX(id) as max_id
                    FROM pages_sem_inventory
                    WHERE catalogued = 1
                      AND airtable_id IS NOT NULL
                    GROUP BY page_id
                ) p2 ON p1.page_id = p2.page_id AND p1.id = p2.max_id
                WHERE {brand_condition}
                  AND p1.catalogued = 1
                  AND p1.airtable_id IS NOT NULL
                """
            ),
        ).scalar() or 0

        # Use Airtable stats for "New Pages" if any Airtable sync run exists, otherwise fall back to DB count
        new_pages = new_pages_from_airtable if has_airtable_run else (inv_counts[0] or 0)

        # Extract cataloguer stats (from llm_cataloguing task or orchestrator)
        catalogued_from_airtable = 0
        catalogued_from_crawler = 0
        catalogued_from_direct_add = 0
        catalogued_from_direct_add_urls: list[str] = []
        catalogued_from_backlog = 0
        for run in task_runs:
            if not run.get("stats"):
                continue
            stats = _parse_stats(run["stats"])
            
            # Direct llm_cataloguing task
            if run["task_name"] == "llm_cataloguing":
                from_airtable = stats.get("from_airtable", 0)
                from_crawler = stats.get("from_crawler", 0)
                from_direct_add = stats.get("from_direct_add", 0)
                from_backlog = stats.get("from_backlog", 0)
                if isinstance(from_airtable, (int, float)):
                    catalogued_from_airtable += int(from_airtable)
                if isinstance(from_crawler, (int, float)):
                    catalogued_from_crawler += int(from_crawler)
                if isinstance(from_direct_add, (int, float)):
                    catalogued_from_direct_add += int(from_direct_add)
                catalogued_from_direct_add_urls = _merge_url_lists(
                    catalogued_from_direct_add_urls,
                    stats.get("from_direct_add_urls", []),
                )
                if isinstance(from_backlog, (int, float)):
                    catalogued_from_backlog += int(from_backlog)
            
            # Or from orchestrator (nested stats)
            elif run["task_name"] == "daily_tasks_orchestrator" and "cataloguer" in stats:
                cataloguer_stats = stats["cataloguer"]
                if isinstance(cataloguer_stats, dict):
                    from_airtable = cataloguer_stats.get("from_airtable", 0)
                    from_crawler = cataloguer_stats.get("from_crawler", 0)
                    from_direct_add = cataloguer_stats.get("from_direct_add", 0)
                    from_backlog = cataloguer_stats.get("from_backlog", 0)
                    if isinstance(from_airtable, (int, float)):
                        catalogued_from_airtable += int(from_airtable)
                    if isinstance(from_crawler, (int, float)):
                        catalogued_from_crawler += int(from_crawler)
                    if isinstance(from_direct_add, (int, float)):
                        catalogued_from_direct_add += int(from_direct_add)
                    catalogued_from_direct_add_urls = _merge_url_lists(
                        catalogued_from_direct_add_urls,
                        cataloguer_stats.get("from_direct_add_urls", []),
                    )
                    if isinstance(from_backlog, (int, float)):
                        catalogued_from_backlog += int(from_backlog)

        # Counts summed across runs can exceed unique URLs when the same page is
        # catalogued in multiple orchestrator runs the same day — align with list.
        if catalogued_from_direct_add_urls:
            catalogued_from_direct_add = len(catalogued_from_direct_add_urls)
        if crawler_updated_direct_add_urls:
            crawler_updated_direct_add = len(crawler_updated_direct_add_urls)

        inventory = {
            "new_pages": new_pages,
            "new_pages_normal": new_pages_normal,
            "new_pages_cms_variant": new_pages_cms_variant,
            "cms_variant_records": cms_variant_records_count,
            "crawler_updated": crawler_updated_count,
            "crawler_updated_normal": crawler_updated_normal,
            "crawler_updated_cms_variant": crawler_updated_cms_variant,
            "crawler_updated_direct_add": crawler_updated_direct_add,
            "crawler_updated_direct_add_urls": crawler_updated_direct_add_urls,
            "catalogued_today": inv_counts[1] or 0,
            "catalogued_from_airtable": catalogued_from_airtable,
            "catalogued_from_crawler": catalogued_from_crawler,
            "catalogued_from_direct_add": catalogued_from_direct_add,
            "catalogued_from_direct_add_urls": catalogued_from_direct_add_urls,
            "catalogued_from_backlog": catalogued_from_backlog,
            "status_breakdown": {
                "200": inv_counts[2] or 0,
                "3xx": inv_counts[3] or 0,
                "404": inv_counts[4] or 0,
            },
            "airtable_has_null_sessions": inv_counts[5] or 0,
            "zero_brands_count": zero_brands_count,
        }

        # Sessions sync status (enabled if recent run exists)
        sess_row = session.execute(
            sa.text(
                """
                SELECT MAX(started_at)
                FROM task_logs
                WHERE task_name IN ('sessions_sync','sync_sessions_from_bigquery')
                """
            )
        ).scalar()
        enabled_recently = bool(sess_row)
        last_run_at = sess_row.isoformat() if sess_row else None
        # If no direct sessions_sync task log exists, infer from orchestrator stats
        if not enabled_recently:
            for run in task_runs:
                try:
                    stats = run.get("stats")
                    if isinstance(stats, str):
                        stats = json.loads(stats)
                    if isinstance(stats, dict) and "sessions_sync" in stats:
                        enabled_recently = True
                        last_run_at = run.get("started_at")
                        break
                except Exception:
                    continue

        sessions_status = {
            "enabled_recently": enabled_recently,
            "last_run_at": last_run_at,
        }

    return {
        "date": day.isoformat(),
        "task_runs": task_runs,
        "inventory": inventory,
        "sessions_sync_status": sessions_status,
    }


