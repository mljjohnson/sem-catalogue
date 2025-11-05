import json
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
        has_airtable_run = False
        crawler_updated_count = 0
        has_crawler_run = False
        
        def _parse_stats(stats_val):
            """Parse stats from string or dict."""
            if isinstance(stats_val, str):
                try:
                    return json.loads(stats_val)
                except:
                    return {}
            return stats_val if isinstance(stats_val, dict) else {}
        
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
            
            # Or from orchestrator (nested stats)
            elif run["task_name"] == "daily_tasks_orchestrator" and "airtable" in stats:
                has_airtable_run = True
                airtable_stats = stats["airtable"]
                if isinstance(airtable_stats, dict):
                    new_urls = airtable_stats.get("new_urls", 0)
                    if isinstance(new_urls, (int, float)):
                        new_pages_from_airtable += int(new_urls)
            
            # Crawler updates - check direct check_updated_urls task
            if run["task_name"] == "check_updated_urls":
                has_crawler_run = True
                marked = stats.get("marked_for_recatalogue", 0)
                if isinstance(marked, (int, float)):
                    crawler_updated_count += int(marked)
            
            # Or from orchestrator (nested stats)
            elif run["task_name"] == "daily_tasks_orchestrator" and "crawler" in stats:
                has_crawler_run = True
                crawler_stats = stats["crawler"]
                if isinstance(crawler_stats, dict):
                    marked = crawler_stats.get("marked_for_recatalogue", 0)
                    if isinstance(marked, (int, float)):
                        crawler_updated_count += int(marked)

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

        # Use Airtable stats for "New Pages" if any Airtable sync run exists, otherwise fall back to DB count
        new_pages = new_pages_from_airtable if has_airtable_run else (inv_counts[0] or 0)

        inventory = {
            "new_pages": new_pages,
            "crawler_updated": crawler_updated_count,
            "catalogued_today": inv_counts[1] or 0,
            "status_breakdown": {
                "200": inv_counts[2] or 0,
                "3xx": inv_counts[3] or 0,
                "404": inv_counts[4] or 0,
            },
            "airtable_has_null_sessions": inv_counts[5] or 0,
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


