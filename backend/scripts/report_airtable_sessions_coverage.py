#!/usr/bin/env python3
"""
Report: every inventory URL with an Airtable ID vs Silver GA sessions (rolling window).

Uses the same semantics as daily session sync:
  - Silver table: SILVER_PAGE_VIEWS_TABLE (default fm-silver-layer.ga_base.page_views)
  - Window: BQ_SESSIONS_WINDOW_DAYS (default 30) on event_date
  - Path normalization and optional /l/ filter: BQ_SESSIONS_LISTICLE_PATH_ONLY (default true)
  - Query job project: SILVER_BQ_QUERY_PROJECT or table project

If BQ_SESSIONS_SOURCE=gold, loads the full aggregated page-views query in memory and joins in Python
(same as BigQueryIntegrationService); use for smaller runs or when matching legacy Gold.

Inventory rows match `scripts/database/sync_sessions_from_bigquery.py` by default:
  `airtable_id IS NOT NULL` (and non-empty url) — all matching rows, no `catalogued=1` filter.
  Optional `--latest-per-page` dedupes to latest `id` per `page_id` (listing-style).

Usage (from backend/):
  python scripts/report_airtable_sessions_coverage.py -o data/exports/airtable_sessions_coverage.csv
  python scripts/report_airtable_sessions_coverage.py --excel data/exports/airtable_sessions.xlsx
  python scripts/report_airtable_sessions_coverage.py --excel data/exports/airtable_sessions.xlsx --no-csv
  python scripts/report_airtable_sessions_coverage.py --latest-per-page --catalogued-only
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from dotenv import load_dotenv


def _write_sessions_excel(path: Path, rows: list[dict[str, Any]]) -> None:
    """Excel: URL, Airtable id, session columns + How to read sheet."""
    path.parent.mkdir(parents=True, exist_ok=True)
    slim = [
        {
            "URL": r["url"],
            "Airtable record ID": r["airtable_id"],
            "Sessions (30d, BigQuery)": r["sessions_rolling_window"],
            "Has sessions in BQ": r["has_sessions"],
        }
        for r in rows
    ]
    df = pd.DataFrame(slim)
    notes = pd.DataFrame(
        {
            "Meaning": [
                "Sessions (30d, BigQuery): COUNT(DISTINCT session_id) from Silver for the configured event_date window and filters (see .env: BQ_SESSIONS_WINDOW_DAYS, etc.).",
                "NA = that URL path was not present in the BigQuery aggregate for this run — not available in BQ for this export (not the same as zero sessions).",
                "0 = path is in BigQuery with zero distinct sessions in the window.",
                "Has sessions in BQ: yes / no / NA (NA when session data is unavailable).",
            ]
        }
    )
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name="Sessions", index=False)
        notes.to_excel(writer, sheet_name="How to read", index=False)

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))

from urllib.parse import urlparse

from google.cloud import bigquery
from sqlalchemy import and_, func, select

from app.models.db import get_session
from app.models.tables import PageSEMInventory
from app.services.bigquery_page_views import (
    BigQueryPageViews,
    bq_sessions_use_gold_source,
    sessions_bigquery_project_id,
)
from app.core.config import settings

# Match verify_silver_ga_page_views.py / Silver SQL in bigquery_page_views.py
_BQ_STRIP_VISIT_PAGE = r"(\?|#).*"
_BQ_EMPTY = "''"


def _normalize_path(url: str) -> str:
    """Same rules as BigQueryIntegrationService.normalize_url_for_comparison."""
    if not url:
        return ""
    try:
        url_str = str(url).strip()
        if not url_str:
            return ""
        if url_str.startswith(("http://", "https://")):
            path = urlparse(url_str.lower()).path
        else:
            path = url_str.lower()
        if "?" in path:
            path = path.split("?")[0]
        if "#" in path:
            path = path.split("#")[0]
        path = path.rstrip("/")
        return path if path else ""
    except Exception:
        return str(url).lower().strip() if url else ""


def _silver_table_fq() -> str:
    return os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views").strip().strip("`")


def _window_days() -> int:
    return max(1, int(os.getenv("BQ_SESSIONS_WINDOW_DAYS", "30")))


def _listicle_only() -> bool:
    return os.getenv("BQ_SESSIONS_LISTICLE_PATH_ONLY", "true").lower() in ("1", "true", "yes")


def load_inventory_rows(
    *,
    latest_per_page_id: bool,
    catalogued_only: bool,
    active_only: bool,
) -> list[dict]:
    """Rows with airtable_id; optional latest version per page_id."""
    with get_session() as session:
        base = select(PageSEMInventory).where(
            PageSEMInventory.airtable_id.isnot(None),
            PageSEMInventory.url.isnot(None),
            PageSEMInventory.url != "",
        )
        if catalogued_only:
            base = base.where(PageSEMInventory.catalogued == 1)
        if active_only:
            base = base.where(PageSEMInventory.page_status == "Active")

        if latest_per_page_id:
            sub = (
                select(
                    PageSEMInventory.page_id.label("pid"),
                    func.max(PageSEMInventory.id).label("max_id"),
                )
                .where(PageSEMInventory.airtable_id.isnot(None))
                .where(PageSEMInventory.url.isnot(None))
                .where(PageSEMInventory.url != "")
            )
            if catalogued_only:
                sub = sub.where(PageSEMInventory.catalogued == 1)
            if active_only:
                sub = sub.where(PageSEMInventory.page_status == "Active")
            sub = sub.group_by(PageSEMInventory.page_id).subquery()

            q = select(PageSEMInventory).join(
                sub,
                and_(
                    PageSEMInventory.page_id == sub.c.pid,
                    PageSEMInventory.id == sub.c.max_id,
                ),
            )
        else:
            q = base

        rows = list(session.scalars(q))

    out: list[dict] = []
    for r in rows:
        out.append(
            {
                "id": r.id,
                "page_id": r.page_id,
                "url": r.url,
                "airtable_id": r.airtable_id,
                "page_status": r.page_status,
                "catalogued": r.catalogued,
                "normalized_path": _normalize_path(r.url),
            }
        )
    return out


def get_bq_client_for_table(table_fq: str) -> bigquery.Client:
    project = os.getenv("SILVER_BQ_QUERY_PROJECT") or table_fq.strip().strip("`").split(".")[0]
    if not project:
        project = os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT")
    bq = BigQueryPageViews(project_id=project, credentials_path=settings.google_application_credentials)
    return bq.client


def fetch_sessions_silver_batched(
    paths: list[str],
    *,
    table_fq: str,
    batch_size: int,
) -> dict[str, Optional[int]]:
    """normalized_path -> distinct session count if path appears in Silver window; None if no matching rows (not same as 0)."""
    days = _window_days()
    listicle_sql = "AND visit_page LIKE '%/l/%'" if _listicle_only() else ""
    pat = _BQ_STRIP_VISIT_PAGE
    emp = _BQ_EMPTY

    client = get_bq_client_for_table(table_fq)
    combined: dict[str, Optional[int]] = {}

    for i in range(0, len(paths), batch_size):
        batch = paths[i : i + batch_size]
        params = [bigquery.ArrayQueryParameter("paths", "STRING", batch)]
        sql = f"""
        WITH inv AS (
          SELECT path FROM UNNEST(@paths) AS path
        ),
        cleaned AS (
          SELECT
            session_id,
            LOWER(RTRIM(
              IF(
                REGEXP_CONTAINS(REGEXP_REPLACE(visit_page, r'{pat}', {emp}), r'^https?://'),
                REGEXP_REPLACE(REGEXP_REPLACE(visit_page, r'{pat}', {emp}), r'^https?://[^/]+', {emp}),
                REGEXP_REPLACE(visit_page, r'{pat}', {emp})
              ),
              '/'
            )) AS path_norm
          FROM `{table_fq}`
          WHERE event_date > DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)
          {listicle_sql}
        ),
        agg AS (
          SELECT path_norm, COUNT(DISTINCT session_id) AS sessions
          FROM cleaned
          GROUP BY path_norm
        )
        SELECT
          i.path AS inventory_path,
          a.sessions AS sessions
        FROM inv i
        LEFT JOIN agg a ON LOWER(RTRIM(i.path, '/')) = a.path_norm
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        df = client.query(sql, job_config=job_config).result().to_dataframe()
        for _, row in df.iterrows():
            p = str(row["inventory_path"])
            s = row["sessions"]
            if pd.isna(s):
                combined[p] = None
            else:
                v = int(s)
                if p not in combined or combined[p] is None:
                    combined[p] = v
                else:
                    combined[p] = max(combined[p], v)

    return combined


def fetch_sessions_gold_full() -> dict[str, int]:
    """Path (normalized) -> max sessions across properties (paths omitted were not in BQ aggregate)."""
    bq = BigQueryPageViews(
        project_id=sessions_bigquery_project_id(),
        credentials_path=settings.google_application_credentials,
    )
    df = bq.run_page_views_analysis()
    out: dict[str, int] = {}
    for _, row in df.iterrows():
        n = _normalize_path(row["visit_page"])
        s = int(row["sessions"])
        out[n] = max(out.get(n, 0), s)
    return out


def main() -> int:
    parser = argparse.ArgumentParser(
        description="List all DB URLs with Airtable IDs and whether they have sessions in BQ (Silver default)."
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="CSV output path (default: data/exports/airtable_sessions_coverage_<ts>.csv unless --no-csv)",
    )
    parser.add_argument(
        "--excel",
        type=Path,
        default=None,
        metavar="PATH.xlsx",
        help="Write Excel with URL + Airtable ID + session columns (and a 'How to read' sheet)",
    )
    parser.add_argument(
        "--no-csv",
        action="store_true",
        help="Do not write CSV (use with --excel only)",
    )
    parser.add_argument(
        "--latest-per-page",
        action="store_true",
        help="Only the latest row per page_id (MAX(id)); default matches daily sync (all rows with airtable_id)",
    )
    parser.add_argument(
        "--catalogued-only",
        action="store_true",
        help="Only rows with catalogued=1 (matches listing-style inventory)",
    )
    parser.add_argument(
        "--active-only",
        action="store_true",
        help="Only page_status=Active",
    )
    parser.add_argument("--batch-size", type=int, default=400, help="Silver UNNEST batch size")
    parser.add_argument(
        "--table",
        default=None,
        help="Override Silver table FQ (default: env SILVER_PAGE_VIEWS_TABLE)",
    )
    args = parser.parse_args()
    load_dotenv(backend_dir / ".env", override=True)

    rows = load_inventory_rows(
        latest_per_page_id=args.latest_per_page,
        catalogued_only=args.catalogued_only,
        active_only=args.active_only,
    )

    if not rows:
        print("No rows found (check filters).", file=sys.stderr)
        return 1

    # Gold: only ints in map — .get(path) None means not in BQ. Silver: value None means no matching rows (NA).
    path_to_sessions: dict[str, Any] = {}

    if bq_sessions_use_gold_source():
        print("BQ_SESSIONS_SOURCE=gold: loading full aggregated page views (in-memory join)...")
        path_to_sessions = fetch_sessions_gold_full()
    else:
        table_fq = (args.table or _silver_table_fq()).strip().strip("`")
        days = _window_days()
        print(
            f"Silver: table={table_fq}, event_date window={days} days, "
            f"listicle_only={_listicle_only()}"
        )
        unique_paths = []
        seen: set[str] = set()
        for r in rows:
            p = r["normalized_path"]
            if not p:
                continue
            if p not in seen:
                seen.add(p)
                unique_paths.append(p)

        print(f"Inventory rows: {len(rows)}, distinct normalized paths: {len(unique_paths)}")
        path_to_sessions = fetch_sessions_silver_batched(
            unique_paths,
            table_fq=table_fq,
            batch_size=args.batch_size,
        )

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_utc")

    if args.no_csv:
        out_path = None
    else:
        out_path = args.output
        if out_path is None:
            out_path = Path("data/exports") / f"airtable_sessions_coverage_{stamp}.csv"
        if not out_path.is_absolute():
            out_path = backend_dir / out_path

    excel_path = args.excel
    if excel_path is not None and not excel_path.is_absolute():
        excel_path = backend_dir / excel_path

    if out_path is None and excel_path is None:
        print("Specify --output CSV and/or --excel PATH.xlsx", file=sys.stderr)
        return 1

    matched_gt0 = 0
    matched_eq0 = 0
    not_in_bq_na = 0
    missing_path = 0

    fieldnames = [
        "airtable_id",
        "page_id",
        "url",
        "page_status",
        "catalogued",
        "normalized_path",
        "sessions_rolling_window",
        "has_sessions",
    ]

    def _session_cell_and_flag(p: str) -> tuple[str, str]:
        """Returns (sessions_rolling_window cell, has_sessions: yes|no|NA)."""
        if not p:
            return "NA", "NA"
        v = path_to_sessions.get(p)
        if bq_sessions_use_gold_source():
            if v is None:
                return "NA", "NA"
            iv = int(v)
            if iv > 0:
                return str(iv), "yes"
            return "0", "no"
        # Silver: explicit None in map = no matching Silver rows (NA), not zero traffic
        if v is None:
            return "NA", "NA"
        iv = int(v)
        if iv > 0:
            return str(iv), "yes"
        return "0", "no"

    export_rows: list[dict[str, Any]] = []
    for r in rows:
        p = r["normalized_path"]
        sess_cell, has_cell = _session_cell_and_flag(p)
        if not p:
            missing_path += 1
        elif sess_cell == "NA":
            not_in_bq_na += 1
        elif sess_cell == "0":
            matched_eq0 += 1
        else:
            matched_gt0 += 1
        export_rows.append(
            {
                "airtable_id": r["airtable_id"],
                "page_id": r["page_id"],
                "url": r["url"],
                "page_status": r["page_status"],
                "catalogued": r["catalogued"],
                "normalized_path": p,
                "sessions_rolling_window": sess_cell,
                "has_sessions": has_cell,
            }
        )

    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(export_rows)

    if excel_path is not None:
        _write_sessions_excel(excel_path, export_rows)

    meta_base = out_path if out_path is not None else excel_path
    meta_path = meta_base.with_name(meta_base.stem + "_summary_" + stamp + ".txt") if meta_base else None
    summary_lines = [
        f"written_at_utc={stamp}",
        f"output_csv={str(out_path.resolve()) if out_path else ''}",
        f"output_excel={str(excel_path.resolve()) if excel_path else ''}",
        f"bq_source={'gold' if bq_sessions_use_gold_source() else 'silver'}",
        f"inventory_sql=like_sync_sessions(airtable_id_set)_latest_per_page={args.latest_per_page}_catalogued_only={args.catalogued_only}_active_only={args.active_only}",
        f"inventory_rows={len(rows)}",
        f"matched_sessions_gt0={matched_gt0}",
        f"matched_sessions_eq0={matched_eq0}",
        f"not_in_bigquery_NA={not_in_bq_na}",
        f"empty_normalized_path={missing_path}",
    ]
    if not bq_sessions_use_gold_source():
        summary_lines.append(f"silver_table={_silver_table_fq()}")
        summary_lines.append(f"window_days={_window_days()}")
        summary_lines.append(f"listicle_only={_listicle_only()}")

    if meta_path is not None:
        meta_path.parent.mkdir(parents=True, exist_ok=True)
        meta_path.write_text("\n".join(summary_lines) + "\n", encoding="utf-8")

    if out_path is not None:
        print(f"Wrote CSV {out_path.resolve()}")
    if excel_path is not None:
        print(f"Wrote Excel {excel_path.resolve()}")
    print(
        f"Summary: matched>0={matched_gt0}, matched=0={matched_eq0}, "
        f"not_in_BQ(NA)={not_in_bq_na}, empty_path={missing_path}"
    )
    if meta_path is not None:
        print(f"Summary file: {meta_path.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
