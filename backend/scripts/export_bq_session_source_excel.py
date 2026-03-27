#!/usr/bin/env python3
"""
Export BigQuery data to Excel.

Two modes:

  1) Default (--aggregated): same grouped result as session sync
     (property, cleaned visit_page, sessions, live) from get_page_views_query().

  2) Raw (--raw): SELECT * from the Silver page_views table with the same event_date
     window as session counts (BQ_SESSIONS_WINDOW_DAYS). Includes every column stored
     in BigQuery. Rows are capped (--limit) because raw event rows can be huge and
     Excel supports at most 1,048,576 rows.

Raw mode requires Silver (BQ_SESSIONS_SOURCE=silver). Gold uses multiple tables; use aggregated export.

Usage (from backend/):
  python scripts/export_bq_session_source_excel.py -o data/exports/bq_sessions_source_30d.xlsx
  python scripts/export_bq_session_source_excel.py -o data/exports/bq_raw_sample.xlsx --raw --limit 50000
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))

from app.core.config import settings
from app.services.bigquery_page_views import (
    BigQueryPageViews,
    bq_sessions_use_gold_source,
    sessions_bigquery_project_id,
)

EXCEL_MAX_ROWS = 1048576


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Excel export: aggregated session query (default) or raw Silver SELECT *"
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        required=True,
        help="Output .xlsx path",
    )
    parser.add_argument(
        "--aggregated",
        action="store_true",
        help="Export grouped session query (default if neither --aggregated nor --raw)",
    )
    parser.add_argument(
        "--raw",
        action="store_true",
        help="SELECT * from SILVER_PAGE_VIEWS_TABLE for the event_date window (all BQ columns)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=100_000,
        help=f"Max rows for --raw (default 100000; max {EXCEL_MAX_ROWS} for Excel)",
    )
    parser.add_argument(
        "--sheet-name",
        default=None,
        help="Main sheet name (default: Session_source or Raw_page_views)",
    )
    args = parser.parse_args()
    load_dotenv(backend_dir / ".env", override=True)

    raw = args.raw
    aggregated = args.aggregated
    if raw and aggregated:
        print("Use only one of --raw or --aggregated", file=sys.stderr)
        return 1
    if not raw and not aggregated:
        aggregated = True  # default: backward compatible

    out = args.output if args.output.is_absolute() else backend_dir / args.output
    out.parent.mkdir(parents=True, exist_ok=True)

    bq = BigQueryPageViews(
        project_id=sessions_bigquery_project_id(),
        credentials_path=settings.google_application_credentials,
    )

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_utc")
    days = max(1, int(os.getenv("BQ_SESSIONS_WINDOW_DAYS", "30")))
    table = os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views").strip().strip("`")
    listicle = os.getenv("BQ_SESSIONS_LISTICLE_PATH_ONLY", "true")

    if raw:
        if bq_sessions_use_gold_source():
            print(
                "--raw only supports Silver (single table). Set BQ_SESSIONS_SOURCE=silver or omit --raw.",
                file=sys.stderr,
            )
            return 1
        limit = max(1, min(int(args.limit), EXCEL_MAX_ROWS))
        sql = f"""
        SELECT *
        FROM `{table}`
        WHERE event_date > DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)
        ORDER BY event_date DESC
        LIMIT {limit}
        """
        print(f"BQ raw: table={table}, event_date last ~{days} days, LIMIT {limit}")
        print("Running SELECT * ...")
        df = bq.run_query(sql)
        sheet = (args.sheet_name or "Raw_page_views")[:31]
        query_label = "SELECT * FROM Silver page_views (all columns)"
        notes_rows = {
            "Setting": [
                "Generated_utc",
                "Mode",
                "SQL",
                "SILVER_PAGE_VIEWS_TABLE",
                "BQ_SESSIONS_WINDOW_DAYS",
                "Row_limit",
                "Rows_returned",
                "Columns",
            ],
            "Value": [
                stamp,
                "raw",
                "SELECT * ... WHERE event_date > DATE_SUB ... ORDER BY event_date DESC LIMIT n",
                table,
                str(days),
                str(limit),
                str(len(df)),
                ", ".join(map(str, df.columns)),
            ],
        }
    else:
        sql = bq.get_page_views_query()
        print(f"BQ source: {'Gold' if bq_sessions_use_gold_source() else 'Silver'} (aggregated)")
        print("Running session aggregation query...")
        df = bq.run_query(sql)
        sheet = (args.sheet_name or "Session_source")[:31]
        query_label = "BigQueryPageViews.get_page_views_query()"
        notes_rows = {
            "Setting": [
                "Generated_utc",
                "Mode",
                "Query",
                "BQ_SESSIONS_SOURCE",
                "SILVER_PAGE_VIEWS_TABLE",
                "BQ_SESSIONS_WINDOW_DAYS",
                "BQ_SESSIONS_LISTICLE_PATH_ONLY",
                "Rows",
                "Columns",
            ],
            "Value": [
                stamp,
                "aggregated",
                query_label,
                os.getenv("BQ_SESSIONS_SOURCE", "silver"),
                table if not bq_sessions_use_gold_source() else "(Gold unions — see bigquery_page_views.py)",
                str(days),
                listicle,
                str(len(df)),
                ", ".join(map(str, df.columns)),
            ],
        }

    for col in df.select_dtypes(include=["datetimetz"]).columns:
        df[col] = df[col].dt.tz_convert("UTC").dt.tz_localize(None)

    notes = pd.DataFrame(notes_rows)

    with pd.ExcelWriter(out, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet, index=False)
        notes.to_excel(writer, sheet_name="Query_info", index=False)

    print(f"Rows: {len(df):,}; columns ({len(df.columns)}): {list(df.columns)}")
    print(f"Wrote {out.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
