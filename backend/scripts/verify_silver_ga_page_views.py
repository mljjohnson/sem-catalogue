#!/usr/bin/env python3
"""
Verify coverage between SEM catalogue URLs and the unified Silver GA table.

Uses `fm-silver-layer.ga_base.page_views` (override with SILVER_PAGE_VIEWS_TABLE).

Designed to avoid expensive repeated full-table scans:
  1) Default: one grouped query by `property` (cheap).
  2) Optional: sample inventory URLs and batch-match on normalized path (bounded batches).

Requires BigQuery auth (GOOGLE_APPLICATION_CREDENTIALS path or JSON in env, or ADC).
Loads `backend/.env` automatically. Multiline JSON in `.env` is not supported — use a key file path.

Query jobs run in the table's project (e.g. fm-silver-layer) so `GOOGLE_CLOUD_PROJECT=fm-gold-layer` does not
block Silver checks. Override with SILVER_BQ_QUERY_PROJECT if needed.

Usage (from backend/):
  python scripts/verify_silver_ga_page_views.py --properties-only
  python scripts/verify_silver_ga_page_views.py --probe
  python scripts/verify_silver_ga_page_views.py --match-urls --sample 500
  python scripts/verify_silver_ga_page_views.py --match-urls --all --match-days 1 --dump-dir data/exports/silver_verify
  python scripts/verify_silver_ga_page_views.py --dump-visit-pages --dump-since-days 30 -o data/exports/silver_verify/bq_urls.csv
  python scripts/verify_silver_ga_page_views.py --export-recent-rows 100 --excel data/exports/silver_verify/page_views_last100.xlsx

With --match-days 1 (default), only yesterday's rows are scanned; a URL matches if that path had traffic
that day. Use --match-days 7 (etc.) to widen the window if many paths are quiet on a single day.

--dump-visit-pages exports DISTINCT cleaned visit_page values from Silver (see --dump-since-days / --dump-all-dates).
"""
from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))

from google.cloud import bigquery

# Expected BQ `property` labels from product dashboard (image) — informational only
EXPECTED_IMAGE_PROPERTIES = [
    "dollargeek",
    "select_home_warranty",
    "advisor",
    "health",
    "dream_advisor",
    "home",
    "carshield",
    "formations",
    "expertise",
    "rba",
]

DEFAULT_SILVER_TABLE = os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views")

# BigQuery regex body for `r'...'` (strip ?query and #fragment); avoid over-escaping inside Python f-strings.
_BQ_STRIP_VISIT_PAGE = r"(\?|#).*"
# SQL empty string literal — use in f-strings so `', '')` is not parsed as a broken REGEXP_REPLACE.
_BQ_EMPTY = "''"


def _normalize_inventory_path(url_or_path: str) -> str:
    """Same rules as BigQueryIntegrationService.normalize_url_for_comparison (no heavy imports)."""
    if not url_or_path:
        return ""
    try:
        url_str = str(url_or_path).strip()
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
        return str(url_or_path).lower().strip() if url_or_path else ""


def _event_date_sql_filter(match_days: int) -> str:
    """Restrict Silver scan: 1 = calendar yesterday only (fast); N>1 = rolling N days like before."""
    if match_days < 1:
        match_days = 1
    if match_days == 1:
        return "event_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)"
    return f"event_date > DATE_SUB(CURRENT_DATE(), INTERVAL {int(match_days)} DAY)"


def _bq_project_for_table(table_fq: str) -> str | None:
    """First segment of `project.dataset.table` (or None if not FQ)."""
    t = table_fq.strip().strip("`")
    parts = t.split(".")
    if len(parts) >= 2:
        return parts[0]
    return None


def get_client(table_fq: str | None = None) -> bigquery.Client:
    """Use the table's GCP project for query jobs (avoids 403 when GOOGLE_CLOUD_PROJECT is another project)."""
    from app.services.bigquery_page_views import BigQueryPageViews

    t = table_fq or DEFAULT_SILVER_TABLE
    project = os.getenv("SILVER_BQ_QUERY_PROJECT")
    if not project:
        project = _bq_project_for_table(t)
    if not project:
        project = os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT")
    creds = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    bq = BigQueryPageViews(project_id=project, credentials_path=creds)
    return bq.client


def run_df(bq: bigquery.Client, sql: str, params: list | None = None):
    job_config = bigquery.QueryJobConfig()
    if params:
        job_config.query_parameters = params
    job = bq.query(sql, job_config=job_config)
    return job.result().to_dataframe()


def cmd_probe(table: str) -> None:
    sql = f"""
    SELECT *
    FROM `{table}`
    WHERE event_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
    LIMIT 3
    """
    df = run_df(get_client(table), sql)
    print("Columns:", list(df.columns))
    print(df.to_string())


def cmd_properties_only(table: str) -> None:
    sql = f"""
    SELECT
      property,
      COUNT(*) AS row_count,
      COUNT(DISTINCT session_id) AS distinct_sessions,
      COUNT(DISTINCT REGEXP_REPLACE(visit_page, r'{_BQ_STRIP_VISIT_PAGE}', {_BQ_EMPTY})) AS distinct_pages,
      MIN(event_date) AS min_event_date,
      MAX(event_date) AS max_event_date
    FROM `{table}`
    WHERE event_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
    GROUP BY property
    ORDER BY row_count DESC
    """
    df = run_df(get_client(table), sql)
    print("=== Silver GA: last 30 days by property ===\n")
    print(df.to_string(index=False))
    print(f"\nDistinct properties in table: {len(df)}")
    found = set(str(x).lower() for x in df["property"].tolist())
    missing = [p for p in EXPECTED_IMAGE_PROPERTIES if p.lower() not in found]
    extra = sorted(found - set(x.lower() for x in EXPECTED_IMAGE_PROPERTIES))
    if missing:
        print("\nExpected (dashboard image) not present as property in this window:", missing)
    if extra:
        print("\nProperties in Silver but not in dashboard image list (sample):", extra[:20])


def inventory_paths(limit: int | None) -> list[str]:
    """Normalized path-only keys (aligned with BigQueryIntegrationService.normalize_url_for_comparison)."""
    import sqlalchemy as sa
    from app.models.db import get_session

    sql = """
    SELECT DISTINCT url FROM pages_sem_inventory
    WHERE airtable_id IS NOT NULL AND url IS NOT NULL AND url != ''
    """
    if limit:
        sql += f" LIMIT {int(limit)}"
    paths: list[str] = []
    with get_session() as session:
        rows = session.execute(sa.text(sql)).fetchall()
        for (url,) in rows:
            p = _normalize_inventory_path(url)
            if p:
                paths.append(p)
    # Dedupe preserve order
    seen: set[str] = set()
    out: list[str] = []
    for p in paths:
        if p not in seen:
            seen.add(p)
            out.append(p)
    return out


def cmd_match_urls(
    table: str,
    sample: int,
    batch_size: int,
    match_days: int,
    use_all_inventory: bool,
    dump_dir: Path | None,
) -> None:
    """Match inventory paths to Silver using path normalization in SQL."""
    import pandas as pd

    limit = None if use_all_inventory else sample
    all_paths = inventory_paths(limit=limit)
    cap_msg = "all distinct" if use_all_inventory else f"sample cap {sample}"
    print(f"Inventory distinct paths ({cap_msg}): {len(all_paths)}")
    if not all_paths:
        print("No URLs from DB; abort.")
        return

    date_clause = _event_date_sql_filter(match_days)
    window_label = "yesterday (event_date)" if match_days == 1 else f"last ~{match_days} days"

    client = get_client(table)
    matched = 0
    unmatched_examples: list[str] = []
    result_frames: list = []

    for i in range(0, len(all_paths), batch_size):
        batch = all_paths[i : i + batch_size]
        params = [bigquery.ArrayQueryParameter("paths", "STRING", batch)]
        sql = f"""
        WITH inv AS (
          SELECT path FROM UNNEST(@paths) AS path
        ),
        silver_norm AS (
          SELECT DISTINCT
            LOWER(
              RTRIM(
                IF(
                  REGEXP_CONTAINS(REGEXP_REPLACE(visit_page, r'{_BQ_STRIP_VISIT_PAGE}', {_BQ_EMPTY}), r'^https?://'),
                  REGEXP_REPLACE(REGEXP_REPLACE(visit_page, r'{_BQ_STRIP_VISIT_PAGE}', {_BQ_EMPTY}), r'^https?://[^/]+', {_BQ_EMPTY}),
                  REGEXP_REPLACE(visit_page, r'{_BQ_STRIP_VISIT_PAGE}', {_BQ_EMPTY})
                ),
                '/'
              )
            ) AS path_norm
          FROM `{table}`
          WHERE {date_clause}
        )
        SELECT
          i.path AS inventory_path,
          s.path_norm IS NOT NULL AS matched
        FROM inv i
        LEFT JOIN silver_norm s
          ON LOWER(RTRIM(i.path, '/')) = s.path_norm
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        df = client.query(sql, job_config=job_config).result().to_dataframe()
        result_frames.append(df)
        matched += int(df["matched"].sum())
        miss = df[~df["matched"]]["inventory_path"].head(15).tolist()
        unmatched_examples.extend(miss)

    print(f"\n=== Path match ({window_label} in {table}) ===")
    print(f"Matched: {matched} / {len(all_paths)} ({100.0 * matched / len(all_paths):.1f}%)")
    if match_days == 1 and matched < len(all_paths):
        print(
            "(Paths only count if they had ≥1 page view on that calendar day in Silver; "
            "try --match-days 7 to include quieter pages.)"
        )
    if unmatched_examples:
        print("\nSample unmatched inventory paths (check if Silver uses different path shape):")
        for u in unmatched_examples[:15]:
            print(f"  - {u}")

    if dump_dir is not None:
        if not dump_dir.is_absolute():
            dump_dir = backend_dir / dump_dir
        dump_dir = dump_dir.resolve()
        dump_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_utc")
        combined = pd.concat(result_frames, ignore_index=True)
        match_csv = dump_dir / f"silver_inventory_match_{stamp}.csv"
        combined.to_csv(match_csv, index=False)
        print(f"\nWrote match dump: {match_csv}")

        summary_sql = f"""
        SELECT
          property,
          COUNT(*) AS pageviews,
          COUNT(DISTINCT session_id) AS sessions,
          COUNT(DISTINCT REGEXP_REPLACE(visit_page, r'{_BQ_STRIP_VISIT_PAGE}', {_BQ_EMPTY})) AS distinct_pages
        FROM `{table}`
        WHERE {date_clause}
        GROUP BY property
        ORDER BY pageviews DESC
        """
        sum_df = run_df(client, summary_sql)
        summary_csv = dump_dir / f"silver_page_views_summary_{stamp}.csv"
        sum_df.to_csv(summary_csv, index=False)
        print(f"Wrote BQ summary dump: {summary_csv}")

        meta_csv = dump_dir / f"silver_verify_run_{stamp}.csv"
        with meta_csv.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["key", "value"])
            w.writerow(["table", table])
            w.writerow(["match_days", match_days])
            w.writerow(["event_date_filter", date_clause])
            w.writerow(["inventory_paths", len(all_paths)])
            w.writerow(["matched", matched])
            w.writerow(["unmatched", len(all_paths) - matched])
        print(f"Wrote run metadata: {meta_csv}")


def cmd_dump_visit_pages(
    table: str,
    output: Path,
    since_days: int | None,
    dump_all_dates: bool,
) -> None:
    """
    Export DISTINCT (property, cleaned visit_page) from Silver page_views.
    Default: last 30 calendar days of event_date (cheap-ish). Use --dump-all-dates for entire table (expensive).
    """
    if dump_all_dates:
        date_clause = "TRUE"
        window_desc = "all event_date (full table scan — can be slow and costly)"
    elif since_days is not None and since_days > 0:
        date_clause = f"event_date > DATE_SUB(CURRENT_DATE(), INTERVAL {int(since_days)} DAY)"
        window_desc = f"event_date in last ~{since_days} days"
    else:
        date_clause = "event_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)"
        window_desc = "event_date in last ~30 days (default)"

    sql = f"""
    SELECT DISTINCT
      property,
      REGEXP_REPLACE(visit_page, r'{_BQ_STRIP_VISIT_PAGE}', {_BQ_EMPTY}) AS visit_page
    FROM `{table}`
    WHERE {date_clause}
    ORDER BY property, visit_page
    """

    print(f"Fetching distinct visit_page rows from {table} ({window_desc})...")
    df = run_df(get_client(table), sql)
    print(f"Distinct rows: {len(df)}")

    out = output
    if not out.is_absolute():
        out = backend_dir / out
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)
    print(f"Wrote: {out.resolve()}")


def cmd_export_recent_rows(
    table: str,
    limit: int,
    output: Path,
    lookback_days: int,
) -> None:
    """SELECT * from Silver page_views, newest event_date first, write Excel with all columns."""
    import pandas as pd

    if limit < 1:
        raise ValueError("limit must be >= 1")
    lb = max(1, int(lookback_days))
    sql = f"""
    SELECT *
    FROM `{table}`
    WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {lb} DAY)
    ORDER BY event_date DESC
    LIMIT {int(limit)}
    """
    print(f"Fetching last {limit} rows (all columns) from {table}, event_date within last {lb} days...")
    df = run_df(get_client(table), sql)
    print(f"Rows: {len(df)}; columns: {len(df.columns)}")

    out = output
    if not out.is_absolute():
        out = backend_dir / out
    out.parent.mkdir(parents=True, exist_ok=True)
    # Excel cannot store timezone-aware datetimes
    for col in df.select_dtypes(include=["datetimetz"]).columns:
        df[col] = df[col].dt.tz_convert("UTC").dt.tz_localize(None)
    df.to_excel(out, index=False, engine="openpyxl")
    print(f"Wrote Excel: {out.resolve()}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Silver GA page_views vs inventory")
    parser.add_argument(
        "--table",
        default=DEFAULT_SILVER_TABLE,
        help="Fully qualified BigQuery table id",
    )
    parser.add_argument("--probe", action="store_true", help="SELECT * LIMIT 3 (inspect columns)")
    parser.add_argument(
        "--properties-only",
        action="store_true",
        help="Cheap: GROUP BY property for last 30 days (recommended first run)",
    )
    parser.add_argument(
        "--match-urls",
        action="store_true",
        help="Match inventory URL paths to Silver (can be heavier; uses batches)",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        dest="all_inventory",
        help="Use every distinct Airtable inventory URL (ignore --sample)",
    )
    parser.add_argument("--sample", type=int, default=500, help="Max distinct DB URLs for --match-urls when not --all")
    parser.add_argument("--batch-size", type=int, default=400, help="UNNEST batch size for --match-urls")
    parser.add_argument(
        "--match-days",
        type=int,
        default=1,
        help="Silver event_date window: 1 = yesterday only (default, fast); 7/30 = rolling N days",
    )
    parser.add_argument(
        "--dump-dir",
        type=Path,
        default=None,
        help="Write CSV dumps (match rows, BQ summary by property, run metadata)",
    )
    parser.add_argument(
        "--dump-visit-pages",
        action="store_true",
        help="Export DISTINCT property + cleaned visit_page from Silver (see --dump-since-days)",
    )
    parser.add_argument(
        "--dump-since-days",
        type=int,
        default=30,
        metavar="N",
        help="With --dump-visit-pages: only event_date within last N days (default 30). Ignored if --dump-all-dates",
    )
    parser.add_argument(
        "--dump-all-dates",
        action="store_true",
        help="With --dump-visit-pages: no event_date filter (full table; expensive)",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output CSV for --dump-visit-pages (default: data/exports/silver_verify/bq_distinct_visit_pages_<ts>.csv)",
    )
    parser.add_argument(
        "--export-recent-rows",
        type=int,
        default=None,
        metavar="N",
        help="Export N most recent rows (SELECT *, ORDER BY event_date DESC) to --excel",
    )
    parser.add_argument(
        "--excel",
        type=Path,
        default=None,
        help="Output .xlsx path for --export-recent-rows (default: data/exports/silver_verify/page_views_last<N>_<ts>.xlsx)",
    )
    parser.add_argument(
        "--export-lookback-days",
        type=int,
        default=90,
        help="With --export-recent-rows: only consider rows in this event_date window (default 90)",
    )
    args = parser.parse_args()

    # Reload .env from backend (works even when cwd is not backend/)
    load_dotenv(backend_dir / ".env", override=True)

    try:
        if args.export_recent_rows is not None:
            out = args.excel
            if out is None:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_utc")
                out = Path("data/exports/silver_verify") / f"page_views_last_{args.export_recent_rows}_{stamp}.xlsx"
            cmd_export_recent_rows(
                args.table,
                limit=args.export_recent_rows,
                output=out,
                lookback_days=args.export_lookback_days,
            )
        elif args.dump_visit_pages:
            out = args.output
            if out is None:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_utc")
                out = Path("data/exports/silver_verify") / f"bq_distinct_visit_pages_{stamp}.csv"
            cmd_dump_visit_pages(
                args.table,
                output=out,
                since_days=None if args.dump_all_dates else args.dump_since_days,
                dump_all_dates=args.dump_all_dates,
            )
        elif args.probe:
            cmd_probe(args.table)
        elif args.properties_only:
            cmd_properties_only(args.table)
        elif args.match_urls:
            cmd_match_urls(
                args.table,
                sample=args.sample,
                batch_size=args.batch_size,
                match_days=args.match_days,
                use_all_inventory=args.all_inventory,
                dump_dir=args.dump_dir,
            )
        else:
            parser.print_help()
            print("\nTip: run with --properties-only first.")
            return 1
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        raise
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
