#!/usr/bin/env python3
"""
Re-check rows that show NA in `airtable_unique_urls_with_sessions` (or similar Excel/CSV).

For each NA row we compare against Silver BigQuery in two ways:

  1) **Strict path** — same normalization as session sync / reports (path only, query stripped).
  2) **Full URL (no query)** — `LOWER(REGEXP_REPLACE(visit_page,'(\\?|#).*',''))` equals the Airtable
     URL with query/hash stripped. Catches cases where BQ stores a full URL string and path-only
     matching differs.

Output Excel: original columns + `bq_sessions_strict_path`, `bq_sessions_full_url_match`, `verdict`.

Usage (from backend/):
  python scripts/verify_na_urls_bq_match.py -i data/exports/airtable_unique_urls_with_sessions.xlsx
  python scripts/verify_na_urls_bq_match.py -i data/exports/airtable_unique_urls_with_sessions.xlsx -o data/exports/na_verification.xlsx
"""
from __future__ import annotations

import argparse
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv

from google.cloud import bigquery

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))

from app.core.config import settings
from app.services.bigquery_page_views import BigQueryPageViews, bq_sessions_use_gold_source, sessions_bigquery_project_id


def _load_report_module():
    path = Path(__file__).resolve().parent / "report_airtable_sessions_coverage.py"
    spec = importlib.util.spec_from_file_location("report_airtable_sessions_coverage", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def _find_url_column(df: pd.DataFrame) -> str | None:
    for c in df.columns:
        if c.strip().lower() == "url":
            return c
    for c in df.columns:
        cl = c.lower()
        if "url" in cl and "normalized" not in cl:
            return c
    return None


def _find_sessions_column(df: pd.DataFrame) -> str | None:
    """Prefer 'Sessions (30d, BigQuery)' — not 'Has sessions in BQ'."""
    for c in df.columns:
        cl = c.lower()
        if "has" in cl and "session" in cl:
            continue
        if "session" in cl and ("bigquery" in cl or "30d" in cl):
            return c
    for c in df.columns:
        cl = c.lower()
        if "has" in cl:
            continue
        if "session" in cl:
            return c
    return None


def _find_normalized_path_column(df: pd.DataFrame) -> str | None:
    for c in df.columns:
        if "normalized" in c.lower() and "path" in c.lower():
            return c
    return None


def _is_na_cell(v: Any) -> bool:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return True
    s = str(v).strip().upper()
    return s in ("NA", "N/A", "#N/A", "")


def _get_bq_client(table_fq: str) -> bigquery.Client:
    project = os.getenv("SILVER_BQ_QUERY_PROJECT") or table_fq.strip().strip("`").split(".")[0]
    bq = BigQueryPageViews(project_id=project, credentials_path=settings.google_application_credentials)
    return bq.client


def _full_url_match_batch(
    client: bigquery.Client,
    table_fq: str,
    full_urls: list[str],
    days: int,
    listicle_sql: str,
) -> dict[str, int]:
    """full_url -> COUNT(DISTINCT session_id) where stripped visit_page = stripped url."""
    if not full_urls:
        return {}
    params = [bigquery.ArrayQueryParameter("full_urls", "STRING", full_urls)]
    # Same strip as elsewhere: ?query and #fragment (BigQuery regex body)
    strip_pat = r"(\?|#).*"
    sql = f"""
    WITH na AS (
      SELECT full_url FROM UNNEST(@full_urls) AS full_url
    )
    SELECT
      na.full_url AS full_url,
      COUNT(DISTINCT b.session_id) AS sessions
    FROM na
    LEFT JOIN `{table_fq}` b
      ON LOWER(REGEXP_REPLACE(b.visit_page, r'{strip_pat}', ''))
         = LOWER(REGEXP_REPLACE(na.full_url, r'{strip_pat}', ''))
      AND b.event_date > DATE_SUB(CURRENT_DATE(), INTERVAL {days} DAY)
      {listicle_sql}
    GROUP BY na.full_url
    """
    job_config = bigquery.QueryJobConfig(query_parameters=params)
    df = client.query(sql, job_config=job_config).result().to_dataframe()
    out: dict[str, int] = {}
    for _, row in df.iterrows():
        out[str(row["full_url"])] = int(row["sessions"] or 0)
    return out


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify NA rows from airtable_unique_urls_with_sessions against BQ (strict path + full URL)"
    )
    parser.add_argument("-i", "--input", type=Path, required=True, help="Excel or CSV from export_airtable_unique_urls --excel")
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output Excel (default: <input_stem>_na_verified.xlsx)",
    )
    parser.add_argument("--batch-size", type=int, default=400, help="URLs per full-URL BQ batch")
    args = parser.parse_args()
    load_dotenv(backend_dir / ".env", override=True)

    if bq_sessions_use_gold_source():
        print("This verifier targets Silver raw table matching. Set BQ_SESSIONS_SOURCE=silver.", file=sys.stderr)
        return 1

    in_path = args.input if args.input.is_absolute() else backend_dir / args.input
    if not in_path.exists():
        print(f"Not found: {in_path}", file=sys.stderr)
        return 1

    suffix = in_path.suffix.lower()
    if suffix == ".csv":
        df = pd.read_csv(in_path)
    else:
        df = pd.read_excel(in_path, sheet_name=0)

    col_url = _find_url_column(df)
    col_sess = _find_sessions_column(df)
    col_norm = _find_normalized_path_column(df)

    if not col_url:
        print("Could not find a URL column (expected column name containing 'url').", file=sys.stderr)
        return 1
    if not col_sess:
        print("Could not find Sessions column (expected name containing 'sessions' and/or 'bigquery').", file=sys.stderr)
        return 1

    mask = df[col_sess].apply(_is_na_cell)
    na_df = df.loc[mask].copy()
    if na_df.empty:
        print("No NA rows found in the Sessions column; nothing to verify.")
        return 0

    print(f"NA rows to verify: {len(na_df)} (of {len(df)} total)")

    rac = _load_report_module()
    table_fq = rac._silver_table_fq().strip().strip("`")
    days = rac._window_days()
    listicle_only = rac._listicle_only()
    listicle_sql = "AND b.visit_page LIKE '%/l/%'" if listicle_only else ""

    # Strict path counts for all distinct normalized paths among NA rows
    paths: list[str] = []
    for _, row in na_df.iterrows():
        p = row.get(col_norm)
        if pd.isna(p) or not str(p).strip():
            p = rac._normalize_path(str(row.get(col_url) or ""))
        p = str(p).strip()
        if p:
            paths.append(p)
    unique_paths = list(dict.fromkeys(paths))

    print(f"Distinct normalized paths among NA rows: {len(unique_paths)}")
    strict_map = rac.fetch_sessions_silver_batched(
        unique_paths,
        table_fq=table_fq,
        batch_size=args.batch_size,
    )

    client = _get_bq_client(table_fq)
    full_urls = [str(u).strip() for u in na_df[col_url].tolist() if str(u).strip()]
    full_url_sessions: dict[str, int] = {}
    for i in range(0, len(full_urls), args.batch_size):
        batch = full_urls[i : i + args.batch_size]
        full_url_sessions.update(
            _full_url_match_batch(client, table_fq, batch, days, listicle_sql)
        )

    def verdict_row(r: pd.Series) -> tuple[Any, int, str]:
        url = str(r[col_url]).strip()
        p = r.get(col_norm) if col_norm else None
        if col_norm is None or pd.isna(p) or not str(p).strip():
            p = rac._normalize_path(url)
        p = str(p).strip()
        sv = strict_map.get(p) if p else None
        if sv is None:
            strict_val: Any = pd.NA
            strict_int_for_logic: int | None = None
        else:
            strict_val = int(sv)
            strict_int_for_logic = int(sv)
        fu = int(full_url_sessions.get(url, 0))

        orig = r.get(col_sess)
        orig_is_na = _is_na_cell(orig)

        if strict_int_for_logic is not None and strict_int_for_logic > 0:
            v = "strict_path_has_sessions_file_marked_NA_stale_or_bug" if orig_is_na else "has_sessions_strict"
        elif fu > 0:
            v = "full_url_match_only_stripped_full_url_differs_from_path_only_join"
        else:
            v = "confirmed_no_sessions_strict_NA_and_full_url_zero"
        return strict_val, fu, v

    strict_list: list[Any] = []
    fu_list: list[int] = []
    ver: list[str] = []
    for _, row in na_df.iterrows():
        s, f, v = verdict_row(row)
        strict_list.append(s)
        fu_list.append(f)
        ver.append(v)

    na_df = na_df.copy()
    na_df["bq_sessions_strict_path"] = strict_list
    na_df["bq_sessions_full_url_match"] = fu_list
    na_df["verdict"] = ver

    out_path = args.output
    if out_path is None:
        out_path = in_path.with_name(in_path.stem + "_na_verified.xlsx")
    elif not out_path.is_absolute():
        out_path = backend_dir / out_path
    out_path.parent.mkdir(parents=True, exist_ok=True)

    notes = pd.DataFrame(
        {
            "Note": [
                "Rows = only URLs that had NA in the original Sessions column.",
                "bq_sessions_strict_path: COUNT(DISTINCT session_id) using same path normalization as production.",
                "bq_sessions_full_url_match: match on LOWER(REGEXP_REPLACE(visit_page)) = LOWER(url) with ?/# stripped.",
                "If strict is empty/NA and full_url_match > 0, BQ may store full URL while path-only join missed.",
                f"Silver table={table_fq}, window_days={days}, listicle_filter={listicle_only}",
            ]
        }
    )
    with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
        na_df.to_excel(writer, sheet_name="NA_verified", index=False)
        notes.to_excel(writer, sheet_name="How_to_read", index=False)

    # Summary counts
    vc = na_df["verdict"].value_counts()
    print("Verdict counts:")
    for k, c in vc.items():
        print(f"  {c:5d}  {k}")
    print(f"Wrote {out_path.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
