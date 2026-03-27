#!/usr/bin/env python3
"""
Export every unique URL string from Airtable (landing_page + new_cms_url when New CMS Variant is true).

Same source as scheduled sync (fetch_all_records, USA Today & CNN filtered out).

Optional Excel with BigQuery session counts (same Silver/Gold semantics as report_airtable_sessions_coverage.py):
  - NA = path not in the BigQuery aggregate for this run (not the same as 0 sessions)

Usage (from backend/):
  python scripts/export_airtable_unique_urls.py
  python scripts/export_airtable_unique_urls.py -o data/exports/airtable_unique_urls.csv
  python scripts/export_airtable_unique_urls.py --excel data/exports/airtable_unique_urls_sessions.xlsx
  python scripts/export_airtable_unique_urls.py -o data/exports/urls.txt --excel data/exports/urls_with_sessions.xlsx
"""
from __future__ import annotations

import argparse
import csv
import importlib.util
import sys
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))


def _load_report_module():
    path = Path(__file__).resolve().parent / "report_airtable_sessions_coverage.py"
    spec = importlib.util.spec_from_file_location("report_airtable_sessions_coverage", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def collect_unique_url_strings() -> tuple[list[str], int]:
    """Returns (sorted unique url strings, raw row count before dedupe)."""
    from app.core.config import settings
    from app.services.airtable import airtable_service

    if not settings.airtable_pat or airtable_service is None:
        raise RuntimeError("Airtable not configured (AIRTABLE_PAT missing)")

    records = airtable_service.fetch_all_records()
    urls: set[str] = set()
    raw = 0
    for rec in records:
        lp = (rec.get("landing_page") or "").strip()
        if lp:
            urls.add(lp)
            raw += 1
        if rec.get("new_cms_variant") and rec.get("new_cms_url"):
            cms = (rec.get("new_cms_url") or "").strip()
            if cms:
                urls.add(cms)
                raw += 1
    sorted_urls = sorted(urls, key=str.lower)
    return sorted_urls, raw


def _session_cells(
    rac: Any,
    path_to_sessions: dict[str, Any],
    normalized_path: str,
) -> tuple[str, str]:
    """(sessions cell, has_sessions) — NA when not in BQ aggregate."""
    if not normalized_path:
        return "NA", "NA"
    v = path_to_sessions.get(normalized_path)
    if rac.bq_sessions_use_gold_source():
        if v is None:
            return "NA", "NA"
        iv = int(v)
        return (str(iv), "yes") if iv > 0 else ("0", "no")
    if v is None:
        return "NA", "NA"
    iv = int(v)
    return (str(iv), "yes") if iv > 0 else ("0", "no")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Export unique Airtable URLs; optional Excel with BigQuery sessions"
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Url-only file (.csv or .txt). Omit with --excel-only by using only --excel.",
    )
    parser.add_argument(
        "--excel",
        type=Path,
        default=None,
        metavar="PATH.xlsx",
        help="Excel: one row per unique Airtable URL + Sessions (30d, BQ) + Has sessions (yes/no/NA)",
    )
    parser.add_argument("--batch-size", type=int, default=400, help="Silver UNNEST batch size")
    parser.add_argument(
        "--no-url-file",
        action="store_true",
        help="Do not write url-only file (use with --excel if you only want the workbook)",
    )
    args = parser.parse_args()
    load_dotenv(backend_dir / ".env", override=True)

    sorted_urls, raw_count = collect_unique_url_strings()

    if args.output is None and args.excel is None and not args.no_url_file:
        args.output = Path("data/exports/airtable_unique_urls.txt")

    if args.output is not None and not args.no_url_file:
        out = args.output if args.output.is_absolute() else backend_dir / args.output
        out.parent.mkdir(parents=True, exist_ok=True)
        suffix = out.suffix.lower()
        if suffix == ".csv":
            with out.open("w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["url"])
                for u in sorted_urls:
                    w.writerow([u])
        else:
            out.write_text("\n".join(sorted_urls) + ("\n" if sorted_urls else ""), encoding="utf-8")
        print(f"Airtable URL strings: {raw_count} total (landing + cms rows), {len(sorted_urls)} unique")
        print(f"Wrote url list: {out.resolve()}")
    else:
        print(f"Airtable URL strings: {raw_count} total (landing + cms rows), {len(sorted_urls)} unique")

    if args.excel:
        rac = _load_report_module()
        norm_by_url: list[tuple[str, str]] = []
        for u in sorted_urls:
            p = rac._normalize_path(u)
            norm_by_url.append((u, p))

        unique_paths: list[str] = []
        seen: set[str] = set()
        for _, p in norm_by_url:
            if not p:
                continue
            if p not in seen:
                seen.add(p)
                unique_paths.append(p)

        print(
            f"BigQuery: { 'gold' if rac.bq_sessions_use_gold_source() else 'silver' }, "
            f"{len(unique_paths)} distinct paths to query"
        )
        if rac.bq_sessions_use_gold_source():
            path_to_sessions = rac.fetch_sessions_gold_full()
        else:
            path_to_sessions = rac.fetch_sessions_silver_batched(
                unique_paths,
                table_fq=rac._silver_table_fq(),
                batch_size=args.batch_size,
            )

        rows_excel = []
        for url, p in norm_by_url:
            sess, has = _session_cells(rac, path_to_sessions, p)
            rows_excel.append(
                {
                    "URL": url,
                    "Normalized path": p,
                    "Sessions (30d, BigQuery)": sess,
                    "Has sessions in BQ": has,
                }
            )

        xlp = args.excel if args.excel.is_absolute() else backend_dir / args.excel
        xlp.parent.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(rows_excel)
        notes = pd.DataFrame(
            {
                "Note": [
                    "Unique URL strings from Airtable (landing_page + new_cms_url when New CMS Variant is true).",
                    "Sessions (30d, BigQuery): COUNT(DISTINCT session_id) in Silver for event_date window (see .env: BQ_SESSIONS_WINDOW_DAYS, SILVER_PAGE_VIEWS_TABLE, BQ_SESSIONS_LISTICLE_PATH_ONLY).",
                    "NA = that normalized path was not in the BigQuery result for this run — not available in BQ here (not the same as 0 sessions).",
                    "0 = path is in BQ with zero distinct sessions in the window.",
                ]
            }
        )
        with pd.ExcelWriter(xlp, engine="openpyxl") as writer:
            df.to_excel(writer, sheet_name="Sessions", index=False)
            notes.to_excel(writer, sheet_name="How to read", index=False)
        print(f"Wrote Excel: {xlp.resolve()}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
