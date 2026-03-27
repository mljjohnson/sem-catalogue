#!/usr/bin/env python3
"""
Test / one-off: load URLs directly from Airtable (API), then check Silver BigQuery for sessions.

Does not read pages_sem_inventory. Same BQ semantics as report_airtable_sessions_coverage.py
(event_date window, SILVER_PAGE_VIEWS_TABLE, BQ_SESSIONS_LISTICLE_PATH_ONLY, etc.).

For each Airtable URL (landing_page and new_cms_url when new_cms_variant is true):
  - Sessions (30d, BigQuery): count or NA if path not in BQ aggregate
  - Has sessions in BQ: yes / no / NA

Requires AIRTABLE_PAT + BigQuery credentials (.env).

Usage (from backend/):
  python scripts/test_airtable_only_sessions.py
  python scripts/test_airtable_only_sessions.py --limit 50
  python scripts/test_airtable_only_sessions.py -o data/exports/test_airtable_only.csv
  python scripts/test_airtable_only_sessions.py --excel data/exports/test_airtable_only.xlsx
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
    """Reuse Silver batch + normalize from report_airtable_sessions_coverage."""
    path = Path(__file__).resolve().parent / "report_airtable_sessions_coverage.py"
    spec = importlib.util.spec_from_file_location("report_airtable_sessions_coverage", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def collect_rows_from_airtable(limit: int | None) -> list[dict[str, Any]]:
    from app.core.config import settings
    from app.services.airtable import airtable_service

    if not settings.airtable_pat or airtable_service is None:
        raise RuntimeError("Airtable not configured (AIRTABLE_PAT missing)")

    records = airtable_service.fetch_all_records()
    rows: list[dict[str, Any]] = []
    for rec in records:
        rid = rec.get("airtable_record_id")
        lp = (rec.get("landing_page") or "").strip()
        if lp:
            rows.append({"url": lp, "airtable_id": rid, "source": "landing_page"})
        if rec.get("new_cms_variant") and rec.get("new_cms_url"):
            cms = (rec.get("new_cms_url") or "").strip()
            if cms:
                rows.append({"url": cms, "airtable_id": rid, "source": "new_cms_url"})
    if limit is not None:
        rows = rows[: max(0, limit)]
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description="Airtable-only URLs → BigQuery session check (test)")
    parser.add_argument("--limit", type=int, default=None, help="Max URL rows to collect from Airtable (default: all)")
    parser.add_argument("--batch-size", type=int, default=400, help="Silver UNNEST batch size")
    parser.add_argument("-o", "--output", type=Path, default=None, help="Write CSV path")
    parser.add_argument("--excel", type=Path, default=None, help="Write Excel path")
    args = parser.parse_args()
    load_dotenv(backend_dir / ".env", override=True)

    rac = _load_report_module()

    print("Fetching URLs from Airtable...")
    rows = collect_rows_from_airtable(args.limit)
    if not rows:
        print("No Airtable URL rows.", file=sys.stderr)
        return 1

    for r in rows:
        r["normalized_path"] = rac._normalize_path(r["url"])

    unique_paths: list[str] = []
    seen: set[str] = set()
    for r in rows:
        p = r["normalized_path"]
        if not p:
            continue
        if p not in seen:
            seen.add(p)
            unique_paths.append(p)

    print(
        f"Airtable URL rows: {len(rows)}, distinct paths for BQ: {len(unique_paths)} "
        f"(source: BQ_SESSIONS_SOURCE={ 'gold' if rac.bq_sessions_use_gold_source() else 'silver'})"
    )

    path_to_sessions: dict[str, Any] = {}
    if rac.bq_sessions_use_gold_source():
        print("Loading Gold aggregate...")
        path_to_sessions = rac.fetch_sessions_gold_full()
    else:
        table_fq = rac._silver_table_fq()
        print(
            f"Silver: {table_fq}, window={rac._window_days()}d, listicle={rac._listicle_only()}"
        )
        path_to_sessions = rac.fetch_sessions_silver_batched(
            unique_paths,
            table_fq=table_fq,
            batch_size=args.batch_size,
        )

    def cell_and_flag(p: str) -> tuple[str, str]:
        if not p:
            return "NA", "NA"
        v = path_to_sessions.get(p)
        if rac.bq_sessions_use_gold_source():
            if v is None:
                return "NA", "NA"
            iv = int(v)
            return (str(iv), "yes") if iv > 0 else ("0", "no")
        if v is None:
            return "NA", "NA"
        iv = int(v)
        return (str(iv), "yes") if iv > 0 else ("0", "no")

    export: list[dict[str, Any]] = []
    gt0 = eq0 = na = empty = 0
    for r in rows:
        p = r["normalized_path"]
        sess, has = cell_and_flag(p)
        if not p:
            empty += 1
        elif sess == "NA":
            na += 1
        elif sess == "0":
            eq0 += 1
        else:
            gt0 += 1
        export.append(
            {
                "airtable_id": r["airtable_id"],
                "url": r["url"],
                "source": r["source"],
                "normalized_path": p,
                "sessions_30d_bigquery": sess,
                "has_sessions_in_bq": has,
            }
        )

    print(f"Summary: >0={gt0}, =0={eq0}, NA(not in BQ)={na}, empty_path={empty}")

    def _unique_by_path(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """One row per distinct normalized path (or per url if path empty). Keeps first occurrence."""
        seen: set[str] = set()
        out: list[dict[str, Any]] = []
        for row in rows:
            p = (row.get("normalized_path") or "").strip()
            key = p if p else f"url:{(row.get('url') or '').strip().lower()}"
            if key in seen:
                continue
            seen.add(key)
            out.append(row)
        return out

    if args.output:
        out = args.output if args.output.is_absolute() else backend_dir / args.output
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(
                f,
                fieldnames=[
                    "airtable_id",
                    "url",
                    "source",
                    "normalized_path",
                    "sessions_30d_bigquery",
                    "has_sessions_in_bq",
                ],
            )
            w.writeheader()
            w.writerows(export)
        print(f"Wrote CSV: {out.resolve()}")

    if args.excel:
        xlp = args.excel if args.excel.is_absolute() else backend_dir / args.excel
        xlp.parent.mkdir(parents=True, exist_ok=True)
        export_unique = _unique_by_path(export)
        print(f"Excel: {len(export_unique)} unique URL paths (deduped from {len(export)} Airtable URL rows)")
        df = pd.DataFrame(
            [
                {
                    "URL": e["url"],
                    "Airtable record ID": e["airtable_id"],
                    "Source field": e["source"],
                    "Sessions (30d, BigQuery)": e["sessions_30d_bigquery"],
                    "Has sessions in BQ": e["has_sessions_in_bq"],
                }
                for e in export_unique
            ]
        )
        notes = pd.DataFrame(
            {
                "Note": [
                    "URLs come only from Airtable (landing_page + new_cms_url when New CMS Variant is true).",
                    "This sheet is deduped: one row per normalized URL path (duplicate paths drop later rows).",
                    "NA = path not in BigQuery aggregate for this run (not the same as 0).",
                    "Full row-level export (no dedupe) is available via -o CSV.",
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
