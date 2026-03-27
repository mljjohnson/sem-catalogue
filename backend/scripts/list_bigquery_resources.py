#!/usr/bin/env python3
"""
List BigQuery datasets and tables visible to the configured service account.

Uses the same auth as the app (GOOGLE_APPLICATION_CREDENTIALS) and loads backend/.env.

Projects checked by default:
  - GOOGLE_CLOUD_PROJECT, GCP_PROJECT, SILVER_BQ_QUERY_PROJECT (if set)
  - project_id from the service account JSON (if credentials are a file path)

Pass --project one or more times to list only those projects. The SA must have
bigquery.datasets.get / bigquery.tables.list (or Viewer) on each project.

Excel export:
  python scripts/list_bigquery_resources.py --project fm-silver-layer --excel data/exports/bq_inventory.xlsx
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

logging.getLogger("google.cloud.bigquery").setLevel(logging.WARNING)
logging.getLogger("google.auth").setLevel(logging.WARNING)
logging.getLogger("app.services.bigquery_page_views").setLevel(logging.WARNING)

from dotenv import load_dotenv

backend_dir = Path(__file__).resolve().parent.parent
load_dotenv(backend_dir / ".env")
sys.path.insert(0, str(backend_dir))


def _default_projects() -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for k in ("GOOGLE_CLOUD_PROJECT", "GCP_PROJECT", "SILVER_BQ_QUERY_PROJECT"):
        v = os.getenv(k)
        if v and v.strip() and v not in seen:
            seen.add(v)
            out.append(v.strip())

    # Project that hosts Silver page_views (same FQ table as verify_silver_ga_page_views.py)
    fq = os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views").strip().strip("`")
    parts = fq.split(".")
    if len(parts) >= 1 and parts[0] and parts[0] not in seen:
        seen.add(parts[0])
        out.append(parts[0])

    cred = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    if not cred:
        return out
    raw = cred.strip()
    try:
        if raw.startswith("{"):
            info = json.loads(raw)
        elif Path(raw).is_file():
            with open(raw, encoding="utf-8") as f:
                info = json.load(f)
        else:
            return out
        pid = info.get("project_id")
        if pid and pid not in seen:
            out.append(pid)
    except Exception:
        pass
    return out


def _collect_inventory(
    projects: list[str],
    creds: str | None,
    datasets_only: bool,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Return (rows for Excel, log lines for console)."""
    from app.services.bigquery_page_views import BigQueryPageViews

    rows: list[dict[str, Any]] = []
    logs: list[str] = []

    for proj in projects:
        logs.append(f"\n=== Project: {proj} ===")
        try:
            bq = BigQueryPageViews(project_id=proj, credentials_path=creds)
            client = bq.client
            datasets = list(client.list_datasets())
        except Exception as e:
            logs.append(f"  (cannot access project: {e})")
            rows.append(
                {
                    "project": proj,
                    "dataset": "",
                    "table": "",
                    "full_table_id": "",
                    "error": str(e),
                }
            )
            continue

        if not datasets:
            logs.append("  (no datasets listed - empty project or missing bigquery.datasets.list)")
            rows.append(
                {
                    "project": proj,
                    "dataset": "",
                    "table": "",
                    "full_table_id": "",
                    "error": "no datasets listed",
                }
            )
            continue

        for ds in sorted(datasets, key=lambda d: d.dataset_id):
            logs.append(f"  dataset: {ds.dataset_id}")
            if datasets_only:
                rows.append(
                    {
                        "project": proj,
                        "dataset": ds.dataset_id,
                        "table": "",
                        "full_table_id": "",
                        "error": "",
                    }
                )
                continue
            try:
                tables = list(client.list_tables(ds.reference))
                for t in sorted(tables, key=lambda x: x.table_id):
                    tid = t.table_id
                    full = f"{proj}.{ds.dataset_id}.{tid}"
                    logs.append(f"    {tid}  ({full})")
                    rows.append(
                        {
                            "project": proj,
                            "dataset": ds.dataset_id,
                            "table": tid,
                            "full_table_id": full,
                            "error": "",
                        }
                    )
            except Exception as e:
                logs.append(f"    (could not list tables: {e})")
                rows.append(
                    {
                        "project": proj,
                        "dataset": ds.dataset_id,
                        "table": "",
                        "full_table_id": "",
                        "error": str(e),
                    }
                )

    return rows, logs


def main() -> int:
    parser = argparse.ArgumentParser(description="List BigQuery datasets and tables for the service account")
    parser.add_argument(
        "--project",
        action="append",
        dest="projects",
        metavar="PROJECT_ID",
        help="GCP project to scan (repeatable). Default: env + key project_id",
    )
    parser.add_argument(
        "--datasets-only",
        action="store_true",
        help="Only list dataset ids (faster)",
    )
    parser.add_argument(
        "--excel",
        type=Path,
        default=None,
        metavar="PATH.xlsx",
        help="Write dataset/table inventory to Excel (columns: project, dataset, table, full_table_id, error)",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress console listing (useful with --excel)",
    )
    args = parser.parse_args()

    load_dotenv(backend_dir / ".env", override=True)

    projects = args.projects or _default_projects()
    if not projects:
        print(
            "No project ids: set GOOGLE_CLOUD_PROJECT (or pass --project your-gcp-project).",
            file=sys.stderr,
        )
        return 1

    creds = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    rows, logs = _collect_inventory(projects, creds, args.datasets_only)

    if not args.quiet:
        for line in logs:
            print(line)

    if args.excel is not None:
        import pandas as pd

        out = args.excel
        if not out.is_absolute():
            out = backend_dir / out
        out.parent.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(rows)
        df.to_excel(out, index=False, engine="openpyxl")
        print(f"Wrote {len(rows)} rows to {out.resolve()}")
    elif not args.quiet:
        print()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
