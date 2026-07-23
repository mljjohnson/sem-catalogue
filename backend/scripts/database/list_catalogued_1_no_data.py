#!/usr/bin/env python3
"""List content_pages with catalogued=1 but no meaningful extraction data.

Usage (from backend/):
    python scripts/database/list_catalogued_1_no_data.py
    python scripts/database/list_catalogued_1_no_data.py --export no_det_run
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from dotenv import load_dotenv

load_dotenv(backend_dir / ".env")


def _bootstrap_mysql_from_secrets_manager() -> None:
    if os.getenv("MYSQL_HOST"):
        return
    secret_id = os.getenv("SEM_CATALOGUE_SECRET_ID")
    if not secret_id:
        return
    import boto3

    region = os.getenv("AWS_DEFAULT_REGION_STAGING") or os.getenv("AWS_DEFAULT_REGION") or "eu-west-2"
    session = boto3.session.Session(
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID_STAGING") or os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY_STAGING") or os.getenv("AWS_SECRET_ACCESS_KEY"),
        aws_session_token=os.getenv("AWS_SESSION_TOKEN_STAGING") or os.getenv("AWS_SESSION_TOKEN"),
        region_name=region,
    )
    client = session.client("secretsmanager")
    raw = client.get_secret_value(SecretId=secret_id)["SecretString"]
    data = json.loads(raw)
    for key, env_key in (
        ("MYSQL_HOST", "MYSQL_HOST"),
        ("MYSQL_USER", "MYSQL_USER"),
        ("MYSQL_PASSWORD", "MYSQL_PASSWORD"),
        ("MYSQL_DATABASE", "MYSQL_DATABASE"),
        ("MYSQL_PORT", "MYSQL_PORT"),
    ):
        val = data.get(key) or data.get(key.lower())
        if val is not None and not os.getenv(env_key):
            os.environ[env_key] = str(val)
    if not os.getenv("MYSQL_DATABASE"):
        os.environ["MYSQL_DATABASE"] = "sem_catalogue"
    if not os.getenv("MYSQL_PORT"):
        os.environ["MYSQL_PORT"] = "3306"


_bootstrap_mysql_from_secrets_manager()

import sqlalchemy as sa
from app.models.db import get_session

_ENGINE = "deterministic"
_ACTIVE = ("pending", "running", "queued", "cancelled")


def _status_path(dialect: str, *, alias: str = "r") -> str:
    col = f"{alias}.debug" if alias else "debug"
    if dialect == "mysql":
        return f"JSON_UNQUOTE(JSON_EXTRACT({col}, '$.status'))"
    return f"json_extract({col}, '$.status')"


def main() -> None:
    parser = argparse.ArgumentParser(description="List catalogued=1 pages without extraction data")
    parser.add_argument(
        "--export",
        choices=("combined", "no_det_run", "no_finished_run", "latest_no_data"),
        default="combined",
    )
    parser.add_argument("--sample", type=int, default=15)
    args = parser.parse_args()

    with get_session() as session:
        dialect = session.bind.dialect.name
        st = _status_path(dialect, alias="r")
        st_r2 = _status_path(dialect, alias="r2")
        inner_st = _status_path(dialect, alias="")
        active_list = ", ".join(f"'{s}'" for s in _ACTIVE)

        counts = {
            "catalogued_1_total": session.execute(
                sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 1")
            ).scalar()
            or 0,
            "no_det_run": session.execute(
                sa.text(
                    """
                    SELECT COUNT(*) FROM content_pages p
                    WHERE p.catalogued = 1
                      AND NOT EXISTS (
                        SELECT 1 FROM content_beta_runs r
                        WHERE r.url = p.url AND r.engine = :engine
                      )
                    """
                ),
                {"engine": _ENGINE},
            ).scalar()
            or 0,
            "latest_no_data": session.execute(
                sa.text(
                    f"""
                    SELECT COUNT(*) FROM content_pages p
                    INNER JOIN content_beta_runs r ON r.url = p.url
                    INNER JOIN (
                        SELECT url, MAX(id) AS max_id
                        FROM content_beta_runs
                        WHERE engine = :engine AND {inner_st} NOT IN ({active_list})
                        GROUP BY url
                    ) fin ON r.id = fin.max_id
                    WHERE p.catalogued = 1 AND r.engine = :engine
                      AND ({st} = 'no_data' OR r.cards_returned = 0)
                    """
                ),
                {"engine": _ENGINE},
            ).scalar()
            or 0,
        }
        counts["combined"] = session.execute(
            sa.text(
                f"""
                SELECT COUNT(*) FROM content_pages p
                WHERE p.catalogued = 1
                  AND (
                    NOT EXISTS (
                      SELECT 1 FROM content_beta_runs r
                      WHERE r.url = p.url AND r.engine = :engine
                    )
                    OR EXISTS (
                      SELECT 1 FROM content_beta_runs r
                      INNER JOIN (
                        SELECT url, MAX(id) AS max_id
                        FROM content_beta_runs
                        WHERE engine = :engine AND {inner_st} NOT IN ({active_list})
                        GROUP BY url
                      ) fin ON r.id = fin.max_id
                      WHERE r.url = p.url AND r.engine = :engine
                        AND ({st} = 'no_data' OR r.cards_returned = 0)
                    )
                  )
                """
            ),
            {"engine": _ENGINE},
        ).scalar() or 0

        print("content_pages catalogued=1 — extraction data gaps")
        print(f"  total catalogued=1:           {counts['catalogued_1_total']:,}")
        print(f"  never tried (det):            {counts['no_det_run']:,}")
        print(f"  latest finished = no_data/0:  {counts['latest_no_data']:,}")
        print(f"  combined:                     {counts['combined']:,}")

        list_sql = {
            "no_det_run": """
                SELECT p.id, p.url, p.page_type, p.vertical, p.primary_category,
                       p.status_code, p.airtable_id, 'no_det_run' AS reason
                FROM content_pages p
                WHERE p.catalogued = 1
                  AND NOT EXISTS (
                    SELECT 1 FROM content_beta_runs r
                    WHERE r.url = p.url AND r.engine = :engine
                  )
                ORDER BY p.url
            """,
            "combined": f"""
                SELECT p.id, p.url, p.page_type, p.vertical, p.primary_category,
                       p.status_code, p.airtable_id,
                       CASE
                         WHEN NOT EXISTS (
                           SELECT 1 FROM content_beta_runs r
                           WHERE r.url = p.url AND r.engine = :engine
                         ) THEN 'no_det_run'
                         ELSE CONCAT('latest_', (
                           SELECT {st_r2}
                           FROM content_beta_runs r2
                           INNER JOIN (
                             SELECT url, MAX(id) AS max_id
                             FROM content_beta_runs
                             WHERE engine = :engine AND {inner_st} NOT IN ({active_list})
                             GROUP BY url
                           ) fin2 ON r2.id = fin2.max_id
                           WHERE r2.url = p.url AND r2.engine = :engine
                           LIMIT 1
                         ))
                       END AS reason
                FROM content_pages p
                WHERE p.catalogued = 1
                  AND (
                    NOT EXISTS (
                      SELECT 1 FROM content_beta_runs r
                      WHERE r.url = p.url AND r.engine = :engine
                    )
                    OR EXISTS (
                      SELECT 1 FROM content_beta_runs r
                      INNER JOIN (
                        SELECT url, MAX(id) AS max_id
                        FROM content_beta_runs
                        WHERE engine = :engine AND {inner_st} NOT IN ({active_list})
                        GROUP BY url
                      ) fin ON r.id = fin.max_id
                      WHERE r.url = p.url AND r.engine = :engine
                        AND ({st} = 'no_data' OR r.cards_returned = 0)
                    )
                  )
                ORDER BY p.url
            """,
        }

        export_rows = session.execute(
            sa.text(list_sql.get(args.export, list_sql["combined"])),
            {"engine": _ENGINE},
        ).mappings().all()

        out_dir = backend_dir / "scripts" / "database" / "out"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"catalogued_1_{args.export}.csv"
        fields = [
            "id", "url", "page_type", "vertical", "primary_category",
            "status_code", "airtable_id", "reason",
        ]
        with out_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields)
            writer.writeheader()
            writer.writerows(export_rows)
        print(f"\nExported {len(export_rows):,} URLs -> {out_path}")


if __name__ == "__main__":
    main()
