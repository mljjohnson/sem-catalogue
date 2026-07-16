#!/usr/bin/env python3
"""Backfill ``content_pages.catalogued`` from finished deterministic runs.

The deterministic engine wrote ``content_beta_runs`` but never flipped
``content_pages.catalogued``, so C1's ``catalogued=0`` filter matched ~23k
pages. This script aligns the flag with the latest *finished* deterministic
run per URL:

  complete / no_data / redirected / unreachable → catalogued=1
  failed → catalogued=2
  pending / running / queued / cancelled → left unchanged

Dry-run by default. Pass ``--apply`` to write.

Usage (from backend/):
    python scripts/database/backfill_content_pages_catalogued_from_runs.py
    python scripts/database/backfill_content_pages_catalogued_from_runs.py --apply
"""
from __future__ import annotations

import argparse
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
    parser = argparse.ArgumentParser(
        description="Backfill content_pages.catalogued from finished deterministic runs"
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write changes (default: dry-run counts only)",
    )
    args = parser.parse_args()

    with get_session() as session:
        dialect = session.bind.dialect.name
        inner_st = _status_path(dialect, alias="")
        outer_st = _status_path(dialect, alias="r")
        active_list = ", ".join(f"'{s}'" for s in _ACTIVE)

        summary_sql = f"""
            SELECT
                SUM(CASE WHEN target = 1 THEN 1 ELSE 0 END) AS to_done,
                SUM(CASE WHEN target = 2 THEN 1 ELSE 0 END) AS to_error,
                COUNT(*) AS total
            FROM (
                SELECT p.id,
                       CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END AS target
                FROM content_pages p
                INNER JOIN content_beta_runs r ON r.url = p.url
                INNER JOIN (
                    SELECT url, MAX(id) AS max_id
                    FROM content_beta_runs
                    WHERE engine = :engine
                      AND {inner_st} NOT IN ({active_list})
                    GROUP BY url
                ) fin ON r.id = fin.max_id
                WHERE r.engine = :engine
                  AND p.catalogued != CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END
            ) x
        """

        row = session.execute(
            sa.text(summary_sql),
            {"engine": _ENGINE},
        ).mappings().first()
        to_done = int(row["to_done"] or 0) if row else 0
        to_error = int(row["to_error"] or 0) if row else 0
        total = int(row["total"] or 0) if row else 0

        still_zero = session.execute(
            sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 0")
        ).scalar() or 0
        already_one = session.execute(
            sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 1")
        ).scalar() or 0

        print("content_pages.catalogued backfill (deterministic runs)")
        print(f"  rows to set catalogued=1: {to_done}")
        print(f"  rows to set catalogued=2: {to_error}")
        print(f"  total rows to update:     {total}")
        print(f"  current catalogued=0:     {still_zero}")
        print(f"  current catalogued=1:     {already_one}")
        if total == 0:
            print("\nNothing to update.")
            return

        if not args.apply:
            print("\nDry-run only. Re-run with --apply to write.")
            return

        update_sql = f"""
            UPDATE content_pages p
            INNER JOIN content_beta_runs r ON r.url = p.url
            INNER JOIN (
                SELECT url, MAX(id) AS max_id
                FROM content_beta_runs
                WHERE engine = :engine
                  AND {inner_st} NOT IN ({active_list})
                GROUP BY url
            ) fin ON r.id = fin.max_id
            SET p.catalogued = CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END,
                p.last_seen = CURDATE()
            WHERE r.engine = :engine
              AND p.catalogued != CASE WHEN {outer_st} = 'failed' THEN 2 ELSE 1 END
        """
        result = session.execute(sa.text(update_sql), {"engine": _ENGINE})
        session.commit()
        print(f"\nUpdated {result.rowcount} row(s).")

        still_zero_after = session.execute(
            sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 0")
        ).scalar() or 0
        already_one_after = session.execute(
            sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 1")
        ).scalar() or 0
        print(f"  catalogued=0 after: {still_zero_after}")
        print(f"  catalogued=1 after: {already_one_after}")


if __name__ == "__main__":
    main()
