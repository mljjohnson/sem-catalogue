#!/usr/bin/env python3
"""Reset ``content_pages.catalogued=1`` rows back to pending (``catalogued=0``).

Default: only rows with no deterministic run ever (deferred backlog).

Usage (from backend/):
    python scripts/database/reset_content_pages_catalogued_pending.py
    python scripts/database/reset_content_pages_catalogued_pending.py --apply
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


def _where_no_det_run() -> str:
    return """
        p.catalogued = 1
        AND NOT EXISTS (
          SELECT 1 FROM content_beta_runs r
          WHERE r.url = p.url AND r.engine = :engine
        )
    """


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Reset catalogued=1 content_pages to catalogued=0 for C1 pickup"
    )
    parser.add_argument("--apply", action="store_true", help="Write changes (default: dry-run)")
    args = parser.parse_args()

    with get_session() as session:
        count = session.execute(
            sa.text(f"SELECT COUNT(*) FROM content_pages p WHERE {_where_no_det_run()}"),
            {"engine": _ENGINE},
        ).scalar() or 0

        print(f"Rows to reset catalogued=0: {count:,}  (catalogued=1, no det run ever)")
        if count == 0:
            print("Nothing to do.")
            return
        if not args.apply:
            print("\nDry-run only. Re-run with --apply to write.")
            return

        result = session.execute(
            sa.text(
                f"""
                UPDATE content_pages p
                SET p.catalogued = 0, p.last_seen = CURDATE()
                WHERE {_where_no_det_run()}
                """
            ),
            {"engine": _ENGINE},
        )
        session.commit()
        print(f"\nUpdated {result.rowcount:,} row(s).")


if __name__ == "__main__":
    main()
