#!/usr/bin/env python3
"""Mark ``content_pages.catalogued=0`` rows as done (``catalogued=1``).

Use when pages are intentionally deferred — e.g. never-run backlog you will
handle manually later, not via nightly C1.

Dry-run by default. Pass ``--apply`` to write.

Usage (from backend/):
    python scripts/database/mark_content_pages_catalogued_done.py
    python scripts/database/mark_content_pages_catalogued_done.py --apply
    python scripts/database/mark_content_pages_catalogued_done.py --apply --no-det-run-only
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


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Mark content_pages.catalogued=0 as catalogued=1"
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write changes (default: dry-run count only)",
    )
    parser.add_argument(
        "--no-det-run-only",
        action="store_true",
        help="Only rows with no deterministic content_beta_runs row (never tried on det)",
    )
    args = parser.parse_args()

    det_filter = ""
    if args.no_det_run_only:
        det_filter = """
          AND NOT EXISTS (
            SELECT 1 FROM content_beta_runs r
            WHERE r.url = content_pages.url AND r.engine = 'deterministic'
          )
        """

    with get_session() as session:
        count = session.execute(
            sa.text(f"SELECT COUNT(*) FROM content_pages WHERE catalogued = 0 {det_filter}")
        ).scalar() or 0

        label = "catalogued=0 (no det run ever)" if args.no_det_run_only else "catalogued=0"
        print(f"Rows to mark catalogued=1: {count:,}  ({label})")

        if count == 0:
            print("Nothing to do.")
            return

        if not args.apply:
            print("\nDry-run only. Re-run with --apply to write.")
            return

        result = session.execute(
            sa.text(
                f"""
                UPDATE content_pages
                SET catalogued = 1, last_seen = CURDATE()
                WHERE catalogued = 0 {det_filter}
                """
            )
        )
        session.commit()
        print(f"\nUpdated {result.rowcount:,} row(s).")

        remaining = session.execute(
            sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 0")
        ).scalar() or 0
        done = session.execute(
            sa.text("SELECT COUNT(*) FROM content_pages WHERE catalogued = 1")
        ).scalar() or 0
        print(f"  catalogued=0 after: {remaining:,}")
        print(f"  catalogued=1 after: {done:,}")


if __name__ == "__main__":
    main()
