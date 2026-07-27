#!/usr/bin/env python3
"""Backfill ``content_pages.catalogued`` for C1 hygiene.

CLI wrapper around ``app.services.content_catalogued_backfill``.

Also available as:
    POST /content-api/admin/backfill-catalogued-from-runs
    Body: {"apply": false, "cancel_active": true}
    Body: {"apply": true}

Rules:
  - Ignore pending/queued/running as data
  - Finished run (any engine) or legacy extract → catalogued 1/2
  - Excluded → catalogued 1
  - True no-data only stays at 0

Usage (from backend/):
    python scripts/database/backfill_content_pages_catalogued_from_runs.py
    python scripts/database/backfill_content_pages_catalogued_from_runs.py --apply
    python scripts/database/backfill_content_pages_catalogued_from_runs.py --apply --keep-active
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

from app.services.content_catalogued_backfill import run_backfill_catalogued_from_runs  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Backfill content_pages.catalogued (has-data/excluded done; true no-data stays 0)"
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Write changes (default: dry-run counts only)",
    )
    parser.add_argument(
        "--keep-active",
        action="store_true",
        help="Do not cancel pending/running/queued deterministic runs",
    )
    args = parser.parse_args()
    result = run_backfill_catalogued_from_runs(
        apply=args.apply,
        cancel_active=not args.keep_active,
    )
    # Drop large internal maps if somehow present
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
