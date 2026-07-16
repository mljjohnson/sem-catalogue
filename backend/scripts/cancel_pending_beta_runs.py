#!/usr/bin/env python3
"""Clear stale content_beta_runs queue rows (pending/running).

Prefer DELETE over mark-cancelled for source=queue backlog: a cancelled row
stays the latest run and poisons workspace status (shows as failed). Deleting
duplicate pending rows lets the previous complete/no_data run become latest again.

Usage (from backend/):
    python scripts/cancel_pending_beta_runs.py --source queue
    python scripts/cancel_pending_beta_runs.py --source queue --fix --delete
    python scripts/cancel_pending_beta_runs.py --fix --delete   # all pending/running
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import json
import os

from dotenv import load_dotenv

load_dotenv(backend_dir / ".env")


def _bootstrap_mysql_from_secrets_manager() -> None:
    """Local dev: .env often points at SM instead of MYSQL_* directly."""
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


def _paths(dialect: str) -> tuple[str, str]:
    if dialect == "mysql":
        return (
            "JSON_UNQUOTE(JSON_EXTRACT(debug, '$.status'))",
            "JSON_UNQUOTE(JSON_EXTRACT(debug, '$.source'))",
        )
    return (
        "json_extract(debug, '$.status')",
        "json_extract(debug, '$.source')",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Clear pending/running content_beta_runs")
    parser.add_argument("--fix", action="store_true", help="Apply changes (default: dry-run count only)")
    parser.add_argument(
        "--delete",
        action="store_true",
        help="DELETE rows (recommended for stale source=queue backlog)",
    )
    parser.add_argument(
        "--source",
        default=None,
        help='Only rows with debug.source matching this value (e.g. "queue", "daily")',
    )
    parser.add_argument(
        "--engine",
        default=None,
        help='Only rows for this engine (e.g. "deterministic")',
    )
    args = parser.parse_args()

    active_statuses = ("pending", "running", "queued")

    with get_session() as session:
        dialect = session.bind.dialect.name
        st, src = _paths(dialect)

        where = [f"{st} IN :statuses"]
        params: dict = {"statuses": active_statuses}
        if args.source:
            where.append(f"{src} = :source")
            params["source"] = args.source
        if args.engine:
            where.append("engine = :engine")
            params["engine"] = args.engine
        where_sql = " AND ".join(where)

        total = session.execute(
            sa.text(f"SELECT COUNT(*) FROM content_beta_runs WHERE {where_sql}"),
            params,
        ).scalar() or 0

        label = "pending/running/queued"
        if args.source:
            label += f" source={args.source!r}"
        if args.engine:
            label += f" engine={args.engine!r}"
        print(f"{label}: {total}")

        if total == 0:
            print("Nothing to do.")
            return

        distinct_urls = session.execute(
            sa.text(f"SELECT COUNT(DISTINCT url) FROM content_beta_runs WHERE {where_sql}"),
            params,
        ).scalar() or 0
        print(f"  distinct URLs affected: {distinct_urls}")

        # For each URL with a stale queue row, does another finished run exist?
        preserved_sql = f"""
            SELECT COUNT(DISTINCT t.url) FROM content_beta_runs t
            WHERE {where_sql.replace("content_beta_runs", "t")}
            AND EXISTS (
                SELECT 1 FROM content_beta_runs o
                WHERE o.url = t.url
                  AND o.engine = t.engine
                  AND {st.replace("debug", "o.debug")} NOT IN ('pending', 'running', 'queued')
            )
        """
        orphan_sql = f"""
            SELECT COUNT(DISTINCT t.url) FROM content_beta_runs t
            WHERE {where_sql.replace("content_beta_runs", "t")}
            AND NOT EXISTS (
                SELECT 1 FROM content_beta_runs o
                WHERE o.url = t.url
                  AND o.engine = t.engine
                  AND {st.replace("debug", "o.debug")} NOT IN ('pending', 'running', 'queued')
            )
        """
        try:
            preserved = session.execute(sa.text(preserved_sql), params).scalar() or 0
            orphans = session.execute(sa.text(orphan_sql), params).scalar() or 0
            print(f"  URLs with an older finished run (workspace status preserved): {preserved}")
            print(f"  URLs with ONLY queue rows (will show untried after delete): {orphans}")
        except Exception as e:
            print(f"  (could not compute preserve/untried breakdown: {e})")

        if not args.fix:
            print("\nDry-run only. Recommended for stale queue backlog:")
            print("  python scripts/cancel_pending_beta_runs.py --source queue --fix --delete")
            return

        if args.delete:
            r = session.execute(
                sa.text(f"DELETE FROM content_beta_runs WHERE {where_sql}"),
                params,
            )
            session.commit()
            print(f"Deleted {r.rowcount} row(s).")
        else:
            setter = "JSON_SET" if dialect == "mysql" else "json_set"
            r = session.execute(
                sa.text(
                    f"UPDATE content_beta_runs SET debug = {setter}("
                    f"COALESCE(debug, JSON_OBJECT()), "
                    f"'$.status', 'cancelled', '$.cancelled_at', :ts, "
                    f"'$.cancelled_reason', 'manual_queue_cleanup') "
                    f"WHERE {where_sql}"
                ),
                {**params, "ts": datetime.utcnow().isoformat()},
            )
            session.commit()
            print(f"Marked {r.rowcount} row(s) as cancelled.")
            print("Warning: cancelled rows remain the latest run and may show as failed in workspace.")
            print("Prefer --delete for source=queue stale backlog.")


if __name__ == "__main__":
    main()
