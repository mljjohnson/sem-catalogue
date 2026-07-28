#!/usr/bin/env python3
"""File-based Content Catalogue sync helpers (staging export side).

Prod cannot connect to staging. Run these on a machine that CAN reach staging:

  1) Export usable URL list::

       PYTHONPATH=. python scripts/database/sync_catalogue_gap_from_staging.py \\
         export-urls --region us -o staging_us_urls.json

  2) After prod compare returns missing URLs, export the apply package::

       PYTHONPATH=. python scripts/database/sync_catalogue_gap_from_staging.py \\
         export-package --urls-file missing.json -o catalogue_gap_package.json.gz

Then on prod:
  POST /admin/migration/content-catalogue-gap/compare  (upload staging_us_urls.json)
  POST /admin/migration/content-catalogue-gap/apply-package  (upload package)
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
    """Optional: fill MYSQL_* from Secrets Manager; staging still needs STAGING_MYSQL_*."""
    if os.getenv("MYSQL_HOST") and os.getenv("STAGING_MYSQL_HOST"):
        return
    secret_id = os.getenv("SEM_CATALOGUE_SECRET_ID")
    if not secret_id:
        return
    import boto3

    region = os.getenv("AWS_DEFAULT_REGION_STAGING") or os.getenv("AWS_DEFAULT_REGION") or "eu-west-2"
    try:
        session = boto3.session.Session(
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID_STAGING") or os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY_STAGING")
            or os.getenv("AWS_SECRET_ACCESS_KEY"),
            aws_session_token=os.getenv("AWS_SESSION_TOKEN_STAGING") or os.getenv("AWS_SESSION_TOKEN"),
            region_name=region,
        )
        client = session.client("secretsmanager")
        data = json.loads(client.get_secret_value(SecretId=secret_id)["SecretString"])
    except Exception as e:  # noqa: BLE001
        print(f"# secrets bootstrap skipped: {e}", file=sys.stderr)
        return
    # Prefer explicit STAGING_* ; fall back to secret MYSQL_* as staging source when unset.
    mapping = (
        ("MYSQL_HOST", "STAGING_MYSQL_HOST"),
        ("MYSQL_USER", "STAGING_MYSQL_USER"),
        ("MYSQL_PASSWORD", "STAGING_MYSQL_PASSWORD"),
        ("MYSQL_DATABASE", "STAGING_MYSQL_DATABASE"),
        ("MYSQL_PORT", "STAGING_MYSQL_PORT"),
    )
    for src, dst in mapping:
        val = data.get(src) or data.get(src.lower())
        if val is not None and not os.getenv(dst):
            os.environ[dst] = str(val)
    if not os.getenv("STAGING_MYSQL_DATABASE"):
        os.environ["STAGING_MYSQL_DATABASE"] = "sem_catalogue"
    if not os.getenv("STAGING_MYSQL_PORT"):
        os.environ["STAGING_MYSQL_PORT"] = "3306"


_bootstrap_mysql_from_secrets_manager()

# App Settings require MYSQL_* even for staging-only export. Mirror STAGING_* if needed.
if not os.getenv("MYSQL_HOST") and os.getenv("STAGING_MYSQL_HOST"):
    for src, dst in (
        ("STAGING_MYSQL_HOST", "MYSQL_HOST"),
        ("STAGING_MYSQL_USER", "MYSQL_USER"),
        ("STAGING_MYSQL_PASSWORD", "MYSQL_PASSWORD"),
        ("STAGING_MYSQL_DATABASE", "MYSQL_DATABASE"),
        ("STAGING_MYSQL_PORT", "MYSQL_PORT"),
    ):
        if os.getenv(src) and not os.getenv(dst):
            os.environ[dst] = os.environ[src]


def main() -> None:
    parser = argparse.ArgumentParser(description="Staging export for Content Catalogue gap sync")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_urls = sub.add_parser("export-urls", help="Export usable det URL list from staging")
    p_urls.add_argument("--region", default="us")
    p_urls.add_argument("-o", "--out", required=True, help="Output .json path")

    p_pkg = sub.add_parser("export-package", help="Export page+run package for URL list")
    p_pkg.add_argument("--region", default="all", help="Filter URLs (default all = keep list as-is)")
    p_pkg.add_argument(
        "--urls-file",
        required=True,
        help="JSON {urls:[...]} / array / newline text of missing URLs",
    )
    p_pkg.add_argument("-o", "--out", required=True, help="Output .json or .json.gz")

    args = parser.parse_args()

    from app.services.db_migration import staging_configured
    from app.services.content_catalogue_gap_sync import (
        export_staging_package,
        export_staging_usable_urls,
        parse_url_list_payload,
        write_json_file,
    )

    if not staging_configured():
        sys.exit(
            "Set STAGING_MYSQL_HOST/USER/PASSWORD/DATABASE "
            "(or refresh AWS_*_STAGING so secrets can fill them)."
        )

    if args.cmd == "export-urls":
        payload = export_staging_usable_urls(region=args.region)
        path = write_json_file(args.out, payload)
        print(json.dumps({"out": str(path), "count": payload["count"], "region": payload["region"]}, indent=2))
        print(f"\n# wrote {payload['count']} URLs → {path}", file=sys.stderr)
        return

    raw = Path(args.urls_file).read_bytes()
    try:
        urls = parse_url_list_payload(raw)
    except Exception:
        urls = parse_url_list_payload(raw.decode("utf-8", errors="replace"))
    payload = export_staging_package(urls, region=args.region)
    path = write_json_file(args.out, payload)
    print(
        json.dumps(
            {
                "out": str(path),
                "requested": payload["requested"],
                "count": payload["count"],
                "skipped_no_run": payload["skipped_no_run"],
            },
            indent=2,
        )
    )
    print(f"\n# package {payload['count']} items → {path}", file=sys.stderr)


if __name__ == "__main__":
    main()
