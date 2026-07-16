#!/usr/bin/env python3
"""Preflight checks for every external connector used by daily-tasks v4.

Run from backend/:
    python -m scripts.daily_tasks.preflight_connectors
    python -m scripts.daily_tasks.preflight_connectors --skip-bq --skip-ads
    python -m scripts.daily_tasks.preflight_connectors --partner-hubs-sample 3

Prints OK / FAIL / SKIP / WARN per connector.

Gate policy (orchestrator + CLI exit code):
  - Page Groups Airtable is never blocking (403 / missing table → leave and continue).
  - Any other FAIL stops the daily run.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlparse

backend_dir = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend_dir))

# Load .env before Settings import if python-dotenv is available
try:
    from dotenv import load_dotenv

    load_dotenv(backend_dir / ".env")
except ImportError:
    pass

import requests  # noqa: E402


@dataclass
class CheckResult:
    name: str
    status: str  # OK | FAIL | SKIP | WARN
    detail: str
    phase: str = ""
    ms: float = 0.0


# Soft checks: never abort the daily run (Page Groups table is deprecated / gone).
NON_BLOCKING_CHECKS = frozenset({"Page Groups Airtable"})

RESULTS: list[CheckResult] = []


def _mask(ok: bool) -> str:
    return "set" if ok else "MISSING"


def _env(*names: str) -> Optional[str]:
    for n in names:
        v = os.getenv(n)
        if v is not None and str(v).strip() != "":
            return str(v).strip()
    return None


def _run(name: str, phase: str, fn: Callable[[], tuple[str, str]]) -> None:
    t0 = time.perf_counter()
    try:
        status, detail = fn()
    except Exception as e:  # noqa: BLE001
        status, detail = "FAIL", f"{type(e).__name__}: {e}"
    ms = (time.perf_counter() - t0) * 1000
    RESULTS.append(CheckResult(name=name, status=status, detail=detail, phase=phase, ms=ms))
    mark = {"OK": "OK  ", "FAIL": "FAIL", "SKIP": "SKIP", "WARN": "WARN"}.get(status, status)
    print(f"[{mark}] {name} ({phase}) — {detail} ({ms:.0f}ms)", flush=True)


def check_mysql() -> tuple[str, str]:
    from sqlalchemy import text
    from app.models.db import engine

    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
        try:
            row = conn.execute(
                text("SELECT stop_requested FROM daily_tasks_control WHERE id=1")
            ).first()
            kill = f"kill_switch={int(row[0]) if row else 'no-row'}"
        except Exception:  # noqa: BLE001
            kill = "kill_switch_table=missing_or_unreadable"
    return "OK", f"connected; {kill}"


def check_sem_airtable() -> tuple[str, str]:
    from app.core.config import settings

    if not settings.airtable_pat:
        return "FAIL", "AIRTABLE_PAT missing"
    if not settings.airtable_base_id or not settings.airtable_table_id:
        return "FAIL", "AIRTABLE_BASE_ID / AIRTABLE_TABLE_ID missing"
    from pyairtable import Table

    t = Table(settings.airtable_pat, settings.airtable_base_id, settings.airtable_table_id)
    kwargs: dict[str, Any] = {"max_records": 1}
    if settings.airtable_view_id:
        kwargs["view"] = settings.airtable_view_id
    rows = t.all(**kwargs)
    return "OK", f"SEM table reachable; sample_rows={len(rows)}"


def check_content_airtable() -> tuple[str, str]:
    from app.core.config import settings

    if not settings.airtable_pat:
        return "FAIL", "AIRTABLE_PAT missing"
    if not settings.airtable_seo_table_id:
        return "FAIL", "AIRTABLE_SEO_TABLE_ID missing"
    base = settings.airtable_seo_base_id or settings.airtable_base_id
    if not base:
        return "FAIL", "AIRTABLE_SEO_BASE_ID / AIRTABLE_BASE_ID missing"
    from pyairtable import Table

    t = Table(settings.airtable_pat, base, settings.airtable_seo_table_id)
    rows = t.all(max_records=1)
    return "OK", f"Content SEO table reachable; sample_rows={len(rows)}"


def check_page_groups_airtable() -> tuple[str, str]:
    from app.core.config import settings

    if not settings.airtable_pg_table_id:
        return "SKIP", "AIRTABLE_PG_TABLE_ID not set (optional)"
    if not settings.airtable_pat or not settings.airtable_base_id:
        return "WARN", "PAT/BASE missing for page groups"
    from pyairtable import Table

    try:
        t = Table(settings.airtable_pat, settings.airtable_base_id, settings.airtable_pg_table_id)
        rows = t.all(max_records=1)
        return "OK", f"page groups table reachable; sample_rows={len(rows)}"
    except Exception as e:  # noqa: BLE001
        # Page-group sync is optional in A1; SEM inventory still works without it.
        return "WARN", f"unreachable/forbidden: {str(e)[:180]}"


def check_crawler() -> tuple[str, str]:
    from app.core.config import settings
    from app.services.crawler_graphql import crawler_graphql_service

    if not settings.crawler_api_token:
        return "FAIL", "CRAWLER_API_TOKEN missing"
    if crawler_graphql_service.test_connection():
        return "OK", "postsConnection test_connection OK"
    return "FAIL", "token set but test_connection failed"


def check_partner_hubs(sample: int) -> tuple[str, str]:
    from app.api.partner_hubs import PARTNER_HUB_ENDPOINTS
    from app.core.config import settings

    token = settings.partners_hub_access_token
    if not token:
        return "FAIL", "PARTNERS_HUB_ACCESS_TOKEN missing"

    endpoints = PARTNER_HUB_ENDPOINTS if sample <= 0 else PARTNER_HUB_ENDPOINTS[:sample]
    ok = fail = 0
    failures: list[str] = []
    for ep in endpoints:
        hub = urlparse(ep).hostname or ep
        try:
            r = requests.get(f"{ep}?access={token}", timeout=30)
            if r.status_code == 200:
                body = r.json()
                pages = body.get("pages") if isinstance(body, dict) else None
                if pages is not None or isinstance(body, list):
                    ok += 1
                else:
                    fail += 1
                    failures.append(f"{hub}:200-no-pages")
            else:
                fail += 1
                failures.append(f"{hub}:{r.status_code}")
        except Exception as e:  # noqa: BLE001
            fail += 1
            failures.append(f"{hub}:{type(e).__name__}")

    total_hubs = len(PARTNER_HUB_ENDPOINTS)
    detail = f"checked {len(endpoints)}/{total_hubs} hubs; ok={ok} fail={fail}"
    if failures:
        detail += f"; fails={failures[:5]}"
    if ok == 0:
        return "FAIL", detail
    if fail:
        return "WARN", detail
    return "OK", detail


def check_prodcat() -> tuple[str, str]:
    from app.core.config import settings
    from scripts.export_prodcat_full import PRODCAT_URL_PRODUCTION, PRODCAT_URL_STAGING

    key = settings.prod_cat_api_key
    if not key:
        return "FAIL", "PROD_CAT / PROD_CAT_API_KEY missing"
    query = "{ activeBrandsSearch(limit: 1) { identifier name } }"
    headers = {"Content-Type": "application/json", "Authorization": key}

    r_prod = requests.post(
        PRODCAT_URL_PRODUCTION,
        json={"query": query},
        headers=headers,
        timeout=60,
    )
    if r_prod.status_code == 200:
        data = r_prod.json()
        if data.get("errors"):
            return "FAIL", f"prod GraphQL errors: {data['errors'][0]}"
        n = len((data.get("data") or {}).get("activeBrandsSearch") or [])
        return "OK", f"production GraphQL OK; brands_sample={n}"

    r_stg = requests.post(
        PRODCAT_URL_STAGING,
        json={"query": query},
        headers=headers,
        timeout=60,
    )
    if r_stg.status_code == 200 and not (r_stg.json().get("errors")):
        return "FAIL", (
            f"key works on STAGING only; production returned HTTP {r_prod.status_code}. "
            "A0 needs a production ProdCat key (or pass --skip-prodcat)."
        )
    return "FAIL", (
        f"prod HTTP {r_prod.status_code}; staging HTTP {r_stg.status_code}"
    )


def check_openai() -> tuple[str, str]:
    from app.core.config import settings

    if not settings.openai_api_key:
        return "FAIL", "OPENAI_API_KEY missing"
    r = requests.get(
        "https://api.openai.com/v1/models",
        headers={"Authorization": f"Bearer {settings.openai_api_key}"},
        timeout=30,
    )
    if r.status_code == 200:
        return "OK", "models.list OK"
    return "FAIL", f"HTTP {r.status_code}: {r.text[:160]}"


def check_scrapingbee() -> tuple[str, str]:
    from app.core.config import settings

    if not settings.scrapingbee_api_key:
        return "FAIL", "SCRAPINGBEE_API_KEY missing"
    # Account endpoint is lighter than a full scrape
    r = requests.get(
        "https://app.scrapingbee.com/api/v1/usage",
        params={"api_key": settings.scrapingbee_api_key},
        timeout=30,
    )
    if r.status_code == 200:
        try:
            u = r.json()
            return "OK", f"usage OK max={u.get('max_api_credit')} used={u.get('used_api_credit')}"
        except Exception:  # noqa: BLE001
            return "OK", "usage endpoint 200"
    # Fallback: tiny scrape of example.com
    r2 = requests.get(
        "https://app.scrapingbee.com/api/v1/",
        params={
            "api_key": settings.scrapingbee_api_key,
            "url": "https://example.com",
            "render_js": "false",
        },
        timeout=60,
    )
    if r2.status_code == 200 and r2.text:
        return "OK", f"scrape OK ({len(r2.text)} bytes)"
    return "FAIL", f"usage={r.status_code} scrape={r2.status_code}"


def check_s3() -> tuple[str, str]:
    from app.core.config import settings

    try:
        import boto3
        from botocore.exceptions import ClientError, NoCredentialsError
    except ImportError:
        return "FAIL", "boto3 not installed"

    bucket = settings.s3_archive_bucket or "prod-fa-crawler"
    region = settings.aws_region or "us-east-1"
    try:
        client = boto3.client("s3", region_name=region)
        client.head_bucket(Bucket=bucket)
        return "OK", f"head_bucket OK s3://{bucket}"
    except NoCredentialsError:
        return "WARN", "no AWS credentials locally (ECS task role OK in prod)"
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        # AccessDenied on HeadBucket still means we reached AWS with creds
        if code in ("403", "AccessDenied", "400"):
            return "WARN", f"bucket={bucket} reachable but HeadBucket={code}"
        return "FAIL", f"bucket={bucket} {code}: {e}"
    except Exception as e:  # noqa: BLE001
        return "WARN", f"{type(e).__name__}: {e}"


def check_bigquery() -> tuple[str, str]:
    from app.core.config import settings

    creds = settings.google_application_credentials
    if not creds:
        return "FAIL", "GOOGLE_APPLICATION_CREDENTIALS missing"
    from google.cloud import bigquery
    from app.services.bigquery_page_views import sessions_bigquery_project_id

    # Inline JSON or path
    client_kwargs: dict[str, Any] = {"project": sessions_bigquery_project_id()}
    if creds.strip().startswith("{"):
        from google.oauth2 import service_account

        info = json.loads(creds)
        credentials = service_account.Credentials.from_service_account_info(info)
        client_kwargs["credentials"] = credentials
    else:
        client_kwargs["credentials"] = None  # ADC / path via env
        if Path(creds).is_file():
            os.environ.setdefault("GOOGLE_APPLICATION_CREDENTIALS", creds)

    client = bigquery.Client(**{k: v for k, v in client_kwargs.items() if v is not None})
    if "credentials" in client_kwargs and client_kwargs["credentials"] is not None:
        client = bigquery.Client(
            project=client_kwargs["project"],
            credentials=client_kwargs["credentials"],
        )
    else:
        client = bigquery.Client(project=sessions_bigquery_project_id())

    table = os.getenv("SILVER_PAGE_VIEWS_TABLE", "fm-silver-layer.ga_base.page_views")
    # Partition filter required on silver page_views
    sql = (
        f"SELECT 1 AS ok FROM `{table}` "
        f"WHERE event_date = CURRENT_DATE() LIMIT 1"
    )
    rows = list(client.query(sql).result(timeout=60))
    return "OK", f"query OK project={sessions_bigquery_project_id()} rows={len(rows)}"


def check_google_ads() -> tuple[str, str]:
    from app.services.google_ads_client import (
        build_google_ads_config_dict,
        env_ads_config_complete,
        get_google_ads_client,
    )

    cfg = build_google_ads_config_dict()
    if not env_ads_config_complete(cfg):
        yaml_path = backend_dir / "google-ads.yaml"
        if not yaml_path.is_file():
            return "FAIL", (
                "Ads keys incomplete "
                f"(dev={_mask(bool(cfg.get('developer_token')))} "
                f"cid={_mask(bool(cfg.get('client_id')))} "
                f"secret={_mask(bool(cfg.get('client_secret')))} "
                f"refresh={_mask(bool(cfg.get('refresh_token')))}; "
                "no google-ads.yaml)"
            )
    client = get_google_ads_client()
    cust = client.get_service("CustomerService")
    resp = cust.list_accessible_customers()
    n = len(list(resp.resource_names))
    login = cfg.get("login_customer_id") or "(yaml/none)"
    return "OK", f"ListAccessibleCustomers={n}; login_customer_id={login}"


def check_forbes_origin() -> tuple[str, str]:
    r = requests.get(
        "https://www.forbes.com/advisor/",
        headers={"User-Agent": "ForbesInternalMarketplaceBotUA"},
        timeout=30,
        allow_redirects=True,
    )
    if r.status_code < 500:
        return "OK", f"HTTP {r.status_code} final={r.url[:80]}"
    return "FAIL", f"HTTP {r.status_code}"


def run_preflight(
    *,
    skip_bq: bool = False,
    skip_ads: bool = False,
    skip_prodcat: bool = False,
    skip_content_airtable: bool = False,
    skip_scrapingbee: bool = False,
    skip_s3: bool = False,
    partner_hubs_sample: int = 0,
    quiet_env: bool = False,
) -> dict[str, Any]:
    """Run connector checks. Returns gate result for the orchestrator.

    Page Groups Airtable never blocks. Any other FAIL blocks (``ok=False``).
    """
    RESULTS.clear()

    print("=" * 72)
    print("DAILY TASKS PREFLIGHT — external connectors")
    print("=" * 72)

    if not quiet_env:
        keys = [
            "MYSQL_HOST",
            "AIRTABLE_PAT",
            "AIRTABLE_SEO_TABLE_ID",
            "CRAWLER_API_TOKEN",
            "PARTNERS_HUB_ACCESS_TOKEN",
            "PROD_CAT",
            "PROD_CAT_API_KEY",
            "OPENAI_API_KEY",
            "SCRAPINGBEE_API_KEY",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "DEVELOPER_TOKEN",
            "CLIENT_ID",
            "CLIENT_SECRET",
            "REFRESH_TOKEN",
            "LOGIN_CUSTOMER_ID",
        ]
        print("Env presence:")
        for k in keys:
            if k == "PROD_CAT":
                print(f"  {k}/{_mask(bool(_env('PROD_CAT', 'PROD_CAT_API_KEY')))}")
                continue
            print(f"  {k}={_mask(bool(_env(k)))}")
        print("-" * 72)

    _run("MySQL", "all", check_mysql)
    _run("SEM Airtable", "A1/A6", check_sem_airtable)
    if skip_content_airtable:
        RESULTS.append(
            CheckResult(
                "Content Airtable",
                "SKIP",
                "--skip-content-airtable",
                phase="A2",
                ms=0,
            )
        )
        print("[SKIP] Content Airtable (A2) — --skip-content-airtable", flush=True)
    else:
        _run("Content Airtable", "A2", check_content_airtable)
    # Soft: 403 / missing table must not block the run
    _run("Page Groups Airtable", "A1", check_page_groups_airtable)
    _run("Crawler GraphQL", "A3", check_crawler)
    _run(
        "Partner Hubs",
        "A3",
        lambda: check_partner_hubs(partner_hubs_sample),
    )
    if skip_prodcat:
        RESULTS.append(
            CheckResult("Product Catalogue", "SKIP", "--skip-prodcat", phase="A0", ms=0)
        )
        print("[SKIP] Product Catalogue (A0) — --skip-prodcat", flush=True)
    else:
        _run("Product Catalogue", "A0", check_prodcat)
    if skip_bq:
        RESULTS.append(
            CheckResult("BigQuery", "SKIP", "--skip-bq", phase="A4-A5", ms=0)
        )
        print("[SKIP] BigQuery (A4-A5) — --skip-bq", flush=True)
    else:
        _run("BigQuery", "A4-A5", check_bigquery)
    if skip_ads:
        RESULTS.append(
            CheckResult("Google Ads API", "SKIP", "--skip-ads", phase="A7", ms=0)
        )
        print("[SKIP] Google Ads API (A7) — --skip-ads", flush=True)
    else:
        _run("Google Ads API", "A7", check_google_ads)
    _run("OpenAI", "B1/C2", check_openai)
    if skip_scrapingbee:
        RESULTS.append(
            CheckResult("ScrapingBee", "SKIP", "--skip-scrapingbee", phase="B1/C1", ms=0)
        )
        print("[SKIP] ScrapingBee (B1/C1) — --skip-scrapingbee", flush=True)
    else:
        _run("ScrapingBee", "B1/C1", check_scrapingbee)
    if skip_s3:
        RESULTS.append(CheckResult("S3 archive", "SKIP", "--skip-s3", phase="B1/C1", ms=0))
        print("[SKIP] S3 archive (B1/C1) — --skip-s3", flush=True)
    else:
        _run("S3 archive", "B1/C1", check_s3)
    _run("Forbes origin HTTP", "C1", check_forbes_origin)

    print("=" * 72)
    counts = {s: 0 for s in ("OK", "FAIL", "WARN", "SKIP")}
    for r in RESULTS:
        counts[r.status] = counts.get(r.status, 0) + 1
    print(
        f"Summary: OK={counts['OK']} FAIL={counts['FAIL']} "
        f"WARN={counts['WARN']} SKIP={counts['SKIP']}"
    )

    blocking = [
        r
        for r in RESULTS
        if r.status == "FAIL" and r.name not in NON_BLOCKING_CHECKS
    ]
    soft_fails = [
        r
        for r in RESULTS
        if r.status == "FAIL" and r.name in NON_BLOCKING_CHECKS
    ]
    if soft_fails:
        print("Non-blocking (ignored):")
        for r in soft_fails:
            print(f"  - {r.name}: {r.detail}")
    if blocking:
        print("BLOCKING failures — daily run must not proceed:")
        for r in blocking:
            print(f"  - {r.name}: {r.detail}")
    else:
        print("Preflight gate: PASS (Page Groups issues ignored if any)")

    return {
        "ok": len(blocking) == 0,
        "counts": counts,
        "blocking": [asdict(r) for r in blocking],
        "results": [asdict(r) for r in RESULTS],
    }


def main() -> int:
    p = argparse.ArgumentParser(description="Daily-tasks connector preflight")
    p.add_argument("--skip-bq", action="store_true")
    p.add_argument("--skip-ads", action="store_true")
    p.add_argument("--skip-prodcat", action="store_true")
    p.add_argument("--skip-content-airtable", action="store_true")
    p.add_argument(
        "--partner-hubs-sample",
        type=int,
        default=0,
        help="Check only N partner hubs (0 = all).",
    )
    p.add_argument("--skip-scrapingbee", action="store_true")
    p.add_argument("--skip-s3", action="store_true")
    args = p.parse_args()

    out = run_preflight(
        skip_bq=args.skip_bq,
        skip_ads=args.skip_ads,
        skip_prodcat=args.skip_prodcat,
        skip_content_airtable=args.skip_content_airtable,
        skip_scrapingbee=args.skip_scrapingbee,
        skip_s3=args.skip_s3,
        partner_hubs_sample=args.partner_hubs_sample,
    )
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
