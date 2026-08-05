"""Guarded production migration for the 24 Financial Services content URLs.

The bundled SQL carries complete staging page/run data for the 18
``/financial-services/`` URLs. The six ``/advisor/`` URLs are deliberately
preserved: production must already have a usable deterministic run for each,
or apply is rejected.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

import sqlalchemy as sa

from app.models.db import get_session
from app.services.db_migration import execute_sql

MIGRATION_ID = "20260805_financial_services_24"

PRESERVE_URLS: tuple[str, ...] = (
    "https://www.forbes.com/advisor/banking/best-online-banks/",
    "https://www.forbes.com/advisor/banking/cds/best-cd-rates/",
    "https://www.forbes.com/advisor/banking/savings/best-high-yield-savings-accounts/",
    "https://www.forbes.com/advisor/mortgages/mortgage-rates/",
    "https://www.forbes.com/advisor/personal-loans/best-no-credit-check-loans/",
    "https://www.forbes.com/advisor/travel-insurance/best-travel-insurance/",
)

IMPORT_URLS: tuple[str, ...] = (
    "https://www.forbes.com/financial-services/average-cost-homeowners-insurance/",
    "https://www.forbes.com/financial-services/best-affordable-health-insurance/",
    "https://www.forbes.com/financial-services/best-budgeting-apps-2/",
    "https://www.forbes.com/financial-services/best-business-checking-accounts/",
    "https://www.forbes.com/financial-services/best-business-savings-accounts/",
    "https://www.forbes.com/financial-services/best-checking-accounts/",
    "https://www.forbes.com/financial-services/best-credit-cards-2/",
    "https://www.forbes.com/financial-services/best-health-insurance-for-small-business-owners/",
    "https://www.forbes.com/financial-services/best-medicare-advantage-providers/",
    "https://www.forbes.com/financial-services/best-mutual-funds-2/",
    "https://www.forbes.com/financial-services/best-online-brokers-2/",
    "https://www.forbes.com/financial-services/best-pet-insurance/",
    "https://www.forbes.com/financial-services/best-renters-insurance/",
    "https://www.forbes.com/financial-services/best-savings-accounts-for-kids/",
    "https://www.forbes.com/financial-services/best-small-business-loans/",
    "https://www.forbes.com/financial-services/cheapest-home-insurance-companies/",
    "https://www.forbes.com/financial-services/personal-loan-rates/",
    "https://www.forbes.com/financial-services/top-10-cryptocurrencies-2/",
)

ALL_URLS: tuple[str, ...] = PRESERVE_URLS + IMPORT_URLS

SQL_PATH = (
    Path(__file__).resolve().parents[2]
    / "migration"
    / "catalogue_gap"
    / f"{MIGRATION_ID}.sql"
)

REQUIRED_PAGE_COLUMNS = {
    "page_id", "url", "canonical_url", "status_code", "primary_category",
    "vertical", "first_seen", "last_seen", "sessions", "audited_verified_at",
    "catalogued", "fpo_count", "product_card_count", "carousel_card_count",
    "has_promotions", "airtable_id", "channel", "team", "brand", "page_type",
    "page_status", "excluded", "excluded_reason", "excluded_at", "is_indexable",
    "indexable_checked_at", "indexable_source",
}
REQUIRED_RUN_COLUMNS = {
    "url", "run_at", "model_name", "engine", "contexts_sent", "cards_returned",
    "cards", "contexts", "debug", "validation", "human_review_status",
    "human_reviewed_by", "human_reviewed_at", "human_review_notes",
}


class MigrationPreconditionError(RuntimeError):
    """Production state is unsafe for the fixed migration."""

    def __init__(self, report: dict[str, Any]):
        super().__init__("Financial Services migration preconditions failed")
        self.report = report


def _artifact_report() -> dict[str, Any]:
    if not SQL_PATH.exists():
        return {
            "valid": False,
            "path": str(SQL_PATH),
            "errors": ["bundled SQL artifact is missing"],
        }

    sql = SQL_PATH.read_text(encoding="utf-8")
    page_urls = tuple(
        line.removeprefix("-- page: ").strip()
        for line in sql.splitlines()
        if line.startswith("-- page: ")
    )
    errors: list[str] = []
    if len(page_urls) != 24 or set(page_urls) != set(ALL_URLS):
        errors.append("artifact must contain exactly the fixed 24 page URLs")
    if sql.count("INSERT INTO `content_beta_runs`") != 18:
        errors.append("artifact must contain exactly 18 deterministic run inserts")
    if "`contexts`" not in sql:
        errors.append("artifact does not include run contexts")
    if MIGRATION_ID not in sql:
        errors.append("artifact migration marker is missing")
    upper = sql.upper()
    for forbidden in ("DELETE FROM", "DROP TABLE", "TRUNCATE TABLE"):
        if forbidden in upper:
            errors.append(f"artifact contains forbidden statement: {forbidden}")
    if "INSERT INTO `CONTENT_PAGES` (`ID`" in upper:
        errors.append("artifact must not import content_pages.id")
    if "INSERT INTO `CONTENT_BETA_RUNS` (`ID`" in upper:
        errors.append("artifact must not import content_beta_runs.id")

    return {
        "valid": not errors,
        "path": str(SQL_PATH),
        "bytes": len(sql.encode("utf-8")),
        "sha256": hashlib.sha256(sql.encode("utf-8")).hexdigest(),
        "page_urls": len(page_urls),
        "run_inserts": sql.count("INSERT INTO `content_beta_runs`"),
        "includes_contexts": "`contexts`" in sql,
        "errors": errors,
    }


def _database_report() -> dict[str, Any]:
    page_rows: dict[str, list[dict[str, Any]]] = {url: [] for url in ALL_URLS}
    run_counts: dict[str, dict[str, int]] = {
        url: {"usable": 0, "migration": 0, "pending": 0} for url in ALL_URLS
    }

    with get_session() as session:
        inspector = sa.inspect(session.bind)
        page_columns = {
            column["name"] for column in inspector.get_columns("content_pages")
        }
        run_columns = {
            column["name"] for column in inspector.get_columns("content_beta_runs")
        }
        missing_schema_columns = sorted(
            {f"content_pages.{name}" for name in REQUIRED_PAGE_COLUMNS - page_columns}
            | {
                f"content_beta_runs.{name}"
                for name in REQUIRED_RUN_COLUMNS - run_columns
            }
        )
        max_allowed_packet = int(
            session.execute(sa.text("SELECT @@max_allowed_packet")).scalar() or 0
        )

        pages = session.execute(
            sa.text(
                """
                SELECT id, url, canonical_url, status_code, catalogued, vertical,
                       sessions, excluded, airtable_id
                FROM content_pages
                WHERE url IN :urls
                ORDER BY id
                """
            ).bindparams(sa.bindparam("urls", expanding=True)),
            {"urls": list(ALL_URLS)},
        ).mappings().all()
        for row in pages:
            page_rows[row["url"]].append(dict(row))

        runs = session.execute(
            sa.text(
                """
                SELECT url,
                       SUM(engine = 'deterministic' AND cards_returned > 0) AS usable,
                       SUM(
                         engine = 'deterministic'
                         AND JSON_UNQUOTE(JSON_EXTRACT(debug, '$.migration_id')) = :mid
                       ) AS migration_runs,
                       SUM(
                         engine = 'deterministic'
                         AND JSON_UNQUOTE(JSON_EXTRACT(debug, '$.status'))
                             IN ('pending', 'running')
                       ) AS pending_runs
                FROM content_beta_runs
                WHERE url IN :urls
                GROUP BY url
                """
            ).bindparams(sa.bindparam("urls", expanding=True)),
            {"urls": list(ALL_URLS), "mid": MIGRATION_ID},
        ).mappings().all()
        for row in runs:
            run_counts[row["url"]] = {
                "usable": int(row["usable"] or 0),
                "migration": int(row["migration_runs"] or 0),
                "pending": int(row["pending_runs"] or 0),
            }

    details: list[dict[str, Any]] = []
    for url in ALL_URLS:
        rows = page_rows[url]
        latest = rows[-1] if rows else None
        counts = run_counts[url]
        details.append(
            {
                "url": url,
                "role": "preserve_prod" if url in PRESERVE_URLS else "import_staging",
                "page_rows": len(rows),
                "status_code": latest.get("status_code") if latest else None,
                "canonical_url": latest.get("canonical_url") if latest else None,
                "catalogued": latest.get("catalogued") if latest else None,
                "vertical": latest.get("vertical") if latest else None,
                "sessions": latest.get("sessions") if latest else None,
                "excluded": bool(latest.get("excluded")) if latest else None,
                "airtable_id": latest.get("airtable_id") if latest else None,
                "usable_runs": counts["usable"],
                "migration_runs": counts["migration"],
                "pending_runs": counts["pending"],
            }
        )

    preserve_not_usable = [
        row["url"]
        for row in details
        if row["role"] == "preserve_prod"
        and (row["page_rows"] != 1 or row["usable_runs"] < 1)
    ]
    import_repair_needed = [
        row["url"]
        for row in details
        if row["role"] == "import_staging"
        and (
            row["page_rows"] != 1
            or row["status_code"] != 200
            or row["canonical_url"] != row["url"]
            or row["catalogued"] != 1
            or row["excluded"]
            or row["migration_runs"] != 1
        )
    ]

    return {
        "missing_schema_columns": missing_schema_columns,
        "max_allowed_packet": max_allowed_packet,
        "pages_found": sum(1 for row in details if row["page_rows"] > 0),
        "duplicate_page_urls": [
            row["url"] for row in details if row["page_rows"] > 1
        ],
        "usable_runs": sum(row["usable_runs"] for row in details),
        "migration_runs": sum(row["migration_runs"] for row in details),
        "preserve_not_usable": preserve_not_usable,
        "import_repair_needed": import_repair_needed,
        "details": details,
    }


def migration_report() -> dict[str, Any]:
    artifact = _artifact_report()
    database = _database_report()
    packet_large_enough = (
        database["max_allowed_packet"] > 0
        and database["max_allowed_packet"] >= artifact.get("bytes", 0)
    )
    safe_to_apply = (
        artifact["valid"]
        and not database["preserve_not_usable"]
        and not database["missing_schema_columns"]
        and not database["duplicate_page_urls"]
        and packet_large_enough
    )
    complete = (
        safe_to_apply
        and not database["duplicate_page_urls"]
        and not database["import_repair_needed"]
        and database["migration_runs"] == len(IMPORT_URLS)
    )
    return {
        "migration_id": MIGRATION_ID,
        "scope": {
            "page_urls": len(ALL_URLS),
            "import_full_runs": len(IMPORT_URLS),
            "preserve_prod_runs": len(PRESERVE_URLS),
        },
        "artifact": artifact,
        "database": database,
        "packet_large_enough": packet_large_enough,
        "safe_to_apply": safe_to_apply,
        "complete": complete,
    }


def run_migration(*, apply: bool = False) -> dict[str, Any]:
    before = migration_report()
    if not apply:
        return {
            "apply": False,
            **before,
            "message": "Dry-run only. Pass apply=true after safe_to_apply=true.",
        }
    if not before["safe_to_apply"]:
        raise MigrationPreconditionError(before)
    if before["complete"]:
        return {
            "apply": True,
            "already_complete": True,
            "before": before,
            "execution": {"statements_run": 0, "skipped": True},
            **before,
            "message": "Migration already complete; no SQL executed.",
        }

    sql = SQL_PATH.read_text(encoding="utf-8")
    execution = execute_sql(sql)
    after = migration_report()
    return {
        "apply": True,
        "before": before,
        "execution": execution,
        **after,
        "message": (
            "Migration applied and verified."
            if after["complete"]
            else "Migration executed, but post-apply verification is incomplete."
        ),
    }
