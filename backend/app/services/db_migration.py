"""File-based DB migration: staging export, SQL upload, optional local seed files."""
from __future__ import annotations

import gzip
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional

import pymysql
from pymysql.constants import CLIENT
from pymysql.converters import escape_string
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import make_url

from app.core.config import settings

CONTENT_TABLES = [
    "content_pages",
    "content_page_extracts",
    "content_listings",
    "content_beta_runs",
    "content_beta_review_pool",
    "content_exclusion_rules",
    "content_review_issues",
]

SEM_FEATURE_TABLES = [
    "page_ads_traffic",
    "page_publish_status",
    "prodcat_lookup",
    "prompt_path_status",
]

OPS_TABLES = [
    "admin_users",
    "daily_tasks_control",
    "alembic_version",
]

NEW_TABLES = [
    "brand_overrides",
    "mention_runs",
    "mentions",
    "sem_engine_trials",
    "user_preferences",
]

SHARED_COLUMN_DRIFT = {
    "pages_sem_inventory": ["department", "url_normalized"],
    "products": ["brand_id"],
}

# Physical seed folders (``all`` is a logical scope only — no seeds/all/ directory).
_SEED_SCOPES = ("content", "sem", "ops", "new")

# DDL fragments for column drift — only run when column missing (see apply_column_drift).
COLUMN_DRIFT_DDL: dict[str, list[str]] = {
    "pages_sem_inventory": [
        "ALTER TABLE `pages_sem_inventory` ADD COLUMN `department` varchar(255) DEFAULT NULL",
        "ALTER TABLE `pages_sem_inventory` ADD COLUMN `url_normalized` varchar(512) DEFAULT NULL",
    ],
    "products": [
        "ALTER TABLE `products` ADD COLUMN `brand_id` varchar(64) DEFAULT NULL",
    ],
}

SCOPES: dict[str, list[str]] = {
    "content": CONTENT_TABLES,
    "sem": SEM_FEATURE_TABLES,
    "ops": OPS_TABLES,
    "new": NEW_TABLES,
    "all": CONTENT_TABLES + SEM_FEATURE_TABLES + OPS_TABLES + NEW_TABLES,
}

# Tables present on staging but missing from prod (19 total as of 2026-07-10).
PROD_GAP_TABLES = SCOPES["all"]

SCOPE_DESCRIPTIONS: dict[str, str] = {
    "content": (
        "Content catalogue (7 tables): page inventory, legacy extracts/listings, "
        "beta runs, review pool, exclusion rules, review issues."
    ),
    "sem": (
        "SEM features (4 tables): Google Ads traffic, publish-status window, "
        "product-catalogue affiliate lookup, prompt-path testing status."
    ),
    "ops": (
        "Ops (3 tables): admin allow-list, daily-tasks kill switch, alembic version stamp."
    ),
    "new": (
        "New tables (5): brand_overrides, mention_runs, mentions, "
        "sem_engine_trials, user_preferences."
    ),
    "all": "All 19 prod-gap tables (content + sem + ops + new).",
}

TABLE_TO_SCOPE: dict[str, str] = {
    tbl: scope
    for scope, tbls in SCOPES.items()
    if scope != "all"
    for tbl in tbls
}

# SEM tables have no SQLAlchemy model — CREATE TABLE IF NOT EXISTS fallback.
_SEM_FALLBACK_DDL: dict[str, str] = {
    "page_ads_traffic": """
CREATE TABLE IF NOT EXISTS `page_ads_traffic` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `url_normalized` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `url_raw` varchar(2048) NOT NULL,
  `customer_id` varchar(20) NOT NULL,
  `date` date NOT NULL,
  `clicks` bigint NOT NULL DEFAULT '0',
  `impressions` bigint NOT NULL DEFAULT '0',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_page_ads_traffic_url_cid_date` (`url_normalized`,`customer_id`,`date`),
  KEY `ix_page_ads_traffic_url_date` (`url_normalized`,`date`),
  KEY `ix_page_ads_traffic_date` (`date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
""",
    "page_publish_status": """
CREATE TABLE IF NOT EXISTS `page_publish_status` (
  `url_normalized` varchar(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,
  `first_traffic_date` date DEFAULT NULL,
  `last_traffic_date` date DEFAULT NULL,
  `total_clicks` bigint NOT NULL DEFAULT '0',
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`url_normalized`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
""",
    "prodcat_lookup": """
CREATE TABLE IF NOT EXISTS `prodcat_lookup` (
  `product_id` varchar(64) NOT NULL,
  `brand_name` varchar(255) DEFAULT NULL,
  `publisher` varchar(128) DEFAULT NULL,
  `affiliate_network` varchar(128) DEFAULT NULL,
  `url_type` varchar(64) DEFAULT NULL,
  `url` text,
  `tid_prefix` varchar(128) DEFAULT NULL,
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `brand_id` varchar(64) DEFAULT NULL,
  PRIMARY KEY (`product_id`),
  KEY `ix_prodcat_lookup_brand_pub` (`brand_name`,`publisher`),
  KEY `ix_prodcat_lookup_network` (`affiliate_network`),
  KEY `ix_prodcat_lookup_brand_id` (`brand_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
""",
    "prompt_path_status": """
CREATE TABLE IF NOT EXISTS `prompt_path_status` (
  `id` int NOT NULL AUTO_INCREMENT,
  `page_type` varchar(64) NOT NULL,
  `vertical` varchar(128) NOT NULL,
  `status` varchar(32) NOT NULL DEFAULT 'untested',
  `notes` text,
  `last_tested_at` datetime DEFAULT NULL,
  `last_tested_by` varchar(255) DEFAULT NULL,
  `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_prompt_path_status_path` (`page_type`,`vertical`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
""",
    "alembic_version": """
CREATE TABLE IF NOT EXISTS `alembic_version` (
  `version_num` varchar(32) NOT NULL,
  PRIMARY KEY (`version_num`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
""",
}

BATCH_SIZES = {
    "content_beta_runs": 50,
    "content_page_extracts": 200,
    "content_listings": 500,
    "page_ads_traffic": 1000,
}
DEFAULT_BATCH = 1000

LogFn = Callable[[str], None]

_BACKEND_DIR = Path(__file__).resolve().parents[2]
SEEDS_DIR = _BACKEND_DIR / "migration" / "seeds"

_SCHEMA_SUFFIX = ".schema.sql"
_DATA_SUFFIX_RE = re.compile(r"^(.+)\.data(?:\.\d+)?\.sql(?:\.gz)?$")


def resolve_tables(scope: str, tables: Optional[list[str]] = None) -> list[str]:
    if tables:
        unknown = [t for t in tables if t not in SCOPES["all"]]
        if unknown:
            raise ValueError(f"Unknown table(s): {', '.join(unknown)}")
        return tables
    if scope not in SCOPES:
        raise ValueError(f"Unknown scope {scope!r}; choose from {sorted(SCOPES)}")
    return SCOPES[scope]


def seeds_dir(scope: str) -> Path:
    return SEEDS_DIR / scope


def _bundle_roots() -> list[Path]:
    return [seeds_dir(s) for s in _SEED_SCOPES]


def find_table_bundle(table: str) -> dict:
    """Locate schema + data seed files for a table across all scope folders."""
    schema_path: Path | None = None
    data_files: list[str] = []
    rows: int | None = None
    seed_scope: str | None = None

    for scope in _SEED_SCOPES:
        root = seeds_dir(scope)
        if not root.exists():
            continue
        sp = root / f"{table}{_SCHEMA_SUFFIX}"
        if sp.exists():
            schema_path = sp
            seed_scope = scope
        manifest_path = root / "manifest.json"
        if manifest_path.exists():
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            for entry in manifest.get("tables", []):
                if entry["table"] != table:
                    continue
                rows = entry.get("rows")
                if entry.get("schema_file"):
                    sp2 = root / entry["schema_file"]
                    if sp2.exists():
                        schema_path = sp2
                        seed_scope = scope
                if entry.get("data_files"):
                    data_files = entry["data_files"]
                    seed_scope = scope
        dfs = sorted(p.name for p in root.glob(f"{table}.data*.sql*"))
        if dfs and not data_files:
            data_files = dfs
            seed_scope = scope

    return {
        "table": table,
        "scope": TABLE_TO_SCOPE.get(table),
        "seed_scope": seed_scope,
        "schema_path": str(schema_path) if schema_path else None,
        "schema_present": schema_path is not None,
        "data_files": data_files,
        "data_present": bool(data_files),
        "rows": rows,
    }


def _resolve_data_path(filename: str) -> Path | None:
    for root in _bundle_roots():
        path = root / filename
        if path.exists():
            return path
    return None


def _ensure_table_from_sqlalchemy(table: str, *, log: LogFn) -> bool:
    from app.models.daily_tasks_control import DailyTasksControl
    from app.models.tables import (
        AdminUser,
        Base,
        BrandOverride,
        ContentBetaReviewPool,
        ContentBetaRun,
        ContentExclusionRule,
        ContentListing,
        ContentPage,
        ContentPageExtract,
        ContentReviewIssue,
    )

    model_map = {
        m.__tablename__: m
        for m in (
            ContentPage,
            ContentPageExtract,
            ContentListing,
            ContentBetaRun,
            ContentBetaReviewPool,
            ContentExclusionRule,
            ContentReviewIssue,
            AdminUser,
            DailyTasksControl,
            BrandOverride,
        )
    }
    model = model_map.get(table)
    if not model:
        return False
    engine = target_engine()
    if inspect(engine).has_table(table):
        log(f"table {table} already exists (SQLAlchemy models)")
        return True
    log(f"create {table} from SQLAlchemy models")
    Base.metadata.create_all(engine, tables=[model.__table__], checkfirst=True)
    return True


def _apply_schema_from_staging(table: str, *, log: LogFn) -> bool:
    if not staging_configured():
        return False
    source = staging_engine()
    with source.connect() as conn:
        row = conn.execute(text(f"SHOW CREATE TABLE `{table}`")).fetchone()
    if not row:
        return False
    log(f"apply schema {table} from staging DDL")
    execute_sql(f"{row[1]};", log=log)
    return True


def _ensure_table_schema(table: str, *, log: LogFn) -> None:
    engine = target_engine()
    if inspect(engine).has_table(table):
        log(f"schema skip {table}: already exists")
        return

    bundle = find_table_bundle(table)
    schema_path = bundle.get("schema_path")
    if schema_path:
        log(f"apply schema {table} <- {Path(schema_path).name}")
        execute_sql_file(Path(schema_path), log=log)
        return

    if _apply_schema_from_staging(table, log=log):
        return

    if _ensure_table_from_sqlalchemy(table, log=log):
        return

    ddl = _SEM_FALLBACK_DDL.get(table)
    if ddl:
        log(f"apply fallback DDL for {table}")
        execute_sql(ddl.strip(), log=log)
        return

    raise ValueError(f"No schema source for {table} (export seeds or add SQLAlchemy model)")


_INSERT_COLS_RE = re.compile(
    r"INSERT\s+INTO\s+`(?P<table>[^`]+)`\s*\((?P<cols>[^)]+)\)",
    re.IGNORECASE,
)


def _bundled_insert_columns(table: str) -> set[str]:
    """Column names expected by bundled INSERT statements (first data file)."""
    bundle = find_table_bundle(table)
    for df in bundle.get("data_files") or []:
        path = _resolve_data_path(df)
        if not path or not path.exists():
            continue
        head = path.read_text(encoding="utf-8", errors="replace")[:8192]
        m = _INSERT_COLS_RE.search(head)
        if m and m.group("table") == table:
            return {c.strip().strip("`") for c in m.group("cols").split(",")}
    return set()


def _align_schema_for_bundled_data(table: str, *, log: LogFn) -> None:
    """Drop/recreate from bundled schema when live columns don't match seed INSERTs."""
    bundle = find_table_bundle(table)
    schema_path = bundle.get("schema_path")
    if not schema_path:
        return
    wanted = _bundled_insert_columns(table)
    if not wanted:
        return
    engine = target_engine()
    if not inspect(engine).has_table(table):
        log(f"apply schema {table} <- {Path(schema_path).name}")
        execute_sql_file(Path(schema_path), log=log)
        return
    live = {c["name"] for c in inspect(engine).get_columns(table)}
    missing = wanted - live
    if not missing:
        return
    log(f"schema refresh {table} (missing columns: {', '.join(sorted(missing))})")
    execute_sql(f"DROP TABLE IF EXISTS `{table}`", log=log)
    execute_sql_file(Path(schema_path), log=log)


# Small / string-PK tables — export all rows in one file (keyset pagination unreliable).
_TABLES_EXPORT_ALL: frozenset[str] = frozenset({
    "page_publish_status",
    "alembic_version",
    "prodcat_lookup",
})


def copy_table_data_from_staging(table: str, *, log: Optional[LogFn] = None) -> dict:
    """Stream rows from staging into the target table (batched INSERTs)."""
    _log = log or (lambda _m: None)
    if not staging_configured():
        raise ValueError("STAGING_MYSQL_* env vars required")
    source = staging_engine()
    src_count = _row_count(source, table)
    if src_count == 0:
        _log(f"staging {table}: 0 rows, skip")
        return {"rows_copied": 0, "source": "staging"}

    with source.connect() as conn:
        cols = [r[0] for r in conn.execute(text(f"SHOW COLUMNS FROM `{table}`")).fetchall()]
    col_list = ", ".join(f"`{c}`" for c in cols)
    pk = cols[0]
    batch_size = BATCH_SIZES.get(table, DEFAULT_BATCH)
    copied = 0
    last_id: object = 0

    def insert_batch(rows: list) -> None:
        nonlocal copied
        if not rows:
            return
        vals = ", ".join(
            "(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in rows
        )
        stmt = f"INSERT INTO `{table}` ({col_list}) VALUES {vals};"
        execute_sql(stmt, log=_log)
        copied += len(rows)

    if table in _TABLES_EXPORT_ALL:
        with source.connect() as conn:
            rows = conn.execute(text(f"SELECT {col_list} FROM `{table}`")).fetchall()
        insert_batch(list(rows))
    else:
        while copied < src_count:
            with source.connect() as conn:
                batch = conn.execute(
                    text(
                        f"SELECT {col_list} FROM `{table}` "
                        f"WHERE `{pk}` > :last_id ORDER BY `{pk}` LIMIT :lim"
                    ),
                    {"last_id": last_id, "lim": batch_size},
                ).fetchall()
            if not batch:
                break
            insert_batch(list(batch))
            last_id = batch[-1][0]
            if copied % max(batch_size * 10, 500) == 0 or copied >= src_count:
                _log(f"  {table}: {copied:,}/{src_count:,}")

    _log(f"staging copy done {table}: {copied:,} rows")
    return {"rows_copied": copied, "source": "staging"}


def apply_column_drift(*, log: Optional[LogFn] = None) -> dict:
    """Add missing columns to existing tables (skips columns already present)."""
    _log = log or (lambda _m: None)
    engine = target_engine()
    results = []
    for tbl, ddls in COLUMN_DRIFT_DDL.items():
        if not inspect(engine).has_table(tbl):
            _log(f"skip column drift {tbl}: table does not exist")
            results.append({"table": tbl, "skipped": True})
            continue
        live_cols = {c["name"] for c in inspect(engine).get_columns(tbl)}
        needed = [col for col in SHARED_COLUMN_DRIFT[tbl] if col not in live_cols]
        if not needed:
            _log(f"column drift {tbl}: already up to date")
            results.append({"table": tbl, "added": []})
            continue
        added = []
        errors = []
        for ddl in ddls:
            col_name = ddl.split("`")[3] if ddl.count("`") >= 4 else "?"
            if col_name not in needed:
                continue
            _log(f"ALTER {tbl} ADD COLUMN {col_name}")
            try:
                execute_sql(ddl, log=_log)
                added.append(col_name)
            except Exception as e:  # noqa: BLE001
                err = str(e)
                # 1060 = duplicate column (race or partial prior run)
                if "1060" in err or "Duplicate column" in err:
                    _log(f"column drift {tbl}.{col_name}: already exists")
                    continue
                _log(f"!! column drift {tbl}.{col_name}: {err}")
                errors.append({"column": col_name, "error": err})
        results.append({"table": tbl, "added": added, "errors": errors or None})
    return {
        "ok": not any(r.get("errors") for r in results),
        "column_drift": results,
    }


def list_prod_gap() -> dict:
    target = target_engine()
    insp = inspect(target)
    tables = []
    missing_count = 0
    for tbl in PROD_GAP_TABLES:
        bundle = find_table_bundle(tbl)
        exists = insp.has_table(tbl)
        if not exists:
            missing_count += 1
        tgt_rows = _row_count(target, tbl) if exists else 0
        tables.append(
            {
                **bundle,
                "target_exists": exists,
                "target_rows": tgt_rows,
            }
        )

    # Column drift status
    drift_status = []
    for tbl, cols in SHARED_COLUMN_DRIFT.items():
        if insp.has_table(tbl):
            live = {c["name"] for c in insp.get_columns(tbl)}
            missing_cols = [c for c in cols if c not in live]
        else:
            missing_cols = cols
        drift_status.append({"table": tbl, "missing_columns": missing_cols})

    staging_ok = staging_configured()
    bundled_count = sum(1 for t in tables if t["data_present"])
    if staging_ok:
        data_strategy = (
            "live copy from staging when STAGING_MYSQL_* is set"
            + ("; bundled seed files also available locally" if bundled_count else "")
        )
    elif bundled_count:
        data_strategy = "bundled seed files in backend/migration/seeds/ (local export only)"
    else:
        data_strategy = (
            "no bundled seeds in repo — set STAGING_MYSQL_* for data copy, "
            "or upload .sql via /admin/migration"
        )
    return {
        "description": SCOPE_DESCRIPTIONS["all"],
        "tables": tables,
        "missing_on_target": missing_count,
        "bundled_data_tables": bundled_count,
        "staging_configured": staging_ok,
        "data_strategy": data_strategy,
        "column_drift": drift_status,
    }


def apply_prod_gap(
    *,
    skip_data_if_populated: bool = True,
    load_data_from_staging: bool = True,
    log: Optional[LogFn] = None,
) -> dict:
    """Create all prod-gap tables; load data from bundled seeds or staging."""
    _log = log or (lambda _m: None)
    target = target_engine()
    results = []

    for tbl in PROD_GAP_TABLES:
        entry: dict = {"table": tbl}
        try:
            before_exists = inspect(target).has_table(tbl)
            _ensure_table_schema(tbl, log=_log)

            bundle = find_table_bundle(tbl)
            after_rows = _row_count(target, tbl) if inspect(target).has_table(tbl) else 0
            data_source: str | None = None

            if skip_data_if_populated and after_rows > 0:
                _log(f"data skip {tbl}: already has {after_rows:,} rows")
            elif bundle["data_files"]:
                data_source = "bundled"
            elif load_data_from_staging and staging_configured():
                data_source = "staging"
            else:
                _log(
                    f"data skip {tbl}: no bundled seeds"
                    + (" and staging not configured" if not staging_configured() else "")
                )

            if data_source == "bundled":
                _align_schema_for_bundled_data(tbl, log=_log)
                for df in bundle["data_files"]:
                    data_path = _resolve_data_path(df)
                    if not data_path:
                        raise ValueError(f"Missing data file {df} for {tbl}")
                    _log(f"apply data {tbl} <- {data_path.name}")
                    execute_sql_file(data_path, log=_log)
            elif data_source == "staging":
                _log(f"copy data {tbl} from staging ...")
                copy_table_data_from_staging(tbl, log=_log)

            entry["target_rows"] = _row_count(target, tbl) if inspect(target).has_table(tbl) else 0
            entry["schema_action"] = "exists" if before_exists else "created"
            entry["data_source"] = data_source or "none"
            entry["data_loaded"] = data_source is not None
            results.append(entry)
        except Exception as e:  # noqa: BLE001
            _log(f"!! error on {tbl}: {e}")
            entry["error"] = str(e)
            results.append(entry)

    # Apply column drift on existing tables
    _log("=== applying column drift (ALTER TABLE) ===")
    drift_result = apply_column_drift(log=_log)

    failed = [r["table"] for r in results if r.get("error")]
    drift_ok = drift_result.get("ok", True)
    ok = (
        not failed
        and drift_ok
        and all(inspect(target).has_table(r["table"]) for r in results)
    )
    return {
        "ok": ok,
        "failed_tables": failed,
        "tables": results,
        "column_drift": drift_result,
        "staging_configured": staging_configured(),
    }


def target_engine():
    return create_engine(settings.database_url, pool_pre_ping=True)


def staging_configured() -> bool:
    return all(
        os.environ.get(k)
        for k in (
            "STAGING_MYSQL_HOST",
            "STAGING_MYSQL_USER",
            "STAGING_MYSQL_PASSWORD",
            "STAGING_MYSQL_DATABASE",
        )
    )


def staging_engine():
    from urllib.parse import quote_plus

    if not staging_configured():
        raise ValueError("STAGING_MYSQL_* env vars required for export")
    host = os.environ["STAGING_MYSQL_HOST"]
    port = int(os.environ.get("STAGING_MYSQL_PORT", "3306"))
    user = os.environ["STAGING_MYSQL_USER"]
    password = os.environ["STAGING_MYSQL_PASSWORD"]
    database = os.environ["STAGING_MYSQL_DATABASE"]
    url = (
        f"mysql+pymysql://{quote_plus(user)}:{quote_plus(password)}"
        f"@{host}:{port}/{database}?charset=utf8mb4"
    )
    return create_engine(url, pool_pre_ping=True)


def _row_count(engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT COUNT(*) FROM `{table}`")).scalar()


def _sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return f"'{escape_string(str(value))}'"


def _pymysql_connect():
    url = settings.database_url or ""
    if not url.startswith("mysql"):
        raise ValueError("MySQL target required")
    u = make_url(url)
    return pymysql.connect(
        host=u.host or "localhost",
        port=u.port or 3306,
        user=u.username,
        password=u.password,
        database=u.database,
        charset="utf8mb4",
        client_flag=CLIENT.MULTI_STATEMENTS,
    )


def strip_leading_comments(stmt: str) -> str:
    """Drop leading ``--`` lines so a commented statement still executes.

    Statement chunks routinely arrive with a header comment attached (file
    banners, ``-- page: <url>`` markers). Treating those as comment-only text
    silently discards the SQL that follows them.
    """
    stmt = stmt.lstrip()
    while stmt.startswith("--"):
        newline = stmt.find("\n")
        if newline == -1:
            return ""
        stmt = stmt[newline + 1:].lstrip()
    return stmt


def _execute_one_statement(cur, stmt: str, *, log: LogFn) -> None:
    stmt = strip_leading_comments(stmt)
    if not stmt:
        return
    cur.execute(stmt)
    while cur.nextset():
        pass


def execute_sql(sql: str, *, log: Optional[LogFn] = None) -> dict:
    _log = log or (lambda _m: None)
    conn = _pymysql_connect()
    statements_run = 0
    try:
        with conn.cursor() as cur:
            _execute_one_statement(cur, sql, log=_log)
            statements_run = 1
            _log(f"statement {statements_run}: rowcount={cur.rowcount}")
        conn.commit()
    finally:
        conn.close()
    return {"statements_run": statements_run}


def execute_sql_file(path: Path, *, log: Optional[LogFn] = None) -> dict:
    """Stream a .sql / .sql.gz file statement-by-statement — avoids loading multi-GB files into RAM."""
    _log = log or (lambda _m: None)
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(path)

    conn = _pymysql_connect()
    statements_run = 0
    buf = ""
    chunk_size = 1024 * 1024  # 1 MB read buffer

    def feed(text: str) -> None:
        nonlocal buf, statements_run
        buf += text
        while True:
            sep = buf.find(";\n")
            if sep == -1:
                return
            stmt = buf[: sep + 1]
            buf = buf[sep + 2 :]
            if not strip_leading_comments(stmt):
                continue
            with conn.cursor() as cur:
                _execute_one_statement(cur, stmt, log=_log)
                statements_run += 1
                if statements_run == 1 or statements_run % 50 == 0:
                    _log(f"statement {statements_run}: rowcount={cur.rowcount}")
            conn.commit()

    try:
        if path.name.lower().endswith(".gz"):
            with gzip.open(path, "rt", encoding="utf-8", errors="replace") as fh:
                while True:
                    chunk = fh.read(chunk_size)
                    if not chunk:
                        break
                    feed(chunk)
        else:
            with path.open("r", encoding="utf-8", errors="replace") as fh:
                while True:
                    chunk = fh.read(chunk_size)
                    if not chunk:
                        break
                    feed(chunk)
        tail = strip_leading_comments(buf).strip()
        if tail:
            with conn.cursor() as cur:
                _execute_one_statement(cur, tail if tail.endswith(";") else tail + ";", log=_log)
                statements_run += 1
            conn.commit()
    finally:
        conn.close()

    _log(f"done: {statements_run} statements from {path.name}")
    return {"statements_run": statements_run, "file": path.name}


def execute_sql_bytes(raw: bytes, *, filename: str = "", log: Optional[LogFn] = None) -> dict:
    import tempfile

    suffix = ".sql.gz" if filename.lower().endswith(".gz") else ".sql"
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp.write(raw)
        tmp_path = Path(tmp.name)
    try:
        return execute_sql_file(tmp_path, log=log)
    finally:
        tmp_path.unlink(missing_ok=True)


def list_bundled(scope: str) -> dict:
    if scope not in SCOPES:
        raise ValueError(f"Unknown scope {scope!r}; choose from {sorted(SCOPES)}")
    table_names = resolve_tables(scope)
    root = SEEDS_DIR if scope == "all" else seeds_dir(scope)

    target = target_engine()
    tables = []
    for tbl in table_names:
        bundle = find_table_bundle(tbl)
        entry = {
            "table": tbl,
            "rows": bundle.get("rows"),
            "schema_present": bundle["schema_present"],
            "data_files": bundle["data_files"],
            "data_present": bundle["data_present"],
            "target_exists": inspect(target).has_table(tbl),
            "target_rows": _row_count(target, tbl) if inspect(target).has_table(tbl) else 0,
        }
        tables.append(entry)

    manifest_present = any(
        (seeds_dir(s) / "manifest.json").exists() for s in _SEED_SCOPES
    )

    return {
        "scope": scope,
        "seeds_dir": str(root),
        "manifest_present": manifest_present,
        "tables": tables,
    }


def apply_bundled(
    scope: str,
    *,
    tables: Optional[list[str]] = None,
    schema_only: bool = False,
    data_only: bool = False,
    log: Optional[LogFn] = None,
) -> dict:
    _log = log or (lambda _m: None)
    bundled = list_bundled(scope)
    selected = {t["table"]: t for t in bundled["tables"]}
    if not selected:
        raise ValueError(f"No tables in scope {scope!r}")

    has_any_data = any(t["data_present"] for t in selected.values())
    has_any_schema = any(t["schema_present"] for t in selected.values())
    if schema_only and not has_any_schema:
        raise ValueError("No bundled schema files — export seeds locally or use prod-gap apply for DDL.")
    if not schema_only and not data_only and not has_any_schema and not has_any_data:
        raise ValueError(
            "No bundled seed files in repo. Export with export_migration_files.py, "
            "upload .sql via /admin/migration, or use apply-prod-gap with STAGING_MYSQL_*."
        )

    if tables:
        missing = [t for t in tables if t not in selected]
        if missing:
            raise ValueError(f"Unknown or out-of-scope table(s): {', '.join(missing)}")
        order = tables
    else:
        order = [t["table"] for t in bundled["tables"]]

    target = target_engine()
    results = []
    for tbl in order:
        entry = selected[tbl]
        bundle = find_table_bundle(tbl)
        if not schema_only:
            if not entry["schema_present"] and not data_only:
                raise ValueError(f"Missing schema file for {tbl}")
        if schema_only or (not data_only and entry["schema_present"]):
            schema_path = bundle.get("schema_path")
            if schema_path and Path(schema_path).exists():
                _log(f"apply schema {tbl} <- {Path(schema_path).name}")
                execute_sql_file(Path(schema_path), log=_log)
        if data_only or not schema_only:
            for df in entry["data_files"]:
                data_path = _resolve_data_path(df)
                if not data_path or not data_path.exists():
                    raise ValueError(f"Missing data file {df} for {tbl}")
                _log(f"apply data {tbl} <- {data_path.name}")
                execute_sql_file(data_path, log=_log)
        tgt_rows = _row_count(target, tbl) if inspect(target).has_table(tbl) else 0
        results.append({"table": tbl, "target_rows": tgt_rows})
    return {"scope": scope, "tables": results}


def _scope_table_export_complete(root: Path, table: str) -> bool:
    schema = root / f"{table}{_SCHEMA_SUFFIX}"
    if not schema.exists():
        return False
    manifest_path = root / "manifest.json"
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            for entry in manifest.get("tables", []):
                if entry["table"] != table:
                    continue
                data_files = entry.get("data_files") or []
                if data_files:
                    return all((root / f).exists() for f in data_files)
        except json.JSONDecodeError:
            pass
    return bool(list(root.glob(f"{table}.data*.sql*")))


def export_scope_to_files(
    scope: str,
    *,
    tables: Optional[list[str]] = None,
    out_dir: Optional[Path] = None,
    max_chunk_bytes: int = 48 * 1024 * 1024,
    skip_existing: bool = False,
    log: Optional[LogFn] = None,
) -> dict:
    """Export staging tables to .sql seed files (run where staging is reachable)."""
    _log = log or (lambda _m: None)
    source = staging_engine()
    root = out_dir or seeds_dir(scope)
    root.mkdir(parents=True, exist_ok=True)
    table_list = resolve_tables(scope, tables)
    manifest_tables = []

    for tbl in table_list:
        if skip_existing and _scope_table_export_complete(root, tbl):
            _log(f"skip {tbl}: seed files already in {root.name}/")
            continue
        _log(f"export {tbl}")
        with source.connect() as conn:
            ddl = conn.execute(text(f"SHOW CREATE TABLE `{tbl}`")).fetchone()[1]
            cols = [r[0] for r in conn.execute(text(f"SHOW COLUMNS FROM `{tbl}`")).fetchall()]
        schema_file = f"{tbl}{_SCHEMA_SUFFIX}"
        (root / schema_file).write_text(f"{ddl};\n", encoding="utf-8")

        src_count = _row_count(source, tbl)
        col_list = ", ".join(f"`{c}`" for c in cols)
        batch_size = BATCH_SIZES.get(tbl, DEFAULT_BATCH)
        data_files: list[str] = []
        copied = 0
        part = 1
        buf: list[str] = []
        buf_bytes = 0
        last_id = 0
        pk = cols[0]

        def flush_buffer() -> None:
            nonlocal part, buf, buf_bytes
            if not buf:
                return
            fname = f"{tbl}.data.{part:03d}.sql"
            (root / fname).write_text("\n".join(buf) + "\n", encoding="utf-8")
            data_files.append(fname)
            _log(f"  wrote {fname} ({len(buf)} statements)")
            part += 1
            buf = []
            buf_bytes = 0

        if tbl in _TABLES_EXPORT_ALL:
            with source.connect() as conn:
                rows = conn.execute(text(f"SELECT {col_list} FROM `{tbl}`")).fetchall()
            if rows:
                vals = ", ".join(
                    "(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in rows
                )
                stmt = f"INSERT INTO `{tbl}` ({col_list}) VALUES {vals};"
                buf.append(stmt)
                buf_bytes = len(stmt)
                copied = len(rows)
                flush_buffer()
        else:
            while copied < src_count:
                with source.connect() as conn:
                    batch = conn.execute(
                        text(
                            f"SELECT {col_list} FROM `{tbl}` "
                            f"WHERE `{pk}` > :last_id ORDER BY `{pk}` LIMIT :lim"
                        ),
                        {"last_id": last_id, "lim": batch_size},
                    ).fetchall()
                if not batch:
                    break
                vals = ", ".join(
                    "(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in batch
                )
                stmt = f"INSERT INTO `{tbl}` ({col_list}) VALUES {vals};"
                if buf and buf_bytes + len(stmt) > max_chunk_bytes:
                    flush_buffer()
                buf.append(stmt)
                buf_bytes += len(stmt)
                copied += len(batch)
                last_id = batch[-1][0]
                if copied % (batch_size * 20) == 0:
                    _log(f"  {copied:,}/{src_count:,}")

        if src_count > 0 and copied == 0:
            raise RuntimeError(f"export {tbl}: staging has {src_count:,} rows but none were written")

        flush_buffer()
        if not data_files and src_count == 0:
            fname = f"{tbl}.data.001.sql"
            (root / fname).write_text("-- empty table\n", encoding="utf-8")
            data_files.append(fname)

        manifest_tables.append(
            {
                "table": tbl,
                "rows": src_count,
                "schema_file": schema_file,
                "data_files": data_files,
            }
        )

    merged: dict[str, dict] = {}
    manifest_path = root / "manifest.json"
    if manifest_path.exists():
        try:
            prior = json.loads(manifest_path.read_text(encoding="utf-8"))
            for entry in prior.get("tables", []):
                merged[entry["table"]] = entry
        except json.JSONDecodeError:
            pass
    for entry in manifest_tables:
        merged[entry["table"]] = entry

    manifest = {
        "scope": scope,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source_database": os.environ.get("STAGING_MYSQL_DATABASE"),
        "tables": [merged[k] for k in sorted(merged)],
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def export_prod_gap_to_files(
    *,
    max_chunk_bytes: int = 48 * 1024 * 1024,
    skip_existing: bool = True,
    log: Optional[LogFn] = None,
) -> dict:
    """Export all prod-gap tables into content/, sem/, ops/, new/ seed folders."""
    _log = log or (lambda _m: None)
    manifests = {}
    for scope in ("content", "sem", "ops", "new"):
        _log(f"=== export scope {scope} ===")
        manifests[scope] = export_scope_to_files(
            scope,
            max_chunk_bytes=max_chunk_bytes,
            skip_existing=skip_existing,
            log=_log,
        )
    total_rows = sum(
        t["rows"]
        for m in manifests.values()
        for t in m.get("tables", [])
    )
    return {"scopes": manifests, "total_rows": total_rows}


def verify_tables(tables: list[str]) -> dict:
    target = target_engine()
    rows = []
    all_ok = True
    for table in tables:
        if not inspect(target).has_table(table):
            rows.append({"table": table, "target_rows": 0, "present": False})
            all_ok = False
            continue
        tc = _row_count(target, table)
        rows.append({"table": table, "target_rows": tc, "present": True})
    return {"ok": all_ok, "tables": rows}
