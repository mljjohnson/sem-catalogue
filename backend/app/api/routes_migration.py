"""Admin API: file-based DB migration (staging export, SQL upload, optional local seeds).

Workflow
--------
1. On a machine that CAN reach staging, export seed files locally (not committed)::

     cd backend && PYTHONPATH=. python scripts/database/export_migration_files.py --scope content

   Writes ``migration/seeds/content/*.sql`` + ``manifest.json``.

2. Upload large files via ``POST /admin/migration/upload-sql`` or the UI.

3. On prod/staging target::

     POST /admin/migration/apply-prod-gap   (schema + staging copy when STAGING_MYSQL_* set)
     POST /admin/migration/apply-bundled    (only when local seed files exist)
     POST /admin/migration/upload-sql       (multipart .sql / .sql.gz)

Auth: ``ADMIN_API_TOKEN`` + ``X-Admin-Token`` header on every call.

File-based Content Catalogue catch-up (prod cannot open staging DB)::

    POST /admin/migration/content-catalogue-gap/compare        (upload staging URL list)
    POST /admin/migration/content-catalogue-gap/apply-package  (upload staging package)
"""
from __future__ import annotations

import asyncio
import os
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, Depends, File, Form, Header, Query, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from app.core.config import settings
from app.services import db_migration as mig
from app.utils.user_auth import extract_user_info

router = APIRouter()

_MAX_SQL_UPLOAD_BYTES = int(os.environ.get("MIGRATION_SQL_MAX_BYTES", str(512 * 1024 * 1024)))

_RUNS: dict[str, dict[str, Any]] = {}
_RUNS_LOCK = asyncio.Lock()


def _migration_auth(x_admin_token: str | None) -> Optional[JSONResponse]:
    if not settings.admin_api_token:
        return JSONResponse(status_code=503, content={"error": "ADMIN_API_TOKEN not configured."})
    if not x_admin_token or x_admin_token != settings.admin_api_token:
        return JSONResponse(status_code=403, content={"error": "Valid X-Admin-Token header required."})
    return None


class ScopeBody(BaseModel):
    scope: str = Field(default="content", description="content | sem | ops | all")
    tables: Optional[list[str]] = Field(default=None, description="Subset of tables; default = all in scope")


class ApplyBundledBody(ScopeBody):
    schema_only: bool = False
    data_only: bool = False


class ApplyProdGapBody(BaseModel):
    skip_data_if_populated: bool = True
    load_data_from_staging: bool = True


@router.get("/admin/migration/scopes")
async def migration_scopes(
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    if resp := _migration_auth(x_admin_token):
        return resp
    return {
        "mode": "file-based",
        "target_database": os.environ.get("MYSQL_DATABASE"),
        "seeds_dir": str(mig.SEEDS_DIR),
        "scopes": {k: v for k, v in mig.SCOPES.items()},
        "scope_descriptions": mig.SCOPE_DESCRIPTIONS,
        "prod_gap_tables": mig.PROD_GAP_TABLES,
        "staging_configured": mig.staging_configured(),
        "shared_column_drift": mig.SHARED_COLUMN_DRIFT,
        "max_upload_mb": _MAX_SQL_UPLOAD_BYTES // (1024 * 1024),
    }


@router.get("/admin/migration/prod-gap")
async def migration_prod_gap(
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """All 14 tables missing from prod vs staging — bundled files + target status."""
    if resp := _migration_auth(x_admin_token):
        return resp
    return mig.list_prod_gap()


@router.post("/admin/migration/apply-prod-gap")
async def migration_apply_prod_gap(
    body: ApplyProdGapBody = ApplyProdGapBody(),
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """One-click: create every prod-gap table; load data from bundled seeds or staging."""
    if resp := _migration_auth(x_admin_token):
        return resp

    async with _RUNS_LOCK:
        for r in _RUNS.values():
            if r["status"] == "running":
                return JSONResponse(
                    status_code=409,
                    content={"error": "A migration job is already running.", "run_id": r["run_id"]},
                )
        run_id = uuid.uuid4().hex
        _RUNS[run_id] = {
            "run_id": run_id,
            "kind": "apply-prod-gap",
            "status": "running",
            "started_at": time.time(),
            "finished_at": None,
            "lines": [],
        }

    asyncio.create_task(_run_apply_prod_gap(run_id, body))
    return {"run_id": run_id, "status": "running", "kind": "apply-prod-gap"}


async def _run_apply_prod_gap(run_id: str, body: ApplyProdGapBody) -> None:
    run = _RUNS[run_id]

    def log(msg: str) -> None:
        run["lines"].append(msg)

    try:
        result = await asyncio.to_thread(
            mig.apply_prod_gap,
            skip_data_if_populated=body.skip_data_if_populated,
            load_data_from_staging=body.load_data_from_staging,
            log=log,
        )
        run["result"] = result
        run["status"] = "done" if result.get("ok") else "failed"
        if not result.get("ok"):
            failed = ", ".join(result.get("failed_tables") or [])
            run["error"] = (
                f"Failed table(s): {failed}. Other tables may have loaded — check log."
                if failed
                else "One or more tables failed — see log."
            )
    except Exception as e:  # noqa: BLE001
        log(f"!! error: {e}")
        run["status"] = "failed"
        run["error"] = str(e)
    finally:
        run["finished_at"] = time.time()


@router.get("/admin/migration/bundled")
async def migration_bundled(
    scope: str = "content",
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """List .sql seed files bundled in the repo for a scope."""
    if resp := _migration_auth(x_admin_token):
        return resp
    try:
        return mig.list_bundled(scope)
    except ValueError as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@router.post("/admin/migration/apply-bundled")
async def migration_apply_bundled(
    body: ApplyBundledBody,
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Apply schema + data SQL files from ``migration/seeds/{scope}/``. Runs async."""
    if resp := _migration_auth(x_admin_token):
        return resp
    try:
        tables = mig.resolve_tables(body.scope, body.tables) if body.tables else None
    except ValueError as e:
        return JSONResponse(status_code=400, content={"error": str(e)})

    async with _RUNS_LOCK:
        for r in _RUNS.values():
            if r["status"] == "running":
                return JSONResponse(
                    status_code=409,
                    content={"error": "A migration job is already running.", "run_id": r["run_id"]},
                )
        run_id = uuid.uuid4().hex
        _RUNS[run_id] = {
            "run_id": run_id,
            "kind": "apply-bundled",
            "status": "running",
            "started_at": time.time(),
            "finished_at": None,
            "scope": body.scope,
            "tables": tables,
            "lines": [],
        }

    asyncio.create_task(
        _run_apply_bundled(
            run_id,
            body.scope,
            tables,
            body.schema_only,
            body.data_only,
        )
    )
    return {"run_id": run_id, "status": "running", "scope": body.scope, "tables": tables}


async def _run_apply_bundled(
    run_id: str,
    scope: str,
    tables: Optional[list[str]],
    schema_only: bool,
    data_only: bool,
) -> None:
    run = _RUNS[run_id]

    def log(msg: str) -> None:
        run["lines"].append(msg)

    try:
        result = await asyncio.to_thread(
            mig.apply_bundled,
            scope,
            tables=tables,
            schema_only=schema_only,
            data_only=data_only,
            log=log,
        )
        run["result"] = result
        run["status"] = "done"
    except Exception as e:  # noqa: BLE001
        log(f"!! error: {e}")
        run["status"] = "failed"
        run["error"] = str(e)
    finally:
        run["finished_at"] = time.time()


@router.post("/admin/migration/upload-sql")
async def migration_upload_sql(
    file: UploadFile = File(...),
    table: str | None = Query(None, description="Table name (for logging only)"),
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Upload a .sql or .sql.gz file and execute against the app DB."""
    if resp := _migration_auth(x_admin_token):
        return resp
    name = (file.filename or "").lower()
    if not (name.endswith(".sql") or name.endswith(".sql.gz")):
        return JSONResponse(status_code=400, content={"error": "Only .sql or .sql.gz files accepted."})

    suffix = ".sql.gz" if name.endswith(".gz") else ".sql"
    size = 0
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp_path = Path(tmp.name)
        while chunk := await file.read(1024 * 1024):
            size += len(chunk)
            if size > _MAX_SQL_UPLOAD_BYTES:
                tmp_path.unlink(missing_ok=True)
                return JSONResponse(
                    status_code=413,
                    content={"error": f"File too large (max {_MAX_SQL_UPLOAD_BYTES // (1024 * 1024)} MB)."},
                )
            tmp.write(chunk)

    async with _RUNS_LOCK:
        run_id = uuid.uuid4().hex
        _RUNS[run_id] = {
            "run_id": run_id,
            "kind": "upload-sql",
            "status": "running",
            "started_at": time.time(),
            "finished_at": None,
            "filename": file.filename,
            "table": table,
            "lines": [],
        }

    asyncio.create_task(_run_sql_upload(run_id, tmp_path))
    return {"run_id": run_id, "status": "running", "filename": file.filename, "table": table}


async def _run_sql_upload(run_id: str, path: Path) -> None:
    run = _RUNS[run_id]

    def log(msg: str) -> None:
        run["lines"].append(msg)

    try:
        result = await asyncio.to_thread(mig.execute_sql_file, path, log=log)
        run["result"] = result
        run["status"] = "done"
    except Exception as e:  # noqa: BLE001
        log(f"!! error: {e}")
        run["status"] = "failed"
        run["error"] = str(e)
    finally:
        path.unlink(missing_ok=True)
        run["finished_at"] = time.time()


@router.get("/admin/migration/runs/{run_id}")
async def migration_run_status(
    run_id: str,
    since: int = 0,
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    if resp := _migration_auth(x_admin_token):
        return resp
    run = _RUNS.get(run_id)
    if not run:
        return JSONResponse(status_code=404, content={"error": "Run not found."})
    lines = run["lines"]
    start = max(0, since)
    return {
        "run_id": run_id,
        "kind": run.get("kind"),
        "status": run["status"],
        "started_at": run["started_at"],
        "finished_at": run.get("finished_at"),
        "result": run.get("result"),
        "error": run.get("error"),
        "next_offset": len(lines),
        "lines": lines[start:],
    }


@router.post("/admin/migration/verify")
async def migration_verify(
    body: ScopeBody,
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Row counts on target DB after import."""
    if resp := _migration_auth(x_admin_token):
        return resp
    try:
        tables = mig.resolve_tables(body.scope, body.tables)
        return mig.verify_tables(tables)
    except ValueError as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


class ContentCatalogueCompareBody(BaseModel):
    """Compare a staging URL list against this DB (no staging connection)."""

    urls: list[str] = Field(default_factory=list)
    region: str = "all"
    sample_limit: int = 50
    include_urls: bool = True
    max_urls: int = 20000

    @field_validator("urls", mode="before")
    @classmethod
    def _coerce_urls(cls, v):  # noqa: ANN001
        if v is None:
            return []
        return v


class ContentCatalogueApplyPackageBody(BaseModel):
    """Dry-run/apply for an inlined package JSON (large packages: use /upload)."""

    package: dict[str, Any]
    apply: bool = False
    max_urls: int = 500
    sample_limit: int = 30


class FinancialServices24MigrationBody(BaseModel):
    """Dry-run/apply the fixed, bundled Financial Services migration."""

    apply: bool = False


@router.post("/admin/migration/content-financial-services-24")
async def migration_content_financial_services_24(
    body: FinancialServices24MigrationBody = FinancialServices24MigrationBody(),
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Apply 18 full staging runs while preserving six usable prod runs."""
    if resp := _migration_auth(x_admin_token):
        return resp

    from app.services.content_financial_services_migration import (
        MigrationPreconditionError,
        run_migration,
    )

    try:
        return await asyncio.to_thread(run_migration, apply=bool(body.apply))
    except MigrationPreconditionError as e:
        return JSONResponse(
            status_code=409,
            content={
                "error": str(e),
                "apply": bool(body.apply),
                **e.report,
            },
        )
    except Exception as e:  # noqa: BLE001
        return JSONResponse(status_code=500, content={"error": str(e)})


@router.get("/admin/migration/content-catalogue-gap")
async def migration_content_catalogue_gap_help(
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Describe the file-based staging→prod catalogue sync workflow."""
    if resp := _migration_auth(x_admin_token):
        return resp
    return {
        "mode": "file-based",
        "staging_configured_on_this_host": mig.staging_configured(),
        "steps": [
            {
                "step": 1,
                "where": "local (can reach staging)",
                "cmd": (
                    "PYTHONPATH=. python scripts/database/sync_catalogue_gap_from_staging.py "
                    "export-urls --region us -o staging_us_urls.json"
                ),
            },
            {
                "step": 2,
                "where": "prod",
                "endpoint": "POST /admin/migration/content-catalogue-gap/compare",
                "alt_upload": "POST /admin/migration/content-catalogue-gap/compare/upload",
                "body": "JSON {urls:[...], include_urls:true}",
            },
            {
                "step": 3,
                "where": "local",
                "cmd": (
                    "PYTHONPATH=. python scripts/database/sync_catalogue_gap_from_staging.py "
                    "export-package --urls-file missing.json -o catalogue_gap_package.json.gz"
                ),
            },
            {
                "step": 4,
                "where": "prod",
                "endpoint": "POST /admin/migration/content-catalogue-gap/apply-package/upload",
                "body": "multipart file=catalogue_gap_package.json.gz + apply=true",
            },
        ],
        "note": (
            "Applied runs use engine=deterministic with cards_returned>0 and a new "
            "autoincrement id so Content Catalogue / workspace treat them as normal det runs."
        ),
    }


@router.post("/admin/migration/content-catalogue-gap/compare")
async def migration_content_catalogue_gap_compare(
    body: ContentCatalogueCompareBody,
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Compare a staging usable-URL list (JSON body) to this DB; return missing URLs."""
    if resp := _migration_auth(x_admin_token):
        return resp
    from app.services.content_catalogue_gap_sync import compare_url_list

    if not body.urls:
        return JSONResponse(status_code=400, content={"error": "urls list is empty."})
    try:
        return await asyncio.to_thread(
            compare_url_list,
            list(body.urls),
            region=body.region,
            sample_limit=body.sample_limit,
            include_urls=body.include_urls,
            max_urls=body.max_urls,
        )
    except ValueError as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@router.post("/admin/migration/content-catalogue-gap/compare/upload")
async def migration_content_catalogue_gap_compare_upload(
    file: UploadFile = File(...),
    region: str = Form("all"),
    sample_limit: int = Form(50),
    include_urls: bool = Form(True),
    max_urls: int = Form(20000),
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Compare uploaded staging URL list (.json / .txt) to this DB."""
    if resp := _migration_auth(x_admin_token):
        return resp
    from app.services.content_catalogue_gap_sync import compare_url_list, parse_url_list_payload

    try:
        raw = await file.read()
        urls = parse_url_list_payload(raw)
        if not urls:
            return JSONResponse(status_code=400, content={"error": "No URLs found in file."})
        return await asyncio.to_thread(
            compare_url_list,
            urls,
            region=region,
            sample_limit=sample_limit,
            include_urls=include_urls,
            max_urls=max_urls,
        )
    except Exception as e:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"error": str(e)})


@router.post("/admin/migration/content-catalogue-gap/apply-package")
async def migration_content_catalogue_gap_apply_package(
    body: ContentCatalogueApplyPackageBody,
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Dry-run/apply an inlined package JSON (small packages only)."""
    if resp := _migration_auth(x_admin_token):
        return resp
    from app.services.content_catalogue_gap_sync import apply_catalogue_package

    try:
        return await asyncio.to_thread(
            apply_catalogue_package,
            body.package,
            apply=bool(body.apply),
            max_urls=int(body.max_urls),
            sample_limit=int(body.sample_limit),
        )
    except ValueError as e:
        return JSONResponse(status_code=400, content={"error": str(e)})


@router.post("/admin/migration/content-catalogue-gap/apply-package/upload")
async def migration_content_catalogue_gap_apply_package_upload(
    file: UploadFile = File(...),
    apply: bool = Form(False),
    max_urls: int = Form(500),
    sample_limit: int = Form(30),
    user_info: dict = Depends(extract_user_info),
    x_admin_token: str | None = Header(None, alias="X-Admin-Token"),
):
    """Dry-run or apply a staging catalogue package (.json / .json.gz)."""
    if resp := _migration_auth(x_admin_token):
        return resp
    from app.services.content_catalogue_gap_sync import (
        apply_catalogue_package,
        load_package_bytes,
    )

    try:
        raw = await file.read()
        package = load_package_bytes(raw)
        return await asyncio.to_thread(
            apply_catalogue_package,
            package,
            apply=bool(apply),
            max_urls=int(max_urls),
            sample_limit=int(sample_limit),
        )
    except Exception as e:  # noqa: BLE001
        return JSONResponse(status_code=400, content={"error": str(e)})
