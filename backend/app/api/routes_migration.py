"""Admin API: file-based DB migration (bundled seeds + SQL upload).

Workflow
--------
1. On a machine that CAN reach staging, export seed files::

     cd backend && PYTHONPATH=. python scripts/database/export_migration_files.py --scope content

   Writes ``migration/seeds/content/*.sql`` + ``manifest.json``.

2. Either commit small tables to the repo, OR upload large files (``content_beta_runs``)
   via ``POST /admin/migration/upload-sql`` or the ``/admin/migration`` UI.

3. On prod/staging target (app DB only — no staging connection needed)::

     POST /admin/migration/apply-bundled  {"scope":"content","tables":["content_pages"]}
     POST /admin/migration/upload-sql     (multipart .sql / .sql.gz for big tables)

Auth: ``ADMIN_API_TOKEN`` + ``X-Admin-Token`` header on every call.
"""
from __future__ import annotations

import asyncio
import os
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, Depends, File, Header, Query, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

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
