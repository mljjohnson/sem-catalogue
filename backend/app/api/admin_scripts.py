"""Registry-only in-app runner for one-off maintenance scripts.

Why this exists
---------------
Some maintenance jobs (e.g. backfilling denormalised summary fields onto
``content_beta_runs``) are far faster run *inside* the VPC against the staging
RDS than from a laptop over the VPN, where every query pays a ~350ms round trip
and the connection drops after a few hundred rows. Re-deploying just to run a
script is a ~6 minute round trip through CI. This lets an admin trigger a
**whitelisted, committed** script straight from the staging UI and tail its
output live.

Security model (deliberately strict)
------------------------------------
* **Registry only.** Callers pick a script *key* from ``SCRIPT_REGISTRY``; they
  never supply a path or arbitrary code. There is no "paste a script" box.
* **Declared args only.** Each script declares its arguments; the argv is built
  from those declarations, so a caller can only toggle/fill the flags we exposed
  — never inject extra shell tokens. Subprocess is spawned with ``exec`` (no
  shell), so there is no shell-injection surface either.
* **Admin only.** Same ``is_admin`` gate as the rest of ``/admin/*``.
* **Staging (or local dev) only.** Blocked outright in production — production
  RDS isn't reachable for this kind of ad-hoc job anyway, and we don't want a
  button that runs scripts against prod data.
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.core.environment import env
from app.utils.user_auth import extract_user_info

router = APIRouter()

# backend/ — the dir containing both app/ and scripts/. parents[2] of
# app/api/admin_scripts.py.
_BACKEND_DIR = Path(__file__).resolve().parents[2]


# ─── registry ───────────────────────────────────────────────────────────────
#
# Each arg spec:
#   name:    key the UI/caller uses and the label shown
#   flag:    the CLI flag emitted (e.g. "--engine")
#   type:    "string" | "int" | "bool"
#   help:    one-line description for the UI
#   default: optional default (bools default False)
#
# A "bool" arg emits just its flag when truthy (store_true semantics); string/int
# emit ``flag value``.

SCRIPT_REGISTRY: dict[str, dict[str, Any]] = {
    "backfill_run_networks": {
        "label": "Backfill run networks / product PIDs",
        "description": (
            "Backfills debug.networks, debug.product_pids, "
            "debug.product_pids_by_component (and card_type_counts if missing) "
            "onto existing ContentBetaRun rows. Safe to re-run; resumable."
        ),
        "script": "scripts/backfill_run_networks.py",
        "timeout_seconds": 3600,
        "args": [
            {
                "name": "engine",
                "flag": "--engine",
                "type": "string",
                "help": "Limit to one engine (e.g. deterministic). Blank = all.",
            },
            {
                "name": "force",
                "flag": "--force",
                "type": "bool",
                "help": "Recompute even if the summary fields already exist.",
            },
            {
                "name": "batch",
                "flag": "--batch",
                "type": "int",
                "help": "Rows per page/commit.",
                "default": 200,
            },
        ],
    },
}


# ─── in-memory run store ──────────────────────────────────────────────────────
# Runs are ephemeral: kept in process memory and tailed by the UI. A redeploy
# wipes them, which is fine for one-off ops. Keyed by run_id.

_RUNS: dict[str, dict[str, Any]] = {}
_RUNS_LOCK = asyncio.Lock()


def _runner_allowed() -> bool:
    """Admin script runner is permitted on staging and local dev, never prod."""
    return env.is_staging or env.is_development


def _public_registry() -> list[dict[str, Any]]:
    out = []
    for key, spec in SCRIPT_REGISTRY.items():
        out.append(
            {
                "key": key,
                "label": spec.get("label", key),
                "description": spec.get("description", ""),
                "args": spec.get("args", []),
            }
        )
    return out


def _build_argv(spec: dict[str, Any], raw_args: dict[str, Any]) -> tuple[list[str], Optional[str]]:
    """Build argv from declared arg specs only. Returns (argv, error)."""
    argv: list[str] = [sys.executable, spec["script"]]
    for arg in spec.get("args", []):
        name = arg["name"]
        flag = arg["flag"]
        atype = arg["type"]
        if name not in raw_args or raw_args[name] in (None, ""):
            # bools may be passed explicitly false; skip everything unset.
            if atype == "bool" and bool(raw_args.get(name)):
                argv.append(flag)
            continue
        val = raw_args[name]
        if atype == "bool":
            if bool(val):
                argv.append(flag)
        elif atype == "int":
            try:
                ival = int(val)
            except (TypeError, ValueError):
                return [], f"Argument {name!r} must be an integer."
            argv.extend([flag, str(ival)])
        elif atype == "string":
            sval = str(val).strip()
            if sval:
                argv.extend([flag, sval])
        else:
            return [], f"Unknown arg type {atype!r} for {name!r}."
    return argv, None


async def _stream_process(run_id: str, argv: list[str], timeout: int) -> None:
    """Spawn the script, append merged stdout/stderr lines to the run record."""
    run = _RUNS[run_id]
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=str(_BACKEND_DIR),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            env=os.environ.copy(),
        )
        run["pid"] = proc.pid

        async def _pump() -> None:
            assert proc.stdout is not None
            async for raw in proc.stdout:
                line = raw.decode("utf-8", errors="replace").rstrip("\n")
                run["lines"].append(line)

        try:
            await asyncio.wait_for(asyncio.gather(_pump(), proc.wait()), timeout=timeout)
        except asyncio.TimeoutError:
            run["lines"].append(f"!! timed out after {timeout}s — terminating")
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            run["status"] = "timeout"
            run["returncode"] = -1
            return

        run["returncode"] = proc.returncode
        run["status"] = "done" if proc.returncode == 0 else "failed"
    except Exception as e:  # noqa: BLE001 — surface any spawn error to the UI
        run["lines"].append(f"!! runner error: {e}")
        run["status"] = "failed"
        run["returncode"] = -1
    finally:
        run["finished_at"] = time.time()


class RunScriptRequest(BaseModel):
    script: str
    args: dict[str, Any] = {}


@router.get("/admin/scripts")
async def admin_list_scripts(user_info: dict = Depends(extract_user_info)):
    if not user_info.get("is_admin"):
        return JSONResponse(status_code=403, content={"error": "Unauthorized. Admin access required."})
    if not _runner_allowed():
        return JSONResponse(
            status_code=403,
            content={"error": "Script runner is only available on staging."},
        )
    recent = sorted(_RUNS.values(), key=lambda r: r["started_at"], reverse=True)[:20]
    return {
        "enabled": True,
        "environment": env.environment,
        "scripts": _public_registry(),
        "recent_runs": [
            {
                "run_id": r["run_id"],
                "script": r["script"],
                "status": r["status"],
                "started_at": r["started_at"],
                "finished_at": r.get("finished_at"),
                "returncode": r.get("returncode"),
                "started_by": r.get("started_by"),
            }
            for r in recent
        ],
    }


@router.post("/admin/scripts/run")
async def admin_run_script(
    body: RunScriptRequest,
    user_info: dict = Depends(extract_user_info),
):
    if not user_info.get("is_admin"):
        return JSONResponse(status_code=403, content={"error": "Unauthorized. Admin access required."})
    if not _runner_allowed():
        return JSONResponse(
            status_code=403,
            content={"error": "Script runner is only available on staging."},
        )

    spec = SCRIPT_REGISTRY.get(body.script)
    if not spec:
        return JSONResponse(status_code=404, content={"error": f"Unknown script {body.script!r}."})

    # Reject a second concurrent run of the same script (avoid duplicate writes).
    async with _RUNS_LOCK:
        for r in _RUNS.values():
            if r["script"] == body.script and r["status"] == "running":
                return JSONResponse(
                    status_code=409,
                    content={"error": f"{body.script} is already running.", "run_id": r["run_id"]},
                )

        argv, err = _build_argv(spec, body.args or {})
        if err:
            return JSONResponse(status_code=400, content={"error": err})

        run_id = uuid.uuid4().hex
        _RUNS[run_id] = {
            "run_id": run_id,
            "script": body.script,
            "status": "running",
            "started_at": time.time(),
            "finished_at": None,
            "returncode": None,
            "started_by": user_info.get("email"),
            # argv minus the interpreter path, for display/debugging.
            "command": argv[1:],
            "lines": [],
        }

    asyncio.create_task(_stream_process(run_id, argv, int(spec.get("timeout_seconds", 1800))))
    return {"run_id": run_id, "status": "running", "command": _RUNS[run_id]["command"]}


@router.get("/admin/scripts/runs/{run_id}")
async def admin_get_script_run(
    run_id: str,
    since: int = 0,
    user_info: dict = Depends(extract_user_info),
):
    if not user_info.get("is_admin"):
        return JSONResponse(status_code=403, content={"error": "Unauthorized. Admin access required."})
    if not _runner_allowed():
        return JSONResponse(
            status_code=403,
            content={"error": "Script runner is only available on staging."},
        )
    run = _RUNS.get(run_id)
    if not run:
        return JSONResponse(status_code=404, content={"error": "Run not found."})

    lines = run["lines"]
    start = max(0, int(since))
    return {
        "run_id": run_id,
        "script": run["script"],
        "status": run["status"],
        "returncode": run.get("returncode"),
        "started_at": run["started_at"],
        "finished_at": run.get("finished_at"),
        "command": run.get("command"),
        "next_offset": len(lines),
        "lines": lines[start:],
    }
