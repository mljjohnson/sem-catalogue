"""API endpoint for backfilling item_id from Product Catalog Excel."""
import logging
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, Depends, File, Query, UploadFile
from fastapi.responses import JSONResponse

from app.utils.user_auth import extract_user_info

router = APIRouter()


def _run_backfill_prodcat_script(excel_path: str, fix: bool = False, recheck: bool = False) -> None:
    """Background runner for scripts/backfill_item_ids_from_prodcat_excel.py."""
    try:
        backend_root = Path(__file__).resolve().parents[2]
        script_path = backend_root / "scripts" / "backfill_item_ids_from_prodcat_excel.py"
        cmd = [sys.executable or "python", str(script_path), excel_path]
        if fix:
            cmd.append("--fix")
        if recheck:
            cmd.append("--recheck")
        print(f"[backfill_prodcat] Starting: {' '.join(cmd)}")
        import os
        env = os.environ.copy()
        env.setdefault("PYTHONIOENCODING", "utf-8")
        proc = subprocess.Popen(
            cmd,
            cwd=str(backend_root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )
        assert proc.stdout is not None
        for raw_line in iter(proc.stdout.readline, b""):
            line = raw_line.decode("utf-8", errors="replace").rstrip()
            print(f"[backfill_prodcat] {line}")
        proc.wait()
        print(f"[backfill_prodcat] Finished (return code {proc.returncode})")
    except Exception as e:
        print(f"[backfill_prodcat] ERROR: {e}")


@router.post("/admin/backfill-item-ids-from-prodcat-excel")
async def backfill_item_ids_from_prodcat_excel(
    background_tasks: BackgroundTasks,
    fix: bool = Query(
        False,
        description="If true, run with --fix to update DB; otherwise dry-run only.",
    ),
    recheck: bool = Query(
        False,
        description="If true, also recheck listings that already have item_id; update when affiliate match differs.",
    ),
    file: UploadFile = File(
        ...,
        description="Prodcat Excel with Products sheet. Use export with --full for affiliate_url (best matching). Columns: productIdentifier, name, internalName, affiliate_url.",
    ),
    user_info: dict = Depends(extract_user_info),
):
    """
    Backfill item_id into AI extracts from Product Catalog Excel.

    Upload prodcat_full_all_products.xlsx (export with --full for affiliate_url).

    Matching:
    1. affiliate_url (preferred): progressively shortens URL from the back until match
    2. product_name vs name/internalName (fallback)

    Updates ALL extracts (including URL variants like ?check=b) so every page shows item_ids.

    - fix=false: dry-run, no DB changes.
    - fix=true: apply updates.
    - recheck=true: also cross-check existing item_ids; update when affiliate match differs (more accurate).
    """
    if not user_info.get("authorized"):
        return JSONResponse(status_code=403, content={"error": "Unauthorized. Admin access required."})
    if not file or not file.filename:
        return JSONResponse(status_code=400, content={"error": "Excel file is required"})
    try:
        backend_root = Path(__file__).resolve().parents[2]
        uploads_dir = backend_root / "data" / "uploads"
        uploads_dir.mkdir(parents=True, exist_ok=True)
        suffix = Path(file.filename).suffix or ".xlsx"
        ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
        dest_path = uploads_dir / f"backfill_prodcat_{ts}{suffix}"
        content = await file.read()
        dest_path.write_bytes(content)
    except Exception as e:
        logging.exception("Failed to save uploaded Excel for backfill_prodcat")
        return JSONResponse(status_code=500, content={"error": str(e)})
    background_tasks.add_task(_run_backfill_prodcat_script, str(dest_path), fix, recheck)
    return {"status": "triggered", "mode": "fix" if fix else "dry_run", "recheck": recheck, "file": dest_path.name}
