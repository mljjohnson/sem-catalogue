"""Run the beta extractor in a *fresh* subprocess.

The agent edits extract_beta.py in the live working tree; the supervisor must
then run that edited code without it being shadowed by an already-imported
module in the supervisor's own process. So we shell out to a short-lived
`python -m app.ai.improve._subproc`, which imports the extractor anew each call.
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from loguru import logger

# .../backend/app/ai/improve/runner_subproc.py -> backend
_BACKEND = Path(__file__).resolve().parents[3]


async def run_extractions(
    items: List[Dict[str, Any]],
    *,
    model: Optional[str] = None,
    concurrency: int = 4,
    timeout_s: float = 600.0,
    cwd: Optional[str] = None,
) -> Dict[str, Dict[str, Any]]:
    """Run extract_beta over `items` (each {url, page_type?, vertical?}).

    Returns {url: {"ok": bool, "cards"|"error": ...}}. Uses the same Python
    interpreter that's running the backend (sys.executable) so the venv with
    all deps is guaranteed.

    `cwd` selects WHICH copy of the extractor runs: `python -m` puts cwd first on
    sys.path, so pointing it at a campaign's isolated backend (workspace_iso)
    makes the subprocess import that campaign's edited code instead of the shared
    tree — this is what lets campaigns run concurrently. Defaults to the live
    backend.
    """
    if not items:
        return {}

    request = json.dumps({"items": items, "model": model, "concurrency": concurrency})

    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "app.ai.improve._subproc",
        cwd=str(cwd or _BACKEND),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            proc.communicate(request.encode("utf-8")), timeout=timeout_s
        )
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        logger.warning(f"[improve] extractor subprocess timed out after {timeout_s}s")
        return {it["url"]: {"ok": False, "error": "extractor subprocess timed out"} for it in items}

    if proc.returncode != 0:
        err = (stderr or b"").decode("utf-8", "replace")[-2000:]
        logger.warning(f"[improve] extractor subprocess exited {proc.returncode}: {err}")
        return {it["url"]: {"ok": False, "error": f"subprocess exit {proc.returncode}: {err[:300]}"} for it in items}

    try:
        payload = json.loads((stdout or b"").decode("utf-8"))
    except Exception as e:  # noqa: BLE001
        err = (stderr or b"").decode("utf-8", "replace")[-2000:]
        logger.warning(f"[improve] could not parse subprocess output: {e} | stderr={err}")
        return {it["url"]: {"ok": False, "error": f"bad subprocess output: {e}"} for it in items}

    return payload.get("results", {})
