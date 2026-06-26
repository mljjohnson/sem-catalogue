"""Per-campaign filesystem isolation so heal campaigns can run concurrently.

The heal loop EDITS the extractor on disk and the extraction subprocess
re-imports it from disk, so two campaigns sharing one working tree would clobber
each other (lost edits) and read each other's half-applied changes. To run
campaigns in parallel each one gets its OWN copy of ``backend/app`` in a temp
dir; its agent edits that copy and its subprocess runs against it (cwd = the
copy's backend). Only ``backend/app`` (~2 MB) is copied plus a ``.env`` symlink
— the venv is shared via ``sys.executable``.

At the end, accepted edits are merged back into the live working tree under a
process-wide lock. Because each campaign records the bytes it STARTED from, the
merge is a real 3-way merge (``git merge-file``): two campaigns that edited
different ``PATH_ADDENDA`` entries (the common case — different sections) combine
cleanly. A genuine overlapping conflict is written to a ``.rej`` file beside the
live file and flagged, rather than corrupting the shared extractor.
"""
from __future__ import annotations

import asyncio
import importlib
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List

from loguru import logger

# backend dir of the LIVE repo (the shared working tree).
_LIVE_BACKEND = Path(__file__).resolve().parents[3]
_LIVE_APP = _LIVE_BACKEND / "app"
_LIVE_ENV = _LIVE_BACKEND / ".env"

# Editable files, relative to the backend dir.
_EDITABLE_REL: tuple[str, ...] = (
    "app/ai/extract_beta.py",
    "app/ai/extract_beta_prompts.py",
)

_IGNORE = shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo")

# Serialises merge-back so concurrent campaigns apply to the live tree one at a
# time (the heal phase itself stays fully parallel — only this fast copy/merge
# step is mutually exclusive).
_MERGE_LOCK = asyncio.Lock()


@dataclass
class CampaignFS:
    root: Path                                   # temp dir == agent cwd (repo root)
    backend: Path                                # root/backend == subprocess cwd
    base: Dict[str, bytes] = field(default_factory=dict)  # editable bytes at start

    @property
    def repo_root(self) -> Path:
        return self.root

    @property
    def editable(self) -> tuple[Path, ...]:
        return tuple(self.backend / r for r in _EDITABLE_REL)


def create(job_id: str) -> CampaignFS:
    """Copy backend/app into a fresh temp dir, symlink .env, snapshot base bytes."""
    root = Path(tempfile.mkdtemp(prefix=f"improve_camp_{job_id}_"))
    backend = root / "backend"
    backend.mkdir(parents=True, exist_ok=True)
    shutil.copytree(_LIVE_APP, backend / "app", ignore=_IGNORE)

    # .env (untracked) carries DB + AWS creds. Symlink so rotated S3 creds stay
    # live for the campaign's subprocess; fall back to a copy if symlinks fail.
    if _LIVE_ENV.exists():
        try:
            (backend / ".env").symlink_to(_LIVE_ENV)
        except OSError:
            shutil.copy2(_LIVE_ENV, backend / ".env")

    base: Dict[str, bytes] = {}
    for rel in _EDITABLE_REL:
        live = _LIVE_BACKEND / rel
        base[rel] = live.read_bytes() if live.exists() else b""

    logger.info(f"[improve] campaign workspace ready at {root} (job {job_id})")
    return CampaignFS(root=root, backend=backend, base=base)


def destroy(fs: CampaignFS) -> None:
    shutil.rmtree(fs.root, ignore_errors=True)


def _merge3(ours: bytes, base: bytes, theirs: bytes) -> tuple[bytes, bool]:
    """3-way merge via `git merge-file`. Returns (merged_bytes, had_conflict)."""
    with tempfile.TemporaryDirectory() as d:
        po, pb, pt = Path(d) / "ours", Path(d) / "base", Path(d) / "theirs"
        po.write_bytes(ours)
        pb.write_bytes(base)
        pt.write_bytes(theirs)
        # -p prints the merge to stdout and leaves `ours` untouched. Exit code is
        # the number of conflicts (0 = clean), or >127 on error.
        proc = subprocess.run(
            ["git", "merge-file", "-p", str(po), str(pb), str(pt)],
            capture_output=True,
        )
        if proc.returncode < 0 or proc.returncode > 127:
            # git error — treat as conflict so we don't write garbage.
            return theirs, True
        return proc.stdout, proc.returncode != 0


async def merge_back(fs: CampaignFS) -> Dict[str, List[str]]:
    """Merge the campaign's editable edits into the live working tree.

    Returns {"merged": [...], "conflicts": [...]} where merged are files updated
    in the live tree and conflicts are files whose changes overlapped another
    campaign's and were written to a sibling `.rej` instead.
    """
    merged: List[str] = []
    conflicts: List[str] = []
    async with _MERGE_LOCK:
        for rel in _EDITABLE_REL:
            src = fs.backend / rel
            if not src.exists():
                continue
            theirs = src.read_bytes()
            base = fs.base.get(rel, b"")
            if theirs == base:
                continue  # campaign didn't change this file
            dst = _LIVE_BACKEND / rel
            ours = dst.read_bytes() if dst.exists() else b""
            if ours == base:
                # Live tree untouched since this campaign started — clean copy.
                dst.write_bytes(theirs)
                merged.append(rel)
                continue
            result, conflict = _merge3(ours, base, theirs)
            if conflict:
                rej = dst.with_suffix(dst.suffix + ".rej")
                rej.write_bytes(theirs)
                conflicts.append(rel)
                logger.warning(
                    f"[improve] merge conflict on {rel}; campaign version saved to "
                    f"{rej} for manual merge (live file left intact)"
                )
            else:
                dst.write_bytes(result)
                merged.append(rel)
    if merged:
        logger.info(f"[improve] merged campaign edits into live tree: {merged}")
        reload_live_extractor()
    return {"merged": merged, "conflicts": conflicts}


# Modules to reload (in dependency order: prompts first, then the extractor that
# imports them) so the LIVE backend process picks up merged edits without a
# restart. Reloading a module rebinds its top-level names in place, so every
# *call-time* importer (`from app.ai.extract_beta import extract_beta` inside a
# function) sees the new code on its next call. Modules that imported these
# names at *module top level* hold a stale reference, so we reload those too.
_RELOAD_ORDER: tuple[str, ...] = (
    "app.ai.extract_beta_prompts",
    "app.ai.extract_beta",
)
# Modules that bind editable symbols at import time (top-level `from ... import`)
# and therefore need reloading after the above so their references refresh.
_RELOAD_DEPENDENTS: tuple[str, ...] = (
    "app.ai.extract_vision",   # top-level `from app.ai.extract_beta import (...)`
    "app.api.routes_workspace",  # top-level `from app.ai.extract_beta_prompts import resolve_prompt`
)


def reload_live_extractor() -> List[str]:
    """Hot-reload the editable extractor modules in the LIVE backend process.

    Called after a successful merge_back so future *in-process* cataloguing
    (`_run_extraction_background`, which imports extract_beta at call time) runs
    the freshly merged code immediately — no uvicorn restart needed. The
    heal/persist path already re-imports from disk via the subprocess runner, so
    this only closes the gap for the live catalogue path.

    Best-effort: any failure is logged and swallowed (a stale-but-working
    extractor is better than a crashed reload).
    """
    reloaded: List[str] = []
    for name in (*_RELOAD_ORDER, *_RELOAD_DEPENDENTS):
        mod = sys.modules.get(name)
        if mod is None:
            continue  # not imported in this process yet — nothing to refresh
        try:
            importlib.reload(mod)
            reloaded.append(name)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[improve] could not hot-reload {name}: {e}")
    if reloaded:
        logger.info(f"[improve] hot-reloaded live extractor modules: {reloaded}")
    return reloaded
