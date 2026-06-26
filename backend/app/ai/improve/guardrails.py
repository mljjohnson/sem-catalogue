"""Edit guardrails for the self-improvement agent.

Two jobs:

1. Decide which files the agent is allowed to *mutate*. The agent gets
   Read/Grep/Glob/Edit only (the supervisor runs code, not the agent), and
   `can_use_tool` hard-denies any Edit/Write whose target is outside the
   EDITABLE allowlist. This protects the things that would let a fix
   "cheat" — the scorer, the validators, and the golden fixtures — as well
   as the engine itself.

2. Back up and restore the editable files. Before each agent round the
   supervisor snapshots the current bytes of every editable file; if the
   drift gate rejects the round, we restore from that snapshot. We never use
   `git checkout` because the working tree carries unrelated uncommitted
   changes that must not be clobbered.

CONCURRENCY: each running campaign edits its OWN copy of the extractor (see
workspace_iso.py) so two campaigns can't clobber each other. The path-dependent
logic therefore lives on a `Guardrails` instance bound to a campaign's repo
root; the module-level functions delegate to a default instance pointed at the
live working tree (used by tests / single-process callers).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

from claude_agent_sdk import PermissionResultAllow, PermissionResultDeny

# .../sem-catalogue/backend/app/ai/improve/guardrails.py
#   parents[0]=improve [1]=ai [2]=app [3]=backend [4]=sem-catalogue
REPO_ROOT = Path(__file__).resolve().parents[4]
BACKEND = Path(__file__).resolve().parents[3]

# The editable + protected sets, expressed RELATIVE to the backend dir so they
# can be re-rooted onto a campaign's isolated copy.
_EDITABLE_REL: tuple[str, ...] = (
    "app/ai/extract_beta.py",
    "app/ai/extract_beta_prompts.py",
)
_PROTECTED_REL: tuple[str, ...] = (
    "app/ai/regression",            # scoring.py, runner.py, fixtures/**
    "app/ai/validate_beta.py",
    "app/ai/validate_beta_prompts.py",
    "app/ai/validate_html_beta.py",
    "app/ai/validate_html_beta_prompts.py",
    "app/ai/dual_validate.py",
    "app/ai/validation_severity.py",
    "app/ai/improve",               # the engine itself
)

# Tools that mutate the filesystem and therefore carry a file path we gate on.
_FILE_MUTATING = {"Edit", "Write", "MultiEdit", "NotebookEdit", "Create"}


def _is_under(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _tool_path(tool_input: Dict[str, Any]) -> str | None:
    for k in ("file_path", "path", "notebook_path"):
        v = tool_input.get(k)
        if v:
            return str(v)
    return None


class Guardrails:
    """Path policy + file backup/restore bound to a single repo root.

    `repo_root` is the agent's cwd. For a live single-process run that's the
    real repo; for a concurrent campaign it's the campaign's isolated copy
    (workspace_iso.CampaignFS.repo_root), so snapshots/restores and the
    editable allowlist all operate on that copy — never the shared tree.
    """

    def __init__(self, repo_root: str | Path) -> None:
        self.repo_root = Path(repo_root).resolve()
        backend = self.repo_root / "backend"
        self.editable: tuple[Path, ...] = tuple((backend / r).resolve() for r in _EDITABLE_REL)
        self.protected: tuple[Path, ...] = tuple((backend / r).resolve() for r in _PROTECTED_REL)

    def _resolve(self, p: str | Path) -> Path:
        pp = Path(p)
        if not pp.is_absolute():
            # Agent cwd is the repo root, so relative paths resolve from there.
            pp = self.repo_root / pp
        return pp.resolve()

    def is_editable(self, path: str | Path) -> bool:
        rp = self._resolve(path)
        return any(rp == e for e in self.editable)

    def is_protected(self, path: str | Path) -> bool:
        rp = self._resolve(path)
        return any(rp == p or _is_under(rp, p) for p in self.protected)

    async def can_use_tool(self, tool_name: str, tool_input: Dict[str, Any], context: Any):  # noqa: ANN401
        """claude_agent_sdk CanUseTool callback (bound method).

        Read-only tools are always allowed. File-mutating tools are allowed only
        when their target is in EDITABLE. Anything else (Bash, unexpected tools)
        is denied — the supervisor, not the agent, executes code.
        """
        if tool_name in ("Read", "Grep", "Glob"):
            return PermissionResultAllow()

        if tool_name in _FILE_MUTATING:
            target = _tool_path(tool_input)
            if target is None:
                return PermissionResultDeny(message="No file path supplied; edit denied.")
            if self.is_editable(target):
                return PermissionResultAllow()
            reason = (
                f"Editing {target} is not permitted. You may only edit the beta "
                f"extractor layer: " + ", ".join(_EDITABLE_REL)
                + ". The scorer, validators, golden fixtures and the improvement "
                "engine are off-limits — fix the extraction logic itself."
            )
            return PermissionResultDeny(message=reason)

        # No Bash / no web / no task tools for the fix agent.
        return PermissionResultDeny(
            message=f"Tool '{tool_name}' is disabled for the improvement agent. "
            "Use Read/Grep/Glob to investigate and Edit to change the extractor.",
        )

    # -- backup / restore (operate on this root's editable files) --
    def snapshot_editable(self) -> Dict[str, bytes | None]:
        """Capture the current bytes of every editable file (None if absent)."""
        return {str(e): (e.read_bytes() if e.exists() else None) for e in self.editable}

    def restore_editable(self, snapshot: Dict[str, bytes | None]) -> List[str]:
        """Restore files from a snapshot. Returns the paths that actually changed."""
        changed: List[str] = []
        for path_str, original in snapshot.items():
            p = Path(path_str)
            current = p.read_bytes() if p.exists() else None
            if current == original:
                continue
            if original is None:
                if p.exists():
                    p.unlink()
            else:
                p.write_bytes(original)
            changed.append(path_str)
        return changed

    def diff_editable(self, snapshot: Dict[str, bytes | None]) -> List[str]:
        """Which editable files differ from the snapshot (relative to backend)."""
        backend = self.repo_root / "backend"
        changed: List[str] = []
        for path_str, original in snapshot.items():
            p = Path(path_str)
            current = p.read_bytes() if p.exists() else None
            if current != original:
                try:
                    changed.append(str(p.relative_to(backend)))
                except ValueError:
                    changed.append(str(p))
        return changed


# Default instance bound to the live working tree. Used by tests and any caller
# that isn't running an isolated campaign. The supervisor builds a per-campaign
# Guardrails instead so concurrent campaigns stay isolated.
_DEFAULT = Guardrails(REPO_ROOT)

EDITABLE = _DEFAULT.editable
PROTECTED = _DEFAULT.protected


def is_editable(path: str | Path) -> bool:
    return _DEFAULT.is_editable(path)


def is_protected(path: str | Path) -> bool:
    return _DEFAULT.is_protected(path)


async def can_use_tool(tool_name: str, tool_input: Dict[str, Any], context: Any):  # noqa: ANN401
    return await _DEFAULT.can_use_tool(tool_name, tool_input, context)


def snapshot_editable() -> Dict[str, bytes | None]:
    return _DEFAULT.snapshot_editable()


def restore_editable(snapshot: Dict[str, bytes | None]) -> List[str]:
    return _DEFAULT.restore_editable(snapshot)


def diff_editable(snapshot: Dict[str, bytes | None]) -> List[str]:
    return _DEFAULT.diff_editable(snapshot)
