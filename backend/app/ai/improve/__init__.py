"""Self-improvement engine for the beta extraction pipeline.

The supervisor closes an eval-driven loop: a detected failure (vision
validator flags) is handed to a Claude Agent SDK session that diagnoses and
edits the *extractor layer* (extract_beta.py / its prompts). Every proposed
edit is gated by a deterministic drift check (the regression scorer) over a
generated baseline sample so a fix that helps one page can't silently regress
others. Nothing is committed; rejected edits are restored from an in-memory
file backup (never `git checkout`, which would clobber unrelated uncommitted
work).

Modules:
  guardrails     — editable allowlist + can_use_tool + file backup/restore
  runner_subproc — run extract_beta in a fresh subprocess (picks up live edits)
  gate           — baseline snapshot + drift gate via regression.scoring
  agent          — Claude Agent SDK wrapper (user-auth, permission_mode=auto)
  supervisor     — orchestration loop + in-memory job registry
"""
from __future__ import annotations
