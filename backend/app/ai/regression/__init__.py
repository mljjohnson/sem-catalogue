"""Regression harness for the beta extraction engine.

Frozen, per-section test cases (`fixtures`) replayed offline through
extract_beta and scored against approved golden output. The unit of isolation
is the fine forbes.com section (banking, taxes, credit-cards, health, …) so a
fix to one section can be verified not to regress another. The coarse Airtable
vertical is tracked alongside as a kinship hint — used to warm-start a new
section's prompt addendum from an already-tuned sibling in the same vertical.

Public API:
    from app.ai.regression import (
        section_for, vertical_for, score_cards, list_fixtures, capture_from_run,
        run_section, run_all, compare_runs,
    )
"""
from __future__ import annotations

from .sections import section_for, vertical_for
from .scoring import score_cards
from .fixtures import (
    capture_from_run,
    fixtures_dir,
    list_fixtures,
    load_html,
    save_fixture,
)
from .runner import (
    compare_runs,
    run_all,
    run_all_async,
    run_section,
    run_section_async,
    run_case,
)

__all__ = [
    "section_for",
    "vertical_for",
    "score_cards",
    "capture_from_run",
    "fixtures_dir",
    "list_fixtures",
    "load_html",
    "save_fixture",
    "compare_runs",
    "run_all",
    "run_all_async",
    "run_section",
    "run_section_async",
    "run_case",
]
