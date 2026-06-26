"""
Path-routed validation prompts for content.

Mirrors extract_beta_prompts.py but for the vision-validation system prompt.
A path is the (page_type, vertical) tuple. Resolution order:
    1. (page_type, vertical)
    2. (page_type, "*")
    3. ("*", vertical)
    4. ("*", "*")  → BASE only

Keep addendums concise; they're added to the system prompt and increase
input-token cost on the vision call.

To inspect the resolved prompt for a given path:
    GET /content-api/prompts/validate?page_type=<...>&vertical=<...>

To list every defined path:
    GET /content-api/prompts/validate
"""
from __future__ import annotations

from typing import Optional

# Import the shared widget catalogue + base validation rules from validate_beta
# so we don't duplicate them. BASE_PROMPT below is what was previously the
# SYSTEM_PROMPT module constant.
from app.ai.validate_beta import SYSTEM_PROMPT as _BASE_FROM_VALIDATE_BETA


# BASE = current validate_beta.SYSTEM_PROMPT. We import it dynamically so that
# any future edits to that constant flow through here without an explicit copy.
BASE_PROMPT = _BASE_FROM_VALIDATE_BETA


# Per-path additions. Keys are (page_type, vertical). "*" wildcards either.
# Same conventions as extract_beta_prompts.PATH_ADDENDA.
PATH_ADDENDA: dict[tuple[str, str], str] = {
    # Empty. Identical behavior to before path routing.
    #
    # Example (uncomment + customise):
    # ("comparison", "Insurance"): """
    # ADDITIONAL RULES FOR INSURANCE COMPARISON PAGES:
    # - The AM Best Rating column is sometimes shown as a separate badge image
    #   rather than text. Don't flag this as a missing star_rating field.
    # - Insurance pages frequently have a "Get Free Quote" CTA — treat that as
    #   an equivalent intent to "Apply Now" / "Get Started".
    # """,
}


def _norm(s: Optional[str]) -> str:
    return (s or "").strip() or "*"


def resolve_prompt(page_type: Optional[str], vertical: Optional[str]) -> dict:
    """Return the full validation prompt + which path matched.

    Same shape as extract_beta_prompts.resolve_prompt.
    """
    pt = _norm(page_type)
    v = _norm(vertical)

    candidates = [(pt, v), (pt, "*"), ("*", v)]
    for key in candidates:
        if key in PATH_ADDENDA:
            addendum = PATH_ADDENDA[key].strip()
            return {
                "prompt": BASE_PROMPT.rstrip() + "\n\n" + addendum + "\n",
                "matched_path": key,
                "addendum": addendum,
                "base_used": True,
            }
    return {
        "prompt": BASE_PROMPT,
        "matched_path": ("*", "*"),
        "addendum": None,
        "base_used": True,
    }


def list_paths() -> list[dict]:
    """All configured validation paths with their addendums."""
    return [
        {"page_type": k[0], "vertical": k[1], "addendum": v.strip()}
        for k, v in PATH_ADDENDA.items()
    ]
