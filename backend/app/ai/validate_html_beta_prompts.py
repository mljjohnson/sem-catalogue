"""
Path-routed prompts for the HTML (non-vision) validation checker.

Mirrors validate_beta_prompts.py but for validate_html_beta.SYSTEM_PROMPT. A
path is the (page_type, vertical) tuple. Resolution order:
    1. (page_type, vertical)
    2. (page_type, "*")
    3. ("*", vertical)
    4. ("*", "*")  → BASE only

The HTML checker's addenda are kept SEPARATE from the screenshot validator's
(validate_beta_prompts) on purpose: the two checkers have different strengths,
so a section's HTML-checker guidance ("the AM Best rating lives in a
`data-rating` attribute, not the visible text") differs from its vision guidance
("the rating is a badge image, don't expect text").

Keep addendums concise; they increase input-token cost on every checker call.
"""
from __future__ import annotations

from typing import Optional

# BASE = validate_html_beta.SYSTEM_PROMPT, imported dynamically so edits there
# flow through without an explicit copy.
from app.ai.validate_html_beta import SYSTEM_PROMPT as _BASE_FROM_VALIDATE_HTML


BASE_PROMPT = _BASE_FROM_VALIDATE_HTML


# Per-path additions. Keys are (page_type, vertical). "*" wildcards either.
PATH_ADDENDA: dict[tuple[str, str], str] = {
    # Empty for now — identical behaviour to BASE everywhere.
}


def _norm(s: Optional[str]) -> str:
    return (s or "").strip() or "*"


def resolve_prompt(page_type: Optional[str], vertical: Optional[str]) -> dict:
    """Return the full HTML-checker prompt + which path matched."""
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
    """All configured HTML-checker paths with their addendums."""
    return [
        {"page_type": k[0], "vertical": k[1], "addendum": v.strip()}
        for k, v in PATH_ADDENDA.items()
    ]
