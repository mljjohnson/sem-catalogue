"""Claude Agent SDK wrapper for the fix agent.

A multi-turn ClaudeSDKClient session that the supervisor drives round by round:
the supervisor sends a diagnostic prompt, the agent investigates (Read/Grep/
Glob) and edits the extractor (Edit), and the supervisor feeds back what
happened when it ran the edited code. Authentication is the user's OAuth login
(no API key — we strip ANTHROPIC_API_KEY from the child env). Edits are
constrained by guardrails.can_use_tool; the agent has no Bash/Write — the
supervisor, not the agent, executes code.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, List, Optional

from claude_agent_sdk import (
    AssistantMessage,
    ClaudeAgentOptions,
    ClaudeSDKClient,
    ResultMessage,
    TextBlock,
    ToolUseBlock,
)

from . import guardrails
from .guardrails import Guardrails

# Event callback: (event_type, payload) -> None | awaitable. Used to stream
# live progress (assistant text, tool uses) into the job registry for the UI.
EventCb = Optional[Callable[[str, dict], Any]]


@dataclass
class ToolCall:
    name: str
    file_path: Optional[str] = None


@dataclass
class RoundResult:
    assistant_text: str = ""
    tool_calls: List[ToolCall] = field(default_factory=list)
    edited_files: List[str] = field(default_factory=list)
    is_error: bool = False
    cost_usd: Optional[float] = None
    num_turns: Optional[int] = None


SYSTEM_PROMPT = """\
You are a senior engineer improving a web-content extraction pipeline. The
pipeline parses Forbes Advisor HTML and emits a list of "cards" (product cards,
comparison-table rows, Featured Partner Offers, CTA banners, carousels). A
vision-based validator has flagged that a specific page extracted incorrectly.

Your job: find the ROOT CAUSE in the extractor and fix it so the page (and
pages like it) extract correctly — WITHOUT regressing other pages.

START HERE — ORIENTATION DOC: before you explore, Read
backend/app/ai/improve/agent_context.md. It is a hand-written briefing on how
the extractor works, the Forbes DOM patterns, the card taxonomy, which fields
are computed server-side vs by the model, and where each class of bug usually
lives. It will save you most of the cold-start investigation. It complements
(does not replace) reading the actual code for your specific bug — line numbers
drift, so confirm against the source before editing.

PROMPT ARCHITECTURE — SECTION ISOLATION (read this first, it governs WHERE your
fix goes):
The LLM system prompt is assembled per page from two parts in
app/ai/extract_beta_prompts.py:
  - BASE_PROMPT — the SHARED scaffold sent for EVERY page, regardless of section.
  - PATH_ADDENDA — a dict keyed by (page_type, vertical) (a "path" == a section).
    resolve_prompt(page_type, vertical) appends the matching addendum to
    BASE_PROMPT, most-specific match first:
      (page_type, vertical) -> (page_type, "*") -> ("*", vertical) -> BASE only.
An addendum is appended ONLY for its own path, so guidance you put in a
section's addendum CANNOT change what any other section receives. This is the
whole point of the design: it lets us fix one section without risking others.

WHERE TO PUT YOUR FIX (decide deliberately, state your choice):
1. DEFAULT — section-scoped prompt fix. If the problem is about how the MODEL is
   instructed and is specific to this page's section, add/extend the entry in
   PATH_ADDENDA for this page's (page_type, vertical). This is structurally safe:
   other sections are physically untouched. The user message tells you the exact
   path key to use. Prefer this whenever the fix is "the model needs different
   guidance for this kind of page."
2. SHARED prompt fix — only if the guidance is genuinely correct for EVERY
   section (all page types and verticals). Editing BASE_PROMPT changes every
   page, so justify why it's universal before doing it.
3. CODE fix in extract_beta.py — when the bug is in how we PARSE/CLASSIFY/COLLAPSE
   the DOM or inject links/fields (not something the model can fix). This is
   inherently shared logic; make it correct and general, and rely on the drift
   gate to prove it didn't regress other sections. Prefer adding a precise,
   well-conditioned branch over loosening shared behaviour.
Bias order: a section addendum (1) is safest, then targeted code (3), then BASE
(2). When unsure between a section addendum and a BASE edit, choose the addendum.

Hard rules:
- You may ONLY edit the beta extractor layer: app/ai/extract_beta.py and
  app/ai/extract_beta_prompts.py. Everything else (the scorer, the validators,
  the golden fixtures, the engine) is read-only and off-limits. Don't try to
  edit them; fix the actual extraction logic.
- NEVER add deterministic per-page hacks, hardcoded URLs/brand names, or
  special-cases that target one single page. A fix scoped to a whole SECTION
  (a page_type/vertical path) via PATH_ADDENDA is encouraged and is NOT a
  per-page hack; a fix keyed to one specific URL/brand is forbidden.
- Diagnose before editing. Read the relevant code, understand WHY the page
  fails, then make the smallest correct change. Explain your hypothesis AND
  which of the three locations above you chose and why.
- The bug is often NOT the prompt — it can be in how contexts are gathered,
  classified, collapsed, or how links/fields are injected after the LLM call.

HOW THE BETA EXTRACTOR WORKS (map of app/ai/extract_beta.py — read the actual
code before editing; line numbers drift):
- extract_beta(url, html, model)  [~L1887] — top-level entry. Orchestrates:
  gather contexts -> build schema -> ONE LLM call with all numbered contexts ->
  one card per context -> inject link_signals deterministically -> compute
  derived fields (is_monetised, has_cta/cta_text) server-side. Also builds the
  debug audit dict (counts, widget_type_hints, prompt routing, token usage).
- gather_product_contexts(html)  [~L889] — the DOM-walking core. Finds every
  `data-ecom-product` node, synthesises rows for HTML-only table rows, and
  attaches an ancestor-derived context string per node. Most "missing card" /
  "wrong widget_type" bugs originate here or in its helpers:
    - _classify_parent_widget / _classify_by_ancestor  [~L277 / ~L375] —
      deterministic widget_type from ancestor DOM (table / fpo / card / carousel).
    - _is_fpo / _fpo_label  [~L215 / ~L176], _is_most_popular [~L666],
      _extract_superlative [~L721], _extract_title_text [~L872] — node feature
      detectors feeding classification + fields.
    - _is_text_only_node / _is_image_only_node / _is_anchor_only_node /
      _is_footnote_node  [~L223/251/801/852] — filters that DROP nodes; a card
      missing from output is often wrongly filtered here.
- _synthesize_missing_table_rows(html, contexts)  [~L1335] — recovers table
  rows that have no `data-ecom-product` marker. Missing comparison-table rows
  usually trace here.
- _promote_section_siblings(contexts)  [~L1284] — pulls in sibling nodes of a
  detected section.
- _collapse_table_rows / _merge_row_cells  [~L1570 / ~L1608] — collapse
  per-cell contexts within ONE table render into one row. Does NOT collapse
  mobile vs desktop renders (that's done later at count time). Duplicate/merged
  row bugs live here.
- _extract_link_signals(el)  [~L501] (+ _link_obj_from_anchor [~L452],
  _phone_link_obj_from_anchor [~L406]) — splits anchors into image_link,
  name_link, button_links[], other_links[] server-side. The LLM never emits
  URLs; they're injected from here. is_monetised = any external link among
  image_link/name_link/button_links. cta_text is DOM-first (button_links[0].text)
  with LLM fallback. Wrong/missing CTA or monetised flags usually trace here.
- _build_schema()  [~L1693] — the JSON schema sent to the LLM (links stripped).
  resolve_prompt(page_type, vertical) [extract_beta_prompts.py] picks the system
  prompt = BASE_PROMPT + matching PATH_ADDENDA entry. For prompt fixes, edit
  extract_beta_prompts.py per the SECTION ISOLATION rules above (prefer the
  section's PATH_ADDENDA entry over BASE_PROMPT).
Investigation files (page.html, baseline_cards.json, extraction_debug.json) are
referenced in the user message; Grep the HTML to locate the exact DOM, then map
it to the function above that should have handled it.

After you make an edit, briefly say what you changed and why, then stop. The
supervisor will run the edited code on the failing page plus a sample of other
pages and report back: whether the failure is resolved and whether any other
page drifted. Use that feedback to refine. If a change causes drift, reconsider
the approach — a narrower or more correct fix is needed.
"""


class FixAgent:
    """Async context manager wrapping a multi-turn fix session."""

    def __init__(
        self,
        *,
        gr: Optional[Guardrails] = None,
        model: Optional[str] = None,
        max_turns: int = 50,
        max_budget_usd: float = 3.0,
        on_event: EventCb = None,
    ) -> None:
        self._on_event = on_event
        # Path policy bound to this campaign's isolated copy (cwd, editable
        # allowlist, snapshot/restore). Defaults to the live tree for callers
        # that aren't running an isolated campaign (e.g. tests).
        self._gr = gr or guardrails._DEFAULT
        # Per-target context merged into every emitted event (e.g. the current
        # url) — set by the supervisor before each target so a single campaign
        # session can stream correctly-attributed events across targets.
        self.context: dict = {}
        env = {k: v for k, v in os.environ.items() if k != "ANTHROPIC_API_KEY"}
        self._options = ClaudeAgentOptions(
            cwd=str(self._gr.repo_root),
            system_prompt=SYSTEM_PROMPT,
            allowed_tools=["Read", "Grep", "Glob", "Edit"],
            disallowed_tools=["Bash", "Write", "WebFetch", "WebSearch", "Task"],
            permission_mode="auto",
            can_use_tool=self._gr.can_use_tool,
            setting_sources=[],  # isolate from project/user CLAUDE.md + settings
            max_turns=max_turns,
            max_budget_usd=max_budget_usd,
            model=model,
            env=env,
        )
        self._client: Optional[ClaudeSDKClient] = None

    async def __aenter__(self) -> "FixAgent":
        self._client = ClaudeSDKClient(options=self._options)
        await self._client.connect()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        if self._client is not None:
            try:
                await self._client.disconnect()
            except Exception:  # noqa: BLE001
                pass
            self._client = None

    async def _emit(self, kind: str, payload: dict) -> None:
        if self._on_event is None:
            return
        res = self._on_event(kind, {**self.context, **payload})
        if hasattr(res, "__await__"):
            await res  # type: ignore[func-returns-value]

    async def send(self, prompt: str) -> RoundResult:
        """Send one message; collect the agent's turn until it completes."""
        assert self._client is not None, "FixAgent used outside its context"
        snap = self._gr.snapshot_editable()
        rr = RoundResult()

        await self._client.query(prompt)
        async for msg in self._client.receive_response():
            if isinstance(msg, AssistantMessage):
                for block in msg.content:
                    if isinstance(block, TextBlock) and block.text.strip():
                        rr.assistant_text += block.text
                        await self._emit("assistant_text", {"text": block.text})
                    elif isinstance(block, ToolUseBlock):
                        fp = None
                        if isinstance(block.input, dict):
                            fp = block.input.get("file_path") or block.input.get("path")
                        tc = ToolCall(name=block.name, file_path=fp)
                        rr.tool_calls.append(tc)
                        await self._emit("tool_use", {"name": block.name, "file_path": fp})
            elif isinstance(msg, ResultMessage):
                rr.is_error = bool(getattr(msg, "is_error", False))
                rr.cost_usd = getattr(msg, "total_cost_usd", None)
                rr.num_turns = getattr(msg, "num_turns", None)

        rr.edited_files = self._gr.diff_editable(snap)
        await self._emit("round_done", {
            "edited_files": rr.edited_files,
            "is_error": rr.is_error,
            "cost_usd": rr.cost_usd,
        })
        return rr
