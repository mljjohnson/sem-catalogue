"""The self-improvement supervisor + in-memory job registry.

Per target page the loop is:

  1. Baseline   — extract the target + a sample of other pages (fresh
                  subprocess) and snapshot their cards. Validate the target
                  (HTML validator) to get the failure "complaint".
  2. Diagnose   — hand the complaint + current cards to the Claude Agent SDK
                  session; it reads the extractor and edits it.
  3. Verify     — re-run target + sample, re-validate the target, and run the
                  drift gate (candidate vs baseline) over the sample.
  4. Decide     — keep iff the target is now clean AND no other page drifted.
                  On collateral damage roll back to the last clean state; on
                  clean-but-unfixed keep progress and let the agent refine.
                  If the target is never fixed, restore the original files.

Nothing is committed. Accepted edits are left in the working tree for the human
to review/commit. Job state lives in a process-local registry the API polls
(single-process internal tool, like the regression harness).
"""
from __future__ import annotations

import asyncio
import json
import shutil
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from loguru import logger

from app.ai import validation_severity as sev
from app.ai.regression import list_fixtures

from . import guardrails, section_memory, workspace_iso
from .agent import FixAgent
from .gate import cards_by_url, evaluate
from .guardrails import Guardrails
from .runner_subproc import run_extractions

# ---------------------------------------------------------------------------
# Job registry
# ---------------------------------------------------------------------------
_JOBS: Dict[str, Dict[str, Any]] = {}
_MAX_EVENTS = 2000


def get_job(job_id: str) -> Optional[Dict[str, Any]]:
    return _JOBS.get(job_id)


def request_stop(job_id: str) -> bool:
    job = _JOBS.get(job_id)
    if not job:
        return False
    job["stop_requested"] = True
    return True


def _new_job(params: Dict[str, Any]) -> str:
    job_id = uuid.uuid4().hex[:12]
    _JOBS[job_id] = {
        "job_id": job_id,
        "status": "pending",
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "params": params,
        "events": [],
        "targets": [],          # per-target heal outcome records
        "phase": None,          # section campaign: select | heal | persist
        "persist": [],          # section campaign: per-URL catalogue+validate records
        "stop_requested": False,
        "result": None,
    }
    return job_id


def _emit(job: Dict[str, Any], kind: str, data: Dict[str, Any]) -> None:
    evt = {"ts": time.time(), "kind": kind, **data}
    job["events"].append(evt)
    if len(job["events"]) > _MAX_EVENTS:
        del job["events"][: len(job["events"]) - _MAX_EVENTS]


# ---------------------------------------------------------------------------
# Prompt builders
# ---------------------------------------------------------------------------
def _compact_cards(cards: List[Dict[str, Any]]) -> str:
    rows = []
    for i, c in enumerate(cards):
        rows.append(
            f"  [{i}] type={c.get('card_type')} brand={c.get('brand_name')!r} "
            f"product={c.get('product_name')!r} monetised={c.get('is_monetised')} "
            f"cta={c.get('cta_text')!r}"
        )
    return "\n".join(rows) or "  (no cards)"


def _complaint_text(validation: Dict[str, Any]) -> str:
    """Format a validator report for the agent, triaged by severity.

    Only CRITICAL issues gate the page (missing products/components, and wrong
    brand/product identity) — those are what a heal round must eliminate. Extra
    cards and other field disagreements are MODERATE: surfaced as secondary, fix
    only if the correct value is clear, but they won't fail the page. Cosmetic
    fields (CTA/superlative/star/promo text) are MINOR — an optional footnote so
    the agent doesn't burn effort on them.
    """
    parts = [f"verdict={validation.get('verdict')}: {validation.get('summary','')}"]

    # CRITICAL — missing widgets (always) + identity field issues.
    mw = validation.get("missing_widgets") or []
    if mw:
        parts.append("MISSING WIDGETS the extractor failed to emit (CRITICAL — must fix):")
        for m in mw:
            loc = m.get("approximate_location") or m.get("dom_evidence") or ""
            parts.append(f"  - type={m.get('type')} @ {loc}: {m.get('description')}")

    fi = validation.get("field_issues") or []
    critical_fi = [f for f in fi if sev.field_severity(f.get("field")) == sev.CRITICAL]
    moderate_fi = [f for f in fi if sev.field_severity(f.get("field")) == sev.MODERATE]
    minor_fi = [f for f in fi if sev.field_severity(f.get("field")) == sev.MINOR]

    if critical_fi:
        parts.append("IDENTITY field issues (CRITICAL — must fix):")
        for f in critical_fi:
            parts.append(f"  - card[{f.get('card_index')}].{f.get('field')}: expected {f.get('expected')!r}, got {f.get('got')!r} ({f.get('evidence')})")

    # MODERATE — extra cards + other fields. Secondary; do not fail the page.
    ec = validation.get("extra_cards") or []
    if ec or moderate_fi:
        parts.append("SECONDARY issues (moderate — fix only if clearly correct; they do NOT fail the page):")
        for e in ec:
            parts.append(f"  - extra card_index={e.get('card_index')}: {e.get('issue')}")
        for f in moderate_fi:
            parts.append(f"  - card[{f.get('card_index')}].{f.get('field')}: expected {f.get('expected')!r}, got {f.get('got')!r} ({f.get('evidence')})")

    # MINOR — cosmetic footnote.
    if minor_fi:
        labels = ", ".join(f"card[{f.get('card_index')}].{f.get('field')}" for f in minor_fi)
        parts.append(
            f"Cosmetic issues (MINOR — do NOT prioritise, they don't fail the page): {labels}"
        )
    return "\n".join(parts)


def _write_investigation_artifacts(
    url: str,
    html: Optional[str],
    cards: List[Dict[str, Any]],
    debug: Optional[Dict[str, Any]],
) -> Optional[str]:
    """Dump the page's HTML + extractor output to a temp dir for the agent.

    The agent can only Read/Grep the repo — it has no way to reach the archived
    HTML in S3, which is exactly the DOM it needs to fix parsing for. We write it
    (plus the produced cards and the extractor's debug audit trail) to a temp dir
    and hand the agent the paths. Returns the dir, or None on failure.
    """
    try:
        d = tempfile.mkdtemp(prefix="improve_fix_")
        Path(d, "page.html").write_text(html or "", encoding="utf-8")
        Path(d, "baseline_cards.json").write_text(
            json.dumps(cards, indent=2, default=str), encoding="utf-8")
        Path(d, "extraction_debug.json").write_text(
            json.dumps(debug or {}, indent=2, default=str), encoding="utf-8")
        return d
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[improve] could not write investigation artifacts for {url}: {e}")
        return None


def _addendum_key(page_type: Optional[str], vertical: Optional[str]) -> str:
    """The PATH_ADDENDA key resolve_prompt() will match for this path.

    Mirrors extract_beta_prompts._norm: blank/None becomes the "*" wildcard.
    """
    pt = (page_type or "").strip() or "*"
    v = (vertical or "").strip() or "*"
    return f'("{pt}", "{v}")'


def _section_guidance(page_type: Optional[str], vertical: Optional[str]) -> str:
    key = _addendum_key(page_type, vertical)
    return (
        f"\nTHIS PAGE'S SECTION (path): page_type={page_type or '—'}, "
        f"vertical={vertical or '—'}.\n"
        f"If the fix is about how the MODEL is instructed, prefer to scope it to "
        f"this section by adding/extending PATH_ADDENDA[{key}] in "
        f"app/ai/extract_beta_prompts.py — that is appended to BASE_PROMPT for "
        f"this path ONLY, so other sections are physically unaffected. Only edit "
        f"BASE_PROMPT if the guidance is correct for every section, and only edit "
        f"extract_beta.py if the bug is in DOM parsing/classification rather than "
        f"model instructions. State which you chose and why.\n"
    )


def _memory_intro(memory: Optional[str]) -> str:
    """Prime the agent with accumulated lessons for this section, if any."""
    if not memory or not memory.strip():
        return ""
    return (
        "SECTION MEMORY — durable notes from previous heal runs on THIS section "
        "(region/page_type/vertical). Use it as prior knowledge: recurring DOM "
        "patterns, fixes that worked, and approaches that did NOT work (don't "
        "repeat those). It is guidance, not gospel — always verify against the "
        "actual DOM in page.html.\n"
        "----- begin section memory -----\n"
        f"{memory.strip()}\n"
        "----- end section memory -----\n\n"
    )


def _memory_update_prompt(current: str) -> str:
    """Ask the agent to return a curated, rewritten memory for this section."""
    return (
        "You're done healing this section for now. Update this section's MEMORY so "
        "the NEXT heal run — which starts as a fresh agent with no recollection of "
        "this session — benefits from what you just learned and doesn't repeat dead "
        "ends.\n\n"
        "Record, concisely and durably:\n"
        "  - recurring DOM / structure patterns specific to this section\n"
        "  - fixes that worked, and WHY they were the right root cause\n"
        "  - approaches you TRIED that did NOT work (so they aren't retried)\n"
        "  - gotchas / things to check first on this section\n\n"
        "Merge your new lessons into the existing notes below, deduplicate, and "
        "drop anything stale or specific to a single page. Aim for a tight "
        "reference, not a changelog. Do NOT edit any code in this step.\n\n"
        f"Return ONLY the complete updated memory wrapped exactly like:\n"
        f"{section_memory.MEMORY_OPEN}\n...your markdown notes...\n{section_memory.MEMORY_CLOSE}\n\n"
        "EXISTING MEMORY:\n"
        f"{current.strip() if current and current.strip() else '(empty — start it)'}"
    )


def _initial_prompt(
    url: str,
    cards: List[Dict[str, Any]],
    validation: Dict[str, Any],
    n_sample: int,
    artifact_dir: Optional[str] = None,
    page_type: Optional[str] = None,
    vertical: Optional[str] = None,
    memory: Optional[str] = None,
) -> str:
    investigation = ""
    if artifact_dir:
        investigation = (
            "\nINVESTIGATION FILES (read-only — use Read/Grep to inspect). The HTML "
            "is large, so prefer Grep to locate the specific DOM (e.g. "
            "`data-ecom-product` nodes, table rows, mobile vs desktop renders) "
            "before reading regions of it:\n"
            f"  - {artifact_dir}/page.html — the EXACT archived HTML this page was "
            "extracted from (the real DOM you must parse correctly)\n"
            f"  - {artifact_dir}/baseline_cards.json — the full cards the extractor "
            "produced (every field, not just the summary below)\n"
            f"  - {artifact_dir}/extraction_debug.json — extractor audit trail: how "
            "many contexts were gathered vs sent, widget_type hints, which prompt "
            "path matched\n"
        )
    return (
        f"{_memory_intro(memory)}"
        f"A page extracted incorrectly. Find and fix the root cause in the beta "
        f"extractor (app/ai/extract_beta.py and/or app/ai/extract_beta_prompts.py).\n\n"
        f"If you haven't already this session, Read "
        f"backend/app/ai/improve/agent_context.md first — it briefs you on the "
        f"extractor architecture, Forbes DOM patterns, the card taxonomy and "
        f"where each kind of bug lives, so you can go straight to the relevant "
        f"code.\n\n"
        f"PAGE: {url}\n\n"
        f"WHAT THE VALIDATOR FLAGGED:\n{_complaint_text(validation)}\n\n"
        f"WHAT THE EXTRACTOR CURRENTLY PRODUCED ({len(cards)} cards):\n{_compact_cards(cards)}\n"
        f"{investigation}"
        f"{_section_guidance(page_type, vertical)}\n"
        f"Compare the actual DOM in page.html against what the extractor produced "
        f"to pinpoint where parsing/classification/collapse went wrong. Form a "
        f"hypothesis about WHY this happened, then make the smallest correct, "
        f"GENERAL fix (no per-page hacks). When you have edited the code, stop and "
        f"I will re-run it on this page plus {n_sample} other pages and report "
        f"whether it's fixed and whether anything else drifted."
    )


def _regress_prompt(gate_report: Dict[str, Any]) -> str:
    lines = ["Your change was REVERTED because it regressed other pages (collateral damage):"]
    for u in gate_report.get("regressed", []):
        d = gate_report["drift"].get(u, {})
        lines.append(f"  - {u}: drift score {d.get('score')} (missing {d.get('n_missing')}, extra {d.get('n_extra')}, field issues {d.get('n_field_issues')})")
    lines.append(
        "The files are back to the last known-good state. Your fix was too broad "
        "or changed behaviour those pages relied on. Make a NARROWER, more precise "
        "change that fixes the target page without affecting these."
    )
    return "\n".join(lines)


def _refine_prompt(validation: Dict[str, Any]) -> str:
    return (
        "Good — no other pages regressed, so your change is kept. But the target "
        f"page is still not clean:\n{_complaint_text(validation)}\n\n"
        "Refine the fix to fully resolve the remaining issues, still generally and "
        "without regressing other pages."
    )


# ---------------------------------------------------------------------------
# Core per-target loop
# ---------------------------------------------------------------------------
async def _improve_target(
    job: Dict[str, Any],
    target: Dict[str, Any],
    *,
    agent: FixAgent,
    gr: Guardrails,
    cwd: str,
    sample_items: List[Dict[str, Any]],
    goldens: Dict[str, List[Dict[str, Any]]],
    model: Optional[str],
    max_rounds: int,
    section_memory_text: Optional[str] = None,
) -> Dict[str, Any]:
    """Heal one target using a campaign-shared agent + isolated workspace.

    `agent` is one FixAgent reused across the campaign's targets (keeps context
    instead of cold-starting per URL). `gr` + `cwd` bind all file ops and
    extraction subprocesses to this campaign's isolated copy of the extractor so
    concurrent campaigns don't collide.
    """
    from app.ai.validate_html_beta import validate_run_html  # noqa: PLC0415
    from app.utils.s3_utils import fetch_html_from_s3  # noqa: PLC0415

    url = target["url"]
    pt, vert = target.get("page_type"), target.get("vertical")
    rec: Dict[str, Any] = {"url": url, "rounds": [], "status": "running", "edited_files": [], "cost_usd": 0.0}
    job["targets"].append(rec)
    _emit(job, "target_start", {"url": url})

    # Only the target plus any sample pages that have a GOLDEN fixture need to be
    # re-extracted each round. Goldens are the sole collateral-damage guard now
    # (baseline drift no longer gates — see gate.evaluate), so re-running the
    # other sample pages would be pure waste. With no goldens this is just the
    # target: one LLM extraction per round instead of ~9.
    golden_items = [s for s in sample_items if s["url"] in goldens and s["url"] != url]
    gate_items = [target] + golden_items

    # 1. Baseline extraction
    _emit(job, "baseline_run", {"url": url, "n_pages": len(gate_items)})
    base_results = await run_extractions(gate_items, model=model, cwd=cwd)
    baseline_cards = cards_by_url(base_results)
    if url not in baseline_cards:
        rec["status"] = "error"
        rec["reason"] = base_results.get(url, {}).get("error", "target failed to extract at baseline")
        # Per-page extraction failures (e.g. "no archived HTML in S3") otherwise
        # surface only in the subprocess result dict — log here so the campaign
        # leaves a trail instead of a silent "Heal error" in the UI.
        logger.warning(f"[improve] baseline extraction failed for {url}: {rec['reason']}")
        _emit(job, "target_done", {"url": url, "status": "error", "reason": rec["reason"]})
        return rec

    rec["baseline_cards"] = len(baseline_cards[url])

    # 2. Baseline validation (the complaint)
    target_html, _ts = fetch_html_from_s3(url)
    base_val = await validate_run_html(url, baseline_cards[url], target_html or "", page_type=pt, vertical=vert)
    base_eff = sev.effective_verdict(base_val)
    rec["baseline_verdict"] = base_eff
    rec["baseline_summary"] = base_val.get("summary")
    _emit(job, "baseline_validation", {"url": url, "verdict": base_eff, "summary": base_val.get("summary")})
    # Severity-aware: a page whose only problems are minor (CTA/superlative/star/
    # promo text) is treated as already clean — not worth a heal round.
    if base_eff == "pass":
        rec["status"] = "already_clean"
        _emit(job, "target_done", {"url": url, "status": "already_clean"})
        return rec

    # 3. Agent rounds
    artifact_dir = _write_investigation_artifacts(
        url, target_html, baseline_cards[url], base_results.get(url, {}).get("debug"),
    )
    original_snap = gr.snapshot_editable()
    last_good_snap = original_snap
    outcome = "max_rounds"

    # The agent session is shared across the campaign; tag its streamed events
    # with this target's url for the duration of the loop.
    agent.context = {"url": url}

    try:
        prompt = _initial_prompt(
            url, baseline_cards[url], base_val, len(golden_items), artifact_dir,
            page_type=pt, vertical=vert, memory=section_memory_text,
        )
        for i in range(max_rounds):
            if job.get("stop_requested"):
                outcome = "stopped"
                break
            round_no = i + 1
            _emit(job, "round_start", {"url": url, "round": round_no})
            rr = await agent.send(prompt)
            rec["cost_usd"] = round((rec["cost_usd"] or 0.0) + (rr.cost_usd or 0.0), 4)

            if not rr.edited_files:
                outcome = "no_edit"
                _emit(job, "round_no_edit", {"url": url, "round": round_no, "assistant": rr.assistant_text[:500]})
                break

            # Re-run candidate (fresh subprocess picks up the edit from this
            # campaign's isolated copy).
            cand_results = await run_extractions(gate_items, model=model, cwd=cwd)
            cand_cards = cards_by_url(cand_results)
            gate_report = evaluate(
                target_url=url,
                baseline_cards=baseline_cards,
                candidate_cards=cand_cards,
                goldens=goldens,
            )

            # Re-validate target
            if url in cand_cards:
                cand_val = await validate_run_html(url, cand_cards[url], target_html or "", page_type=pt, vertical=vert)
            else:
                cand_val = {"verdict": "fail", "summary": "target failed to extract after edit"}
            cand_eff = sev.effective_verdict(cand_val)
            target_ok = cand_eff == "pass"

            round_rec = {
                "round": round_no,
                "edited_files": rr.edited_files,
                "assistant": rr.assistant_text[:1500],
                "target_verdict": cand_eff,
                "no_collateral_damage": gate_report["no_collateral_damage"],
                "regressed": gate_report["regressed"],
                "min_drift_score": gate_report["min_drift_score"],
                "cost_usd": rr.cost_usd,
            }
            rec["rounds"].append(round_rec)
            _emit(job, "round_result", {"url": url, **round_rec})

            if not gate_report["no_collateral_damage"]:
                gr.restore_editable(last_good_snap)
                _emit(job, "round_reverted", {"url": url, "round": round_no, "regressed": gate_report["regressed"]})
                prompt = _regress_prompt(gate_report)
                continue

            # Clean (no collateral damage) — keep progress.
            last_good_snap = gr.snapshot_editable()
            if target_ok:
                outcome = "fixed"
                break
            prompt = _refine_prompt(cand_val)

        # 4. Finalise
        rec["edited_files"] = gr.diff_editable(original_snap)
        if outcome == "fixed":
            rec["status"] = "fixed"
        else:
            # Drop unproven changes for this target.
            gr.restore_editable(original_snap)
            rec["edited_files"] = []
            rec["status"] = outcome  # max_rounds | no_edit | stopped
        _emit(job, "target_done", {"url": url, "status": rec["status"], "edited_files": rec["edited_files"]})
        return rec
    finally:
        if artifact_dir:
            shutil.rmtree(artifact_dir, ignore_errors=True)


async def _update_section_memory(
    job: Dict[str, Any],
    *,
    agent: FixAgent,
    gr: Guardrails,
    region: Optional[str],
    page_type: Optional[str],
    vertical: Optional[str],
    current: str,
) -> None:
    """Ask the campaign's agent to rewrite this section's durable memory.

    Runs as one extra turn at the end of the heal phase, inside the live agent
    session (so it still has the full campaign context). We snapshot/restore the
    editable files around the turn so a stray Edit here can't reach merge-back —
    only validated heal edits do. Failures are swallowed: memory is best-effort.
    """
    agent.context = {"phase": "memory"}
    snap = gr.snapshot_editable()
    try:
        _emit(job, "memory_update_start", {})
        rr = await agent.send(_memory_update_prompt(current))
        body = section_memory.extract_memory_block(rr.assistant_text)
        if body is None:
            logger.info("[improve] agent returned no <MEMORY> block; keeping existing memory")
            _emit(job, "memory_update_done", {"written": False})
            return
        written = await section_memory.write(region, page_type, vertical, body)
        _emit(job, "memory_update_done", {"written": written})
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[improve] section memory update failed: {e}")
        _emit(job, "memory_update_done", {"written": False, "error": str(e)[:200]})
    finally:
        # Guarantee the memory turn left no code changes behind.
        gr.restore_editable(snap)


# ---------------------------------------------------------------------------
# Campaign entry point
# ---------------------------------------------------------------------------
async def _run_campaign(job_id: str) -> None:
    job = _JOBS[job_id]
    job["status"] = "running"
    p = job["params"]
    targets: List[Dict[str, Any]] = p["targets"]
    sample_items: List[Dict[str, Any]] = p.get("sample_items", [])
    # `model` is the EXTRACTION model (OpenAI, e.g. gpt-4.1) used by the
    # extractor subprocess. `agent_model` is the Claude model the FixAgent
    # reasons with — they are NOT interchangeable. Passing the extraction model
    # to the Claude Agent SDK makes it reject it ("model may not exist"), so the
    # two are kept separate; agent_model defaults to None (SDK's Claude default).
    model: Optional[str] = p.get("model")
    agent_model: Optional[str] = p.get("agent_model")
    max_rounds: int = int(p.get("max_rounds", 3))

    # Fold goldens (if any) whose URL is in the sample into the gate's stronger check.
    golden_by_url = {f["url"]: (f.get("expected_cards") or []) for f in list_fixtures() if f.get("url")}
    sample_urls = {s["url"] for s in sample_items}
    goldens = {u: c for u, c in golden_by_url.items() if u in sample_urls}

    _emit(job, "campaign_start", {"n_targets": len(targets), "n_sample": len(sample_items), "n_goldens": len(goldens)})

    # Isolated workspace + one shared agent for the whole campaign (see
    # _run_section_campaign for the rationale).
    fs = workspace_iso.create(job_id)
    gr = Guardrails(fs.repo_root)

    def agent_emit(kind: str, payload: dict) -> None:
        _emit(job, f"agent.{kind}", payload)

    try:
        async with FixAgent(gr=gr, model=agent_model, on_event=agent_emit) as agent:
            for target in targets:
                if job.get("stop_requested"):
                    break
                await _improve_target(
                    job, target, agent=agent, gr=gr, cwd=str(fs.backend),
                    sample_items=sample_items, goldens=goldens,
                    model=model, max_rounds=max_rounds,
                )
        merge = await workspace_iso.merge_back(fs)
        fixed = [t for t in job["targets"] if t["status"] == "fixed"]
        job["result"] = {
            "n_targets": len(targets),
            "n_fixed": len(fixed),
            "fixed_urls": [t["url"] for t in fixed],
            "edited_files": merge["merged"],
            "merge_conflicts": merge["conflicts"],
            "total_cost_usd": round(sum(t.get("cost_usd") or 0.0 for t in job["targets"]), 4),
        }
        job["status"] = "stopped" if job.get("stop_requested") else "done"
    except Exception as e:  # noqa: BLE001
        logger.exception(f"[improve] campaign {job_id} crashed")
        job["status"] = "error"
        job["error"] = f"{type(e).__name__}: {e}"
        _emit(job, "campaign_error", {"error": job["error"]})
    finally:
        workspace_iso.destroy(fs)


def start_campaign(
    *,
    targets: List[Dict[str, Any]],
    sample_items: List[Dict[str, Any]],
    model: Optional[str] = None,
    agent_model: Optional[str] = None,
    max_rounds: int = 3,
) -> str:
    """Create a job and schedule the campaign. Returns the job_id.

    `model` is the extraction (OpenAI) model; `agent_model` is the Claude model
    the FixAgent reasons with (default None → SDK default). Never pass a page's
    extraction model as `agent_model`.
    """
    job_id = _new_job({
        "targets": targets,
        "sample_items": sample_items,
        "model": model,
        "agent_model": agent_model,
        "max_rounds": max_rounds,
    })
    asyncio.create_task(_run_campaign(job_id))
    return job_id


# ---------------------------------------------------------------------------
# Section auto-heal: pick N pages from a display section, heal the extractor,
# then catalogue + validate them so they land in the workspace as real runs.
# ---------------------------------------------------------------------------
# Worst-first ordering so the loop spends its budget on pages that actually
# need help before pages that already look fine.
_STATUS_SEVERITY = {
    "needs_fix": 0, "failed": 1, "untried": 2, "catalogued": 3,
    "validating": 4, "validated_clean": 5, "approved": 6, "perfect": 7,
}


def _page_to_item(p: Dict[str, Any]) -> Dict[str, Any]:
    return {"url": p["url"], "page_type": p.get("page_type"), "vertical": p.get("vertical")}


# The heal loop reads HTML from the S3 archive only (offline/free/deterministic
# — see _subproc.py). A page with no archived snapshot can't be healed: its
# baseline extraction fails with "no archived HTML in S3" and the page shows a
# silent "Heal error". Worst-status pages (which we'd pick first) are exactly
# the ones least likely to be archived, so we must filter the candidate pool to
# pages that actually have an archive before selecting targets.
_MAX_ARCHIVE_PROBES = 80


def _take_archived(pages: List[Dict[str, Any]], limit: int) -> tuple[List[Dict[str, Any]], bool]:
    """Return (pages_with_archive, s3_access_error).

    Probes pages lazily with a single reused fast-fail S3 client and stops as
    soon as it has `limit` hits (or exhausts a bounded number of probes). The
    second element is True if any probe failed with an access/credential error
    (e.g. expired AWS creds) — the caller uses it to message the user correctly
    instead of claiming the section simply has no archived pages.
    """
    from app.utils.s3_utils import (  # noqa: PLC0415
        ARCHIVE_ERROR, ARCHIVE_HIT, create_probe_client, probe_archived_html,
    )

    if limit <= 0 or not pages:
        return [], False
    try:
        s3 = create_probe_client()
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[improve] could not create S3 client for archive probe: {e}")
        return [], True

    out: List[Dict[str, Any]] = []
    access_error = False
    probed = 0
    for p in pages:
        if len(out) >= limit or probed >= _MAX_ARCHIVE_PROBES:
            break
        probed += 1
        outcome = probe_archived_html(p["url"], s3=s3)
        if outcome == ARCHIVE_HIT:
            out.append(p)
        elif outcome == ARCHIVE_ERROR:
            access_error = True
    return out, access_error


def preview_section(
    *, region: str, vertical: Optional[str], page_type: Optional[str], target_count: int,
    only_status: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Return the pages a section campaign *would* pick — no side effects.

    Mirrors the target-ordering in `_select_section` so the wizard can show the
    user exactly which pages will be healed before they commit. When
    `only_status` is set (e.g. "needs_fix") the candidate pool is restricted to
    pages with that workspace status — used by the "heal validated-with-issues
    only" mode so the loop never spends budget on pages that aren't flagged.
    """
    from app.api.routes_workspace import _collect_pages  # noqa: PLC0415
    from app.models.db import get_session  # noqa: PLC0415

    with get_session() as session:
        pages = _collect_pages(session, region=region, vertical=vertical, page_type=page_type)
    if only_status:
        pages = [p for p in pages if p.get("status") == only_status]
    ordered = sorted(
        pages,
        key=lambda p: (1 if p.get("is_golden") else 0, _STATUS_SEVERITY.get(p.get("status"), 9)),
    )
    # Only pages with an archived HTML snapshot can actually be healed offline.
    picked, _access_error = _take_archived(ordered, target_count)
    return [
        {
            "url": p["url"],
            "page_type": p.get("page_type"),
            "vertical": p.get("vertical"),
            "status": p.get("status"),
            "is_golden": p.get("is_golden", False),
            "run_id": p.get("run_id"),
            "cards_returned": p.get("cards_returned", 0),
        }
        for p in picked
    ]


def _select_section(
    *, region: str, vertical: Optional[str], page_type: Optional[str], target_count: int,
    only_status: Optional[str] = None,
) -> tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
    """Pick target pages + a drift sample. Returns (targets, sample, s3_access_error).

    Targets: section pages, non-golden first then worst-status first (we won't
    re-heal already-frozen goldens). When `only_status` is set (e.g. "needs_fix")
    the target pool is restricted to pages with that workspace status, so the
    loop only heals validated-with-issues pages. The drift sample is unaffected —
    it is still drawn from the section's clean/golden pages (plus global goldens)
    so an extractor edit that regresses *anything* we care about is caught,
    capped to keep re-runs cheap. `s3_access_error` is True when the archive probe
    hit credential/access errors (e.g. expired AWS creds) so the caller can
    message that instead of "empty".
    """
    from app.api.routes_workspace import _collect_pages  # noqa: PLC0415
    from app.ai.regression import list_fixtures  # noqa: PLC0415
    from app.models.db import get_session  # noqa: PLC0415

    with get_session() as session:
        pages = _collect_pages(session, region=region, vertical=vertical, page_type=page_type)

    # Restrict the TARGET pool only (the sample below still uses the full `pages`
    # so the drift gate keeps watching clean/golden pages even in needs_fix mode).
    target_pool = pages if not only_status else [p for p in pages if p.get("status") == only_status]
    ordered = sorted(
        target_pool,
        key=lambda p: (1 if p.get("is_golden") else 0, _STATUS_SEVERITY.get(p.get("status"), 9)),
    )
    # Only pages with an archived HTML snapshot can be healed offline; pick the
    # worst-status archived pages as targets (skipping un-archived ones rather
    # than letting them fail baseline with a silent "no archived HTML in S3").
    picked, access_error = _take_archived(ordered, target_count)
    targets = [_page_to_item(p) for p in picked]
    target_urls = {t["url"] for t in targets}
    skipped = len(ordered[:target_count]) - len(picked)
    if skipped > 0:
        logger.info(
            f"[improve] section select: {len(targets)} archived target(s); "
            f"skipped un-archived pages while filling {target_count} slot(s)"
        )

    # Drift sample: in-section clean/golden pages not chosen as targets. These
    # must also be archived (they're re-extracted every round by the gate).
    sample: List[Dict[str, Any]] = []
    seen: set[str] = set(target_urls)
    sample_candidates: List[Dict[str, Any]] = []
    for p in pages:
        if p["url"] in seen:
            continue
        if p.get("is_golden") or p.get("status") in ("validated_clean", "approved", "perfect"):
            sample_candidates.append(p)
            seen.add(p["url"])
    sample_picked, sample_access_error = _take_archived(sample_candidates, 8)
    access_error = access_error or sample_access_error
    for p in sample_picked:
        sample.append(_page_to_item(p))

    # Top up with global goldens (other sections) so cross-section regressions
    # are caught too. Capped to bound the per-round re-run cost. Goldens must be
    # archived too — an un-archived one would fail re-extraction every round and
    # be (wrongly) counted as a regression, reverting good edits.
    if len(sample) < 8:
        from app.utils.s3_utils import has_archived_html  # noqa: PLC0415
        for f in list_fixtures():
            u = f.get("url")
            if not u or u in seen:
                continue
            seen.add(u)
            if not has_archived_html(u):
                continue
            sample.append({"url": u, "page_type": f.get("page_type"), "vertical": f.get("vertical")})
            if len(sample) >= 8:
                break

    return targets, sample[:8], access_error


async def _persist_catalogue(item: Dict[str, Any], *, model: Optional[str], cwd: Optional[str] = None) -> Dict[str, Any]:
    """Catalogue one URL with the (possibly just-healed) extractor and validate it.

    Extraction runs in a fresh subprocess so it uses the edited extractor — the
    live backend's imported module is intentionally NOT reloaded on agent edits.
    `cwd` points the subprocess at the campaign's isolated copy so persistence
    reflects the campaign's final code (before it's merged back). The resulting
    cards are written to a real ContentBetaRun row (so it shows up in the
    workspace), then dual-validated in-process (validators don't depend on the
    extractor module).
    """
    from app.core.config import settings  # noqa: PLC0415
    from app.api.routes_content_beta import (  # noqa: PLC0415
        _deduped_card_count, _run_dual_validation_background,
    )
    from app.models.db import get_session  # noqa: PLC0415
    from app.models.tables import ContentBetaRun  # noqa: PLC0415

    url = item["url"]
    pt, vert = item.get("page_type"), item.get("vertical")

    # 1. Insert a pending run row up front so it's visible immediately.
    with get_session() as s:
        run = ContentBetaRun(
            url=url,
            model_name=model or settings.openai_model,
            contexts_sent=0,
            cards_returned=0,
            cards=[],
            debug={"status": "pending", "source": "section_auto_heal"},
        )
        s.add(run)
        s.commit()
        s.refresh(run)
        run_id = run.id

    # 2. Extract in a fresh subprocess (picks up the healed code).
    results = await run_extractions([item], model=model, cwd=cwd)
    r = results.get(url, {})
    if not r.get("ok"):
        err = r.get("error", "extraction failed")
        with get_session() as s:
            row = s.get(ContentBetaRun, run_id)
            if row is not None:
                d = dict(row.debug or {})
                d.update({"status": "failed", "error": err})
                row.debug = d
                s.commit()
        return {"url": url, "run_id": run_id, "ok": False, "error": err, "verdict": None, "cards": 0}

    cards = r.get("cards", []) or []
    debug = dict(r.get("debug", {}) or {})
    debug["status"] = "complete" if cards else "no_data"
    debug["cards_returned_raw"] = len(cards)
    debug["source"] = "section_auto_heal"
    with get_session() as s:
        row = s.get(ContentBetaRun, run_id)
        if row is not None:
            row.cards = cards
            row.cards_returned = _deduped_card_count(cards)
            row.contexts_sent = debug.get("contexts_sent", 0)
            row.debug = debug
            s.commit()

    # 3. Dual-validate (screenshot + HTML) so the workspace shows a real verdict.
    verdict = None
    if cards:
        try:
            await _run_dual_validation_background(run_id, model, pt, vert)
            with get_session() as s:
                row = s.get(ContentBetaRun, run_id)
                verdict = (row.validation or {}).get("verdict") if row is not None else None
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[improve] persist validation failed for {url}: {e}")

    return {"url": url, "run_id": run_id, "ok": True, "cards": len(cards), "verdict": verdict}


async def _run_section_campaign(job_id: str) -> None:
    job = _JOBS[job_id]
    job["status"] = "running"
    p = job["params"]
    region = p.get("region", "us")
    vertical = p.get("vertical")
    page_type = p.get("page_type")
    target_count = int(p.get("target_count", 10))
    only_status: Optional[str] = p.get("only_status")
    # See _run_campaign: `model` = extraction (OpenAI) model, `agent_model` =
    # Claude model for the FixAgent. Kept separate so the SDK never gets gpt-*.
    model: Optional[str] = p.get("model")
    agent_model: Optional[str] = p.get("agent_model")
    max_rounds = int(p.get("max_rounds", 3))

    try:
        # Phase 1: select
        job["phase"] = "select"
        targets, sample_items, s3_access_error = _select_section(
            region=region, vertical=vertical, page_type=page_type,
            target_count=target_count, only_status=only_status,
        )
        p["targets"] = targets
        p["sample_items"] = sample_items
        _emit(job, "section_selected", {
            "n_targets": len(targets), "n_sample": len(sample_items),
            "targets": [t["url"] for t in targets],
        })
        if not targets:
            if s3_access_error:
                # Couldn't even read the archive — almost always expired AWS
                # credentials. Surface that explicitly rather than implying the
                # section has no archived pages.
                note = ("Couldn't read the S3 HTML archive (access/credential "
                        "error — your temporary AWS credentials have likely "
                        "expired). Refresh AWS creds and restart the backend, "
                        "then retry auto-heal.")
                job["error"] = "S3 access error (likely expired AWS credentials)"
            elif only_status == "needs_fix":
                note = ("No validated-with-issues pages in this section have "
                        "archived HTML to heal. Either nothing is flagged "
                        "needs-fix, or the flagged pages have no S3 archive yet "
                        "(re-catalogue them first).")
            elif only_status:
                note = (f"No '{only_status}' pages in this section have archived "
                        "HTML to heal offline.")
            else:
                note = ("No pages in this section have archived HTML in S3, so "
                        "none can be healed offline. Run extraction on these "
                        "pages first (which archives their HTML), then retry.")
            job["result"] = {"kind": "section", "n_targets": 0, "n_fixed": 0,
                             "n_catalogued": 0, "n_clean": 0, "clean_urls": [],
                             "edited_files": [], "total_cost_usd": 0.0, "note": note,
                             "s3_access_error": s3_access_error}
            logger.warning(f"[improve] section campaign {job_id}: {note}")
            _emit(job, "campaign_done", {"n_targets": 0, "note": note})
            job["phase"] = "done"
            job["status"] = "error" if s3_access_error else "done"
            return

        golden_by_url = {f["url"]: (f.get("expected_cards") or []) for f in list_fixtures() if f.get("url")}
        sample_urls = {s["url"] for s in sample_items}
        goldens = {u: c for u, c in golden_by_url.items() if u in sample_urls}

        # Isolated workspace for this campaign: the agent edits ITS OWN copy of
        # the extractor and the extraction subprocess runs against that copy, so
        # this campaign can run concurrently with others (e.g. a different
        # vertical) without their edits colliding. One shared FixAgent across all
        # targets keeps context instead of cold-starting per URL. Edits are
        # merged back into the live tree at the very end.
        fs = workspace_iso.create(job_id)
        gr = Guardrails(fs.repo_root)
        cwd = str(fs.backend)

        def agent_emit(kind: str, payload: dict) -> None:
            _emit(job, f"agent.{kind}", payload)

        # Durable, per-section memory: prime the agent with lessons from previous
        # heal runs on this exact section so a fresh session doesn't re-derive
        # them. Injected once (the campaign's single agent session retains it for
        # later targets); rewritten at the end of the heal phase.
        prior_memory = section_memory.read_for_prompt(region, page_type, vertical)

        try:
            async with FixAgent(gr=gr, model=agent_model, on_event=agent_emit) as agent:
                # Phase 2: heal — improve the extractor across the targets (cumulative).
                job["phase"] = "heal"
                for idx, target in enumerate(targets):
                    if job.get("stop_requested"):
                        break
                    await _improve_target(
                        job, target, agent=agent, gr=gr, cwd=cwd,
                        sample_items=sample_items, goldens=goldens,
                        model=model, max_rounds=max_rounds,
                        section_memory_text=prior_memory if idx == 0 else None,
                    )

                # Have the agent curate this section's memory for next time. Snapshot
                # + restore the editable files around it so this think-and-write step
                # can't slip unvalidated code edits into the merge.
                if not job.get("stop_requested") and job["targets"]:
                    await _update_section_memory(
                        job, agent=agent, gr=gr, region=region,
                        page_type=page_type, vertical=vertical, current=section_memory.read(region, page_type, vertical),
                    )

            # Phase 3: persist — catalogue + validate every target with the final
            # code (still the campaign's isolated copy, before merge-back).
            job["phase"] = "persist"
            for target in targets:
                if job.get("stop_requested"):
                    break
                _emit(job, "persist_start", {"url": target["url"]})
                rec = await _persist_catalogue(target, model=model, cwd=cwd)
                job["persist"].append(rec)
                _emit(job, "persist_done", rec)

            # Merge this campaign's accepted edits into the live working tree.
            merge = await workspace_iso.merge_back(fs)
        finally:
            workspace_iso.destroy(fs)

        healed = [t for t in job["targets"] if t["status"] == "fixed"]
        persisted_ok = [r for r in job["persist"] if r.get("ok")]
        clean = [r for r in job["persist"] if r.get("verdict") == "pass"]
        if merge["conflicts"]:
            _emit(job, "merge_conflict", {"files": merge["conflicts"]})
        job["result"] = {
            "kind": "section",
            "section": f"{vertical or '—'} / {page_type or '—'}",
            "n_targets": len(targets),
            "n_fixed": len(healed),
            "n_catalogued": len(persisted_ok),
            "n_clean": len(clean),
            "clean_urls": [r["url"] for r in clean],
            "edited_files": merge["merged"],
            "merge_conflicts": merge["conflicts"],
            "total_cost_usd": round(sum(t.get("cost_usd") or 0.0 for t in job["targets"]), 4),
        }
        job["phase"] = "done"
        job["status"] = "stopped" if job.get("stop_requested") else "done"
    except Exception as e:  # noqa: BLE001
        logger.exception(f"[improve] section campaign {job_id} crashed")
        job["status"] = "error"
        job["error"] = f"{type(e).__name__}: {e}"
        _emit(job, "campaign_error", {"error": job["error"]})


def start_section_campaign(
    *,
    region: str = "us",
    vertical: Optional[str],
    page_type: Optional[str],
    target_count: int = 10,
    model: Optional[str] = None,
    agent_model: Optional[str] = None,
    max_rounds: int = 3,
    only_status: Optional[str] = None,
) -> str:
    """Create a job that auto-selects a section's pages, heals, then catalogues.

    `model` is the extraction (OpenAI) model; `agent_model` is the Claude model
    the FixAgent reasons with (default None → SDK default). `only_status`
    restricts the target pool to one workspace status (e.g. "needs_fix" to only
    heal validated-with-issues pages).
    """
    job_id = _new_job({
        "kind": "section",
        "region": region,
        "vertical": vertical,
        "page_type": page_type,
        "target_count": target_count,
        "model": model,
        "agent_model": agent_model,
        "max_rounds": max_rounds,
        "only_status": only_status,
    })
    asyncio.create_task(_run_section_campaign(job_id))
    return job_id
