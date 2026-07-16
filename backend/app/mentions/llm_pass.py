"""LLM sweep (pass C) — find mentions the lexicon missed AND audit every one it found.

Two jobs in one call (the segments are in the prompt anyway):
  A) additive:  report brand/product mentions absent from the already-found list
  B) auditing:  every lexicon-only mention (not anchor-reinforced) is a numbered
                CANDIDATE the model must return a keep/reject verdict for. A
                checklist — not opportunistic flagging — because the previous
                "flag what you notice" design let unflagged instances of the
                same false positive survive ('Match' vetoed in 3 segments,
                kept in a 4th; multi-token 'The Standard' was unvetoable).
                Anchor-reinforced mentions (match_method == "link") are hard
                deterministic evidence and are never sent for audit.

The model only ever returns NAMES + the exact surface string; offsets, links
and catalogue linking are computed server-side (same doctrine as extract_beta:
never trust the LLM with anything derivable deterministically).
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Dict, List, Tuple

from app.core.config import settings

logger = logging.getLogger(__name__)

_SYSTEM_PROMPT = (
    "You are a precise brand/product mention detector for a consumer-finance "
    "content catalogue. You receive numbered editorial text segments from ONE "
    "web page. Some segments include a list of mentions already found by a "
    "deterministic matcher, shown as 'surface' = claimed brand [kind].\n\n"
    "You have TWO jobs:\n\n"
    "JOB A — find what's missing. Report every mention of a specific BRAND (a "
    "named company from ANY industry — bank, insurer, lender, card issuer, "
    "airline, hotel chain, retailer, fintech, tech company...) or a specific "
    "named PRODUCT (a specific card, plan, policy, account or loyalty/rewards "
    "program, e.g. 'Chase Sapphire Preferred') that is NOT in the "
    "already-found list for that segment. Put these in `mentions`. Named "
    "loyalty programs count: 'Marriott Bonvoy points' contains a product "
    "mention (surface 'Marriott Bonvoy', name='Marriott Bonvoy', "
    "brand_name='Marriott'); same pattern for Hilton Honors, World of Hyatt, "
    "Membership Rewards, Ultimate Rewards. Co-branded cards ('United Explorer "
    "Card') are products of the named partner brand unless the issuer is "
    "stated in the text. Airlines/hotels named as transfer partners, "
    "redemption options or reward categories are still brand mentions — "
    "topical relevance is not your call in job A either. But ONLY named "
    "entities: never report generic descriptors ('airline and hotel travel "
    "partners', 'domestic airline partner', 'major hotel chains'). When the "
    "already-found list has the BRAND but the text names a more specific "
    "PRODUCT of that brand ('Chase' found, text says 'Chase Travel'), report "
    "the product — a brand entry never covers its products.\n\n"
    "JOB B — audit the CANDIDATES. After the segments you get a numbered list "
    "of candidate mentions, each with its claimed brand and surrounding "
    "context. The ONLY question you are answering: does the surface text "
    "refer to the same real-world company/product as the claim? Return a "
    "verdict for EVERY candidate index, in order:\n"
    "- verdict 'reject' ONLY when the text is a different sense or entity: a "
    "word-collision name used as plain English ('open to the public', 'the "
    "standard way', 'next up'), part of a different proper name ('Cashback "
    "Match' is a Discover feature, not the dating brand Match), or a "
    "different company that shares the name. Give a short reason.\n"
    "- verdict 'keep' otherwise — including when the [kind] tag looks off "
    "(the text says the BRAND but the tag says [product], or vice versa: "
    "kind tags come from a catalogue and are often imprecise; same entity = "
    "keep), and including non-finance brands mentioned incidentally (Disney, "
    "Amazon as a cashback category is still a real brand mention — topical "
    "relevance is not your call). When genuinely unsure, keep.\n"
    "Every candidate index MUST appear exactly once in `audit`.\n\n"
    "Rules:\n"
    "1. surface_text must be copied VERBATIM from the segment text (exact "
    "substring, same casing/punctuation) — it is used to locate the mention.\n"
    "2. Do NOT report generic category terms ('pet insurance', 'travel credit "
    "cards', 'a 401(k)'), people's names, or the publisher (Forbes / Forbes "
    "Advisor).\n"
    "3. Report each distinct occurrence, and treat every segment "
    "independently: a brand you already reported in one segment MUST be "
    "reported again in every other segment where it appears (unless it is in "
    "that segment's already-found list). Same brand twice in ONE segment = "
    "two entries only if the surface strings are genuinely separate.\n"
    "4. name = the clean canonical name; for kind=product also give the owning "
    "brand in brand_name. Strip ®/™ and stock tickers from names.\n"
    "5. If nothing is missing, return an empty `mentions` list."
)

_SCHEMA = {
    "type": "object",
    "properties": {
        "mentions": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "seg_idx": {"type": "integer"},
                    "surface_text": {"type": "string"},
                    "kind": {"type": "string", "enum": ["brand", "product"]},
                    "name": {"type": "string"},
                    "brand_name": {"type": "string"},
                },
                "required": ["seg_idx", "surface_text", "kind", "name", "brand_name"],
                "additionalProperties": False,
            },
        },
        "audit": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "idx": {"type": "integer"},
                    "verdict": {"type": "string", "enum": ["keep", "reject"]},
                    "reason": {"type": "string"},
                },
                "required": ["idx", "verdict", "reason"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["mentions", "audit"],
    "additionalProperties": False,
}

_MAX_INPUT_CHARS = 60_000


async def llm_sweep(
    url: str,
    segments: List[Dict[str, Any]],
    known: List[Dict[str, Any]],
    model_override: str | None = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Returns (extra_mentions, rejected).

    extra_mentions: raw dicts (seg_idx, surface_text, kind, name, brand_name)
    rejected:       dicts {"mention": <same object from `known`>, "reason": str}
                    for every candidate the model rejected — the caller removes
                    them by identity. Only lexicon-method mentions are sent as
                    candidates; anchor-reinforced ones are never audited.
    """
    if not settings.openai_api_key:
        logger.warning("[mentions] OPENAI_API_KEY not set — skipping LLM sweep")
        return [], []
    if not segments:
        return [], []

    from openai import AsyncOpenAI  # noqa: PLC0415

    # Numbered segments, capped. Known mentions grouped per segment WITH the
    # claimed brand, so the model can both avoid repeats (job A) and audit the
    # claims (job B).
    known_by_seg: Dict[int, List[str]] = {}
    for m in known:
        claim = f"'{m.get('surface_text') or ''}' = {m.get('brand_name') or '?'} [{m.get('kind') or 'brand'}]"
        known_by_seg.setdefault(m.get("seg_idx", -1), []).append(claim)

    lines: List[str] = []
    total = 0
    for seg in segments:
        entry = f"[{seg['seg_idx']}] {seg['text']}"
        kn = known_by_seg.get(seg["seg_idx"])
        if kn:
            entry += f"\n    (already found: {'; '.join(sorted(set(kn)))})"
        total += len(entry)
        if total > _MAX_INPUT_CHARS:
            logger.warning(f"[mentions] LLM input capped at {_MAX_INPUT_CHARS} chars | url={url}")
            break
        lines.append(entry)

    # Audit candidates: every lexicon-only mention, in a stable order the
    # verdict indices map back to.
    candidates = sorted(
        (m for m in known if m.get("match_method") == "lexicon"),
        key=lambda m: (m.get("seg_idx", 0), m.get("char_start", 0)),
    )
    cand_lines = [
        f"#{i} [seg {m.get('seg_idx')}] '{m.get('surface_text')}' = "
        f"{m.get('brand_name') or '?'} [{m.get('kind') or 'brand'}] | context: "
        f"\"{(m.get('snippet') or '')[:260]}\""
        for i, m in enumerate(candidates)
    ]

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=120.0)
    model_name = model_override or settings.openai_model

    resp = await asyncio.wait_for(
        client.responses.create(
            model=model_name,
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": _SYSTEM_PROMPT}]},
                {
                    "role": "user",
                    "content": [
                        {"type": "input_text", "text": f"Page URL: {url}"},
                        {"type": "input_text", "text": "Segments:\n" + "\n".join(lines)},
                        {
                            "type": "input_text",
                            "text": "Candidates to audit (verdict required for every index):\n"
                            + ("\n".join(cand_lines) if cand_lines else "(none)"),
                        },
                    ],
                },
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": "editorial_mentions",
                    "schema": _SCHEMA,
                    "strict": True,
                }
            },
        ),
        timeout=150.0,
    )

    try:
        data = json.loads(resp.output_text)
        out = data.get("mentions", [])
        rejected: List[Dict[str, Any]] = []
        verdicts = 0
        for a in data.get("audit", []):
            idx = a.get("idx")
            if not isinstance(idx, int) or not (0 <= idx < len(candidates)):
                continue
            verdicts += 1
            if a.get("verdict") == "reject":
                rejected.append({"mention": candidates[idx], "reason": a.get("reason") or ""})
        if verdicts < len(candidates):
            # missing verdicts default to keep (fail-open), but flag it
            logger.warning(
                f"[mentions] LLM audit incomplete: {verdicts}/{len(candidates)} verdicts | url={url}"
            )
        logger.info(
            f"[mentions] LLM sweep: {len(out)} extra, {len(rejected)}/{len(candidates)} candidates rejected | url={url}"
        )
        return out, rejected
    except Exception as e:  # noqa: BLE001
        logger.error(f"[mentions] Failed to parse LLM sweep output: {e}")
        return [], []
