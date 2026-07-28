"""LLM mention finder — the single source of truth for editorial brand/product
mentions.

The model reads scrapy-extracted editorial segments for ONE page and returns
every brand/product named in them. There is no lexicon and no keep/reject
audit: the LLM IS the detector.

WHY (see memory.md 2026-07-28): the old three-pass design (lexicon alias match
-> link reinforcement -> LLM sweep that only "topped up" and audited) let the
deterministic layer silently sabotage the model. A catalogue stub aliased just
"State Farm" got pre-tagged [product], the sweep saw "already found" and stayed
quiet, and the full "State Farm(R) Business Cash Rewards Visa Signature(R) Card"
was never emitted. Collapsing to LLM-only removes that whole class of
"layer-A suppressed layer-C" bug.

Offsets, links and catalogue linking are still computed server-side — never
trust the LLM with anything derivable deterministically. Long pages are split
into chunks under _MAX_INPUT_CHARS and run in parallel, so recall never depends
on a single-call input cap.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Dict, List

from app.core.config import settings

logger = logging.getLogger(__name__)

_SYSTEM_PROMPT = (
    "You are a precise brand/product mention detector for a consumer-finance "
    "content catalogue. You receive numbered editorial text segments from ONE "
    "web page. Report EVERY mention of a specific BRAND or specific named "
    "PRODUCT that appears in the segments.\n\n"
    "BRAND = a named company from ANY industry (bank, insurer, lender, card "
    "issuer, airline, hotel chain, retailer, fintech, tech company...). "
    "PRODUCT = a specific named card, plan, policy, account or loyalty/rewards "
    "program (e.g. 'Chase Sapphire Preferred', 'State Farm Business Cash "
    "Rewards Visa Signature Card').\n\n"
    "Rules:\n"
    "1. surface_text = copied VERBATIM from the segment text (exact substring, "
    "same casing/punctuation, INCLUDING any (R)/(TM) printed mid-name) — it is "
    "used to locate and highlight the mention on the page. name = the clean "
    "canonical name with (R)/(TM) and stock tickers stripped; for kind=product "
    "also give the owning company in brand_name.\n"
    "2. Prefer the LONGEST specific name present at a spot: if the text says "
    "'State Farm(R) Business Cash Rewards Visa Signature(R) Card', report that "
    "whole product — NOT the bare brand 'State Farm'. Only report a bare brand "
    "when no longer product name wraps it there.\n"
    "3. Report each distinct occurrence, treating every segment independently: "
    "the same brand in three segments = three entries. The same brand twice in "
    "ONE segment = two entries only if the surfaces are genuinely separate "
    "spans.\n"
    "4. Named loyalty programs count: 'Marriott Bonvoy points' -> product "
    "'Marriott Bonvoy' (brand_name 'Marriott'); same for Hilton Honors, World "
    "of Hyatt, Membership Rewards, Ultimate Rewards. Co-branded cards ('United "
    "Explorer Card') are products of the named partner brand unless the issuer "
    "is stated in the text. Airlines/hotels named as transfer partners or "
    "reward categories are still brand mentions — topical relevance is not your "
    "call.\n"
    "5. Do NOT report: generic category terms ('travel credit cards', 'pet "
    "insurance', 'a 401(k)'), generic descriptors ('major hotel chains', "
    "'domestic airline partner'), people's names, or the publisher (Forbes / "
    "Forbes Advisor). A word that merely COLLIDES with a brand but is used in "
    "plain English is NOT a mention ('the standard way', 'open to the public', "
    "'budget' meaning cheap, 'Budget Travel' as an author's topic) — only "
    "report it when it clearly names the company or product.\n"
    "6. If nothing qualifies in the given segments, return an empty list."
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
    },
    "required": ["mentions"],
    "additionalProperties": False,
}

# Per-call input budget. Not a model limit (gpt-4.1 holds ~1M tokens); a
# cost/latency guard. Pages over this are split into multiple parallel calls so
# recall is never silently truncated.
_MAX_INPUT_CHARS = 40_000


def _chunk(segments: List[Dict[str, Any]]) -> List[List[str]]:
    """Group numbered segment lines into chunks under _MAX_INPUT_CHARS. Each
    segment lands in exactly one chunk, so seg_idx stays globally unique and
    results merge without cross-chunk duplication."""
    chunks: List[List[str]] = []
    cur: List[str] = []
    cur_len = 0
    for seg in segments:
        entry = f"[{seg['seg_idx']}] {seg['text']}"
        if cur and cur_len + len(entry) > _MAX_INPUT_CHARS:
            chunks.append(cur)
            cur, cur_len = [], 0
        cur.append(entry)
        cur_len += len(entry)
    if cur:
        chunks.append(cur)
    return chunks


async def llm_find_mentions(
    url: str,
    segments: List[Dict[str, Any]],
    model_override: str | None = None,
) -> List[Dict[str, Any]]:
    """Return raw LLM mentions [{seg_idx, surface_text, kind, name, brand_name}].

    Raises on transport/timeout/parse failure — the caller records it as an
    llm_error and marks the run failed rather than persisting a partial result
    as complete (no silent degradation)."""
    if not settings.openai_api_key:
        logger.warning("[mentions] OPENAI_API_KEY not set — skipping LLM find")
        return []
    if not segments:
        return []

    from openai import AsyncOpenAI  # noqa: PLC0415

    chunks = _chunk(segments)
    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=120.0)
    model_name = model_override or settings.openai_model

    async def _run(lines: List[str]) -> List[Dict[str, Any]]:
        resp = await asyncio.wait_for(
            client.responses.create(
                model=model_name,
                temperature=0,
                input=[
                    {"role": "system", "content": [{"type": "input_text", "text": _SYSTEM_PROMPT}]},
                    {
                        "role": "user",
                        "content": [
                            {"type": "input_text", "text": f"Page URL: {url}"},
                            {"type": "input_text", "text": "Segments:\n" + "\n".join(lines)},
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
        return json.loads(resp.output_text).get("mentions", [])

    results = await asyncio.gather(*(_run(c) for c in chunks))
    out = [m for r in results for m in r]
    logger.info(
        f"[mentions] LLM find: {len(out)} mentions across {len(chunks)} chunk(s) | url={url}"
    )
    return out
