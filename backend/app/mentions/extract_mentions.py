"""Orchestrator: URL → editorial segments → brand/product mentions.

Pipeline (see CLAUDE.md / memory.md 2026-07-09):
  1. fetch_html            our S3-first fetch (shared with the catalogue engines)
  2. scrapy_local          Scrapy organic engine → structured_content blocks
  3. blocks.flatten_blocks → matchable segments (offsets, links, containers)
  4. pass A: lexicon       deterministic alias match vs products/page_brands
  5. pass B: links         every anchor captured; attached to overlapping mentions
  6. pass C: llm_sweep     optional; finds what A missed + audits EVERY lexicon-only
                           mention with a required keep/reject verdict (checklist,
                           not opportunistic flagging); server locates offsets
Every mention records match_method so we can measure how much C adds — that
data decides whether the LLM becomes a sampler at 15k-page scale.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from app.crawler.scrape import fetch_html
from app.mentions.blocks import extract_accordion_blocks, extract_fallback_blocks, flatten_blocks
from app.mentions.lexicon import (
    PUBLISHER_BRANDS,
    blocked_phrase_at,
    expansion_candidates,
    learn_blocked_phrases,
    learn_brands,
    load_lexicon,
)
from app.mentions.llm_pass import llm_sweep
from app.mentions.scrapy_local import extract_structured_content

logger = logging.getLogger(__name__)


def _link_type(url: str) -> str:
    if not url or url.startswith("#") or url.startswith("/"):
        return "internal"
    try:
        host = (urlparse(url).netloc or "").lower()
    except Exception:  # noqa: BLE001
        return "internal"
    if not host or host.endswith("forbes.com"):
        return "internal"
    return "external"


def _overlaps(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    return a_start < b_end and b_start < a_end


def _attach_links(mention: Dict[str, Any], seg: Dict[str, Any]) -> None:
    """If the mention span overlaps an anchor in its segment, record the link."""
    for link in seg.get("links") or []:
        if _overlaps(mention["char_start"], mention["char_end"], link["start"], link["end"]):
            mention["link_url"] = link["url"]
            mention["link_type"] = _link_type(link["url"])
            mention["link_text"] = link["text"]
            if mention["match_method"] == "lexicon":
                mention["match_method"] = "link"  # lexicon hit reinforced by an anchor
            return


def _locate_surface(text: str, surface: str, blocked: Optional[set]) -> int:
    """Find `surface` in `text`, skipping positions inside a blocked longer
    proper noun ("United" inside "United States"). Case-sensitive first, then
    case-insensitive; -1 if no acceptable position exists."""
    for haystack, needle in ((text, surface), (text.lower(), surface.lower())):
        pos = haystack.find(needle)
        while pos >= 0:
            if not blocked_phrase_at(text, pos, pos + len(surface), blocked):
                return pos
            pos = haystack.find(needle, pos + 1)
    return -1


def _snippet(text: str, start: int, end: int, radius: int = 120) -> str:
    a = max(0, start - radius)
    b = min(len(text), end + radius)
    prefix = "…" if a > 0 else ""
    suffix = "…" if b < len(text) else ""
    return f"{prefix}{text[a:b]}{suffix}"


async def extract_mentions(
    url: str,
    *,
    use_llm: bool = True,
    force_live: bool = False,
    model_override: Optional[str] = None,
    session=None,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    meta: Dict[str, Any] = {}

    status_code, html, resolved_url = await fetch_html(url, render_js=True, force_live=force_live, meta=meta)
    source = "s3" if meta.get("archive_status") == "hit" else "scrapingbee"
    if status_code >= 400 or not html or len(html) < 1000:
        return {
            "url": url,
            "status": "failed",
            "source": source,
            "error": f"fetch failed (http {status_code}, {len(html or '')} bytes)",
            "segments": [],
            "mentions": [],
            "debug": {"fetch_status": status_code, "archive_status": meta.get("archive_status")},
            "duration_ms": int((time.perf_counter() - t0) * 1000),
        }

    blocks = await extract_structured_content(html)
    # The engine skips standalone .accordion-item sections — supplement them.
    accordion_blocks = extract_accordion_blocks(html, blocks)
    # Generic fallback for templates the engine can't parse (best-listing-v2
    # card widgets, swiper cards, div tables, and the prose between them).
    fallback_blocks = extract_fallback_blocks(html, blocks + accordion_blocks)
    segments, flatten_debug = flatten_blocks(blocks + accordion_blocks + fallback_blocks)
    flatten_debug["accordion_blocks_added"] = len(accordion_blocks)
    flatten_debug["fallback_blocks_added"] = len(fallback_blocks)

    # ── pass A: lexicon ──
    lex = load_lexicon(session)
    mentions: List[Dict[str, Any]] = []
    for seg in segments:
        for m in lex.find_mentions(seg["text"]):
            m["seg_idx"] = seg["seg_idx"]
            m["block_type"] = seg["block_type"]
            m["container_type"] = seg["container_type"]
            m["container_title"] = seg["container_title"]
            m["heading_context"] = seg["heading_context"]
            m["snippet"] = _snippet(seg["text"], m["char_start"], m["char_end"])
            _attach_links(m, seg)  # pass B attachment
            mentions.append(m)
    n_lexicon = len(mentions)

    # ── pass B: link inventory (for stats; anchors also attached above) ──
    all_links = [l for seg in segments for l in (seg.get("links") or [])]
    n_external = sum(1 for l in all_links if _link_type(l["url"]) == "external")

    # ── pass C: LLM sweep (additive + false-positive veto) ──
    n_llm = 0
    n_rejected = 0
    rejected_log: List[Dict[str, Any]] = []
    blocked_learned: List[str] = []
    llm_error: Optional[str] = None
    if use_llm:
        try:
            raw, rejected = await llm_sweep(url, segments, mentions, model_override=model_override)
        except Exception as e:  # noqa: BLE001
            logger.error(f"[mentions] LLM sweep failed | url={url} err={e}")
            raw, rejected, llm_error = [], [], str(e)
        seg_by_idx = {s["seg_idx"]: s for s in segments}

        # Honour audit rejections. Every lexicon-only mention was sent as a
        # numbered candidate and came back with an explicit keep/reject
        # verdict, so removal is by object identity — no surface/segment
        # re-matching. Anchor-reinforced mentions (match_method == "link")
        # were never candidates; they are deterministic hard evidence.
        new_blocked: List[tuple] = []
        for r in rejected:
            m = r["mention"]
            if m not in mentions:
                continue
            mentions.remove(m)
            n_rejected += 1
            if len(rejected_log) < 25:
                rejected_log.append({
                    "seg_idx": m["seg_idx"],
                    "surface_text": m.get("surface_text"),
                    "brand_name": m.get("brand_name"),
                    "reason": r.get("reason"),
                })
            # Teach the deterministic layers what the audit just decided: if
            # the rejected surface sits inside a longer proper noun ("United"
            # in "United States"), persist that phrase so the lexicon,
            # anchoring, marking AND counting all skip the collision on every
            # future occurrence/run — the LLM's verdict must not die with
            # this one mention row. Minimal (one-token) expansions only, to
            # keep the blast radius of a bad verdict small.
            rseg = seg_by_idx.get(m.get("seg_idx"))
            if rseg is not None and m.get("char_start") is not None:
                for phrase in expansion_candidates(
                    rseg["text"], m["char_start"], m["char_end"], max_tokens=1
                ):
                    new_blocked.append((phrase, m.get("surface_text") or ""))
        if new_blocked and session is not None:
            try:
                blocked_learned = learn_blocked_phrases(session, new_blocked, url)
                lex.blocked_phrases |= set(blocked_learned)  # apply to THIS run too
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[mentions] learn_blocked_phrases failed | url={url} err={e}")
        for r in raw:
            seg = seg_by_idx.get(r.get("seg_idx"))
            if seg is None:
                continue
            surface = (r.get("surface_text") or "").strip()
            if not surface:
                continue
            names = {(r.get("brand_name") or "").strip().lower(), (r.get("name") or "").strip().lower()}
            if names & PUBLISHER_BRANDS:
                continue  # the prompt bans the publisher, but don't trust it
            # A real company/product name has at least one capital letter; an
            # all-lowercase name OR brand is a generic descriptor the prompt
            # failed to suppress ("airline and hotel travel partners",
            # brand_name="various") — same doctrine as the lexicon case guard.
            if any(
                v and not any(c.isupper() for c in v)
                for v in ((r.get("name") or "").strip(), (r.get("brand_name") or "").strip())
            ):
                continue
            if not (r.get("name") or r.get("brand_name")):
                continue
            pos = _locate_surface(seg["text"], surface, lex.blocked_phrases)
            if pos < 0:
                continue  # model paraphrased (or only blocked positions) — drop
            start, end = pos, pos + len(surface)
            overlapping = [
                m for m in mentions
                if m["seg_idx"] == seg["seg_idx"] and _overlaps(start, end, m["char_start"], m["char_end"])
            ]
            carried_brand_id = None
            if overlapping:
                # If the LLM span strictly CONTAINS every overlapping deterministic
                # mention, it's a more specific find — e.g. lexicon matched brand
                # "Chase" inside "Chase Travel", a product that isn't in the
                # catalogue. Replace the shorter mention(s) instead of dropping
                # the LLM one; carry the brand_id across when the brand matches.
                contains_all = all(
                    start <= m["char_start"] and end >= m["char_end"]
                    and (end - start) > (m["char_end"] - m["char_start"])
                    for m in overlapping
                )
                if not contains_all:
                    continue  # already found deterministically (equal/longer span)
                llm_brand = ((r.get("brand_name") or r.get("name")) or "").strip().lower()
                for m in overlapping:
                    if (m.get("brand_name") or "").strip().lower() == llm_brand:
                        carried_brand_id = carried_brand_id or m.get("brand_id")
                    mentions.remove(m)
            kind = r.get("kind") or "brand"
            m = {
                "kind": kind,
                "brand_name": r.get("brand_name") or r.get("name"),
                "product_name": r.get("name") if kind == "product" else None,
                "item_id": None,
                "brand_id": carried_brand_id,
                "surface_text": seg["text"][start:end],
                "char_start": start,
                "char_end": end,
                "match_method": "llm",
                "confidence": "medium",
                "seg_idx": seg["seg_idx"],
                "block_type": seg["block_type"],
                "container_type": seg["container_type"],
                "container_title": seg["container_title"],
                "heading_context": seg["heading_context"],
                "snippet": _snippet(seg["text"], start, end),
            }
            _attach_links(m, seg)
            mentions.append(m)
            n_llm += 1

    # Self-growing dictionary: persist LLM-found brands the lexicon didn't
    # know so future runs match them deterministically (no recall variance).
    # Learned brands never suppress products — the containment-replacement
    # above swaps a lexicon brand hit for any strictly-containing LLM product
    # surface, and JOB B audits every lexicon-only mention per page.
    brands_learned: List[str] = []
    if use_llm and session is not None:
        llm_brand_names = sorted({
            (m.get("brand_name") or "").strip()
            for m in mentions
            if m.get("match_method") == "llm" and (m.get("brand_name") or "").strip()
        })
        if llm_brand_names:
            try:
                brands_learned = learn_brands(session, llm_brand_names, url, lex)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[mentions] learn_brands failed | url={url} err={e}")

    mentions.sort(key=lambda m: (m["seg_idx"], m["char_start"]))

    # Occurrence counts: how many times each brand/product ACTUALLY appears on
    # the page (same surface re-matching as the highlight view, twin
    # mobile/desktop renders counted once). This is the number the UI shows —
    # mention rows above are the catalogued contexts/evidence, and passes A+C
    # don't enumerate every repeat of a surface across the document.
    occurrences: Optional[Dict[str, Any]] = None
    try:
        from app.mentions.highlight import count_occurrences  # noqa: PLC0415

        occurrences = count_occurrences(html, mentions, blocked_phrases=lex.blocked_phrases)
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[mentions] occurrence count failed | url={url} err={e}")

    debug = {
        **flatten_debug,
        "fetch_status": status_code,
        "archive_status": meta.get("archive_status"),
        "resolved_url": resolved_url,
        "html_bytes": len(html),
        "mentions_lexicon": n_lexicon,
        "mentions_llm": n_llm,
        "mentions_rejected": n_rejected,
        "links_total": len(all_links),
        "links_external": n_external,
        "llm_used": use_llm,
    }
    if occurrences is not None:
        debug["occurrences"] = occurrences
    if brands_learned:
        debug["brands_learned"] = brands_learned
    if blocked_learned:
        debug["blocked_phrases_learned"] = blocked_learned
    if llm_error:
        debug["llm_error"] = llm_error
    if rejected_log:
        debug["llm_rejected"] = rejected_log

    return {
        "url": url,
        "status": "complete",
        "source": source,
        "segments": segments,
        "mentions": mentions,
        "debug": debug,
        "duration_ms": int((time.perf_counter() - t0) * 1000),
    }
