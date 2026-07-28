"""Orchestrator: URL → editorial segments → brand/product mentions.

Pipeline (LLM-only since 2026-07-28 — see memory.md):
  1. fetch_html            our S3-first fetch (shared with the catalogue engines)
  2. scrapy_local          Scrapy organic engine → structured_content blocks
  3. blocks.flatten_blocks → editorial segments (offsets, links, containers);
                             chrome/nav/footer/author-bio already excluded here
  4. llm_find_mentions     the SOLE detector: reads the segments, returns every
                           brand/product; server then locates offsets, resolves
                           overlaps (keep the longest span) and attaches links

The old lexicon/link/audit passes were retired: a deterministic pre-tag on a
catalogue stub silently suppressed the model and dropped full product names.
Catalogue linkage (brand_id/item_id) is now a SEPARATE post-resolver concern —
mentions store the LLM's clean name with ids left null.
"""
from __future__ import annotations

import logging
import re
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from app.crawler.scrape import fetch_html
from app.mentions.blocks import extract_accordion_blocks, extract_fallback_blocks, flatten_blocks
from app.mentions.lexicon import (
    PUBLISHER_BRANDS,
    blocked_phrase_at,
    mark_tolerant_pattern,
)
from app.mentions.llm_pass import llm_find_mentions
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


def _resolve_overlaps(mentions: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Within each segment, when two located mentions share characters, keep the
    LONGEST span and drop the contained shorter one — so a bare-brand echo of a
    full product ('State Farm' inside 'State Farm Business Cash Rewards Visa
    Signature Card') doesn't survive as a second mention. Also collapses exact
    duplicates. Distinct non-overlapping mentions are all kept."""
    by_seg: Dict[int, List[Dict[str, Any]]] = {}
    for m in mentions:
        by_seg.setdefault(m["seg_idx"], []).append(m)
    kept: List[Dict[str, Any]] = []
    for ms in by_seg.values():
        ms.sort(key=lambda m: m["char_end"] - m["char_start"], reverse=True)  # longest first
        placed: List[Dict[str, Any]] = []
        for m in ms:
            if any(
                _overlaps(m["char_start"], m["char_end"], p["char_start"], p["char_end"])
                for p in placed
            ):
                continue
            placed.append(m)
        kept.extend(placed)
    return kept


def _attach_links(mention: Dict[str, Any], seg: Dict[str, Any]) -> None:
    """If the mention span overlaps an anchor in its segment, record the link."""
    for link in seg.get("links") or []:
        if _overlaps(mention["char_start"], mention["char_end"], link["start"], link["end"]):
            mention["link_url"] = link["url"]
            mention["link_type"] = _link_type(link["url"])
            mention["link_text"] = link["text"]
            return


def _locate_surface(text: str, surface: str, blocked: Optional[set]) -> tuple[int, int]:
    """Locate `surface` in `text`, skipping positions inside a blocked longer
    proper noun ("United" inside "United States"). Returns (start, end) or
    (-1, -1).

    Three tiers, cheapest first:
      1. exact case-sensitive substring
      2. exact case-insensitive substring
      3. mark/whitespace-tolerant regex — the LLM strips ®/™ from surface_text
         (its prompt tells it to), but the page prints "Bank of America®
         Travel Rewards credit card"; a literal find then misses the product
         and it gets dropped. Tier 3 sees through the marks the same way the
         lexicon scan does, and returns the REAL span (which may be longer than
         len(surface) because it includes the embedded ®)."""
    for haystack, needle in ((text, surface), (text.lower(), surface.lower())):
        pos = haystack.find(needle)
        while pos >= 0:
            if not blocked_phrase_at(text, pos, pos + len(surface), blocked):
                return pos, pos + len(surface)
            pos = haystack.find(needle, pos + 1)
    pat = mark_tolerant_pattern(surface, flags=re.IGNORECASE)
    if pat is not None:
        for m in pat.finditer(text):
            if not blocked_phrase_at(text, m.start(), m.end(), blocked):
                return m.start(), m.end()
    return -1, -1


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

    # ── link inventory (stats only; anchors are attached to mentions below) ──
    all_links = [l for seg in segments for l in (seg.get("links") or [])]
    n_external = sum(1 for l in all_links if _link_type(l["url"]) == "external")

    # ── LLM: the sole detector ──
    # scrapy (step 2) already scoped the editorial text into `segments`; hand
    # them to the model, then place every returned surface deterministically.
    mentions: List[Dict[str, Any]] = []
    llm_error: Optional[str] = None
    if use_llm:
        seg_by_idx = {s["seg_idx"]: s for s in segments}
        try:
            raw = await llm_find_mentions(url, segments, model_override=model_override)
        except Exception as e:  # noqa: BLE001
            # asyncio.TimeoutError (the 150s per-chunk cap) stringifies to "" —
            # fall back to the class name so the failure is never recorded as an
            # empty/falsy llm_error the persist layer can't see.
            llm_error = str(e) or type(e).__name__
            logger.error(f"[mentions] LLM find failed | url={url} err={type(e).__name__}: {e}")
            raw = []
        for r in raw:
            seg = seg_by_idx.get(r.get("seg_idx"))
            if seg is None:
                continue
            surface = (r.get("surface_text") or "").strip()
            name = (r.get("name") or "").strip()
            brand_name = (r.get("brand_name") or "").strip()
            if not surface or not (name or brand_name):
                continue
            if {name.lower(), brand_name.lower()} & PUBLISHER_BRANDS:
                continue  # prompt bans the publisher, but don't trust it
            # A real company/product name has at least one capital letter; an
            # all-lowercase value is a generic descriptor the prompt let slip.
            if any(v and not any(c.isupper() for c in v) for v in (name, brand_name)):
                continue
            start, end = _locate_surface(seg["text"], surface, None)
            if start < 0:
                continue  # model paraphrased — can't place/highlight it, drop
            kind = r.get("kind") or "brand"
            m = {
                "kind": kind,
                "brand_name": brand_name or name,
                "product_name": name if kind == "product" else None,
                "item_id": None,
                "brand_id": None,  # catalogue linkage is a separate post-resolver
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

    mentions = _resolve_overlaps(mentions)
    mentions.sort(key=lambda m: (m["seg_idx"], m["char_start"]))

    # Occurrence counts: how many times each brand/product ACTUALLY appears on
    # the page (same surface re-matching as the highlight view, twin
    # mobile/desktop renders counted once). This is the number the UI shows —
    # the mention rows above are the catalogued editorial contexts/evidence and
    # don't enumerate every repeat of a surface across the whole document.
    occurrences: Optional[Dict[str, Any]] = None
    try:
        from app.mentions.highlight import count_occurrences  # noqa: PLC0415

        occurrences = count_occurrences(html, mentions, blocked_phrases={})
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[mentions] occurrence count failed | url={url} err={e}")

    debug = {
        **flatten_debug,
        "fetch_status": status_code,
        "archive_status": meta.get("archive_status"),
        "resolved_url": resolved_url,
        "html_bytes": len(html),
        "mentions_found": len(mentions),
        "links_total": len(all_links),
        "links_external": n_external,
        "llm_used": use_llm,
    }
    if occurrences is not None:
        debug["occurrences"] = occurrences
    if llm_error:
        debug["llm_error"] = llm_error

    return {
        "url": url,
        "status": "complete",
        "source": source,
        "segments": segments,
        "mentions": mentions,
        "debug": debug,
        "duration_ms": int((time.perf_counter() - t0) * 1000),
    }
