"""Orchestrator: URL → editorial segments → brand/product mentions.

Pipeline (LLM-only since 2026-07-28 — see memory.md):
  1. fetch_html            our S3-first fetch (shared with the catalogue engines)
  2. scrapy_local          deterministic-v2 pipeline → typed ResolvedPage blocks
                           (LLM structural classifier + verbatim DOM extraction +
                           fake-table→real-table synthesis; universal, no per-site
                           rules — so it subsumes the accordion/fallback DOM
                           supplements the old v1 engine needed)
  3. blocks.flatten_resolved_page → editorial segments (offsets, links,
                             containers); chrome/nav/footer already excluded here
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
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from app.crawler.scrape import fetch_html
from app.mentions.blocks import flatten_resolved_page
from app.mentions.lexicon import (
    _MARKS_RE,
    PUBLISHER_BRANDS,
    blocked_phrase_at,
    mark_tolerant_pattern,
)
from app.mentions.llm_pass import llm_find_mentions
from app.mentions.scrapy_local import extract_resolved_page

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


# ── generic-surface guard ────────────────────────────────────────────────────
# The model occasionally SYNTHESISES a product name for a generic category
# phrase. The segment "Discover: All credit cards are protected." came back as
# kind=product, surface_text="credit cards", name="Discover credit cards" —
# nothing on the page says that; the model prefixed the list label onto the
# category noun. The highlight view then marks the bare words "credit cards"
# and labels them *Discover*, which reads as the system inventing a brand out
# of ordinary English. Same shape: "Card Details" -> American Express Platinum
# Card, "Earn 15,000 points" -> Membership Rewards, "this card" -> U.S. Bank
# Shield Visa.
#
# Prompt rule 5 already forbids generic category terms and the model broke it
# anyway, so the guard is server-side — the same principle the catalogue engine
# applies to is_monetised and position: never leave something deterministically
# derivable to the LLM.
#
# Both lists are deliberately NARROW and were tuned by dry-running against the
# full 75,161-row corpus, not by intuition:
#   * words that form the DISTINCTIVE part of real product names are absent
#     ("rewards", "checking", "cash" — "Rewards Checking account" and
#     "Cash + Points" are genuine products a wider list destroyed).
#   * an ALL-CAPS token exempts the surface outright: "ALL points" is Accor's
#     loyalty currency, and AA / NFCU / FHR are real abbreviations this
#     pipeline already resolves correctly.
# Measured result: rejects 24 rows (0.03%), every one junk, no legitimate
# mention lost. Re-run /tmp/generic_guard_dryrun2.py style checks before
# widening either list.
_GENERIC_CATEGORY_WORDS = {
    "credit", "card", "cards", "insurance", "loan", "loans", "bank", "banks",
    "mortgage", "mortgages", "account", "accounts", "policy", "policies",
    "plan", "plans", "points", "miles", "consumer", "business", "personal",
    "travel", "secured", "unsecured", "prepaid", "commercial",
}
_SURFACE_FUNCTION_WORDS = {
    "a", "an", "the", "and", "or", "of", "for", "from", "with", "your",
    "our", "their", "its", "this", "that", "these", "those", "all", "any",
    "some", "my", "his", "her",
}
_ALLCAPS_TOKEN_RE = re.compile(r"\b[A-Z]{2,}\b")
_SURFACE_TOKEN_RE = re.compile(r"[a-z0-9][a-z0-9'’+\-]*", re.IGNORECASE)


def _is_generic_surface(surface: str) -> bool:
    """True if `surface` is built only from category nouns and function words.

    Such a span names no company or product, whatever the model called it, so
    it is not a catalogueable mention.
    """
    s = _MARKS_RE.sub(" ", surface or "")
    if _ALLCAPS_TOKEN_RE.search(s):
        return False  # proper-noun signal: ALL, AA, NFCU, FHR
    toks = [t.lower() for t in _SURFACE_TOKEN_RE.findall(s)]
    if not toks:
        return True
    return all(
        t in _GENERIC_CATEGORY_WORDS or t in _SURFACE_FUNCTION_WORDS for t in toks
    )


# ── brand + plural-category guard ────────────────────────────────────────────
# `_is_generic_surface` only fires when the surface is ENTIRELY generic, so it
# misses the much larger sibling family: brand + category noun. "Southwest
# credit cards", "Amex cards", "United Hotels" all came back as kind=product,
# and the surface is not generic because it contains a brand token.
#
# These are classes of things, not products. TWO conditions must both hold, and
# the second one is what makes this safe:
#   1. a PLURAL category suffix — a plural can never name one product;
#   2. the stem carries no product identity beyond the brand (_stem_is_brand_only).
# Condition 2 was missing in the first version, which demoted "Delta SkyMiles
# Platinum, Platinum Business, Reserve and Reserve Business cards" (four real
# products) and "Fidelity Cash Management Accounts" (one) down to a bare brand,
# destroying the only record of them. A plural suffix alone is NOT enough.
# Singular is left alone deliberately — "Apple Card", "Venmo Credit Card" and
# "Brex Card" are the same brand+category shape and ARE real products, and no
# deterministic rule separates them from "Chase credit card" without knowing
# whether that issuer ships exactly one card. That residue is a review job, not
# a guard job; widening this to singular suffixes destroys real products.
#
# The row is DEMOTED, not dropped. "Southwest credit cards" is a perfectly good
# Southwest brand mention — only the product claim is fabricated — so the
# mention, its surface and its highlight span all survive with product_name
# cleared. Measured on the 75,161-row corpus: 82 rows / 229 mentions demoted,
# and every one already carried a real brand_name distinct from the phrase.
#
# "airlines", "hotels" and "properties" are deliberately NOT in this list even
# though they behave the same way grammatically: hotel and airline BRANDS
# legitimately end in them. The dry-run demoted "Protea Hotels" and "Autograph
# Collection Hotels" — both real Marriott brands — onto brand "Marriott",
# destroying the only record of them. The cards/accounts/loans family has no
# such collision, so the rule stays where it is unambiguous and the handful of
# "United Hotels"-style leftovers are left to the review UI.
_PLURAL_CATEGORY_SUFFIXES = (
    "credit cards", "charge cards", "debit cards", "business cards",
    "rewards cards", "travel cards", "cash back cards", "secured cards",
    "gift cards", "cards",
    "checking accounts", "savings accounts", "accounts",
    "personal loans", "loans", "mortgages", "policies",
)


_NAME_KEY_RE = re.compile(r"[^a-z0-9 ]+")


def _norm_name_key(name: str) -> str:
    """Comparison key for brand/product names: marks and punctuation folded out."""
    s = _NAME_KEY_RE.sub(" ", _MARKS_RE.sub("", name or "").lower())
    return re.sub(r"\s+", " ", s).strip()


def _strip_plural_category(name: str) -> Optional[str]:
    """Stem of `name` with a trailing plural category phrase removed, else None.

    Ordered longest-first so "credit cards" wins over "cards" and the stem
    doesn't keep a dangling "credit".
    """
    n = _MARKS_RE.sub("", name or "").strip()
    low = n.lower()
    for suf in _PLURAL_CATEGORY_SUFFIXES:
        if low.endswith(" " + suf):
            return n[: len(n) - len(suf) - 1].strip()
    return None


# Words that qualify a class WITHOUT naming a product: "Chase business cards",
# "Citi Corporate Cards", "American Airlines-branded cards". Distinct from
# _GENERIC_CATEGORY_WORDS (which are the category nouns themselves).
_CLASS_MODIFIER_WORDS = {
    "branded", "cobranded", "co", "small", "student", "corporate", "premium",
    "general", "other", "new", "cobrand", "issued",
}


def _stem_is_brand_only(stem: str, brand_name: str) -> bool:
    """True if `stem` carries no product identity beyond the brand itself.

    This is the whole safety property of the demotion. "Southwest" and "Chase
    business" name no product, so "<stem> credit cards" is a class. But
    "Delta SkyMiles Platinum, Platinum Business, Reserve and Reserve Business"
    names FOUR real products, and "Fidelity Cash Management" names one — those
    stems carry tokens that are neither the brand nor a generic modifier, and
    demoting them deletes the only record of those products.

    An earlier version tested only that the suffix was plural, which is why it
    proposed exactly those demotions. Anything the model put in the stem that
    isn't the brand is treated as product identity and protects the row.
    """
    brand_toks = set(_norm_name_key(brand_name).split())
    for tok in _norm_name_key(stem).split():
        if (
            tok in brand_toks
            or tok in _GENERIC_CATEGORY_WORDS
            or tok in _SURFACE_FUNCTION_WORDS
            or tok in _CLASS_MODIFIER_WORDS
        ):
            continue
        return False
    return True


def _category_class_brand(name: str, brand_name: str) -> Tuple[bool, Optional[str]]:
    """Classify `name` as a plural category phrase and pick the brand to keep.

    Returns (is_category_class, brand):
      (False, None)   -> not a category phrase; leave the product alone.
      (True, "Citi")  -> demote to a brand mention under that brand.
      (True, None)    -> a category phrase with no real brand anywhere in it
                         ("Credit cards"). Pure junk — the caller drops the row.

    Brand preference is model-first: brand_name is already canonicalised ("Amex
    cards" -> American Express, "United credit cards" -> United Airlines) and
    this guard has no business re-litigating brand attribution. The stripped
    stem is the fallback, so the `brand_name or name` default at the call site
    can never promote a category phrase into the brand column. Either candidate
    must survive `_is_generic_surface` — otherwise "Credit cards" demotes to a
    brand literally called "Credit", which is worse than what it replaced.
    """
    stem = _strip_plural_category(name)
    if not stem:
        return False, None
    if not _stem_is_brand_only(stem, brand_name):
        return False, None  # stem names a product — never demote
    name_key = _norm_name_key(name)
    for cand in (brand_name, stem):
        if not cand or not any(c.isupper() for c in cand):
            continue
        cand_key = _norm_name_key(cand)
        if not cand_key or cand_key == name_key:
            continue  # the phrase itself, not a brand
        if _is_generic_surface(cand):
            continue
        return True, cand
    return True, None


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

    # Deterministic-v2: one universal pass (LLM structural classifier + verbatim
    # DOM extraction + table synthesis) replaces the v1 engine plus its
    # accordion/fallback DOM supplements — v2 already picks up card widgets,
    # standalone accordions and the prose the old engine skipped.
    page = await extract_resolved_page(html)
    segments, flatten_debug = flatten_resolved_page(
        page.get("blocks") or [], page_url=resolved_url or url
    )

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
            # A category phrase is not a mention even when the model attaches a
            # brand to it ("credit cards" -> Discover credit cards).
            if _is_generic_surface(surface):
                continue
            start, end = _locate_surface(seg["text"], surface, None)
            if start < 0:
                continue  # model paraphrased — can't place/highlight it, drop
            kind = r.get("kind") or "brand"
            # "Southwest credit cards" is a class, not a product. Demote to a
            # brand mention rather than dropping it — the brand reference is
            # real, only the product claim is fabricated.
            if kind == "product":
                is_class, class_brand = _category_class_brand(name, brand_name)
                if is_class:
                    if not class_brand:
                        continue  # category phrase naming no brand — pure junk
                    kind = "brand"
                    brand_name = class_brand
                    name = ""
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

        occurrences = count_occurrences(
            html, mentions, blocked_phrases={}, page_url=resolved_url or url
        )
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
        # The exact fetched bytes + the URL they belong to, so the persist layer
        # can store a snapshot the highlight/audit view renders without a second
        # request-time S3 read. Kept out of the DB `debug` JSON (too large).
        "html": html,
        "resolved_url": resolved_url or url,
    }
