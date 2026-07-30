"""Facet-name hygiene shared by the content-beta API and maintenance scripts.

These functions compute the denormalised ``debug.brands`` / ``debug.products``
summaries stored on ``content_beta_runs`` — the ONLY thing the /pages list,
facets, and PID reports read (never the cards blob). Any writer that mutates
``cards`` must resync these summaries with the exact same logic, so the logic
lives here, importable by cron/maintenance scripts WITHOUT dragging in FastAPI
and the rest of the API stack (scripts run in slimmer environments).

``routes_content_beta.py`` imports these under its historical underscore
names (_card_brands etc.); scripts should import from here directly.
"""
from __future__ import annotations

import re
from typing import Any

# Strip list-rank prefixes ("1. Chase", "#2 Amex", "3) Discover") but keep
# numeric names: "1 800 Flowers" (next token is a digit), "7-Eleven" / "23andMe"
# (no whitespace after the number).
_RANK_PREFIX_RE = re.compile(r"^#?\d{1,2}(?:[.):]\s*|\s+)(?=\D)")
_CORP_SUFFIXES = ("inc.", "co.", "corp.", "ltd.", "llc.", "l.l.c.", "p.c.", "jr.", "sr.")
# Trademark-ish symbols make "SoFi®" and "SoFi" (and "SoFi ®") read as separate
# brands in the dropdown. Strip them for facet purposes; raw card values keep
# the symbol.
_TM_CHARS_RE = re.compile(r"[®™℠©]")
# Trailing footnote markers ("Citi Secured Mastercard *", "Card**", "APR†"):
# the marker points at a disclaimer elsewhere on the page — it is not part of
# the name, and it splits the facet into "X" and "X *" duplicates. Leading
# markers are NOT stripped here: a name STARTING with one is a footnote line
# itself and is dropped wholesale by is_junk_facet_name.
_FOOTNOTE_TRAIL_RE = re.compile(r"[\s*†‡]+$")
_MULTI_SPACE_RE = re.compile(r"\s{2,}")


def clean_facet_name(s: str) -> str:
    """Normalise a brand/product name for facet purposes: drop trademark
    symbols (so "SoFi®" == "SoFi"), trailing footnote markers (so
    "Citi Secured Mastercard *" == "Citi Secured Mastercard") and list-rank
    prefixes extraction sometimes captures ("1. Chase" -> "Chase"). Applied
    when computing debug.brands/products summaries, when serving the facet
    endpoints (read-time hygiene over stale stored summaries) AND when matching
    the brand/product filters against cards, so dropdown values keep matching
    the underlying (uncleaned) card values."""
    s = _TM_CHARS_RE.sub("", s or "")
    s = _FOOTNOTE_TRAIL_RE.sub("", s)
    s = _MULTI_SPACE_RE.sub(" ", s).strip()
    return _RANK_PREFIX_RE.sub("", s).strip() or s


def is_junk_facet_name(s: str) -> bool:
    """True for values that are clearly NOT brand/product names — footnote /
    disclaimer / source lines that carry data-ecom-product markup for click
    tracking ("* Applies an age-based deductible", "*Source Finviz; ...",
    "Starting prices based on current promotion."). Conservative: only drop
    what no user would ever pick from the brand dropdown."""
    if s.startswith(("*", "†", "‡")):
        return True
    if not any(ch.isalpha() for ch in s):
        return True
    if len(s) > 80:
        return True
    # Sentence-like: ends in punctuation with several words — but keep company
    # suffixes ("All Good Plumbing, Inc.", "Warren C. Dean, Jr.").
    if s.endswith((".", "!", "?")) and len(s.split()) >= 4 and not s.casefold().endswith(_CORP_SUFFIXES):
        return True
    return False


def card_type_norm(card: dict) -> str:
    """Normalise a card's card_type (collapse table_widget mob/desk variants)."""
    ct = (card.get("card_type") or "").strip()
    if ct.startswith("table_widget"):
        ct = "table_widget"
    return ct


def card_brands(cards: list[dict[str, Any]]) -> list[str]:
    """Distinct brand names present across a run's cards.

    Denormalised onto the run's debug at catalogue time (alongside networks /
    card_type_counts) so the consumer /pages brand facet can offer a dropdown of
    real brand values WITHOUT loading the cards blob over the VPN.

    Hygiene (mirrored in scripts/backfill_run_networks.py's SQL-side variant):
    cta_builder cards are skipped (their brand/product slots hold the CTA
    label, e.g. "Business Insurance Made Simple"), rank prefixes are stripped,
    and footnote-ish junk is dropped — see clean_facet_name /
    is_junk_facet_name."""
    seen: dict[str, str] = {}
    for c in cards or []:
        if card_type_norm(c) == "cta_builder":
            continue
        b = clean_facet_name(c.get("brand_name") or "")
        if b and not is_junk_facet_name(b):
            seen.setdefault(b.casefold(), b)
    return sorted(seen.values(), key=str.casefold)


def card_product_names(cards: list[dict[str, Any]]) -> list[str]:
    """Distinct product names present across a run's cards.

    Denormalised onto the run's debug at catalogue time so the product-name
    typeahead (/pages/facets/products) can search real product values without
    the cards blob. Same hygiene as card_brands (cta_builder skipped, rank
    prefixes stripped, footnote junk dropped)."""
    seen: dict[str, str] = {}
    for c in cards or []:
        if card_type_norm(c) == "cta_builder":
            continue
        p = clean_facet_name(c.get("product_name") or "")
        if p and not is_junk_facet_name(p):
            seen.setdefault(p.casefold(), p)
    return sorted(seen.values(), key=str.casefold)
