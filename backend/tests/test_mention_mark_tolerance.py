#!/usr/bin/env python3
"""
Regression guard for the trademark-mark (®/™/…) bug class.

Background
----------
A product name printed on the page with an embedded registered-trademark mark —
"Bank of America® Travel Rewards credit card" — used to be silently DROPPED.
The LLM sweep returns surface_text with the mark stripped ("Bank of America
Travel Rewards credit card"), and the old `_locate_surface` did a literal
find(), which missed the span because of the ® sitting between "America" and
"Travel". Result: the product mention was never stored, and the highlight view
left only the bare brand "Bank of America" marked.

The fix made THREE code paths mark-tolerant, and they MUST stay consistent:
  1. detection   — `_locate_surface`  (extract_mentions.py) anchors the LLM's
                    mark-free surface onto the real, mark-containing span.
  2. highlight    — `highlight_html`   (highlight.py) marks that span as ONE
                    contiguous <mark> instead of leaking the bare brand.
  3. counting     — `count_occurrences`(highlight.py) counts the product once.

This test pins all three against the same fixture so the bug cannot silently
come back through any single path. Pure functions only — no DB, no network.

Run:
  cd backend && PYTHONPATH=. ENV=development ../.venv/bin/python -m pytest tests/test_mention_mark_tolerance.py -q
  # or directly:
  cd backend && PYTHONPATH=. ../.venv/bin/python tests/test_mention_mark_tolerance.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from app.mentions.extract_mentions import _locate_surface
from app.mentions.highlight import highlight_html, count_occurrences

# ── Fixture: the exact bug shape ──────────────────────────────────────────
# The page prints the ®; the LLM returns surface_text WITHOUT it.
PAGE_TEXT = "The Bank of America® Travel Rewards credit card earns points."
STORED_SURFACE = "Bank of America Travel Rewards credit card"   # mark stripped
FULL_SPAN = "Bank of America® Travel Rewards credit card"  # what's on page

BRAND = "Bank of America"

# Mentions as they exist post-extraction: a bare-brand mention AND the product.
# The product surface carries no mark (LLM stripped it); the highlighter/counter
# must still re-anchor it onto the mark-containing page span.
MENTIONS = [
    {
        "surface_text": BRAND,
        "brand_name": BRAND,
        "product_name": None,
        "kind": "brand",
        "match_method": "lexicon",
    },
    {
        "surface_text": STORED_SURFACE,
        "brand_name": BRAND,
        "product_name": STORED_SURFACE,
        "kind": "product",
        "match_method": "llm",
    },
]

FIXTURE_HTML = f"<html><body><p>{PAGE_TEXT}</p></body></html>"


def test_locate_surface_spans_the_mark():
    """Detection: the mark-free surface anchors onto the full page span,
    INCLUDING the embedded ® — not a truncated or missed match."""
    start, end = _locate_surface(PAGE_TEXT, STORED_SURFACE, None)
    assert (start, end) != (-1, -1), "product surface was not located at all (the original bug)"
    located = PAGE_TEXT[start:end]
    assert located == FULL_SPAN, f"expected full span across ®, got {located!r}"
    assert "®" in located, "located span should include the embedded ® mark"


def test_highlight_emits_one_contiguous_mark():
    """Highlight: the product renders as exactly ONE <mark> covering the whole
    name across the ®, not the bare brand leaking a shorter mark."""
    out_html, n_marks = highlight_html(FIXTURE_HTML, None, MENTIONS)
    assert n_marks == 1, f"expected exactly one mark for the single occurrence, got {n_marks}"
    # The single mark must carry the product surface (longest-match wins over
    # the bare brand) and physically contain the ®.
    assert 'data-product="Bank of America Travel Rewards credit card"' in out_html
    assert "®" in out_html
    # The bare brand must NOT have won a separate/short mark.
    assert out_html.count("data-mention=") == 1


def test_count_occurrences_counts_product_once():
    """Counting: the product is counted once; the numbers the UI shows agree
    with what the highlighter marks."""
    result = count_occurrences(FIXTURE_HTML, MENTIONS)
    assert result["products"].get(STORED_SURFACE) == 1, result
    assert result["brands"].get(BRAND) == 1, result
    assert result["total"] == 1, result


# ── Mark-free control: nothing regressed for the common case ───────────────
CTRL_TEXT = "The Chase Sapphire Preferred card is a solid pick."
CTRL_PRODUCT = "Chase Sapphire Preferred"
CTRL_MENTIONS = [
    {"surface_text": "Chase", "brand_name": "Chase", "product_name": None,
     "kind": "brand", "match_method": "lexicon"},
    {"surface_text": CTRL_PRODUCT, "brand_name": "Chase", "product_name": CTRL_PRODUCT,
     "kind": "product", "match_method": "llm"},
]
CTRL_HTML = f"<html><body><p>{CTRL_TEXT}</p></body></html>"


def test_control_no_mark_matches_once_no_overmatch():
    """A mark-free product still matches exactly once, and the shorter bare
    brand ('Chase') does not double-count inside the longer product name."""
    start, end = _locate_surface(CTRL_TEXT, CTRL_PRODUCT, None)
    assert CTRL_TEXT[start:end] == CTRL_PRODUCT
    _, n_marks = highlight_html(CTRL_HTML, None, CTRL_MENTIONS)
    assert n_marks == 1, f"control should mark once, got {n_marks}"
    result = count_occurrences(CTRL_HTML, CTRL_MENTIONS)
    assert result["products"].get(CTRL_PRODUCT) == 1, result
    assert result["total"] == 1, result


if __name__ == "__main__":
    failures = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"PASS  {name}")
            except AssertionError as e:
                failures += 1
                print(f"FAIL  {name}: {e}")
    print(f"\n{'all passed' if not failures else str(failures) + ' failed'}")
    sys.exit(1 if failures else 0)
