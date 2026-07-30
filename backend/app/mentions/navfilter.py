"""One definition of "this is recirculation navigation, not editorial content".

WHY THIS EXISTS
Forbes pages carry link modules that are structurally part of the page but
editorially meaningless: the right-rail "Bottom Line" / `ul.boc__items` stacks,
the end-of-page "Next Up In Credit Cards", "You May Also Like", "Other Cards To
Consider", "Haven't found the right card yet?" blocks. Every item is a bare
anchor to ANOTHER article. Treating them as mentions inflated ~19% of all
mention rows on the corpus with pure navigation.

`highlight._CHROME_TAGS` already excludes <header>/<nav>/<footer>, but these
modules are <ul>/<section>/<div> in the middle of the article body, so the
semantic-tag rule never saw them.

WHAT WE DO NOT DO
We do not match class names. Run 27's MAIN ARTICLE wrapper carries the class
`with-right-rial` (a typo'd layout modifier) with 151 marks over 35k chars — a
"class contains right-rail" rule would delete whole articles. Nor do we use
geometry; that was tried for overlays and hid real content (memory.md
2026-07-19).

THE SIGNATURE WE DO USE — measured, not guessed
Around a mention, link-text share is bimodal: editorial prose sits near 0%,
these modules at 0.86-1.00. But that alone would also delete the Table of
Contents and the "Summary of the Best United Cards" jump list, which are
legitimate editorial index blocks. The discriminator is where the links GO:

    high link-text share + links leave the page  -> recirculation  (drop)
    high link-text share + links are #anchors    -> table of contents (keep)

Measured across the latest 250 complete runs: the rule fires only on
`list` blocks (never on paragraphs, tables, cards or FAQ answers), drops 2,523
of 13,432 mention rows, and the ONLY thing the same-page exemption rescues is
"Table of Contents". Known accepted cost: a bare link list that IS editorial
(e.g. "Delta Credit Card Partners" — four card names, each a link to its
review, no prose) is indistinguishable from recirculation at this layer and
gets dropped too.
"""
from __future__ import annotations

from typing import Optional, Sequence, Set
from urllib.parse import urlsplit

# A module needs at least this many links before it can be called a link list —
# below it, a couple of anchors is just linked prose.
MIN_LINKS = 3
# Share of the module's characters that live inside an anchor.
MIN_LINK_TEXT_RATIO = 0.8
# Share of its links that leave the page. A table of contents scores 0.0 here.
MIN_OFFPAGE_RATIO = 0.8

# How far up from an anchor we look for the container that owns it. Bounds the
# DOM scan; a <ul>/<section> module is always well within this.
_MAX_ANCESTOR_DEPTH = 6
_CANDIDATE_TAGS = {"ul", "ol", "nav", "aside", "section", "div"}


def is_same_page_link(url: str, page_url: Optional[str]) -> bool:
    """True for '#anchor', '', and absolute/relative links back to page_url.

    Anything that can't be resolved is treated as same-page (conservative: an
    unparseable href must never be what tips a block into being deleted).
    """
    u = (url or "").strip()
    if not u or u.startswith("#"):
        return True
    if u.lower().startswith(("javascript:", "mailto:", "tel:")):
        return True
    try:
        parsed = urlsplit(u)
    except ValueError:
        return True
    if not parsed.netloc and not parsed.path:
        return True  # "?x=1" style — same document
    if not page_url:
        return False
    try:
        page = urlsplit(page_url)
    except ValueError:
        return False
    if parsed.netloc and parsed.netloc != page.netloc:
        return False
    return parsed.path.rstrip("/") == page.path.rstrip("/")


def is_link_list(
    total_chars: int,
    link_texts: Sequence[str],
    link_urls: Sequence[str],
    page_url: Optional[str] = None,
) -> bool:
    """The shared predicate. See module docstring for the thresholds' provenance.

    total_chars — every character of the module's visible text
    link_texts  — the anchor texts (subset of that total)
    link_urls   — parallel to link_texts
    """
    if total_chars <= 0 or len(link_urls) < MIN_LINKS:
        return False
    link_chars = sum(len(t or "") for t in link_texts)
    if link_chars / total_chars < MIN_LINK_TEXT_RATIO:
        return False
    offpage = sum(1 for u in link_urls if not is_same_page_link(u, page_url))
    return offpage / len(link_urls) >= MIN_OFFPAGE_RATIO


def nav_element_ids(soup, page_url: Optional[str] = None) -> Set[int]:
    """DOM-side twin of ``is_link_list``: id()s of recirculation containers.

    Returns Python object ids so callers can test membership while walking text
    nodes without re-measuring subtrees. Only ancestors of actual anchors are
    considered (bounded by _MAX_ANCESTOR_DEPTH), which keeps this linear-ish in
    the number of links rather than quadratic in the number of elements.
    """
    candidates = []
    seen: Set[int] = set()
    for anchor in soup.find_all("a"):
        el = anchor.parent
        depth = 0
        while el is not None and getattr(el, "name", None) and depth < _MAX_ANCESTOR_DEPTH:
            if el.name in _CANDIDATE_TAGS and id(el) not in seen:
                seen.add(id(el))
                candidates.append(el)
            el = el.parent
            depth += 1

    nav: Set[int] = set()
    for el in candidates:
        anchors = el.find_all("a")
        if len(anchors) < MIN_LINKS:
            continue
        total = len(" ".join(el.stripped_strings))
        if not total:
            continue
        texts = [" ".join(a.stripped_strings) for a in anchors]
        urls = [a.get("href") or "" for a in anchors]
        if is_link_list(total, texts, urls, page_url):
            nav.add(id(el))
    return nav
