"""Render archived page HTML with brand/product mentions wrapped in <mark>.

Char offsets stored on mentions index into the *flattened segment text*, not
the raw HTML, so they can't be mapped back directly. Instead we re-match each
mention's exact surface string inside the document's text nodes (case-
sensitive, whitespace-flexible so NBSP survives) — same longest-match-wins
spirit as the lexicon pass. Scripts are stripped and a <base> tag injected so
the archived HTML renders standalone inside a sandboxed iframe.
"""
from __future__ import annotations

import html as html_mod
import re
from typing import Any, Dict, List, Optional, Tuple

from bs4 import BeautifulSoup, NavigableString

from app.mentions.lexicon import _MARKS_RE, blocked_phrase_at, mark_tolerant_body

# Text nodes under these tags are never highlighted.
_SKIP_PARENTS = {"script", "style", "noscript", "title", "head", "textarea", "svg", "mark", "code", "pre"}

# Site chrome — a brand name in the header nav dropdown or footer link list is
# navigation, not an editorial mention. Never marked, never counted.
_CHROME_TAGS = {"header", "nav", "footer"}


def _in_chrome(node: NavigableString) -> bool:
    el = node.parent
    while el is not None and getattr(el, "name", None):
        if el.name in _CHROME_TAGS:
            return True
        el = el.parent
    return False

# Deterministic per-brand palette (bg, text). Cycles if more brands than colours.
_PALETTE: List[Tuple[str, str]] = [
    ("#fef08a", "#713f12"),  # yellow
    ("#bbf7d0", "#14532d"),  # green
    ("#bfdbfe", "#1e3a8a"),  # blue
    ("#fbcfe8", "#831843"),  # pink
    ("#ddd6fe", "#4c1d95"),  # violet
    ("#fed7aa", "#7c2d12"),  # orange
    ("#a5f3fc", "#164e63"),  # cyan
    ("#e9d5ff", "#581c87"),  # purple
    ("#d9f99d", "#365314"),  # lime
    ("#fecaca", "#7f1d1d"),  # red
]


def _norm_ws(s: str) -> str:
    return re.sub(r"\s+", " ", s)


def _norm_surface(s: str) -> str:
    """Surface key that is both whitespace- AND mark-insensitive, so a stored
    surface_text and a printed "…America® Travel…" collapse to the same key.
    Case is preserved (matching stays case-sensitive)."""
    return _norm_ws(_MARKS_RE.sub(" ", s or "")).strip()


def brand_colors(brand_names: List[str]) -> Dict[str, Tuple[str, str]]:
    return {b: _PALETTE[i % len(_PALETTE)] for i, b in enumerate(brand_names)}


def _build_pattern(mentions: List[Dict[str, Any]]) -> Tuple[Optional[re.Pattern], Dict[str, Dict[str, Any]]]:
    """Distinct surface strings, longest first (so "Chase Sapphire Preferred"
    wins over "Chase"), each mapped to the mention that produced it."""
    by_surface: Dict[str, Dict[str, Any]] = {}
    for m in mentions:
        s = _norm_surface(m.get("surface_text") or "")
        if len(s) >= 2 and s not in by_surface:
            by_surface[s] = m
    if not by_surface:
        return None, {}
    # Longest first so "Bank of America Travel Rewards credit card" wins over
    # "Bank of America". Each surface compiles to a mark/whitespace-tolerant
    # body (same matcher the LLM-anchoring uses) so an embedded ® renders as one
    # contiguous mark instead of leaving the bare brand highlighted.
    ordered = sorted(by_surface, key=len, reverse=True)
    bodies = [b for b in (mark_tolerant_body(s) for s in ordered) if b]
    if not bodies:
        return None, {}
    alternation = "|".join(bodies)
    return re.compile(rf"(?<![A-Za-z0-9])({alternation})(?![A-Za-z0-9])"), by_surface


# Context key: walk up from a text node until the ancestor's normalised text
# reaches this many chars (or <body>). Forbes duplicates whole subtrees for
# mobile/desktop renders, so twin occurrences share an identical context key;
# 120 chars is enough that unrelated repeats of a short string (a card name
# in two different tables) do NOT collapse. The highlight page's client-side
# visibility logic mirrors this EXACTLY — keep the two in sync.
_CTX_KEY_MIN_CHARS = 120
_CTX_KEY_SLICE = 2000


def _context_element(node: NavigableString):
    el = node.parent
    while (
        el is not None
        and el.name != "body"
        and el.parent is not None
        and len(_norm_ws(el.get_text()).strip()) < _CTX_KEY_MIN_CHARS
    ):
        el = el.parent
    return el


def count_occurrences(
    html: str,
    mentions: List[Dict[str, Any]],
    blocked_phrases: Optional[set] = None,
) -> Dict[str, Any]:
    """Count how many times each brand/product actually appears on the page.

    Uses the SAME surface re-matching as the highlighter, so the number equals
    what the highlight view marks — with one adjustment: occurrences that are
    duplicate renders of the same content (identical surface inside an
    identical context subtree — Forbes ships hidden mobile + desktop copies)
    are counted ONCE, matching what a reader (and the highlight view, which
    keeps twins hidden) actually sees.

    Returns {"brands": {name: n}, "products": {name: n}, "total": n}.
    """
    pattern, by_surface = _build_pattern(mentions)
    if pattern is None:
        return {"brands": {}, "products": {}, "total": 0}

    soup = BeautifulSoup(html, "lxml")
    for tag in soup(["script", "noscript", "iframe"]):
        tag.decompose()

    # (surface, context_key) → {context element id: matches inside it}
    per_key: Dict[Tuple[str, str], Dict[int, int]] = {}
    for node in soup.find_all(string=True):
        parent = node.parent
        if parent is None or parent.name in _SKIP_PARENTS:
            continue
        if not isinstance(node, NavigableString) or type(node) is not NavigableString:
            continue
        if _in_chrome(node):
            continue  # header/nav/footer — navigation, not editorial
        text = str(node)
        if not text.strip():
            continue
        surfaces = []
        for match in pattern.finditer(text):
            s = _norm_surface(match.group(1))
            if s not in by_surface:
                continue
            if blocked_phrase_at(text, match.start(), match.end(), blocked_phrases):
                continue  # inside a blocked longer proper noun ("United States")
            surfaces.append(s)
        if not surfaces:
            continue
        ctx = _context_element(node)
        ctx_key = _norm_ws(ctx.get_text()).strip()[:_CTX_KEY_SLICE] if ctx is not None else ""
        for surface in surfaces:
            insts = per_key.setdefault((surface, ctx_key), {})
            insts[id(ctx)] = insts.get(id(ctx), 0) + 1

    brands: Dict[str, int] = {}
    products: Dict[str, int] = {}
    total = 0
    for (surface, _ctx_key), insts in per_key.items():
        n = max(insts.values())  # twin renders have equal counts; count once
        total += n
        m = by_surface[surface]
        b = m.get("brand_name") or "(unknown)"
        brands[b] = brands.get(b, 0) + n
        if m.get("product_name"):
            products[m["product_name"]] = products.get(m["product_name"], 0) + n
    return {"brands": brands, "products": products, "total": total}


def highlight_html(
    html: str,
    resolved_url: Optional[str],
    mentions: List[Dict[str, Any]],
    brand_order: Optional[List[str]] = None,
    blocked_phrases: Optional[set] = None,
) -> Tuple[str, int]:
    """Return (highlighted_html, n_marks_injected)."""
    soup = BeautifulSoup(html, "lxml")

    # Strip anything executable / heavy; the iframe is display-only.
    for tag in soup(["script", "noscript", "iframe"]):
        tag.decompose()

    # NOTE: panels/tabs/FAQs are NOT force-opened here any more. The frontend
    # attaches click handlers to the iframe document (same-origin access) and
    # drives the widgets via their own data-tab / aria-controls / Accordion
    # markers, so they keep the site's natural formatting and actually toggle.

    # Carousels (SwiperJS) are driven by a JS-managed translate3d on
    # .swiper-wrapper + overflow:hidden on the container; with scripts
    # stripped the off-screen slides are unreachable. Neutralise the transform
    # (stylesheet !important beats the inline style) and let the container
    # scroll natively instead.
    if soup.head is not None:
        override = soup.new_tag("style")
        override.string = (
            ".swiper-wrapper{transform:none !important;}"
            ".swiper,.swiper-container{overflow-x:auto !important;"
            "-webkit-overflow-scrolling:touch;}"
            # The page's scroll-arrow buttons are dead (JS stripped) and
            # Chrome's overlay scrollbars are invisible until mid-scroll, so
            # scrollable areas (comparison tables, carousels) LOOK frozen.
            # Styling ::-webkit-scrollbar forces classic always-visible bars —
            # only elements that actually overflow paint one.
            "::-webkit-scrollbar{height:10px;width:10px;}"
            "::-webkit-scrollbar-thumb{background:#b9c0cc;border-radius:5px;}"
            "::-webkit-scrollbar-track{background:#f0f2f5;}"
            # Images/links are natively draggable; a native drag session
            # hijacks the mouse mid-press and kills the audit view's
            # drag-to-scroll. The iframe is display-only — no DnD wanted.
            "*{-webkit-user-drag:none;}"
        )
        soup.head.append(override)

    # <base> so relative assets (images, css) resolve against the origin, and
    # links escape the sandboxed iframe instead of navigating inside it.
    head = soup.head
    if head is not None:
        for b in head.find_all("base"):
            b.decompose()
        base = soup.new_tag("base")
        if resolved_url:
            base["href"] = resolved_url
        base["target"] = "_blank"
        head.insert(0, base)

    pattern, by_surface = _build_pattern(mentions)
    if pattern is None:
        return str(soup), 0

    # Per-brand colour assignment. `brand_order` (the API's rollup order —
    # what the sidebar uses for its palette) wins so mark colours and sidebar
    # dots always agree; fallback: mention-frequency order.
    if brand_order:
        order = list(brand_order)
        seen = set(order)
        for m in mentions:
            b = m.get("brand_name") or "(unknown)"
            if b not in seen:
                order.append(b)
                seen.add(b)
        colors = brand_colors(order)
    else:
        freq: Dict[str, int] = {}
        for m in mentions:
            b = m.get("brand_name") or "(unknown)"
            freq[b] = freq.get(b, 0) + 1
        colors = brand_colors(sorted(freq, key=lambda b: -freq[b]))

    n_marks = 0

    def _fragment(text: str) -> Optional[str]:
        nonlocal n_marks
        out: List[str] = []
        last = 0
        found = False
        for match in pattern.finditer(text):
            surface = _norm_surface(match.group(1))
            m = by_surface.get(surface)
            if m is None:
                continue
            if blocked_phrase_at(text, match.start(), match.end(), blocked_phrases):
                continue  # inside a blocked longer proper noun ("United States")
            found = True
            n_marks += 1
            brand = m.get("brand_name") or "(unknown)"
            bg, fg = colors.get(brand, _PALETTE[0])
            out.append(html_mod.escape(text[last : match.start()]))
            out.append(
                f'<mark data-mention="1" data-idx="{n_marks - 1}"'
                f' data-brand="{html_mod.escape(brand, quote=True)}"'
                f' data-product="{html_mod.escape(m.get("product_name") or "", quote=True)}"'
                f' data-kind="{html_mod.escape(m.get("kind") or "", quote=True)}"'
                f' data-method="{html_mod.escape(m.get("match_method") or "", quote=True)}"'
                f' style="background:{bg};color:{fg};padding:0 2px;border-radius:3px;'
                f'box-shadow:0 0 0 1px {bg};">'
                f"{html_mod.escape(match.group(1))}</mark>"
            )
            last = match.end()
        if not found:
            return None
        out.append(html_mod.escape(text[last:]))
        return "".join(out)

    # Materialise the node list first — we mutate the tree while walking.
    for node in list(soup.find_all(string=True)):
        parent = node.parent
        if parent is None or parent.name in _SKIP_PARENTS:
            continue
        if not isinstance(node, NavigableString) or type(node) is not NavigableString:
            continue  # skip comments, CData etc.
        if _in_chrome(node):
            continue  # header/nav/footer — navigation, not editorial
        text = str(node)
        if not text.strip():
            continue
        frag_html = _fragment(text)
        if frag_html is None:
            continue
        frag = BeautifulSoup(frag_html, "html.parser")
        node.replace_with(frag)

    return str(soup), n_marks
