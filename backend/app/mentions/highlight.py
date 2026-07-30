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
from typing import Any, Dict, List, Optional, Set, Tuple

from bs4 import BeautifulSoup, NavigableString

from app.mentions.lexicon import _MARKS_RE, blocked_phrase_at, mark_tolerant_body
from app.mentions.navfilter import nav_element_ids

# Text nodes under these tags are never highlighted.
_SKIP_PARENTS = {"script", "style", "noscript", "title", "head", "textarea", "svg", "mark", "code", "pre"}

# Site chrome — a brand name in the header nav dropdown or footer link list is
# navigation, not an editorial mention. Never marked, never counted.
_CHROME_TAGS = {"header", "nav", "footer"}


# ── frozen-open modals ────────────────────────────────────────────────────────
# A render_js snapshot is a mid-JS DOM. If a modal was open at capture time, its
# JS-applied open-state class ("show"/"open"/"active"...) is serialized into the
# archive — and because we strip the scripts, nothing can ever close it again.
# The audit view then shows a blocking interstitial over the article forever
# (e.g. Forbes' "What's your credit score?" gate on /advisor/credit-cards/).
#
# This does NOT guess what a modal looks like. Geometry heuristics ("covers 85%
# of the viewport", "z-index >= 100000") were tried before and hid real content;
# see memory.md 2026-07-19. Instead we read the snapshot's OWN stylesheets and
# only act where the page's CSS itself proves the element is a hidden-by-default
# overlay:
#
#     #creditScoreModal      { display:none; position:fixed; z-index:100000 }
#     #creditScoreModal.show { display:block }
#
# Base rule says fixed + display:none; a state class flips it visible. That is
# the unambiguous signature of a JS-toggled overlay, so removing the state class
# restores the site's own closed state — no !important, no injected display
# rules, nothing to undo. Tab panes, accordions and tooltips are never
# position:fixed, so they can't match.
_STATE_TOKENS = {
    "show", "shown", "showing", "open", "opened", "active", "visible",
    "is-open", "is-active", "is-visible", "modal-open", "in",
}

# JS-applied scroll locks on <html>/<body>. Only cleared if we actually closed
# an overlay — otherwise a page that legitimately ships one keeps it.
_SCROLL_LOCK_TOKENS = {
    "overflow-hidden", "no-scroll", "noscroll", "no-scrolling", "scroll-lock",
    "scroll-locked", "modal-open", "modal-active", "lock-scroll", "fixed-body",
}

_CSS_COMMENT_RE = re.compile(r"/\*.*?\*/", re.S)
_CSS_RULE_RE = re.compile(r"([^{}]+)\{([^{}]*)\}")
# "#id", ".class", "div#id", "div.class" — a single key, optional tag prefix.
_SIMPLE_KEY_RE = re.compile(r"^(?:[a-zA-Z][\w-]*)?([#.][\w-]+)$")
_KEY_STATE_RE = re.compile(r"^(?:[a-zA-Z][\w-]*)?([#.][\w-]+)\.([\w-]+)$")
_DISPLAY_NONE_RE = re.compile(r"display\s*:\s*none", re.I)
_DISPLAY_SHOWN_RE = re.compile(r"display\s*:\s*(?!none)[a-z-]+", re.I)
_POSITION_FIXED_RE = re.compile(r"position\s*:\s*fixed", re.I)
# Inline `display: block` etc. (jQuery .show()), including a trailing `;`.
_INLINE_DISPLAY_SHOWN_RE = re.compile(
    r"display\s*:\s*(?!none)[a-z-]+\s*(?:!\s*important\s*)?;?", re.I
)


def _close_frozen_overlays(soup: BeautifulSoup) -> List[str]:
    """Restore the site's own closed state for modals frozen open at capture.

    Returns the ids/classes of the overlays that were closed (for logging /
    debug), empty when the snapshot has no such artifact.
    """
    css = "\n".join(
        t.get_text() or "" for t in soup.find_all("style")
    )
    if not css:
        return []
    css = _CSS_COMMENT_RE.sub("", css)

    # Pass 1: read the stylesheets. `@media`-nested rules fall out of the flat
    # regex with their real selector because the inner `{` breaks the outer
    # match, so no @media unwrapping is needed.
    hidden: set[str] = set()      # keys whose base rule sets display:none
    fixed: set[str] = set()       # keys whose base rule sets position:fixed
    unhide: set[Tuple[str, str]] = set()   # (key, state_class) that re-shows it

    for sel_list, body in _CSS_RULE_RE.findall(css):
        has_none = bool(_DISPLAY_NONE_RE.search(body))
        has_fixed = bool(_POSITION_FIXED_RE.search(body))
        has_shown = bool(_DISPLAY_SHOWN_RE.search(body))
        if not (has_none or has_fixed or has_shown):
            continue
        for sel in sel_list.split(","):
            sel = sel.strip()
            if not sel or sel.startswith("@"):
                continue
            m = _SIMPLE_KEY_RE.match(sel)
            if m:
                if has_none:
                    hidden.add(m.group(1))
                if has_fixed:
                    fixed.add(m.group(1))
                continue
            m = _KEY_STATE_RE.match(sel)
            if m and has_shown and m.group(2) in _STATE_TOKENS:
                unhide.add((m.group(1), m.group(2)))

    overlay_keys = hidden & fixed
    closed: List[str] = []

    # Pass 2a: <dialog open>. showModal()/show() sets the `open` attribute; a
    # <dialog> without it is hidden by the UA stylesheet. No CSS evidence needed
    # — a dialog element is a modal by definition.
    for dlg in soup.find_all("dialog"):
        if dlg.has_attr("open"):
            del dlg["open"]
            closed.append(dlg.get("id") or "dialog")

    if overlay_keys:
        # Pass 2b: state class ("show"/"open"/"active"). Remove it and the
        # element falls back to the site's own display:none base rule.
        for el in soup.find_all(True):
            classes = el.get("class")
            if not classes:
                continue
            keys = [f".{c}" for c in classes]
            if el.get("id"):
                keys.append(f"#{el['id']}")
            keys = [k for k in keys if k in overlay_keys]
            if not keys:
                continue
            drop = {c for c in classes for k in keys if (k, c) in unhide}
            if not drop:
                continue
            el["class"] = [c for c in classes if c not in drop]
            closed.append(el.get("id") or keys[0])

        # Pass 2c: inline display. jQuery's .show()/.fadeIn() and hand-rolled
        # `el.style.display = "block"` open a modal without touching classes, so
        # the state-class pass above can't see it. Same evidence bar: the
        # element's own CSS must establish it as fixed + display:none. Only the
        # display declaration is dropped; every other inline prop is left alone.
        for el in soup.find_all(style=True):
            style = el["style"]
            if not _INLINE_DISPLAY_SHOWN_RE.search(style):
                continue
            keys = [f".{c}" for c in (el.get("class") or [])]
            if el.get("id"):
                keys.append(f"#{el['id']}")
            if not any(k in overlay_keys for k in keys):
                continue
            el["style"] = _INLINE_DISPLAY_SHOWN_RE.sub("", style).strip()
            closed.append(el.get("id") or next(k for k in keys if k in overlay_keys))

    if not closed:
        return []

    # The modal's scroll lock outlives it otherwise, and an <html
    # class="overflow-hidden"> clips the full-height audit iframe.
    for root in (soup.html, soup.body):
        if root is None:
            continue
        rc = root.get("class")
        if rc:
            root["class"] = [c for c in rc if c not in _SCROLL_LOCK_TOKENS]
        style = root.get("style")
        if style and re.search(r"overflow[a-z-]*\s*:\s*hidden", style, re.I):
            root["style"] = re.sub(
                r"overflow[a-z-]*\s*:\s*hidden\s*;?", "", style, flags=re.I
            )

    return closed


# Trailing simple key of a descendant selector, ignoring a pseudo suffix:
#   ".a .b:hover .hover-bio-wrapper"  ->  ".hover-bio-wrapper"
_TRAILING_KEY_RE = re.compile(r"([#.][\w-]+)(?:::?[\w-]+)?\s*$")


def hover_only_element_ids(soup: BeautifulSoup) -> Set[int]:
    """id()s of elements the page's OWN stylesheet reveals only on :hover.

    Forbes' author byline ships a bio popover:

        .hover-bio-wrapper                                  { display:none }
        .author-byline-style .author-byline-hoverover:hover
                                       .hover-bio-wrapper   { display:block }

    Text a reader can only see by holding the cursor still is never article
    body copy — it's a tooltip. Counting it produced phantom mentions (run 100
    marked "credit cards" inside the author's bio as *Discover credit cards*),
    and stepping to one of those marks made the frontend force the popover open
    with inline styles. Its close button needs the JS we strip, so the result
    was a bio panel the user could not dismiss.

    Same evidence bar as _close_frozen_overlays: the snapshot's own CSS must
    prove it (base rule display:none + a :hover descendant rule that shows it).
    No class-name list — a whitelist here is the trap documented in
    navfilter.py and memory.md 2026-07-19.
    """
    css = "\n".join(t.get_text() or "" for t in soup.find_all("style"))
    if not css:
        return set()
    css = _CSS_COMMENT_RE.sub("", css)

    hidden: set[str] = set()       # base rule sets display:none
    hover_shown: set[str] = set()  # a `... :hover ... key` rule shows it
    for sel_list, body in _CSS_RULE_RE.findall(css):
        has_none = bool(_DISPLAY_NONE_RE.search(body))
        has_shown = bool(_DISPLAY_SHOWN_RE.search(body))
        if not (has_none or has_shown):
            continue
        for sel in sel_list.split(","):
            sel = sel.strip()
            if not sel or sel.startswith("@"):
                continue
            if has_none:
                m = _SIMPLE_KEY_RE.match(sel)
                if m:
                    hidden.add(m.group(1))
            # ":hover" must be on an ANCESTOR, not on the revealed element
            # itself — `.tab:hover {display:block}` is a style change on
            # something already visible, not a tooltip.
            if has_shown and ":hover" in sel and not sel.endswith(":hover"):
                m = _TRAILING_KEY_RE.search(sel)
                if m:
                    hover_shown.add(m.group(1))

    keys = hidden & hover_shown
    if not keys:
        return set()

    out: Set[int] = set()
    for el in soup.find_all(True):
        el_keys = [f".{c}" for c in (el.get("class") or [])]
        if el.get("id"):
            el_keys.append(f"#{el['id']}")
        if any(k in keys for k in el_keys):
            out.add(id(el))
    return out


def _in_chrome(
    node: NavigableString,
    nav_ids: Optional[set] = None,
    hover_ids: Optional[set] = None,
) -> bool:
    """True if this text node is navigation rather than editorial content.

    Three kinds, all excluded from marks AND from occurrence counts:
      1. site chrome — inside <header>/<nav>/<footer>
      2. recirculation modules — the right-rail "Bottom Line" stacks, "Next Up
         In…", "Other Cards To Consider". They live in the article body as
         plain <ul>/<div>, so only the measured link-list signature finds them.
         ``nav_ids`` comes from navfilter.nav_element_ids(soup, page_url) — the
         same predicate blocks.py applies at extraction time, so the highlight
         view and the counts can't disagree with what was catalogued.
      3. hover-only popovers — author bios, tooltips. ``hover_ids`` comes from
         hover_only_element_ids(soup); see its docstring for why marking these
         produced an undismissable panel in the audit view.
    """
    el = node.parent
    while el is not None and getattr(el, "name", None):
        if el.name in _CHROME_TAGS:
            return True
        if nav_ids and id(el) in nav_ids:
            return True
        if hover_ids and id(el) in hover_ids:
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
    page_url: Optional[str] = None,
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

    nav_ids = nav_element_ids(soup, page_url)
    hover_ids = hover_only_element_ids(soup)

    # (surface, context_key) → {context element id: matches inside it}
    per_key: Dict[Tuple[str, str], Dict[int, int]] = {}
    for node in soup.find_all(string=True):
        parent = node.parent
        if parent is None or parent.name in _SKIP_PARENTS:
            continue
        if not isinstance(node, NavigableString) or type(node) is not NavigableString:
            continue
        if _in_chrome(node, nav_ids, hover_ids):
            continue  # chrome or a recirculation link module — not editorial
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

    # Must run AFTER the script strip (that's what makes a frozen-open modal
    # permanent) and BEFORE marks are injected, so a mark landing inside a
    # now-closed overlay is classified hidden by the frontend rather than
    # counted as visible.
    _close_frozen_overlays(soup)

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

    # Recirculation modules ("Next Up In…", right-rail link stacks) are found
    # BEFORE we mutate the tree — injecting <mark> would change the link-text
    # ratios the detector measures.
    nav_ids = nav_element_ids(soup, resolved_url)
    hover_ids = hover_only_element_ids(soup)

    # Materialise the node list first — we mutate the tree while walking.
    for node in list(soup.find_all(string=True)):
        parent = node.parent
        if parent is None or parent.name in _SKIP_PARENTS:
            continue
        if not isinstance(node, NavigableString) or type(node) is not NavigableString:
            continue  # skip comments, CData etc.
        if _in_chrome(node, nav_ids, hover_ids):
            continue  # chrome or a recirculation link module — not editorial
        text = str(node)
        if not text.strip():
            continue
        frag_html = _fragment(text)
        if frag_html is None:
            continue
        frag = BeautifulSoup(frag_html, "html.parser")
        node.replace_with(frag)

    return str(soup), n_marks
