"""
Beta extraction pipeline — "collect all products, classify by context".

Instead of detecting widget *containers* first (which is fragile), this
pipeline anchors on every `data-ecom-product` node on the page, captures a
compact ancestor-context string for each, and passes the full list to the LLM
for classification + field extraction in a single call.

Classification rules (applied deterministically in code as a *hint*, verified
by the LLM):
  - Ancestor is <table> or div with summary-table class → table_widget
  - Ancestor has carousel class (swiper-slide etc.)  → carousel_card
  - Ancestor id/class contains "cta-builder"         → cta_builder
  - Element text contains "Featured Partner(s) [offer(s)]" → fpo
  - Otherwise                                        → product_card

The LLM receives: item_id, widget_type_hint, a short ancestor-context string,
and the trimmed outer HTML of the product node. It returns the full card
fields + a confirmed widget type.
"""

from __future__ import annotations

import json
import re
from typing import Any

from bs4 import BeautifulSoup, Tag
from openai import AsyncOpenAI

from app.ai.extract import clean_html
from app.core.config import settings

# ─── constants ───────────────────────────────────────────────────────────────

INTERNAL_DOMAINS = (
    "forbes.com/advisor",
    "forbes.com/health",
    "forbes.com/home-improvement",
)

MAX_PRODUCT_HTML_CHARS = 600  # trim per-product HTML — we rely mainly on structured data

# ─── ancestor-based classification ───────────────────────────────────────────

def _ancestor_context(el: Tag, max_depth: int = 8) -> str:
    """Return a compact string of ancestor tag+class+id tokens (innermost first)."""
    parts: list[str] = []
    cur = el.parent
    depth = 0
    while isinstance(cur, Tag) and depth < max_depth:
        seg = cur.name or ""
        if cur.get("id"):
            seg += f"#{cur.get('id')}"
        cls = " ".join(cur.get("class") or [])
        if cls:
            seg += f".{cls[:60]}"
        parts.append(seg)
        cur = cur.parent
        depth += 1
    return " > ".join(parts)


_CAROUSEL_TOKENS = {"swiper-slide", "slick-slide", "carousel-item", "er-slide"}
_CTA_BUILDER_TOKENS = {
    # Explicit widget-type names
    "cta-builder", "cta_builder",
    # Hero-banner / standalone CTA wrappers — specific enough not to
    # collide with `apply-cta-wrapper` / `card-cta-wrapper` etc. that
    # appear INSIDE product cards.
    "hb-cta-wrapper",
    "journey-cta", "journey-wrapper",
    "compare-cta", "compare-plans-cta",
    "advisor-cta-banner", "advisor-journey",
    # Forbes "Compare Buy ___" widgets (pre-existing-conditions, etc.)
    "compare-buy-travel-insurance",
    "compare-buy-",  # generic prefix catch-all for any compare-buy-X widget
    "compare-btn",   # the actual <a class="compare-btn"> button element
}

# itemBrand values that mark Forbes "internal journey" CTAs (lead-gen funnels,
# Compare Plans / Find Plans / Get Quote forms hosted by Forbes itself).
_JOURNEY_BRANDS = {
    "advisor internal journey",
    "has offers",
    "internal journey",
}
_STICKY_HEADER_TOKENS = {"sticky-cc-header", "sticky_cc_header"}
# Div-based comparison tables — keyed by the class fragment that appears in ancestor class strings.
# Returns a specific hint so mobile and desktop renders are tracked separately.
_DIV_TABLE_VARIANTS: list[tuple[re.Pattern, str]] = [
    # `table-container[\s-]+mob\b` matches BOTH `table-container-mob` (single
    # hyphenated class) AND `table-container mob` (two separate classes joined
    # by a space when we stringify). \b ensures we don't match `mobile-...`.
    (re.compile(r"summary-table_mob|table-container[\s-]+mob\b|mkpl-mobile-table-container",    re.IGNORECASE), "table_widget_mob"),
    (re.compile(r"summary-table_desk|table-container[\s-]+desk\b|mkpl-desktop-table-container", re.IGNORECASE), "table_widget_desk"),
    (re.compile(r"summary-table|mkpl-market-table|comparison-table|market-table",               re.IGNORECASE), "table_widget"),
]
_SPURIOUS_ITEM_ID_RE = re.compile(
    r"^(sjv|awin\d*|ziphearing|forbes|impact|bn5x|pxf|jdoqocy|linksynergy|qflm)$",
    re.IGNORECASE,
)

# Matches the exact editorial label that signals an FPO widget, in any capitalisation.
# Anchored to word boundaries so "unfeatured partner" or "featured partnership" won't fire.
_FPO_TEXT_RE = re.compile(
    r"\bfeatured\s+partners?\s*(offer|offers)?\b",
    re.IGNORECASE,
)


def _is_fpo(el: Tag) -> bool:
    """Return True only when the element's own text contains a 'Featured Partner(s)' label."""
    return bool(_FPO_TEXT_RE.search(el.get_text(" ", strip=True)))


def _is_text_only_node(el: Tag) -> bool:
    """True if the node's only real `<a href>` is a text/name link (no image).

    Required: the text anchor must point to a real URL (not empty, not "#").
    Excluded: any image-wrapping anchor or Button-Link anchor in the node.
    """
    has_text_link = False
    has_other_link = False
    for a in el.find_all("a", href=True, limit=20):
        href = (a.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        placement = (a.get("data-link-placement") or "").strip().lower()
        text = a.get_text(" ", strip=True)
        wraps_img = a.find("img") is not None
        if placement == "image link" or wraps_img:
            has_other_link = True
        elif placement == "button link":
            has_other_link = True
        elif text and _CTA_TEXT_RE.match(text):
            has_other_link = True
        elif text:
            has_text_link = True
        else:
            has_other_link = True
    return has_text_link and not has_other_link


def _is_image_only_node(el: Tag) -> bool:
    """True if the node's only real `<a href>` is the image-wrapping link.

    Required: the image anchor must point to a real URL (not empty, not "#").
    Excluded: any separate Button-Link or text/CTA anchor anywhere in the node.
    """
    has_image_link = False
    has_other_link = False
    for a in el.find_all("a", href=True, limit=20):
        href = (a.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        placement = (a.get("data-link-placement") or "").strip().lower()
        text = a.get_text(" ", strip=True)
        wraps_img = a.find("img") is not None
        if placement == "image link":
            has_image_link = True
        elif placement == "button link":
            has_other_link = True
        elif wraps_img and not text:
            has_image_link = True
        else:
            has_other_link = True
    return has_image_link and not has_other_link


def _classify_parent_widget(el: Tag) -> str:
    """Deterministic widget-type hint for the container the product lives in.

    Checks the element itself first, then walks ancestors. Returns the first
    match in priority order: carousel > table > cta_builder > fpo > product_card.
    """
    # Check the element itself AND its ancestors for carousel tokens
    for node in [el] + [p for p in el.parents if isinstance(p, Tag)]:
        cls = " ".join(node.get("class") or []).lower()
        if any(tok in cls for tok in _CAROUSEL_TOKENS):
            return "carousel_card"

    # If the data-ecom-product is on an <a> element directly, it's a button,
    # not a product card. Real product cards live inside <div> / <section>;
    # only standalone CTA links carry the attribute on the anchor itself
    # (e.g. <a class="compare-btn" data-ecom-product="...">).
    if el.name == "a":
        return "cta_builder"

    ancestors = [p for p in el.parents if isinstance(p, Tag)]
    # Include the element itself for cta_builder / sticky_header checks because
    # Forbes can put `class="hb-cta-wrapper"` directly on the data-ecom-product
    # node (e.g. hero-banner Compare-Plans CTA in advisor pages).
    self_and_ancestors = [el] + ancestors

    # CTA builder / sticky header — first hit wins.
    for anc in self_and_ancestors:
        cls = " ".join(anc.get("class") or []).lower()
        aid = (anc.get("id") or "").lower()
        if any(tok in cls or tok in aid for tok in _CTA_BUILDER_TOKENS):
            return "cta_builder"
        if any(tok in cls or tok in aid for tok in _STICKY_HEADER_TOKENS):
            return "sticky_header"

    # Div-based comparison tables — scan ALL ancestors per pattern so a specific
    # mob/desk wrapper higher up still beats a generic <table id="mkpl-market-table">
    # encountered earlier in the walk.
    for pattern, hint in _DIV_TABLE_VARIANTS:
        for anc in ancestors:
            cls = " ".join(anc.get("class") or []).lower()
            aid = (anc.get("id") or "").lower()
            if pattern.search(cls) or pattern.search(aid):
                return hint

    # Generic HTML <table> ancestor — last-resort fallback.
    if el.find_parent("table"):
        return "table_widget"

    # FPO: only when the product element itself carries the "Featured Partner(s)" label text.
    if _is_fpo(el):
        return "fpo"

    return "product_card"


def _classify_by_ancestor(el: Tag) -> tuple[str, bool, bool]:
    """Returns (widget_type_hint, is_image_only, is_text_only).

    Every node is classified by its physical parent widget. The is_image_only /
    is_text_only flags mark image-link / name-link wrapper nodes inside that
    parent widget without changing the widget classification.
    """
    return _classify_parent_widget(el), _is_image_only_node(el), _is_text_only_node(el)


# ─── gather product contexts ─────────────────────────────────────────────────

_CTA_TEXT_RE = re.compile(
    r"^\s*("
    r"shop(\s*now)?|view\s*(more|rates|deal|details|plans?|offer|prices?)|"
    r"learn\s*more|apply(\s*now)?|compare(\s*rates|\s*plans?)?|"
    r"go\s*to\s*site|see\s*(details|more|rates|plans?|offer)|"
    r"read\s*review|get\s*(started|quote|deal|offer|coupon)|"
    r"try\s*(now|free|it\s*now|it\s*free)|"
    r"sign\s*up(\s*now|\s*free)?|join(\s*now|\s*free)?|subscribe(\s*now)?|"
    r"buy(\s*now)?|order(\s*now)?|book(\s*now)?|claim(\s*offer|\s*deal)?|"
    r"start(\s*now|\s*free|\s*free\s*trial|\s*trial)?|"
    r"check(\s*price|\s*availability|\s*it\s*out)|find(\s*out\s*more)?|"
    r"explore|continue|register(\s*now)?|free\s*trial|free\s*quote|request\s*quote|"
    r"on\s+\w+(\s+\w+)?(['s]+)?\s+(website|site)"
    r")\s*$",
    re.IGNORECASE,
)


def _link_obj_from_anchor(a: Tag | None) -> dict[str, Any]:
    """Build a {url, link_type, nofollow, follow} dict from an <a> tag."""
    if a is None:
        return {"url": "", "link_type": "none", "nofollow": False, "follow": False}
    href = (a.get("href") or "").strip()
    if not href:
        return {"url": "", "link_type": "none", "nofollow": False, "follow": False}

    rel_attr = a.get("rel") or []
    if isinstance(rel_attr, str):
        rel_tokens = rel_attr.lower().split()
    else:
        rel_tokens = [t.lower() for t in rel_attr]
    nofollow = "nofollow" in rel_tokens

    href_low = href.lower()
    if href_low.startswith("/") or any(d in href_low for d in INTERNAL_DOMAINS):
        link_type = "internal"
    else:
        link_type = "external"

    return {
        "url": href,
        "link_type": link_type,
        "nofollow": nofollow,
        "follow": not nofollow,
    }


def _extract_link_signals(el: Tag) -> dict[str, Any]:
    """Pre-extract image / name / button / other links deterministically.

    Returns:
      image_link    — first anchor with placement="image link" or wrapping <img>
      name_link     — first anchor inside a *product-name* container
      button_links  — list of anchors with placement="button link" or CTA-verb text
      other_links   — any remaining anchors with real hrefs (catch-all)
    """
    image_a: Tag | None = None
    name_a: Tag | None = None
    button_anchors: list[Tag] = []
    classified: set[int] = set()

    for a in el.find_all("a", href=True, limit=30):
        href = (a.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        placement = (a.get("data-link-placement") or "").strip().lower()
        wraps_img = a.find("img") is not None

        if placement == "image link":
            # Forbes sometimes tags the product TITLE anchor as "Image Link"
            # even though it wraps text, not an <img>. Treat such anchors as
            # name links so the actual <a><img></a> further down gets the
            # image_link slot.
            text = a.get_text(" ", strip=True)
            if not wraps_img and text:
                if name_a is None:
                    name_a = a
                    classified.add(id(a))
                    continue
                # already have a name; let it fall through to other_links
            elif image_a is None:
                image_a = a
                classified.add(id(a))
                continue
            else:
                # secondary image anchor — let it fall to other_links
                pass
            continue
        if placement == "button link":
            button_anchors.append(a)
            classified.add(id(a))
            continue

        if name_a is None:
            ancestor_classes = ""
            ancestor_tags: list[str] = []
            cur = a
            for _ in range(5):
                if not isinstance(cur, Tag):
                    break
                ancestor_classes += " " + " ".join(cur.get("class") or [])
                ancestor_tags.append(cur.name or "")
                cur = cur.parent
            ac = ancestor_classes.lower()
            # Match the most common Forbes name/title containers:
            #   product-name, product-card-title, product-title, card-title,
            #   mkpl-product-name, mkpl-product-title, listing-title
            is_name_container = any(
                tok in ac for tok in (
                    "product-name", "product-card-title", "product-title",
                    "card-title", "listing-title", "item-title",
                    "brand-name", "er-card-brand-name", "mkpl-product-name",
                )
            )
            # Also accept a heading ancestor (h1..h6) that itself wraps the link —
            # Forbes uses <h3><a>...</a></h3> for the product title.
            in_heading = any(t in ("h1", "h2", "h3", "h4", "h5", "h6") for t in ancestor_tags)
            if is_name_container or in_heading:
                name_a = a
                classified.add(id(a))
                continue

        if image_a is None and wraps_img and not a.get_text(" ", strip=True):
            image_a = a
            classified.add(id(a))
            continue

        txt = a.get_text(" ", strip=True)
        if txt and _CTA_TEXT_RE.match(txt):
            # CTA-verb fallback: forbes table cells often render the CTA as a
            # plain <a>Learn More</a> with NO data-link-placement, only
            # data-ecom-conversion. We treat exact CTA-verb text as an actual
            # CTA button so those clicks aren't misclassified as "other".
            button_anchors.append(a)
            classified.add(id(a))
            continue

    # Catch-all: anchors not yet classified become other_links
    other_anchors: list[Tag] = []
    for a in el.find_all("a", href=True, limit=30):
        href = (a.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        if id(a) in classified:
            continue
        # Skip name_a if not yet captured but a is the name anchor (avoid dup)
        if a is name_a:
            continue
        other_anchors.append(a)

    return {
        "image_link": _link_obj_from_anchor(image_a),
        "name_link": _link_obj_from_anchor(name_a),
        "button_links": [_link_obj_from_anchor(a) for a in button_anchors],
        "other_links": [_link_obj_from_anchor(a) for a in other_anchors],
    }


_MOST_POPULAR_TEXT_RE = re.compile(r"\bmost\s+popular\b", re.IGNORECASE)


def _is_most_popular(el: Tag) -> bool:
    """True when the product card sits inside a Forbes `.popular-widget`
    wrapper (or has a `.popular-badge` descendant) signalling editorial
    emphasis. Tracked separately from the editorial superlative."""
    # `.popular-badge` / `.popular-widget` anywhere inside the product node
    for sel in [".popular-badge", ".popular-widget"]:
        for node in el.select(sel):
            txt = node.get_text(" ", strip=True)
            if _MOST_POPULAR_TEXT_RE.search(txt or ""):
                return True
    # Walk ancestors — the popular-widget may wrap the product card
    for anc in el.parents:
        if not isinstance(anc, Tag):
            continue
        cls = " ".join(anc.get("class") or []).lower()
        if "popular-widget" in cls:
            return True
    return False


def _extract_superlative(el: Tag) -> str:
    """Find the EDITORIAL superlative ("Best for X", "Editor's Pick", etc.)
    near the product element. Deliberately ignores `.popular-badge` /
    "Most Popular" text — that's tracked separately via `is_most_popular`.

    Priority order:
      1. `data-product-badge` attribute on any descendant <a> tag
      2. Generic badge / pill / tag / label class selectors
    """
    # 1. data-product-badge attribute (e.g. "Best for Insuring Higher Balances")
    for a in el.find_all(attrs={"data-product-badge": True}):
        val = (a.get("data-product-badge") or "").strip()
        if not val or val.upper() == "NA" or len(val) >= 80:
            continue
        if _MOST_POPULAR_TEXT_RE.search(val):
            continue
        return val
    # 2. Generic class selectors — skip anything that matches "popular-badge"
    #    so the editorial superlative doesn't get overwritten by emphasis text.
    for sel in [
        "[class*='badge']", "[class*='pill']", "[class*='tag']",
        "[class*='superlative']", "[class*='label']", "[class*='best-for']",
    ]:
        for badge in el.select(sel):
            cls = " ".join(badge.get("class") or []).lower()
            if "popular-badge" in cls or "popular-widget" in cls:
                continue
            txt = badge.get_text(" ", strip=True)
            if not txt or len(txt) >= 80:
                continue
            if _MOST_POPULAR_TEXT_RE.search(txt):
                continue
            return txt
    return ""


def _is_anchor_only_node(el: Tag) -> bool:
    """True when every <a href> inside this node is a pure same-page jump link.

    A pure jump link is one whose href starts with '#' (e.g. '#sennheiser_section').
    These represent table-of-contents wrappers and should be skipped.

    Absolute URLs that merely contain a fragment (e.g.
    'https://forbes.com/some/page/#found') are NOT pure jump links — Forbes uses
    them for products whose CTA points to an internal review section. Those are
    real products and must be kept.
    """
    hrefs = [(a.get("href") or "").strip() for a in el.find_all("a", href=True, limit=10)]
    if not hrefs:
        return False
    return all(h.startswith("#") or not h for h in hrefs)


_TITLE_CLASS_RE = re.compile(
    r"(product-card-title|product-title|card-title|listing-title|item-title|"
    r"cc-card__title|er-card-brand-name|mkpl-product-name|product-name)",
    re.IGNORECASE,
)

# Footnotes / sources / citations sections that carry data-ecom-product on each
# <li> for click tracking. These are NOT product widgets and should be skipped.
_FOOTNOTE_CLASS_RE = re.compile(
    r"(footnote|footnotes-wrapper|source__container|addsource-wrapper|"
    r"references-wrapper|citation)",
    re.IGNORECASE,
)


def _is_footnote_node(el: Tag) -> bool:
    """True if this data-ecom-product node lives inside a footnote/sources block."""
    own_id = (el.get("id") or "").lower()
    if own_id.startswith("footnote") or own_id.startswith("citation"):
        return True
    own_cls = " ".join(el.get("class") or []).lower()
    if _FOOTNOTE_CLASS_RE.search(own_cls):
        return True
    for anc in el.parents:
        if not isinstance(anc, Tag):
            continue
        anc_id = (anc.get("id") or "").lower()
        anc_cls = " ".join(anc.get("class") or []).lower()
        if anc_id.startswith("footnote") or anc_id == "footnote":
            return True
        if _FOOTNOTE_CLASS_RE.search(anc_cls) or _FOOTNOTE_CLASS_RE.search(anc_id):
            return True
    return False


def _extract_title_text(el: Tag) -> str:
    """Pre-extract the visible product title from common Forbes title containers.

    Looks for the first descendant whose class matches a known title pattern
    (product-card-title H3, cc-card__title, mkpl-product-name, etc.) and
    returns its trimmed text. Used as a reliable product_name fallback when
    the data-ecom-product JSON's itemName is empty or unhelpful.
    """
    for descendant in el.find_all(True, limit=40):
        cls = " ".join(descendant.get("class") or [])
        if cls and _TITLE_CLASS_RE.search(cls):
            txt = descendant.get_text(" ", strip=True)
            if txt and len(txt) < 200:
                return txt
    return ""


def gather_product_contexts(html: str) -> list[dict[str, Any]]:
    """Find all data-ecom-product nodes, classify each, deduplicate.

    Returns one context dict per unique (item_id, widget_type) pair —
    so the same product appearing in both the table and the carousel yields
    two entries (desired), but mobile + desktop renders of the same widget
    yield only one (deduped by item_id + widget_type).

    Each context is compact: structured signals from data-ecom-product JSON
    plus a short HTML snippet, ancestor path, CTA link, and superlative.
    """
    soup = BeautifulSoup(html, "lxml")
    contexts: list[dict[str, Any]] = []

    for el in soup.select("[data-ecom-product]"):
        # Skip nodes inside footnote / sources / citations blocks — those carry
        # data-ecom-product for click tracking but aren't product widgets.
        if _is_footnote_node(el):
            continue
        # Skip nodes whose only links are same-page jump anchors (#section).
        if _is_anchor_only_node(el):
            continue

        raw_attr = (el.get("data-ecom-product") or "").strip()

        # Parse structured data from the attribute
        structured: dict[str, Any] = {}
        try:
            structured = json.loads(raw_attr)
        except Exception:
            structured = {}

        widget_type, is_image_only, is_text_only = _classify_by_ancestor(el)
        # NOTE: itemBrand="Advisor Internal Journey" / "Has Offers" is NOT
        # by itself a cta_builder signal — Forbes uses those labels as the
        # *network* on any link that routes through their internal funnel,
        # which includes most product-card Apply Now buttons. We rely on
        # class-based detection (hb-cta-wrapper, journey-cta, cta-wrapper,
        # etc.) to identify genuine CTA banner widgets.

        # Build compact context
        el_html = str(el)
        if len(el_html) > MAX_PRODUCT_HTML_CHARS:
            el_html = el_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

        title_hint = _extract_title_text(el)
        # Fallback chain for item_id (used as a stable display key):
        #   itemId from JSON  →  itemName from JSON  →  visible product title
        # We deliberately do NOT fall back to raw_attr here — that would dump
        # the entire data-ecom-product JSON dict into the Product ID column.
        item_id = (
            structured.get("itemId")
            or structured.get("itemName")
            or title_hint
            or ""
        )

        # Article-section id — used by _promote_section_siblings to group
        # contexts that share a comparison-table layout even when only some of
        # them have monetised responsive-table renders.
        article_section_id = ""
        for anc in el.parents:
            if not isinstance(anc, Tag):
                continue
            cls = " ".join(anc.get("class") or []).lower()
            aid = (anc.get("id") or "").lower()
            if "article-section" in cls and aid:
                article_section_id = aid
                break

        # 0 (or "0") starRating from the data layer means "no rating present"
        # — Forbes uses it as a default. Don't propagate as a real rating.
        star_raw = structured.get("starRating")
        star_str = "" if star_raw in (None, 0, "0", "") else str(star_raw)

        contexts.append(
            {
                # Structured signals — LLM reads these directly
                "item_id": item_id,
                "item_name": structured.get("itemName", ""),
                "item_brand": structured.get("itemBrand", ""),
                "star_rating": star_str,
                "affiliation": structured.get("affiliation", ""),
                # Classification
                "widget_type_hint": widget_type,
                "is_image_only": is_image_only,
                "is_text_only": is_text_only,
                "is_most_popular": _is_most_popular(el),
                "ancestor_context": _ancestor_context(el),
                "_article_section_id": article_section_id,
                # Pre-extracted from DOM — authoritative, model should use as-is
                "link_signals": _extract_link_signals(el),
                "superlative_hint": _extract_superlative(el),
                "title_text_hint": title_hint,
                # Small HTML snippet for context the LLM might need
                "html_snippet": el_html,
            }
        )

    return contexts


# itemId / itemName values that mark a node as a *generic* widget-level CTA
# rather than a real product (e.g. the "Compare Plans" funnel that Forbes
# replicates on every table row). Used to decide whether a <tr> already has a
# product-specific data-ecom-product or only the shared CTA.
_GENERIC_CTA_IDS = {"forbes", "advisor", "find the best credit cards"}


def _is_product_specific_ecom_node(el: Tag) -> bool:
    """True when a data-ecom-product node names a real product, not the
    page-level generic Compare Plans / Find Plans CTA replicated per row."""
    attr = el.get("data-ecom-product") or ""
    try:
        d = json.loads(attr)
    except Exception:
        return False
    iid = (d.get("itemId") or "").strip().lower()
    iname = (d.get("itemName") or "").strip().lower()
    if iid in _GENERIC_CTA_IDS or iname in _GENERIC_CTA_IDS:
        return False
    if not iid and not iname:
        return False
    return True


def _promote_section_siblings(contexts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Promote product_card contexts to a sibling table_widget classification.

    Forbes sometimes renders a comparison table where every row uses an
    identical `cc-wrapper` ancestor (so they all classify as product_card),
    AND ALSO duplicates the monetised rows in responsive table containers
    (which classify as table_widget_mob / table_widget_desk). Unmonetised
    rows in the same visible table only have the cc-wrapper render and would
    otherwise stay stuck in product_card.

    Heuristic: if any context in an article-section is a table_widget_*, copy
    every product_card in the same article-section into that table type —
    skipping item_ids that already exist there to avoid duplicates.
    """
    by_section: dict[str, list[dict[str, Any]]] = {}
    for c in contexts:
        sec = c.get("_article_section_id") or ""
        if not sec:
            continue
        by_section.setdefault(sec, []).append(c)

    promoted: list[dict[str, Any]] = []
    for sec, group in by_section.items():
        # Find the dominant table widget type in this section, if any.
        table_types = [c["widget_type_hint"] for c in group
                       if c["widget_type_hint"].startswith("table_widget")]
        if not table_types:
            continue
        target_type = max(set(table_types), key=table_types.count)

        existing_ids_in_target = {
            c.get("item_id") for c in group
            if c["widget_type_hint"] == target_type
        }
        for c in group:
            if c["widget_type_hint"] != "product_card":
                continue
            if c.get("item_id") and c["item_id"] in existing_ids_in_target:
                continue
            promoted_ctx = dict(c)
            promoted_ctx["widget_type_hint"] = target_type
            promoted_ctx["_promoted_from"] = "product_card"
            promoted.append(promoted_ctx)
    return promoted


def _synthesize_missing_table_rows(html: str, contexts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Backfill table rows that lack their own product-specific data-ecom-product.

    Forbes sometimes only tags monetised rows in a comparison table, leaving
    unmonetised rows (e.g. an editorial pick that doesn't pay an affiliate)
    in the same table without a product-level data-ecom-product node — only
    the generic Compare Plans CTA. Visually those rows still appear in the
    table; they just don't get extracted from the data-ecom-product anchor.

    This pass walks every <table> that already contains at least one
    product-specific data-ecom-product, then for every <tr> in that table that
    lacks its own product-specific node we synthesize a context from the
    visible row HTML (image link, name link, rating, title).
    """
    soup = BeautifulSoup(html, "lxml")
    synthesized: list[dict[str, Any]] = []

    for table in soup.find_all("table"):
        product_nodes_in_table = [
            ep for ep in table.select("[data-ecom-product]")
            if _is_product_specific_ecom_node(ep)
        ]
        if not product_nodes_in_table:
            # Not a product table at all — skip.
            continue

        # Set of <tr> elements that already carry at least one product-specific
        # data-ecom-product anywhere in their subtree.
        captured_trs = set()
        for ep in product_nodes_in_table:
            tr = ep.find_parent("tr")
            if tr is not None:
                captured_trs.add(id(tr))

        for tr in table.find_all("tr"):
            if id(tr) in captured_trs:
                continue
            # Skip header rows (no <td> direct children, or <th> only)
            if not tr.find("td"):
                continue
            # Skip rows that don't look like a product row (need at least an
            # image OR a product-name container — otherwise it's a header /
            # footer / divider).
            has_image = bool(tr.find("img"))
            title_hint = _extract_title_text(tr)
            if not has_image and not title_hint:
                continue

            # Inherit the widget classification from the first product node
            # in this same table — e.g. if other rows are table_widget_desk,
            # the synthesized one should be too.
            widget_type = "table_widget"
            for ep in product_nodes_in_table:
                wt, _, _ = _classify_by_ancestor(ep)
                if wt.startswith("table_widget"):
                    widget_type = wt
                    break

            link_signals = _extract_link_signals(tr)
            tr_html = str(tr)
            if len(tr_html) > MAX_PRODUCT_HTML_CHARS:
                tr_html = tr_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

            # Try to pull a numeric rating from any [class*=rating] descendant.
            rating = ""
            for rel in tr.select("[class*='rating']"):
                m = re.search(r"\b\d+(?:\.\d+)?\b", rel.get_text(" ", strip=True))
                if m and 0 < float(m.group(0)) <= 5.0:
                    rating = m.group(0)
                    break

            item_id = title_hint or f"synthetic_{len(synthesized) + 1}"

            synthesized.append({
                "item_id": item_id,
                "item_name": title_hint,
                "item_brand": "",
                "star_rating": rating,
                "affiliation": "",
                "widget_type_hint": widget_type,
                "is_image_only": False,
                "is_text_only": False,
                "is_most_popular": _is_most_popular(tr),
                "ancestor_context": _ancestor_context(tr),
                "link_signals": link_signals,
                "superlative_hint": _extract_superlative(tr),
                "title_text_hint": title_hint,
                "html_snippet": tr_html,
                "_synthetic": True,  # debug flag — not part of the schema
            })

    return synthesized


def _empty_link() -> dict[str, Any]:
    return {"url": "", "link_type": "none", "nofollow": False, "follow": False}


def _has_url(link: dict[str, Any] | None) -> bool:
    return bool(link and link.get("url"))


def _collapse_table_rows(contexts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collapse adjacent table-cell contexts into one product-row context.

    Forbes comparison tables emit one data-ecom-product per cell (image, name,
    button(s)), so a single product row produces 3-4 contexts. This pass walks
    contexts in DOM order and merges each image-cell + following text/button
    cells (until the next image cell of the same widget type) into one row.

    Non-table contexts pass through unchanged.
    """
    out: list[dict[str, Any]] = []
    i = 0
    while i < len(contexts):
        c = contexts[i]
        wt = c.get("widget_type_hint", "")
        if wt.startswith("table_widget") and c.get("is_image_only"):
            row_cells = [c]
            j = i + 1
            while j < len(contexts):
                nxt = contexts[j]
                if nxt.get("widget_type_hint") != wt:
                    break
                if nxt.get("is_image_only"):
                    break
                row_cells.append(nxt)
                j += 1
            out.append(_merge_row_cells(row_cells))
            i = j
        else:
            out.append(c)
            i += 1
    return out


def _merge_row_cells(cells: list[dict[str, Any]]) -> dict[str, Any]:
    """Merge image / text / button cell contexts into one row context.

    The image cell is cells[0] (collapse rule). The text cell (is_text_only)
    contributes the product name + brand. Button cells contribute button_links.
    All anchors not classified as image/name/button bubble up into other_links.
    """
    img_cell = cells[0]
    name_cell = next((c for c in cells if c.get("is_text_only")), None)
    base = name_cell or img_cell

    image_link = img_cell["link_signals"].get("image_link") or _empty_link()
    name_link = (name_cell or img_cell)["link_signals"].get("name_link") or _empty_link()

    button_links: list[dict[str, Any]] = []
    other_links: list[dict[str, Any]] = []
    for c in cells:
        ls = c.get("link_signals") or {}
        for bl in ls.get("button_links") or []:
            if _has_url(bl):
                button_links.append(bl)
        for ol in ls.get("other_links") or []:
            if _has_url(ol):
                other_links.append(ol)

    # If the image cell still has a name link the image-cell anchor was actually
    # a name anchor — promote it. Same for button anchors hidden in image cells.
    if not _has_url(name_link):
        for c in cells:
            ls = c.get("link_signals") or {}
            n = ls.get("name_link")
            if _has_url(n):
                name_link = n
                break

    merged = dict(base)
    merged["link_signals"] = {
        "image_link": image_link,
        "name_link": name_link,
        "button_links": button_links,
        "other_links": other_links,
    }
    merged["is_image_only"] = False
    merged["is_text_only"] = False
    # If any merged cell sat inside a popular-widget, propagate the flag to the
    # collapsed product card.
    merged["is_most_popular"] = any(bool(c.get("is_most_popular")) for c in cells)
    # Prefer the title-text hint from the name cell (it carries the visible
    # product-card-title H3) over the image cell's hint, which is often blank.
    title_hint = ""
    for c in cells:
        h = c.get("title_text_hint") or ""
        if h:
            title_hint = h
            break
    if title_hint:
        merged["title_text_hint"] = title_hint
    merged["collapsed_from_cells"] = len(cells)
    # Prefer the name cell's identity for downstream display
    if name_cell:
        merged["item_id"] = name_cell.get("item_id") or img_cell.get("item_id")
        merged["item_name"] = name_cell.get("item_name") or img_cell.get("item_name")
    return merged


# ─── schema ──────────────────────────────────────────────────────────────────

_LINK_OBJ = {
    "type": "object",
    "additionalProperties": False,
    "properties": {
        "url": {"type": "string"},
        "link_type": {"type": "string", "enum": ["internal", "external", "none"]},
        "nofollow": {"type": "boolean"},
        "follow": {"type": "boolean"},
    },
    "required": ["url", "link_type", "nofollow", "follow"],
}


def _build_schema() -> dict[str, Any]:
    return {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "cards": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {
                        "item_id": {"type": "string"},
                        "card_type": {
                            "type": "string",
                            "enum": [
                                "product_card",
                                "table_widget",
                                "table_widget_mob",
                                "table_widget_desk",
                                "carousel_card",
                                "cta_builder",
                                "sticky_header",
                                "fpo",
                                "credit_card_fpo",
                            ],
                        },
                        "is_image_only": {"type": "boolean"},
                        "is_text_only": {"type": "boolean"},
                        "is_most_popular": {"type": "boolean"},
                        "listing_section": {
                            "type": "string",
                            "enum": ["main", "carousel"],
                        },
                        "carousel_rail_index": {"type": "integer"},
                        "position": {"type": "integer"},
                        "is_monetised": {"type": "boolean"},
                        "network": {"type": "string"},
                        "brand_name": {"type": "string"},
                        "product_name": {"type": "string"},
                        "superlative": {"type": "string"},
                        "star_rating": {"type": "string"},
                        "has_cta": {"type": "boolean"},
                        "cta_text": {"type": "string"},
                        "has_promotion": {"type": "boolean"},
                        "promotion_text": {"type": "string"},
                    },
                    "required": [
                        "item_id", "card_type", "is_image_only", "is_text_only", "is_most_popular",
                        "listing_section", "carousel_rail_index", "position", "is_monetised",
                        "network", "brand_name", "product_name", "superlative",
                        "star_rating", "has_cta", "cta_text",
                        "has_promotion", "promotion_text",
                    ],
                },
            }
        },
        "required": ["cards"],
    }


# ─── prompt ──────────────────────────────────────────────────────────────────

_SYSTEM_PROMPT = """You are a precise extraction engine for Forbes content pages.

You will receive N numbered product contexts. Each context was found via a
data-ecom-product attribute in the page HTML. The SAME product may appear
multiple times with different widget_type_hints (e.g. once in a carousel,
once in a table, once as a product card) — these are DIFFERENT widget instances
and must each produce their own card in the output.

CRITICAL: you MUST output exactly N cards — one per context, in the same order.
Context #1 → cards[0], context #2 → cards[1], etc. Never skip, merge, or add.

For EACH context:

1. CLASSIFY card_type — use widget_type_hint as the authoritative answer
   (it was computed deterministically from the DOM). Only override if the
   ancestor_context or html_snippet clearly contradicts it:
   - "carousel_card"      if ancestor has swiper-slide / slick-slide / er-slide
   - "table_widget"      if ancestor has <table> or generic div-table class
   - "table_widget_mob"  if ancestor class contains summary-table_mob (mobile render)
   - "table_widget_desk" if ancestor class contains summary-table_desk (desktop render)
   - "cta_builder"       if ancestor id/class has cta-builder
   - "sticky_header"     if ancestor class has sticky-cc-header
   - "fpo"               if html_snippet contains "Featured Partner" label/badge
   - "product_card"      otherwise

   is_image_only:   copy from the input context VERBATIM (boolean).
   is_text_only:    copy from the input context VERBATIM (boolean).
   is_most_popular: copy from the input context VERBATIM (boolean). This is the
                    Forbes "MOST POPULAR" wrapper flag — a visual emphasis
                    indicator, NOT a superlative. Never put "Most Popular" in
                    the `superlative` field.

2. EXTRACT fields:
   - product_name: the FULL product name as shown on the card. DO NOT strip
     the brand from it. Source order:
       1. `title_text_hint` if non-empty (extracted from product-card-title /
          cc-card__title / mkpl-product-name / similar headings)
       2. `item_name` from the data-ecom-product JSON
       3. The visible H3/H4 title in `html_snippet` as a last resort
     Examples: "Sennheiser All-Day Clear", "Sony CRE-E10",
     "Hilton Honors American Express Card", "American Express® High Yield
     Savings Account". Never invent or shorten.
   - brand_name: the provider/manufacturer brand the user sees on the card.
     ALWAYS populate brand_name (never leave it blank if a name is visible).
     RULE:
       1) Decide network first:
          If `item_brand` is one of the partner-network labels — Rakuten,
          Impact, CJ, Commission Junction, Fintel, Tune, Short.io, Awin,
          ZipHearing, "Has Offers", "Advisor Internal Journey" — set the
          canonical network in `network` and IGNORE item_brand for brand_name.
          Otherwise set network=''.
       2) Pick brand_name in this order:
          a) If `item_brand` is non-empty AND it is NOT a partner network,
             use `item_brand` verbatim.
          b) Otherwise infer the brand from the start of `product_name` /
             `title_text_hint`. Examples:
                "Sennheiser All-Day Clear" → "Sennheiser"
                "Sony CRE-E10"             → "Sony"
                "Elehear Beyond"           → "Elehear"
                "Phonak Audéo Sphere Infinio" → "Phonak"
                "Synchrony High Yield Savings" → "Synchrony"
             For credit cards the brand is usually the issuer
             (American Express / Capital One / Chase / Citi / Discover).
     If no distinct product_name exists, set product_name = brand_name.
   - superlative: the EDITORIAL classification — what the product is "best for".
     Examples: "Best Overall", "Best For X", "Editor's Pick", "Best for Insuring
     Higher Balances". Use superlative_hint if present; otherwise extract from
     `data-product-badge` attribute or badge text in the snippet. NEVER put
     "Most Popular" / "MOST POPULAR" here — that goes in `is_most_popular`. "" if none.
   - star_rating: use the star_rating field directly. "" if blank.
   - has_cta / cta_text: primary CTA button text (Shop Now / View More / etc.).
   - is_monetised: true if any link in `link_signals` has
     link_type == "external". Look at link_signals.button_links,
     link_signals.image_link, link_signals.name_link, and link_signals.other_links.
   - DO NOT emit image_link, name_link, button_links, or other_links in your
     output. The server will inject those deterministically from the input
     `link_signals` after you respond. This keeps responses compact and
     prevents URL truncation.
   - network: ONLY one of Rakuten/Impact/CJ/Fintel/Tune/Short.io if affiliation
     field matches. Otherwise "".
   - has_promotion / promotion_text: LTO or promo text if visible. Usually false/"".

3. POSITION:
   - listing_section: "carousel" for carousel_card, "main" for all others.
   - carousel_rail_index: 1 for first carousel, 2 for second, 0 for non-carousel.
   - position: 1-based within each card_type family, preserving input order.
     (all product_card share one counter, all table_widget share one, etc.)
"""


# ─── main extraction function ─────────────────────────────────────────────────

async def extract_beta(
    url: str,
    html: str,
    *,
    model_override: str | None = None,
) -> dict[str, Any]:
    """Beta extraction: collect all data-ecom-product nodes → single LLM classification + extraction call.

    Returns content-catalogue-compatible {url, cards, other_promotions, debug} dict.
    """
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")

    import time
    started_at = time.time()

    raw_contexts = gather_product_contexts(html)
    contexts = _collapse_table_rows(raw_contexts)
    if not contexts:
        return {
            "url": url,
            "cards": [],
            "other_promotions": [],
            "debug": {"note": "no data-ecom-product nodes found"},
        }

    client = AsyncOpenAI(api_key=settings.openai_api_key)
    model_name = model_override or settings.openai_model
    schema = _build_schema()

    # Number each context explicitly so the model can map input → output
    numbered = [{"#": i + 1, **c} for i, c in enumerate(contexts)]
    contexts_text = json.dumps(numbered, ensure_ascii=False, indent=2)
    n = len(contexts)

    resp = await client.responses.create(
        model=model_name,
        input=[
            {
                "role": "system",
                "content": [{"type": "input_text", "text": _SYSTEM_PROMPT}],
            },
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": f"Page URL: {url}"},
                    {
                        "type": "input_text",
                        "text": f"Total contexts: {n}. You MUST output exactly {n} cards.\n"
                                "Schema:\n" + json.dumps(schema),
                    },
                    {
                        "type": "input_text",
                        "text": f"Product contexts (#{1} to #{n}):\n" + contexts_text,
                    },
                ],
            },
        ],
        text={
            "format": {
                "type": "json_schema",
                "name": "beta_content_extract",
                "schema": schema,
            }
        },
        # No max_output_tokens cap — links are merged in Python so each card is
        # ~50-150 tokens of pure metadata. Let the API use its model default.
    )

    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    resp_status = getattr(resp, "status", None)
    incomplete = getattr(resp, "incomplete_details", None)
    usage = getattr(resp, "usage", None)
    try:
        data = json.loads(text)
    except Exception:
        data = {"cards": []}

    cards = data.get("cards", []) or []

    # Inject link_signals back into each card in input order. The LLM no longer
    # emits links (huge token savings), so we merge them deterministically here.
    for i, card in enumerate(cards):
        if i >= len(contexts):
            break
        ls = contexts[i].get("link_signals") or {}
        card["image_link"] = ls.get("image_link") or _empty_link()
        card["name_link"] = ls.get("name_link") or _empty_link()
        card["button_links"] = list(ls.get("button_links") or [])
        card["other_links"] = list(ls.get("other_links") or [])

    duration_ms = int((time.time() - started_at) * 1000)

    # Surface every token field the Responses API exposes — useful for evals
    # later (cost analysis, cache-hit rate, reasoning vs output split, etc.).
    def _opt_attr(obj: Any, name: str) -> Any:
        return getattr(obj, name, None) if obj else None

    in_details = _opt_attr(usage, "input_tokens_details") if usage else None
    out_details = _opt_attr(usage, "output_tokens_details") if usage else None

    return {
        "url": url,
        "cards": cards,
        "other_promotions": [],
        "debug": {
            "raw_contexts": len(raw_contexts),
            "contexts_sent": len(contexts),
            "cards_returned": len(cards),
            "widget_type_hints": {
                c["widget_type_hint"]: sum(1 for x in contexts if x["widget_type_hint"] == c["widget_type_hint"])
                for c in contexts
            },
            "response_status": resp_status,
            "incomplete_reason": getattr(incomplete, "reason", None) if incomplete else None,
            # Token usage — for evals
            "model": model_name,
            "input_tokens": _opt_attr(usage, "input_tokens"),
            "output_tokens": _opt_attr(usage, "output_tokens"),
            "total_tokens": _opt_attr(usage, "total_tokens"),
            "cached_input_tokens": _opt_attr(in_details, "cached_tokens"),
            "reasoning_tokens": _opt_attr(out_details, "reasoning_tokens"),
            "duration_ms": duration_ms,
        },
    }
