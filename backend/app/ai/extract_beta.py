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

import asyncio
import json
import re
import time
from typing import Any

from bs4 import BeautifulSoup, Tag
from loguru import logger
from openai import AsyncOpenAI

from app.ai.extract import clean_html
from app.core.config import settings

# ─── constants ───────────────────────────────────────────────────────────────

INTERNAL_DOMAINS = (
    "forbes.com/advisor",
    "forbes.com/health",
    "forbes.com/home-improvement",
)

MAX_PRODUCT_HTML_CHARS = 5000  # safety cap — prevent truly runaway nodes, not a real budget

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

# Forbes-internal "Get Matched" / "Find a …" CTA banners. These carry a
# `data-ecom-product` attribute with a generic itemId ("forbes", "advisor",
# etc.) rather than a real product — they're funnel entry points, not
# products. The wrapping div uses one of these class hooks, paired with the
# generic itemId/itemName signal below in `_classify_parent_widget`.
_HEADER_CTA_TOKENS = {
    "analyze-button-wrap",   # debt-relief "Get Matched Now" header CTA
    "matched-cta-wrap",      # observed variant
    "get-matched-cta",
    "header-cta-banner",
}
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
    r"^("
    # Known affiliate-network / tracking-domain IDs (enumerated)
    r"sjv|awin\d*|ziphearing|forbes|impact|bn5x|pxf|jdoqocy|linksynergy|qflm|"
    r"anrdoezrs|kqzyfj|dpbolvw|ewqqe8trk|greenwebbs|8utb|amazon|"
    # Generic pattern: short all-lowercase alphanumeric with an embedded digit —
    # matches Rakuten/Pepperjam/Ascend style IDs like "ewqqe8trk", "bn5x", "awin2".
    # The digit-in-middle requirement avoids matching real lowercase brand names like
    # "humana" or "cigna" that contain no digits.
    r"[a-z]{2,7}\d+[a-z0-9]{1,7}|[a-z0-9]{1,5}\d{2,}[a-z]{1,5}"
    r")$",
    re.IGNORECASE,
)

# Matches the exact editorial label that signals an FPO widget, in any capitalisation.
# Anchored to word boundaries so "unfeatured partner" or "featured partnership" won't fire.
_FPO_TEXT_RE = re.compile(
    r"\bfeatured\s+(?:partner|sponsor)s?\s*(offer|offers)?\b",
    re.IGNORECASE,
)

# Forbes wraps every Featured Partner Offers widget in containers with very
# specific ids/classes. The `data-ecom-product` attribute lives on an inner
# element so the text-based check almost never matches — we need to walk
# ancestors and look for these Forbes-specific markers.
# CMS componentType values that denote a genuine single-product editorial card
# widget (e.g. "Generic Product Widget", "Sniper Product Widget"). These cards
# can render a decorative "FEATURED PARTNER OFFER" badge label in their markup
# without being a Featured Partner Offer — see the guard in `_fpo_label`.
_PRODUCT_WIDGET_TYPE_RE = re.compile(r"\bproduct widget\b", re.IGNORECASE)

# Finder.com network comparison widgets render inside a cross-origin <iframe>
# whose body never reaches the archived DOM — only the src URL survives. The
# path encodes the publisher/network slug and the widget slug, e.g.
#   https://www.finder.com/uk/network/forbes_uk/best-current-accounts-table?...
# → group(1)="forbes_uk" (network), group(2)="best-current-accounts-table".
_FINDER_IFRAME_SRC_RE = re.compile(
    r"finder\.com/[^?\"']*?/network/([^/?\"']+)/([^/?\"']+)",
    re.IGNORECASE,
)

_FPO_ID_RE = re.compile(r"^featured-?partners?$", re.IGNORECASE)
_FPO_CLASS_RE = re.compile(
    r"(?:^|\s|-)(?:"
    r"featured-?partners?-card|"
    r"multi-featured-products|"
    r"featured-?partners?-container|"
    r"fp-wrapper|"
    r"featured-widget"          # Forbes Health sniper FPO ("Featured Sponsor Offer")
    r")(?:$|\s|-)",
    re.IGNORECASE,
)


def _ecom_container_label(node: Tag) -> str:
    """The CMS `data-ecom-container` widget label (componentTitle/componentType).

    Forbes authors a structured `data-ecom-container` JSON blob on each widget's
    wrapping div, e.g. `{"componentTitle":"Featured Partner Offer",
    "componentType":"Compare Card Widget ShortCode"}`. This is a precise,
    per-widget label written by the CMS — not free-form page text — so matching
    against it cannot bleed across into a neighbouring section. Returns the
    joined componentTitle + componentType, or "" if the attribute is absent.
    """
    raw = node.get("data-ecom-container")
    if not raw:
        return ""
    try:
        data = json.loads(raw)
    except Exception:
        return raw  # fall back to the raw string; the anchored regex still applies
    return " ".join(
        str(data.get(k, "")).strip()
        for k in ("componentTitle", "componentType")
        if data.get(k)
    ).strip()


_CTA_HEADING_CLASS_RE = re.compile(
    r"(cta-builder__title|sticky-cta-heading|cta-builder__heading)",
    re.IGNORECASE,
)


def _ecom_container_component_title(node: Tag) -> str:
    """The CMS `componentTitle` (only) from the nearest `data-ecom-container`
    ancestor (self included). Unlike `_ecom_container_label`, this returns just
    the human-readable title, not the joined title+type."""
    for anc in [node] + [p for p in node.parents if isinstance(p, Tag)]:
        if isinstance(anc, Tag) and anc.name == "body":
            break
        raw = anc.get("data-ecom-container")
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue
        title = (str(data.get("componentTitle") or "")).strip()
        if title:
            return title
    return ""


def _ecom_container_component_type(node: Tag) -> str:
    """The CMS `componentType` from the nearest `data-ecom-container` ancestor
    (self included), e.g. "Generic Product Widget", "Compare Card Widget". "" if
    no ancestor carries the attribute or none defines a componentType."""
    for anc in [node] + [p for p in node.parents if isinstance(p, Tag)]:
        if isinstance(anc, Tag) and anc.name == "body":
            break
        raw = anc.get("data-ecom-container")
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue
        ctype = (str(data.get("componentType") or "")).strip()
        if ctype:
            return ctype
    return ""


def _cta_builder_title(el: Tag) -> str:
    """Authoritative visible title for a CTA-builder banner widget.

    The `data-ecom-product` `itemName` on a CTA-builder wrapper is an unreliable
    click-tracking artifact: it sometimes echoes a stale/leftover product slug
    (e.g. "greenlight family cash card") rather than the banner's actual visible
    heading (e.g. "Discover The Best First Credit Cards"). The CMS `componentTitle`
    on the wrapping `data-ecom-container`, the visible heading element, and the
    CTA button's `data-title` all carry the real banner title — prefer those, in
    that order. Returns "" if none is present (caller keeps the existing chain).
    """
    # 1. CMS componentTitle on the wrapping container (precise, per-widget).
    title = _ecom_container_component_title(el)
    if title:
        return title
    # 2. Visible heading element inside the widget.
    for desc in el.find_all(True, limit=40):
        cls = " ".join(desc.get("class") or [])
        if cls and _CTA_HEADING_CLASS_RE.search(cls):
            txt = desc.get_text(" ", strip=True)
            if txt and len(txt) < 200:
                return txt
    # 3. The CTA button's data-title attribute.
    btn = el.find(attrs={"data-title": True})
    if btn is not None:
        txt = (btn.get("data-title") or "").strip()
        if txt and len(txt) < 200:
            return txt
    return ""


def _fpo_badge_text(node: Tag) -> str:
    """The visible Featured-Partner badge phrase for a structurally-detected FPO.

    Forbes prints the literal badge (e.g. "FEATURED PARTNER OFFER") in a
    dedicated label element. Read it so we capture the exact wording — including
    a trailing "Offer" that a hardcoded "Featured Partner" would drop — and
    normalise it to title case. Falls back to the canonical "Featured Partner"
    when the matched node carries the marker class/id but no visible badge text.
    """
    candidates: list[str] = []
    badge = node.find(class_=re.compile(r"featured-(?:widget|partners?)-label", re.IGNORECASE))
    if badge is not None:
        candidates.append(badge.get_text(" ", strip=True))
    candidates.append(node.get_text(" ", strip=True))
    for txt in candidates:
        m = _FPO_TEXT_RE.search(txt or "")
        if m:
            return " ".join(w.capitalize() for w in m.group(0).split())
    return "Featured Partner"


def _fpo_label(el: Tag) -> str:
    """Return the Featured-Partner banner label if this node is inside an FPO
    widget, else "".

    Detection sources (self + ancestors, stops at <body>), in order:
      1. Forbes FPO marker id/class on the node or any ancestor (structural).
      2. The CMS `data-ecom-container` componentTitle/componentType on any
         ancestor carrying the "Featured Partner(s)/Sponsor (Offer)" label. The
         banner lives OUTSIDE the per-node html_snippet — usually on a wrapping
         div or sibling heading — which is why the html-snippet check alone
         misses it.
      3. A textual "Featured Partner(s) Offers" match on the element's own text
         (rare CMS variants that drop the class but keep the visible label).

    Every textual match uses the anchored `_FPO_TEXT_RE`, so ONLY the literal
    "Featured Partner/Sponsor (Offer)" label fires — never editorial headings,
    related-article copy or ads. No HTML is captured; only a short label string
    is returned.
    """
    # Per-card "Partner Offer" badge (Forbes Compare-Cards widgets). Checked
    # first and scoped to this node only, so a single paid card in an otherwise
    # editorial comparison widget is caught without flipping its siblings.
    badge = _partner_offer_badge(el)
    if badge:
        return badge

    for node in [el] + [p for p in el.parents if isinstance(p, Tag)]:
        if node.name == "body":
            break
        node_id = (node.get("id") or "").strip()
        if node_id and _FPO_ID_RE.match(node_id):
            return _fpo_badge_text(node)
        cls_list = node.get("class") or []
        if cls_list and _FPO_CLASS_RE.search(" ".join(cls_list)):
            return _fpo_badge_text(node)
        # Structured CMS widget label — scoped to this exact widget, no bleed.
        container_label = _ecom_container_label(node)
        if container_label and _FPO_TEXT_RE.search(container_label):
            return container_label
    # A genuine single-product widget (CMS componentType "... Product Widget",
    # e.g. "Generic Product Widget" / "Sniper Product Widget") can render a
    # decorative "FEATURED PARTNER OFFER" badge label inside its own markup — the
    # label is often visually hidden and is NOT a Featured Partner Offer signal.
    # The reliable structural id/class + CMS-container-label checks above already
    # ran and didn't match, so suppress the broad visible-text fallback below for
    # these product-card widgets; otherwise the badge text flips every such card
    # to `fpo` (observed on UK best-bank-accounts pages built entirely from
    # Generic Product Widget cards).
    comp_type = _ecom_container_component_type(el)
    if comp_type and _PRODUCT_WIDGET_TYPE_RE.search(comp_type):
        return ""

    # Textual fallback — only checks the element itself, mirrors original behaviour.
    m = _FPO_TEXT_RE.search(el.get_text(" ", strip=True))
    if m:
        return m.group(0).strip()
    return ""


# Forbes "Compare Cards" widgets (componentType "Compare Cards Widget" /
# "Compare Cards ShortCode") flag the genuine paid placements with a visible
# "Partner Offer" badge printed inside that specific card:
#   <span class="partner-offer-text">Partner Offer</span>.
# The badge is per-card — editorial (non-paid) comparison cards in the SAME
# widget either omit the span or render it empty — so the CMS componentType,
# which is identical across every card in the widget, cannot distinguish them.
# The badge text is the reliable FPO signal, scoped to the individual node.
_PARTNER_OFFER_CLASS_RE = re.compile(r"partner-offer-text", re.IGNORECASE)
_PARTNER_OFFER_TEXT_RE = re.compile(r"\bpartner\s+offer\b", re.IGNORECASE)


def _partner_offer_badge(el: Tag) -> str:
    """Visible "Partner Offer" badge label for a Compare-Cards paid placement,
    or "" if this card carries no populated badge.

    Scoped strictly to `el` (the individual product node): the badge lives as a
    descendant of each card, so a neighbouring editorial card's empty/absent
    badge cannot leak in. Requires the badge's OWN text (direct strings only —
    the span frequently wraps the card image, whose alt/overlay copy must not
    count) to match the anchored "Partner Offer" phrase.
    """
    for badge in el.find_all(class_=_PARTNER_OFFER_CLASS_RE, limit=8):
        own = "".join(badge.find_all(string=True, recursive=False)).strip()
        m = _PARTNER_OFFER_TEXT_RE.search(own)
        if m:
            return " ".join(w.capitalize() for w in m.group(0).split())
    return ""


def _is_fpo(el: Tag) -> bool:
    """True if this product node lives inside a Featured Partner Offers widget.

    Thin wrapper over `_fpo_label` — see that function for detection sources.
    """
    return bool(_fpo_label(el))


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


# Class tokens that contain "widget" / "card" but carry no useful template
# identity — pure visibility/utility hooks. Excluded from the product-card
# signal derivation below so we don't fingerprint a card as e.g. "hide-widget".
_PRODUCT_CARD_SIGNAL_NOISE = frozenset({
    "hide-widget",
    "fadv-widgets",
    "fadv-widgets-iframe",
    "card-layout-wrapper",  # generic flex scaffold, not a card template
})


def _product_card_signal(el: Tag) -> str:
    """Best-effort specific fingerprint for an otherwise-unclassified product card.

    Plain product cards used to fall through with an empty widget_signal, so the
    UI had no way to tell apart the many distinct card *templates* Forbes ships
    (the SEM credit-card widget, the PDP compare widget, the TOC single-product
    "generic widget", the best-listing product-card widget, etc.). They all share
    coarse widget_type="product_card" but live inside differently-named, stable
    Forbes wrapper classes.

    Walk the element and its nearest ancestors and surface the closest meaningful
    component-wrapper class as `card:{token}`:
      - pass 1 prefers a class containing "widget" (the actual widget name, e.g.
        "credit-card-widget", "product-card-widget", "generic-widget-wrapper");
      - pass 2 falls back to a class containing "card" (e.g. "cc-card").
    Returns "" only when no such wrapper exists within the search window.
    """
    nodes = [el] + [p for p in el.parents if isinstance(p, Tag)]
    nodes = nodes[:7]  # cap the walk — page-level wrappers carry no card identity
    for needle in ("widget", "card"):
        for node in nodes:
            for tok in (node.get("class") or []):
                t = tok.strip().lower()
                if needle in t and t not in _PRODUCT_CARD_SIGNAL_NOISE:
                    return f"card:{t}"
    return ""


def _classify_parent_widget(el: Tag) -> tuple[str, str]:
    """Deterministic widget-type hint for the container the product lives in.

    Checks the element itself first, then walks ancestors. Returns the first
    match in priority order: carousel > table > cta_builder > fpo > product_card.

    Returns a (widget_type, widget_signal) pair. `widget_signal` is the specific
    DOM token (class/id substring) that decided the bucket — e.g.
    "table:mkpl-market-table", "hook:analyze-button-wrap", "class:carousel". It's
    the queryable fingerprint that distinguishes layout *variants* sharing one
    coarse widget_type (two different tables both come back as "table_widget" but
    carry different signals). Empty/descriptive for cases with no specific token
    (plain product cards, generic fallbacks).
    """
    # Check the element itself AND its ancestors for carousel tokens
    for node in [el] + [p for p in el.parents if isinstance(p, Tag)]:
        cls = " ".join(node.get("class") or []).lower()
        for tok in _CAROUSEL_TOKENS:
            if tok in cls:
                return "carousel_card", f"class:{tok}"

    # If the data-ecom-product is on an <a> element directly, it's a button,
    # not a product card. Real product cards live inside <div> / <section>;
    # only standalone CTA links carry the attribute on the anchor itself
    # (e.g. <a class="compare-btn" data-ecom-product="...">).
    if el.name == "a":
        return "cta_builder", "tag:a"

    ancestors = [p for p in el.parents if isinstance(p, Tag)]
    # Include the element itself for cta_builder / sticky_header checks because
    # Forbes can put `class="hb-cta-wrapper"` directly on the data-ecom-product
    # node (e.g. hero-banner Compare-Plans CTA in advisor pages).
    self_and_ancestors = [el] + ancestors

    # Header CTA — ONLY the explicit class hook qualifies. Forbes uses
    # `analyze-button-wrap` (and a small set of similar wrappers) for
    # the actual top-of-article "Get Matched Now" banner. We deliberately
    # do NOT use itemId/partnerName/journey-URL signals as a fallback —
    # those patterns repeat on every CTA throughout the article that
    # routes through Forbes' internal journey, so falling back on them
    # produces dozens of false "header_cta"s per page.
    for anc in self_and_ancestors:
        cls = " ".join(anc.get("class") or []).lower()
        aid = (anc.get("id") or "").lower()
        for tok in _HEADER_CTA_TOKENS:
            if tok in cls or tok in aid:
                return "header_cta", f"hook:{tok}"

    # Generic CTA payload — `itemId`/`itemName` is in `_GENERIC_CTA_IDS`
    # ("forbes", "advisor", ...). Forbes uses these on standalone funnel
    # widgets (journey CTAs, "Get Matched Now" banners) AND on the CTA cells
    # of mkpl product tables (e.g. "View More" jump links). We must NOT
    # early-return "cta_builder" here because a CTA cell inside a table row
    # should be classified with the table so the row-collapse logic can
    # harvest its button link. Instead, record the flag and fall through —
    # table/FPO checks run below. The flag is used as a last-resort fallback
    # only when nothing else matches.
    _is_generic_cta_id = False
    own_attr = (el.get("data-ecom-product") or "").strip()
    if own_attr:
        try:
            _d = json.loads(own_attr)
            iid = (_d.get("itemId") or "").strip().lower()
            iname = (_d.get("itemName") or "").strip().lower()
            if iid in _GENERIC_CTA_IDS or iname in _GENERIC_CTA_IDS:
                _is_generic_cta_id = True
        except Exception:
            pass

    # CTA builder / sticky header — first hit wins.
    for anc in self_and_ancestors:
        cls = " ".join(anc.get("class") or []).lower()
        aid = (anc.get("id") or "").lower()
        for tok in _CTA_BUILDER_TOKENS:
            if tok in cls or tok in aid:
                return "cta_builder", f"hook:{tok}"
        for tok in _STICKY_HEADER_TOKENS:
            if tok in cls or tok in aid:
                return "sticky_header", f"hook:{tok}"

    # FPO check runs BEFORE the table checks. Forbes' Featured Partner Offers
    # widget isn't a table — it has its own card-style template — but the
    # generic-fallback table check below would catch it if any random ancestor
    # happens to be a <table>. By detecting FPO containers (Forbes-specific
    # id/class markers) up front, we correctly classify these as `fpo` even
    # when nested HTML quirks would otherwise trigger the table fallback.
    if _is_fpo(el):
        return "fpo", "fpo-container"

    # Div-based comparison tables — scan ALL ancestors per pattern so a specific
    # mob/desk wrapper higher up still beats a generic <table id="mkpl-market-table">
    # encountered earlier in the walk.
    for pattern, hint in _DIV_TABLE_VARIANTS:
        for anc in ancestors:
            cls = " ".join(anc.get("class") or []).lower()
            aid = (anc.get("id") or "").lower()
            m = pattern.search(cls) or pattern.search(aid)
            if m:
                return hint, f"table:{m.group(0)}"

    # Generic HTML <table> ancestor — last-resort fallback.
    if el.find_parent("table"):
        return "table_widget", "table-ancestor"

    # Standalone generic CTA with no other classification: funnel widget.
    if _is_generic_cta_id:
        return "cta_builder", "generic-cta-id"

    # Plain product card — no specific widget bucket matched. Don't give up with
    # an empty signal: surface the nearest Forbes component-wrapper class so the
    # UI can distinguish card templates (see _product_card_signal).
    return "product_card", _product_card_signal(el)


def _classify_by_ancestor(el: Tag) -> tuple[str, str, bool, bool]:
    """Returns (widget_type_hint, widget_signal, is_image_only, is_text_only).

    Every node is classified by its physical parent widget. The is_image_only /
    is_text_only flags mark image-link / name-link wrapper nodes inside that
    parent widget without changing the widget classification. widget_signal is the
    specific DOM token that decided the bucket (see _classify_parent_widget).
    """
    widget_type, widget_signal = _classify_parent_widget(el)
    return widget_type, widget_signal, _is_image_only_node(el), _is_text_only_node(el)


# ─── gather product contexts ─────────────────────────────────────────────────

_CTA_TEXT_RE = re.compile(
    r"^\s*("
    r"shop(\s*now)?|view\s*(more|rates|deal|details|plans?|offer|prices?)|"
    r"learn\s*more|apply(\s*now)?|compare(\s*rates|\s*plans?)?|"
    r"go\s*to\s*site|see\s*(details|more|rates|plans?|offer)|"
    r"read\s*review|get\s*(started|quotes?|deal|offer|coupon|estimates?|rates?|matched|pricing)|"
    r"get\s+free(\s+\w+){0,3}|"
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


def _phone_link_obj_from_anchor(a: Tag) -> dict[str, Any]:
    """Build a phone-link object from a <a href="tel:..."> anchor.

    Forbes phone CTAs carry:
      - href="tel:<raw_number>"               — the dialable number
      - data-ecom-telephone JSON              — originalNumber + referenceText
      - data-url                              — affiliate tracking URL (monetisation signal)
      - data-cta-text / visible anchor text  — formatted display number
    """
    href = (a.get("href") or "").strip()

    # Extract raw phone number: prefer data-ecom-telephone.originalNumber, fall back to tel: href
    phone_number = ""
    tel_json_raw = a.get("data-ecom-telephone") or ""
    try:
        import json as _json  # noqa: PLC0415
        tel_data = _json.loads(tel_json_raw) if tel_json_raw else {}
        phone_number = str(tel_data.get("originalNumber") or "").strip()
    except Exception:
        pass
    if not phone_number and href.startswith("tel:"):
        phone_number = href[4:].strip()

    # Display text: prefer data-cta-text, then visible anchor text
    display_text = (a.get("data-cta-text") or a.get_text(" ", strip=True) or "").strip()

    # Affiliate/tracking URL from data-url (this is the monetisation signal)
    affiliate_url = (a.get("data-url") or "").strip()

    rel_attr = a.get("rel") or []
    if isinstance(rel_attr, str):
        rel_tokens = rel_attr.lower().split()
    else:
        rel_tokens = [r.lower() for r in rel_attr]
    nofollow = "nofollow" in rel_tokens

    return {
        "phone_number": phone_number,
        "display_text": display_text,
        "url": affiliate_url or href,   # affiliate URL if present, else raw tel: href
        "link_type": "external" if (affiliate_url or href.startswith("tel:")) else "none",
        "nofollow": nofollow,
        "text": display_text,           # matches convention of other link objects
    }


def _link_obj_from_anchor(a: Tag | None) -> dict[str, Any]:
    """Build a {url, link_type, nofollow, follow, text} dict from an <a> tag.

    `text` is the visible anchor text (whitespace-collapsed). We capture it so
    downstream code can set `cta_text` deterministically from the actual DOM
    rather than relying on the LLM to read the button text correctly — the LLM
    has historically hallucinated CTA labels (e.g. emitting "View details"
    when the button actually says "See More").
    """
    if a is None:
        return {"url": "", "link_type": "none", "nofollow": False, "follow": False, "text": ""}
    href = (a.get("href") or "").strip()
    if not href:
        return {"url": "", "link_type": "none", "nofollow": False, "follow": False, "text": ""}

    rel_attr = a.get("rel") or []
    if isinstance(rel_attr, str):
        rel_tokens = rel_attr.lower().split()
    else:
        rel_tokens = [t.lower() for t in rel_attr]
    nofollow = "nofollow" in rel_tokens

    href_low = href.lower()
    # Forbes `/advisor/journey/…` URLs are affiliate-funnel redirect URLs, not
    # editorial pages — treat them as external even though they live on a Forbes
    # domain. The `/journey/` path segment is the reliable distinguishing factor.
    is_journey_url = "/journey/" in href_low
    if href_low.startswith("#"):
        # Pure in-page jump anchor (e.g. "#plum_section" — a "View More" button
        # that scrolls to the product's review section). This is NOT an affiliate
        # destination, so it must never classify as external (which would falsely
        # flip is_monetised). Treat it as internal.
        link_type = "internal"
    elif not is_journey_url and (href_low.startswith("/") or any(d in href_low for d in INTERNAL_DOMAINS)):
        link_type = "internal"
    else:
        link_type = "external"

    # Journey links are internal affiliate funnels — always mark as nofollow
    # regardless of what the HTML rel attribute says, so they don't trigger
    # spurious "no nofollow" warnings in the UI.
    if is_journey_url:
        nofollow = True

    text = a.get_text(" ", strip=True) or ""

    return {
        "url": href,
        "link_type": link_type,
        "nofollow": nofollow,
        "follow": not nofollow,
        "text": text,
    }


def _extract_link_signals(el: Tag) -> dict[str, Any]:
    """Pre-extract image / name / button / phone / other links deterministically.

    Returns:
      image_link    — first anchor with placement="image link" or wrapping <img>
      name_link     — first anchor inside a *product-name* container
      button_links  — list of anchors with placement="button link" or CTA-verb text
      phone_links   — list of anchors with href="tel:..." (call CTAs)
      other_links   — any remaining anchors with real hrefs (catch-all)
    """
    image_a: Tag | None = None
    name_a: Tag | None = None
    button_anchors: list[Tag] = []
    phone_anchors: list[Tag] = []
    classified: set[int] = set()

    # If the product node itself is the anchor (Forbes puts data-ecom-product
    # directly on <a href="tel:..."> for phone CTAs), handle it before
    # searching descendants — el.find_all("a") only returns children, not el.
    if el.name == "a":
        el_href = (el.get("href") or "").strip()
        if el_href.lower().startswith("tel:"):
            phone_anchors.append(el)
            classified.add(id(el))
        # Any other anchor-element product node falls through to the loop below,
        # but since el has no anchor children it will just produce empty lists.

    for a in el.find_all("a", href=True, limit=30):
        href = (a.get("href") or "").strip()
        if not href or href.startswith("#"):
            continue
        if id(a) in classified:
            continue

        # Phone CTA — classify first before any other placement logic
        if href.lower().startswith("tel:"):
            phone_anchors.append(a)
            classified.add(id(a))
            continue
        # data-link-placement: Forbes table / CTA-builder widgets.
        placement = (a.get("data-link-placement") or "").strip().lower()
        # data-cta-position: Forbes Generic Product Widget cards use this instead.
        # Kept SEPARATE from placement because data-link-placement="Image Link" has
        # a special text-→-name_a fallback (Forbes tables tag title anchors as
        # "Image Link"), but data-cta-position="Image Link" should ONLY ever set
        # image_a — never name_a.
        cta_pos = (a.get("data-cta-position") or "").strip().lower()
        # wraps_img: real <img> tags, OR lazy-loaded background divs (Forbes uses
        # <div data-bg-src="..."> inside the anchor instead of an <img> tag).
        wraps_img = a.find("img") is not None or bool(a.find(attrs={"data-bg-src": True}))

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
        if placement == "button link" or cta_pos == "button link":
            button_anchors.append(a)
            classified.add(id(a))
            continue
        # Class-based CTA button: Forbes marketplace comparison tables render the
        # row CTA as <a class="mkpl-product-cta-button ...">…</a> with NO
        # data-link-placement / data-cta-position attribute. The class itself is
        # an unambiguous CTA-button marker, so honour it regardless of anchor
        # text. This is essential for journey-funnel CTAs like "Get Matched Now"
        # whose label the CTA-verb regex does not recognise — without it those
        # anchors fall through to other_links and the DOM-first cta_text/has_cta
        # logic reports no CTA even though the row clearly renders a button.
        anchor_classes = " ".join(a.get("class") or []).lower()
        if "cta-button" in anchor_classes:
            button_anchors.append(a)
            classified.add(id(a))
            continue
        # Generic Product Widget image anchor: always image_a, never name_a.
        if cta_pos == "image link" and image_a is None:
            image_a = a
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

    # Deduplicate button_anchors by base path (query params stripped): Forbes
    # Generic Product Widget cards render the same CTA button twice — once in
    # .mobile-ui and once in .desktop-ui — with different tracking TIDs in the
    # query string but identical base paths. Without dedup both fire as separate
    # button_links. Keep ONE anchor per base path.
    #
    # IMPORTANT: one of those duplicate renders is frequently an EMPTY placeholder
    # anchor (`<a ...></a>` with no inner text or <img>) that appears BEFORE the
    # visible text-bearing button in DOM order. Naively keeping the first
    # occurrence therefore drops the real CTA copy — `button_links[0].text` comes
    # back empty, so the DOM-first cta_text/has_cta logic yields no CTA even
    # though the card clearly renders e.g. "Learn More". So we keep the first
    # anchor for each base path but UPGRADE to a later same-base anchor when the
    # kept one has no visible text and the later one does. The destination URL is
    # identical, so monetisation / link injection is unaffected; only the
    # representative anchor (and thus its visible text) changes.
    _base_to_idx: dict[str, int] = {}
    deduped_button_anchors: list[Tag] = []
    for _ba in button_anchors:
        _ba_href = (_ba.get("href") or "").strip()
        _ba_base = _ba_href.split("?")[0]
        _ba_has_text = bool((_ba.get_text(" ", strip=True) or "").strip())
        if _ba_base not in _base_to_idx:
            _base_to_idx[_ba_base] = len(deduped_button_anchors)
            deduped_button_anchors.append(_ba)
        elif _ba_has_text:
            _kept = deduped_button_anchors[_base_to_idx[_ba_base]]
            _kept_has_text = bool((_kept.get_text(" ", strip=True) or "").strip())
            if not _kept_has_text:
                deduped_button_anchors[_base_to_idx[_ba_base]] = _ba
    button_anchors = deduped_button_anchors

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
        "phone_links": [_phone_link_obj_from_anchor(a) for a in phone_anchors],
        "other_links": [_link_obj_from_anchor(a) for a in other_anchors],
    }


_MOST_POPULAR_TEXT_RE = re.compile(r"\bmost\s+popular\b", re.IGNORECASE)


def _is_most_popular(el: Tag) -> bool:
    """True when the product card carries Forbes' "MOST POPULAR" editorial
    emphasis badge or sits inside a popular-widget wrapper.

    Two-pass detection:
      1. Class-based — the class name itself signals the badge, no text
         check needed. Covers the canonical badge wrappers (e.g.
         `most-popular-badge-wrap` on the best-tax-apps SVG ribbon).
      2. Text-based — `.popular-badge` / `.popular-widget` descendants
         whose text literally says "most popular". Backstop for cases
         where the class name is generic but the visible text is
         unambiguous.
      3. Ancestor `popular-widget` wrapper — the card sits inside the
         emphasised slot of a multi-card widget.

    Tracked separately from `superlative` — Most Popular is a visual
    emphasis flag, not an editorial "Best for X" classification.
    """
    # 1. Class-based — any descendant whose class hints at the badge.
    for descendant in el.find_all(True, limit=80):
        cls_list = descendant.get("class") or []
        if not cls_list:
            continue
        cls_lower = " ".join(cls_list).lower()
        # Match class fragments. Hyphens-and-spaces wrap them so we don't
        # false-positive on classes like "non-popular-thing".
        for marker in (
            "most-popular-badge-wrap",
            "most-popular-badge",
            "most-popular-wrap",
            "most-popular-ribbon",
            "mkpl-most-popular",
        ):
            if marker in cls_lower:
                return True

    # 2. Text-based backstop — the original detection. Catches generic
    # `.popular-badge` / `.popular-widget` containers where the badge text
    # is the only reliable signal.
    for sel in [".popular-badge", ".popular-widget"]:
        for node in el.select(sel):
            txt = node.get_text(" ", strip=True)
            if _MOST_POPULAR_TEXT_RE.search(txt or ""):
                return True

    # 3. Ancestor `popular-widget` wrapper.
    for anc in el.parents:
        if not isinstance(anc, Tag):
            continue
        cls = " ".join(anc.get("class") or []).lower()
        if "popular-widget" in cls or "most-popular-badge" in cls:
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
    # 2. Class-based selectors — most specific first so editorial superlative
    #    classes (er-card-superlative, best-for-badge, etc.) beat generic ones.
    #    Removed "[class*='label']" — too broad, catches Forbes column headers
    #    like `<div class="tooltip-wrapper label">Price</div>`.
    #    "[class*='tag']" is kept but LTO/promo wrappers are excluded below.
    _LTO_RE = re.compile(r"lto|promo|offer|price.?tag|discount", re.IGNORECASE)
    for sel in [
        "[class*='superlative']", "[class*='best-for']",
        "[class*='badge']", "[class*='pill']", "[class*='tag']",
    ]:
        for badge in el.select(sel):
            cls = " ".join(badge.get("class") or []).lower()
            if "popular-badge" in cls or "popular-widget" in cls:
                continue
            # Skip LTO banners, price-tag wrappers, promo elements
            if _LTO_RE.search(cls):
                continue
            # Also skip if the element itself or any ancestor has an lto class
            in_lto = any(
                _LTO_RE.search(" ".join(anc.get("class") or []))
                for anc in badge.parents
                if isinstance(anc, Tag) and anc.name != "body"
            )
            if in_lto:
                continue
            txt = badge.get_text(" ", strip=True)
            if not txt or len(txt) >= 80:
                continue
            if _MOST_POPULAR_TEXT_RE.search(txt):
                continue
            return txt

    # For mkpl-style Forbes tables: the "Best For" superlative is a column in
    # a sibling <td>, not a badge inside the data-ecom-product element. Find it
    # by looking up the table header row for a "Best For" column, then reading
    # the corresponding cell in this row.
    _tr = el.find_parent("tr")
    if _tr is not None:
        _table = _tr.find_parent("table")
        _best_for_idx: int | None = None
        if _table:
            # Forbes uses class="thead" on the header <tr>
            _header_tr = _table.find("tr", class_=re.compile(r"\bthead\b", re.IGNORECASE))
            if _header_tr is None:
                _thead_el = _table.find("thead")
                if _thead_el:
                    _header_tr = _thead_el.find("tr")
            if _header_tr:
                for _idx, _th in enumerate(_header_tr.find_all(["th", "td"])):
                    _hdr = _th.get_text(" ", strip=True).lower()
                    if "best for" in _hdr or "best-for" in _hdr:
                        _best_for_idx = _idx
                        break
        if _best_for_idx is not None:
            _tds = _tr.find_all("td", recursive=False)
            if _best_for_idx < len(_tds):
                _cell_txt = _tds[_best_for_idx].get_text(" ", strip=True)
                if _cell_txt and len(_cell_txt) < 80 and not _MOST_POPULAR_TEXT_RE.search(_cell_txt):
                    return _cell_txt

    return ""


def _is_anchor_only_node(el: Tag) -> bool:
    """True when every *visible* <a href> inside this node is a pure same-page jump link.

    A pure jump link is one whose href starts with '#' (e.g. '#sennheiser_section').
    These represent table-of-contents wrappers and should be skipped.

    Absolute URLs that merely contain a fragment (e.g.
    'https://forbes.com/some/page/#found') are NOT pure jump links — Forbes uses
    them for products whose CTA points to an internal review section. Those are
    real products and must be kept.

    Anchors inside `style="display:none"` containers (accordion panels, footnote
    references, hidden tooltips) are excluded from the check — a Forbes Health
    sniper-widget card may contain only a `#footnote_1` reference in its hidden
    "Why We Picked It" accordion and nothing else, but it is still a real card.
    """
    _dn_re = re.compile(r"display\s*:\s*none", re.IGNORECASE)
    hrefs: list[str] = []
    for a in el.find_all("a", href=True, limit=10):
        # Walk up to el checking for any display:none ancestor.
        in_hidden = False
        cur = a.parent
        while isinstance(cur, Tag) and cur is not el:
            if _dn_re.search(cur.get("style") or ""):
                in_hidden = True
                break
            cur = cur.parent
        if in_hidden:
            continue
        hrefs.append((a.get("href") or "").strip())
    if not hrefs:
        return False
    return all(h.startswith("#") or not h for h in hrefs)


_TITLE_CLASS_RE = re.compile(
    r"(product-card-title|product-title|card-title|listing-title|item-title|"
    r"cc-card__title|er-card-brand-name|mkpl-product-name|product-name|"
    r"widget-title)",  # Forbes Health sniper-widget product name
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


def _first_table_cell_name(tr: Tag) -> str:
    """First name-like data cell text for a comparison-table row, or "".

    Forbes "Simple Table" rows keep the visible product name in a plain
    `<td class="wysiwyg-editor">` cell while the row's only data-ecom-product
    node (in the `.product-cta` cell) carries a generic tracking slug
    (e.g. "pnc", "mktp") as itemId/itemName. When `_extract_title_text` finds no
    title-class element, read the first direct <td>/<th> that reads like a name:
    skip the CTA and rating cells, require visible text with a letter (so a
    leading rank/price cell like "$5" or "1" is ignored), and cap the length.
    """
    for td in tr.find_all(["td", "th"], recursive=False):
        cls = " ".join(td.get("class") or []).lower()
        if "product-cta" in cls or "rating" in cls:
            continue
        txt = td.get_text(" ", strip=True)
        if not txt or len(txt) >= 150:
            continue
        if _CTA_TEXT_RE.match(txt):
            continue
        if not re.search(r"[A-Za-z]", txt):
            continue  # pure number / currency / symbol cell — not a name
        return txt
    return ""


def _is_inline_content_link_node(el: Tag) -> bool:
    """True when this data-ecom-product node is an inline in-content cross-link,
    not a product widget or a comparison-table row.

    Forbes wraps editorial cross-links embedded in body prose or table cells in a
    `<div class="inline" data-ecom-product=...>` shortcode, e.g.
        ...new users can qualify for a [business checking bonus] of up to $500...
        ...a full suite of financial products, including [savings accounts]...
    The node carries data-ecom-product purely for click tracking but has none of
    the scaffolding of a real card — no image, no product-title element, no
    per-row CTA button — only a single inline anchor whose text is the link
    phrase. Such nodes must not be catalogued as cards (product_card or
    table_widget): inside a "Simple Table" they masquerade as comparison rows
    (and, by counting as the table's only "product" nodes, trigger spurious
    synthesis of the table's other informational rows).
    """
    own_cls = [c.lower() for c in (el.get("class") or [])]
    if "inline" not in own_cls:
        return False
    # A real card carries an image, a title element, or a CTA button. An inline
    # cross-link has just the one content anchor.
    if el.find("img"):
        return False
    if _extract_title_text(el):
        return False
    anchors = el.find_all("a", href=True)
    if len(anchors) != 1:
        return False
    # The lone anchor must read as a content link, not a CTA verb button.
    txt = anchors[0].get_text(" ", strip=True)
    if not txt or _CTA_TEXT_RE.match(txt):
        return False
    return True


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
    # Dedup key: (item_id, widget_type_hint).  Prevents mobile + desktop renders
    # of the same widget (e.g. two sniper-widget-wrapper instances on Forbes Health
    # pages) from creating duplicate product-card contexts.  Different widget types
    # for the same product are intentionally kept (table vs. carousel, etc.).
    _seen_widget_keys: set[tuple[str, str]] = set()

    for dom_idx, el in enumerate(soup.select("[data-ecom-product]")):
        # Skip nodes inside footnote / sources / citations blocks — those carry
        # data-ecom-product for click tracking but aren't product widgets.
        if _is_footnote_node(el):
            continue
        # Skip nodes whose only links are same-page jump anchors (#section).
        # FPO cards are exempt: Forbes injects the Featured-Partner CTA href
        # client-side, so the archived DOM frequently carries an empty href
        # (`<a href="" class="get-estimate-cta">Learn More</a>`). That reads as a
        # dead/jump-only link here and would silently drop a real Featured-Partner
        # card — the whole widget vanishes from the catalogue. A structurally
        # detected FPO (Forbes fp-wrapper / featured-partners markers) is always a
        # real card, so keep it regardless of its placeholder anchor.
        if _is_anchor_only_node(el) and not _is_fpo(el):
            continue
        # Skip inline in-content cross-links (Forbes `<div class="inline"
        # data-ecom-product>` shortcode in prose / table cells) — they carry
        # data-ecom-product for click tracking but are not product widgets.
        if _is_inline_content_link_node(el):
            continue

        raw_attr = (el.get("data-ecom-product") or "").strip()

        # Parse structured data from the attribute
        structured: dict[str, Any] = {}
        try:
            structured = json.loads(raw_attr)
        except Exception:
            structured = {}

        widget_type, widget_signal, is_image_only, is_text_only = _classify_by_ancestor(el)
        # NOTE: itemBrand="Advisor Internal Journey" / "Has Offers" is NOT
        # by itself a cta_builder signal — Forbes uses those labels as the
        # *network* on any link that routes through their internal funnel,
        # which includes most product-card Apply Now buttons. We rely on
        # class-based detection (hb-cta-wrapper, journey-cta, cta-wrapper,
        # etc.) to identify genuine CTA banner widgets.

        # Drop Forbes-internal funnel CTAs from the catalogue entirely.
        # These are `cta_builder` nodes whose `data-ecom-product` payload
        # is generic placeholder text ("forbes" / "advisor") rather than
        # a real product. They visually appear as repeated "Get Matched
        # Now" / "Learn More" boxes between products and contribute zero
        # useful catalogue data — every field comes back empty. Pages
        # like best-debt-relief-companies have 20+ of them, doubling the
        # OpenAI call duration for no benefit. The explicit `header_cta`
        # (matched by class hook like `analyze-button-wrap`) is kept —
        # that's the single top-of-article banner the user wants tracked.
        #
        # IMPORTANT: only the literal placeholder tokens ("forbes" /
        # "advisor") mark an empty funnel here.  We must NOT reuse the broader
        # `_GENERIC_CTA_IDS` set — that set also carries human-readable titles
        # (e.g. "find the best credit cards") used by the table-row logic to
        # spot a CTA replicated across comparison-table rows.  A *standalone*
        # `cta_builder` banner with a real title, description and Learn-More
        # button is a first-class catalogue widget and must never be dropped,
        # even when its title happens to match one of those table-row tokens.
        if widget_type == "cta_builder":
            iid_low = (structured.get("itemId") or "").strip().lower()
            iname_low = (structured.get("itemName") or "").strip().lower()
            if iid_low in _PLACEHOLDER_CTA_IDS or iname_low in _PLACEHOLDER_CTA_IDS:
                continue

        # For non-table widget contexts (product_card, sniper_widget, etc.),
        # skip nodes whose itemId is a spurious affiliate tracking slug OR a
        # bare brand slug used as a CTA tracking ID (itemId == itemName, both
        # all-lowercase with no spaces).  Real product nodes always differ:
        # itemId is numeric / hyphenated slug, itemName is the human-readable
        # name.  When both fields are identical lowercase (e.g. "betterhelp" /
        # "betterhelp"), the node is a CTA ranking-list entry, not a product
        # definition — the real product is covered by its sniper widget.
        if not widget_type.startswith("table_widget"):
            _node_iid_raw = (structured.get("itemId") or "").strip()
            _node_iname_raw = (structured.get("itemName") or "").strip()
            if _node_iid_raw and _SPURIOUS_ITEM_ID_RE.match(_node_iid_raw):
                continue
            if (
                _node_iid_raw
                and _node_iid_raw == _node_iname_raw        # exact match
                and _node_iid_raw == _node_iid_raw.lower()  # all lowercase
                and " " not in _node_iid_raw                # no spaces
                and len(_node_iid_raw) >= 4
            ):
                continue

        # For table-widget nodes whose itemId/itemName is a generic placeholder
        # (e.g. "forbes") OR a tracking-domain ID (e.g. "ewqqe8trk"), skip if
        # synthesis will handle this context:
        #   • All-generic table  — no product-specific nodes anywhere in the table.
        #   • Mixed table, CTA-only / tracking-domain row — the table has product-
        #     specific nodes on OTHER rows, but THIS row has none (only a generic
        #     CTA + tracking-domain name cell).  _synthesize_missing_table_rows
        #     synthesises this row using first-cell fallback for the title, so
        #     including these nodes here would create duplicate / garbage contexts.
        #     Rows where the generic CTA shares a <tr> with REAL image/name cells
        #     ARE kept — _collapse_table_rows needs the CTA node for button links.
        if widget_type.startswith("table_widget"):
            _iid_low = (structured.get("itemId") or "").strip().lower()
            _iname_low = (structured.get("itemName") or "").strip().lower()

            # Hard skip A: known tracking-domain slug where itemName echoes the
            # same slug (e.g. go2cloud/go2cloud, sjv/sjv) or is absent.
            if _iid_low and _SPURIOUS_ITEM_ID_RE.match(_iid_low) and (_iid_low == _iname_low or not _iname_low):
                continue

            # Soft skip: generic Forbes CTA placeholder (itemId "forbes" /
            # "advisor").  These live in proper HTML <table> rows so the
            # row-level sibling check works reliably here.
            if _iid_low in _GENERIC_CTA_IDS or _iname_low in _GENERIC_CTA_IDS:
                # Find the table container — either an HTML <table> element or a
                # div-based table container matched by _DIV_TABLE_VARIANTS.
                # For div-based Forbes comparison tables (classified as table_widget
                # via CSS class patterns), find_parent("table") returns None and the
                # filter was previously bypassed entirely — that's the bug.
                _parent_table_el = el.find_parent("table")
                _table_container: Tag | None = _parent_table_el
                if _table_container is None:
                    # Div-based table: walk ancestors using the same patterns as
                    # _classify_parent_widget so we're guaranteed to find the
                    # container that produced the table_widget classification.
                    for _anc in el.parents:
                        if not isinstance(_anc, Tag):
                            continue
                        _anc_cls = " ".join(_anc.get("class") or []).lower()
                        _anc_id = (_anc.get("id") or "").lower()
                        for _dtv_pat, _ in _DIV_TABLE_VARIANTS:
                            if _dtv_pat.search(_anc_cls) or _dtv_pat.search(_anc_id):
                                _table_container = _anc
                                break
                        if _table_container is not None:
                            break

                if _table_container is not None:
                    _table_product_nodes = [
                        n for n in _table_container.select("[data-ecom-product]")
                        if _is_product_specific_ecom_node(n)
                    ]
                    if not _table_product_nodes:
                        continue  # all-generic table — synthesis handles end-to-end
                    # Mixed table: skip only when THIS ROW has no product-specific
                    # nodes. For HTML tables, row = <tr>. For div-based tables, row =
                    # the direct child of the table container that contains el.
                    _row_el: Tag | None = el.find_parent("tr")
                    if _row_el is None:
                        # Div-based table row: walk up from el to find the
                        # direct child of _table_container.
                        _cur: Tag | None = el.parent
                        while isinstance(_cur, Tag) and _cur is not _table_container:
                            if _cur.parent is _table_container:
                                _row_el = _cur
                                break
                            _cur = _cur.parent
                    if _row_el is None:
                        # No row boundary found — the element is directly inside
                        # the table container (shared-div mob table layout). It's
                        # a container-level CTA node, not a product-specific row.
                        continue
                    if not any(
                        _is_product_specific_ecom_node(n)
                        for n in _row_el.select("[data-ecom-product]")
                    ):
                        continue  # CTA-only row — synthesis handles it, skip duplicate
                else:
                    # No table container found at all (shouldn't happen since
                    # widget_type is table_widget, but defensive: skip noise).
                    continue

        # Build a compact HTML snippet for this element.
        # Strip large data attributes and invisible elements so the LLM can
        # actually see the visible content (product name, CTA button text, etc.)
        # rather than tracking/analytics attribute noise.
        #
        # For mkpl-style tables, data-ecom-product is on an inner <div> inside
        # a <td> cell. Use the parent <tr> as the snippet root so the LLM sees
        # all sibling columns (rating, "Best For", CTA) in one shot.
        # For div-based tables (no <tr> ancestor), use the direct child of the
        # div table container — that's the equivalent "row" element and includes
        # sibling CTA columns that would otherwise be invisible to the LLM.
        _snippet_root = el
        _link_signals_root = el  # may be widened to row div below
        if widget_type.startswith("table_widget") and el.name != "tr":
            _tr_for_snippet = el.find_parent("tr")
            if _tr_for_snippet is not None:
                _snippet_root = _tr_for_snippet
                _link_signals_root = _tr_for_snippet
            else:
                # Div-based table: walk ancestors for the container, then
                # find the direct child that contains el (= the row div).
                for _snip_anc in el.parents:
                    if not isinstance(_snip_anc, Tag):
                        continue
                    _snip_cls = " ".join(_snip_anc.get("class") or []).lower()
                    _snip_id = (_snip_anc.get("id") or "").lower()
                    for _dtv_pat, _ in _DIV_TABLE_VARIANTS:
                        if _dtv_pat.search(_snip_cls) or _dtv_pat.search(_snip_id):
                            # Found the container — now find the row div
                            _snip_cur: Tag | None = el.parent
                            while isinstance(_snip_cur, Tag) and _snip_cur is not _snip_anc:
                                if _snip_cur.parent is _snip_anc:
                                    _snippet_root = _snip_cur
                                    _link_signals_root = _snip_cur
                                    break
                                _snip_cur = _snip_cur.parent
                            break
                    if _snippet_root is not el:
                        break
        _el_clone = BeautifulSoup(str(_snippet_root), "lxml").find(_snippet_root.name)
        if _el_clone:
            # Remove display:none elements (FPO fp-loader skeleton, hidden logos, etc.)
            for hidden in _el_clone.find_all(
                style=re.compile(r"display\s*:\s*none", re.IGNORECASE)
            ):
                hidden.decompose()
            # Strip large tracking/analytics data attributes — each adds 60–200+
            # chars per anchor but carries zero visible content. All have already
            # been extracted by _extract_link_signals / _extract_superlative, so
            # stripping them here just gives the LLM room to see actual button text.
            _STRIP_DATA_ATTRS = frozenset({
                "data-ecom-conversion", "data-ecom-tid", "data-ecom-telephone",
                "data-url", "data-cta-text", "data-link-placement",
                "data-product-badge", "data-component-title", "data-product-name",
                "data-wp-postid", "data-track-type",
            })
            for _tag in _el_clone.find_all(True):
                for _attr in list(_tag.attrs):
                    if _attr in _STRIP_DATA_ATTRS:
                        del _tag.attrs[_attr]
            # Strip data-ecom-product JSON from the snippet. BeautifulSoup
            # preserves single quotes for attribute values that contain double
            # quotes (e.g. JSON), so we must handle both quote styles — otherwise
            # the LLM can read `"itemId":"go2cloud"` directly from the HTML and
            # override the cleaned `item_id` we set in the context.
            _el_str = re.sub(
                r"""\s*data-ecom-product=(?:"[^"]*"|'[^']*')""",
                ' data-ecom-product="[...]"',
                str(_el_clone),
                count=1,
            )
        else:
            _el_str = re.sub(
                r"""\s*data-ecom-product=(?:"[^"]*"|'[^']*')""",
                ' data-ecom-product="[...]"',
                str(_snippet_root),
                count=1,
            )
        el_html = _el_str
        if len(el_html) > MAX_PRODUCT_HTML_CHARS:
            el_html = el_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

        title_hint = _extract_title_text(el)
        # Fallback chain for item_id (used as a stable display key):
        #   itemId from JSON  →  itemName from JSON  →  visible product title
        # Skip itemId when it's a spurious affiliate tracking slug (e.g.
        # "ewqqe8trk") — fall through to itemName which holds the real product
        # name in those cases.  We deliberately do NOT fall back to raw_attr —
        # that would dump the entire data-ecom-product JSON into the ID column.
        _raw_iid = (structured.get("itemId") or "").strip()
        _raw_iname = (structured.get("itemName") or "").strip()
        item_id = (
            (_raw_iid if not _SPURIOUS_ITEM_ID_RE.match(_raw_iid) else "")
            or _raw_iname
            or title_hint
            or ""
        ).strip()

        # If the best item_id we could find is itself a CTA verb ("Learn More",
        # "View More", etc.) the node is a bare affiliate CTA button with no
        # real product context — skip it entirely.  A product is never named
        # "Learn More".
        if item_id and _CTA_TEXT_RE.match(item_id):
            continue

        # CTA-builder banners: the data-ecom-product itemName is an unreliable
        # tracking artifact that can go stale (echoing a leftover product slug
        # rather than the banner's visible heading). Override the identity with
        # the authoritative CMS componentTitle / visible heading / button title
        # so brand_name/product_name reflect what the banner actually displays.
        # Only fires when a real CTA title is found; otherwise the existing
        # itemName/title_hint chain stands.
        if widget_type == "cta_builder":
            _cta_title = _cta_builder_title(el)
            if _cta_title:
                item_id = _cta_title
                _raw_iname = _cta_title

        # For table-widget CTA cells that use an affiliate tracking domain as
        # itemId (e.g. "anrdoezrs", "kqzyfj") rather than a real product name,
        # pull the visible product title from the parent <tr>. This happens when
        # a row only has data-ecom-product on its CTA cell (not on image/name
        # cells), leaving the CTA context as a standalone card with a garbage ID.
        if widget_type.startswith("table_widget") and not title_hint:
            _tr_for_title = el.find_parent("tr")
            if _tr_for_title is not None:
                _tr_title = _extract_title_text(_tr_for_title)
                # Forbes "Simple Table" rows keep the product name in a plain
                # <td class="wysiwyg-editor"> cell while the row's only
                # data-ecom-product node (the .product-cta cell) carries a
                # generic tracking slug (e.g. "pnc", "mktp") as itemId/itemName.
                # _extract_title_text finds no title-class element there, so fall
                # back to the first name-like data cell — but ONLY when the id we
                # otherwise have IS such a slug (itemId == itemName, all-lowercase,
                # no spaces), so real-named rows keep their own itemName untouched.
                if not _tr_title:
                    _iid = (_raw_iid or "").strip()
                    _is_slug_id = (
                        bool(_iid)
                        and _iid == (_raw_iname or "").strip()
                        and _iid == _iid.lower()
                        and " " not in _iid
                        and len(_iid) >= 2
                    )
                    if _is_slug_id:
                        _tr_title = _first_table_cell_name(_tr_for_title)
                if _tr_title:
                    title_hint = _tr_title
                    if _tr_title.strip() != item_id:
                        item_id = _tr_title.strip()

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

        # Prefer the VISIBLE rounded rating shown on the card. Forbes product
        # cards carry a precise, unrounded starRating in the data layer (e.g.
        # 4.53) but render a rounded value (e.g. 4.5) in a `.rating-value`
        # element. The catalogue is validated against the rendered screenshot,
        # so the visible rounded number is authoritative — use it in preference
        # to the raw JSON value whenever the card actually displays one. (Table
        # rows keep the sibling-cell fallback below: their rating lives outside
        # `el`, so this lookup finds nothing and star_str stays empty.)
        for rel in el.select("[class*='rating-value']"):
            m = re.search(r"\b\d+(?:\.\d+)?\b", rel.get_text(" ", strip=True))
            if m and 0 < float(m.group(0)) <= 5.0:
                star_str = m.group(0)
                break

        # DOM fallback for table rows — Forbes comparison tables never populate
        # starRating in the JSON. The rating lives in a sibling cell.
        # Works for both direct <tr> products AND mkpl-style tables where
        # data-ecom-product is on an inner <div> inside a <td>.
        if not star_str:
            _rating_root = el if el.name == "tr" else el.find_parent("tr")
            if _rating_root is not None:
                for rel in _rating_root.select("[class*='rating']"):
                    m = re.search(r"\b\d+(?:\.\d+)?\b", rel.get_text(" ", strip=True))
                    if m and 0 < float(m.group(0)) <= 5.0:
                        star_str = m.group(0)
                        break

        # Dedup: same (item_id, widget_type) already seen → skip.  Handles
        # mobile/desktop duplicate renders of the same widget (e.g. two
        # sniper-widget-wrapper instances for the same Everlywell product).
        # Only applies when item_id is a real identifier (non-empty, non-numeric-only).
        #
        # NOTE: numeric-only item_ids are deliberately NOT deduped here. Forbes
        # legitimately places the SAME Featured-Partner product in two separate
        # visible widgets on one page (e.g. the innovation-credit-union review has
        # two `right-rail-template` FPO blocks, both itemId 84422), and both should
        # be catalogued. The duplicate renders are not reliably distinguishable
        # from responsive mobile/desktop pairs (the only differing ancestor class,
        # `hide-section-title`, hides the section heading, not the card), so we do
        # NOT collapse numeric FPO ids — capturing every rendered card is correct.
        if item_id and not re.match(r"^\d+$", item_id):
            _wkey = (item_id.lower(), widget_type)
            if _wkey in _seen_widget_keys:
                continue
            _seen_widget_keys.add(_wkey)

        contexts.append(
            {
                # Structured signals — LLM reads these directly
                "item_id": item_id,
                "item_name": _raw_iname,
                "item_brand": structured.get("itemBrand", ""),
                "star_rating": star_str,
                "affiliation": structured.get("affiliation", ""),
                # Classification
                "widget_type_hint": widget_type,
                # The specific DOM token that decided widget_type — the queryable
                # "fingerprint" that distinguishes layout variants sharing a type.
                "widget_signal": widget_signal,
                # The Featured-Partner banner label (from CMS data-ecom-container
                # or marker class), "" if not an FPO. Surfaced so the LLM can see
                # the fpo signal that lives in an ancestor, outside html_snippet.
                "fpo_label": _fpo_label(el),
                "is_image_only": is_image_only,
                "is_text_only": is_text_only,
                "is_most_popular": _is_most_popular(el),
                "ancestor_context": _ancestor_context(el),
                "_article_section_id": article_section_id,
                # Pre-extracted from DOM — authoritative, model should use as-is
                # For div-based table rows, _link_signals_root is widened to the
                # full row div so sibling CTA columns are included.
                "link_signals": _extract_link_signals(_link_signals_root),
                "superlative_hint": _extract_superlative(el),
                "title_text_hint": title_hint,
                # Small HTML snippet for context the LLM might need
                "html_snippet": el_html,
                # Document-order index — used after synthesis/promotion passes to
                # re-sort all contexts (including synthesized rows) into correct DOM order
                # before collapsing. Synthesized rows get fractional values.
                "_dom_idx": dom_idx,
            }
        )

    return contexts


# itemId / itemName values that mark a node as a *generic* widget-level CTA
# rather than a real product (e.g. the "Compare Plans" funnel that Forbes
# replicates on every table row). Used to decide whether a <tr> already has a
# product-specific data-ecom-product or only the shared CTA.
# Tokens that flag a *standalone* cta_builder banner as an empty Forbes-internal
# funnel placeholder (all fields blank, no real content) that should be dropped
# from the catalogue.  These are the only literal placeholder itemId/itemName
# values Forbes emits for those funnels.  Kept deliberately narrow: a real titled
# CTA banner (e.g. "Find The Best Credit Cards") is NOT a placeholder and must be
# catalogued.
_PLACEHOLDER_CTA_IDS = {"forbes", "advisor"}

# Tokens that mark a data-ecom-product node as a *generic per-row* CTA replicated
# across the rows of a comparison table (rather than a real product on that row).
# Used by the table-row synthesis/skip logic only — NOT for the standalone
# cta_builder banner drop (see _PLACEHOLDER_CTA_IDS for that).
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
    # Affiliate-network tracking-domain IDs (e.g. "ewqqe8trk", "anrdoezrs").
    # When both itemId and itemName echo the same tracking slug — meaning there
    # is no real product name in the JSON at all — this is not a real product.
    # Guard: only fire when iid == iname (or itemName is empty) so we don't
    # incorrectly discard nodes where itemId is a legacy ID but itemName has
    # the real product name.
    if _SPURIOUS_ITEM_ID_RE.match(iid) and (iid == iname or not iname):
        return False
    return True


def _gather_keeps_table_node(el: Tag) -> bool:
    """True when gather_product_contexts keeps this comparison-table
    data-ecom-product node as its own row context.

    The synthesis pass uses this to distinguish rows gather already emitted
    (which must NOT be re-synthesized) from the marker-less rows it skipped
    (which MUST be). It mirrors the keep/skip decision gather makes for table
    nodes:
      • generic per-row CTA ("forbes"/"advisor"/"find the best credit cards") → skipped
      • tracking-domain slug echoed as the name (or no name)                   → skipped
      • real product JSON                                                      → kept
      • blank-id node naming its product via a real cell anchor               → kept

    The last case is why `_is_product_specific_ecom_node` alone is insufficient:
    Forbes "Simple Table" (mkpl) renders leave itemId/itemName blank and carry
    the product name only in the cell anchor, yet gather still emits one row per
    such node. Treating those as already-captured prevents both the genuinely
    marker-less rows being missed and the anchor rows being duplicated.
    """
    # Inline in-content cross-links (Forbes `<div class="inline">` shortcode) are
    # not table rows even though they carry a product-specific data-ecom-product;
    # gather skips them, so synthesis must not count them as the table's product
    # nodes (else it backfills the table's informational rows as phantom cards).
    if _is_inline_content_link_node(el):
        return False
    attr = el.get("data-ecom-product") or ""
    try:
        d = json.loads(attr)
    except Exception:
        return False
    iid = (d.get("itemId") or "").strip().lower()
    iname = (d.get("itemName") or "").strip().lower()
    if iid in _GENERIC_CTA_IDS or iname in _GENERIC_CTA_IDS:
        return False
    if iid and _SPURIOUS_ITEM_ID_RE.match(iid) and (iid == iname or not iname):
        return False
    if _is_product_specific_ecom_node(el):
        return True
    # Blank-id node whose product is named by a real (non-CTA) cell anchor.
    for a in el.find_all("a", limit=10):
        txt = a.get_text(" ", strip=True)
        if txt and not _CTA_TEXT_RE.match(txt):
            return True
    return False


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
            # Don't promote sniper-widget cards — they're intentional editorial
            # highlights, not stray renders of comparison-table rows.  Promoting
            # them would add phantom rows to the table and create duplicates.
            if "sniper" in (c.get("ancestor_context") or "").lower():
                continue
            promoted_ctx = dict(c)
            promoted_ctx["widget_type_hint"] = target_type
            promoted_ctx["widget_signal"] = "promoted:product_card"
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

    # Build a global document-order index for every data-ecom-product node in
    # this soup parse.  We use it to assign fractional _dom_idx values to
    # synthesized rows so they sort into the correct position relative to the
    # captured rows when we sort raw_contexts before collapsing.
    all_ecom_nodes = soup.select("[data-ecom-product]")
    ecom_node_to_global_idx: dict[int, int] = {id(n): i for i, n in enumerate(all_ecom_nodes)}

    for table in soup.find_all("table"):
        product_nodes_in_table = [
            ep for ep in table.select("[data-ecom-product]")
            if _gather_keeps_table_node(ep)
        ]
        if not product_nodes_in_table:
            # No product-specific ecom nodes.  Check whether every ecom node in
            # the table is a generic CTA (itemId:"forbes" / "advisor") AND the
            # table has .product-cta cells — that combination means it's a Forbes
            # "Simple Table" where product data lives in plain <td> cells rather
            # than inside data-ecom-product attributes.  We synthesize every
            # content row directly; _gather_product_contexts has already skipped
            # these generic CTA nodes so there are no duplicate contexts to worry about.
            _all_ecom_in_table = list(table.select("[data-ecom-product]"))
            if not _all_ecom_in_table:
                continue  # truly not a product table
            if not table.find(class_=re.compile(r"\bproduct-cta\b")):
                continue  # ecom nodes present but no product-cta cells — skip
            # Determine table widget subtype from the first ecom node.
            _synth_widget_type = "table_widget"
            _synth_widget_signal = "synth:table"
            for _ep in _all_ecom_in_table:
                _wt, _wsig, _, _ = _classify_by_ancestor(_ep)
                if _wt.startswith("table_widget"):
                    _synth_widget_type = _wt
                    _synth_widget_signal = _wsig or "synth:table"
                    break
            _min_ecom = min(ecom_node_to_global_idx.get(id(_ep), 0) for _ep in _all_ecom_in_table)
            _synth_row_num = 0
            for _tr in table.find_all("tr"):
                if not _tr.find("td"):
                    continue
                _title = _extract_title_text(_tr)
                if not _title:
                    # Fallback: first non-CTA <td> text — covers mkpl Simple
                    # Table rows where the name is in a plain wysiwyg-editor cell.
                    for _td in _tr.find_all("td", recursive=False):
                        _td_cls = " ".join(_td.get("class") or [])
                        if "product-cta" in _td_cls:
                            continue
                        _td_txt = _td.get_text(" ", strip=True)
                        if _td_txt and len(_td_txt) < 150 and not _CTA_TEXT_RE.match(_td_txt):
                            _title = _td_txt
                            break
                if not _title:
                    continue
                _synth_row_num += 1
                # Pack synthesized rows into the range [_min_ecom-1, _min_ecom)
                # so they sort before the page-level ecom contexts for this table
                # (which are themselves suppressed in gather_product_contexts, but
                # the fractional range keeps them away from real ecom indices
                # belonging to other tables further up the page).
                _synth_dom_idx = _min_ecom - 1.0 + _synth_row_num * 0.1
                _rating = ""
                for _rel in _tr.select("[class*='rating']"):
                    _m = re.search(r"\b\d+(?:\.\d+)?\b", _rel.get_text(" ", strip=True))
                    if _m and 0 < float(_m.group(0)) <= 5.0:
                        _rating = _m.group(0)
                        break
                _tr_html = str(_tr)
                if len(_tr_html) > MAX_PRODUCT_HTML_CHARS:
                    _tr_html = _tr_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"
                synthesized.append({
                    "item_id": _title,
                    "item_name": _title,
                    "item_brand": "",
                    "star_rating": _rating,
                    "affiliation": "",
                    "widget_type_hint": _synth_widget_type,
                    "widget_signal": _synth_widget_signal,
                    "is_image_only": False,
                    "is_text_only": False,
                    "is_most_popular": _is_most_popular(_tr),
                    "ancestor_context": _ancestor_context(_tr),
                    "link_signals": _extract_link_signals(_tr),
                    "superlative_hint": _extract_superlative(_tr),
                    "title_text_hint": _title,
                    "html_snippet": _tr_html,
                    "_dom_idx": _synth_dom_idx,
                    "_synthetic": True,
                    "_article_section_id": "",
                })
            continue  # done with this all-generic table

        # For each captured <tr>, record the minimum and maximum global ecom-node
        # index of any data-ecom-product descendant.  We need the min to identify
        # captured rows (key lookup) and the max to correctly position synthesized
        # rows *after* all of a product's cells (image at idx 0, name at 1, CTA
        # at 2 → synthesized should sort at 2.5, not 0.5).
        captured_tr_min_idx: dict[int, int] = {}  # id(tr) → min ecom global idx
        captured_tr_max_idx: dict[int, int] = {}  # id(tr) → max ecom global idx
        for ep in product_nodes_in_table:
            # data-ecom-product can live on an inner <div> inside a <td> (mkpl
            # tables) OR directly on the <tr> itself (Forbes "Product Summary
            # Table" rows). In the latter case find_parent("tr") returns None
            # — a <tr>'s parent is <tbody>, not another <tr> — which left
            # captured_tr_*_idx EMPTY, so the row-walk below treated every
            # already-captured row as "missing" and re-synthesized it. That
            # produced a full duplicate set of table rows (and, via the visible-
            # text title fallback, leaked CTA text like "View More" into the
            # product name). Use the node itself when it IS the row.
            tr = ep if ep.name == "tr" else ep.find_parent("tr")
            if tr is None:
                continue
            g_idx = ecom_node_to_global_idx.get(id(ep), 0)
            existing_min = captured_tr_min_idx.get(id(tr))
            if existing_min is None or g_idx < existing_min:
                captured_tr_min_idx[id(tr)] = g_idx
            existing_max = captured_tr_max_idx.get(id(tr))
            if existing_max is None or g_idx > existing_max:
                captured_tr_max_idx[id(tr)] = g_idx

        # The global ecom index of the very first product node in this table —
        # used to anchor any synthesized row that precedes all captured rows.
        min_ecom_in_table = min(ecom_node_to_global_idx.get(id(ep), 0)
                                for ep in product_nodes_in_table)

        # Walk all <tr> in DOM order, keeping a running "last captured idx" so
        # synthesized rows can slot in between the correct captured rows.
        last_captured_idx: float = min_ecom_in_table - 1.0

        for tr in table.find_all("tr"):
            if id(tr) in captured_tr_min_idx:
                # Update tracker — real captured row.  Use MAX idx so that a
                # synthesized row placed after this TR sorts after ALL of its
                # ecom-product nodes (e.g. image@0, name@1, CTA@2 → synth gets
                # 2.5, not 0.5 which would interleave with name/CTA cells).
                last_captured_idx = float(captured_tr_max_idx[id(tr)])
                continue

            # Skip header rows (no <td> direct children, or <th> only)
            if not tr.find("td"):
                continue
            # Require a recognisable product title — this distinguishes genuine
            # unmonetised / tracking-domain rows from image-only companion <tr>s.
            title_hint = _extract_title_text(tr)
            if not title_hint:
                # Fallback: first non-CTA <td> text.  Required for Forbes Health
                # comparison tables where tracking-domain name cells (e.g. itemId=
                # "ewqqe8trk") have been filtered out of gather_product_contexts,
                # leaving synthesis as the only path.  Product names in those rows
                # live in plain <td class="wysiwyg-editor"> / <td class="cell-content">
                # cells that _extract_title_text doesn't recognise.
                for _td in tr.find_all("td", recursive=False):
                    _td_cls = " ".join(_td.get("class") or [])
                    if "product-cta" in _td_cls:
                        continue
                    _td_txt = _td.get_text(" ", strip=True)
                    if _td_txt and len(_td_txt) < 150 and not _CTA_TEXT_RE.match(_td_txt):
                        title_hint = _td_txt
                        break
            if not title_hint:
                continue

            # Inherit the widget classification from the first product node
            # in this same table — e.g. if other rows are table_widget_desk,
            # the synthesized one should be too.
            widget_type = "table_widget"
            widget_signal = "synth:table"
            for ep in product_nodes_in_table:
                wt, wsig, _, _ = _classify_by_ancestor(ep)
                if wt.startswith("table_widget"):
                    widget_type = wt
                    widget_signal = wsig or "synth:table"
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

            # _dom_idx: fractional value that sorts this synthesized row
            # immediately after the preceding captured row (or before the very
            # first captured row when this is the first <tr> in the table).
            synth_dom_idx = last_captured_idx + 0.5

            synthesized.append({
                "item_id": item_id,
                "item_name": title_hint,
                "item_brand": "",
                "star_rating": rating,
                "affiliation": "",
                "widget_type_hint": widget_type,
                "widget_signal": widget_signal,
                "is_image_only": False,
                "is_text_only": False,
                "is_most_popular": _is_most_popular(tr),
                "ancestor_context": _ancestor_context(tr),
                "link_signals": link_signals,
                "superlative_hint": _extract_superlative(tr),
                "title_text_hint": title_hint,
                "html_snippet": tr_html,
                "_synthetic": True,  # debug flag — not part of the schema
                "_dom_idx": synth_dom_idx,
            })

    return synthesized


# WordPress "Ninja Tables" (footable) plugin markup. Forbes uses it for some
# comparison tables — notably several UK pages — and, unlike the mkpl/Compare
# tables, these rows carry NO `data-ecom-product` node (only `data-ecom-link`),
# so `gather_product_contexts` and `_synthesize_missing_table_rows` both skip the
# whole table and every product in it is dropped.
_NINJA_TABLE_CLASS_RE = re.compile(
    r"\bninja_footable\b|\bninja_table_pro\b|\bfoo-table\b", re.IGNORECASE
)


def _ninja_clmn_key(el: Tag) -> str:
    """The `ninja_clmn_nm_<key>` class token on a Ninja-Table cell/header, "" if none."""
    for c in el.get("class") or []:
        if c.startswith("ninja_clmn_nm_"):
            return c
    return ""


def _synthesize_ninja_table_rows(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Backfill product rows from WordPress "Ninja Tables" (footable) comparison
    tables, which carry no `data-ecom-product` node.

    Column identity is driven by the visible <thead> header text (the
    `ninja_clmn_nm_*` class tokens are unreliable — Forbes reuses US-template
    names like `state_filing_fee` for a "BEST FOR" column). We map header text →
    column key, then read each body <tr>:
      - product name  ← the "COMPANY" / "PRODUCT" / "NAME" column
      - superlative   ← the "BEST FOR" column
      - star rating   ← first numeric (0-5] in a [class*=rating] cell
      - CTA link      ← the external anchor in the "Learn More" column(s); the
                        col-0 in-page "#…_section" jump anchor is deliberately
                        ignored so it can't be mistaken for a monetised CTA.
    One `fpo`-free `table_widget` context is synthesized per row.
    """
    soup = BeautifulSoup(html, "lxml")
    synthesized: list[dict[str, Any]] = []

    ecom_seen = 0
    for node in soup.find_all(
        lambda t: isinstance(t, Tag)
        and (
            t.has_attr("data-ecom-product")
            or (t.name == "table" and _NINJA_TABLE_CLASS_RE.search(" ".join(t.get("class") or [])))
        )
    ):
        if node.has_attr("data-ecom-product"):
            ecom_seen += 1
            continue

        table = node
        # A ninja table that DOES carry product nodes is handled by the
        # data-ecom-product path + _synthesize_missing_table_rows — skip here.
        if table.select_one("[data-ecom-product]"):
            continue

        # Map header text → column key from <thead>. Keep the full list of header
        # texts too (the product-comparison gate keys off VISIBLE header text, not
        # class tokens — Forbes reuses US-template keys, but the rendered headers
        # are consistent).
        header_key_by_text: dict[str, str] = {}
        all_header_texts: list[str] = []
        for th in table.select("thead th"):
            htxt = th.get_text(" ", strip=True).upper()
            if htxt:
                all_header_texts.append(htxt)
            key = _ninja_clmn_key(th)
            if not key:
                continue
            if htxt:
                header_key_by_text[htxt] = key

        def _key_for(*needles: str) -> str:
            for htxt, key in header_key_by_text.items():
                if any(n in htxt for n in needles):
                    return key
            return ""

        name_key = _key_for(
            "COMPANY", "PRODUCT", "NAME", "PLATFORM", "PROVIDER",
            "ACCOUNT", "BROKER", "CARD", "APP", "BANK",
        ) or "ninja_clmn_nm_company"
        bestfor_key = _key_for("BEST FOR")

        # Product-comparison gate: the class + a name column alone is too loose
        # (a plain informational Ninja Table with an "Account Name" column would
        # match). Forbes product tables consistently render a "Learn More"
        # affiliate CTA column and a "... Rating" column ("Forbes Advisor
        # Rating"); "Best For" is a weaker extra signal that isn't always present.
        # Require at least one of these VISIBLE headers — a plain data grid has
        # none, so it's skipped whole. "RATING" is specific (won't match "Rate"/
        # "Interest Rate"); "LEARN MORE" only appears on monetised CTA columns.
        has_learnmore_header = any("LEARN MORE" in h for h in all_header_texts)
        has_rating_header = any("RATING" in h for h in all_header_texts)
        if not (has_learnmore_header or has_rating_header or bestfor_key):
            continue

        body = table.find("tbody")
        rows = body.find_all("tr") if body else [r for r in table.find_all("tr") if r.find("td")]

        row_num = 0
        for tr in rows:
            if not tr.find("td"):
                continue  # header / spacer

            # Product name from the name column. Prefer the header-mapped key,
            # but the header label varies wildly ("Company"/"Platform"/"Provider"
            # /"Account"…), so fall back to the first VISIBLE column, which in
            # Forbes ninja tables is reliably the product/brand name cell
            # (`footable-first-visible` / `company-txt` / `ninja_column_0`).
            name = ""
            name_td = tr.select_one(f"td.{name_key}") if name_key else None
            if name_td is None:
                name_td = (
                    tr.select_one("td.footable-first-visible")
                    or tr.select_one("td.company-txt")
                    or tr.select_one("td.ninja_column_0")
                )
            if name_td is not None:
                name = name_td.get_text(" ", strip=True)
            if not name:
                continue  # no identifiable product — skip

            # Superlative from the BEST FOR column (fallback to generic extractor).
            superlative = ""
            if bestfor_key:
                sup_td = tr.select_one(f"td.{bestfor_key}")
                if sup_td is not None:
                    superlative = sup_td.get_text(" ", strip=True)
            if not superlative:
                superlative = _extract_superlative(tr)

            # Star rating: first numeric (0-5] found in a rating cell.
            rating = ""
            for rel in tr.select("[class*='rating']"):
                m = re.search(r"\b\d+(?:\.\d+)?\b", rel.get_text(" ", strip=True))
                if m and 0 < float(m.group(0)) <= 5.0:
                    rating = m.group(0)
                    break

            # CTA link. The affiliate button is the Ninja "view-more"/"nt_btn"
            # anchor — its column name varies across Forbes templates
            # (`learn_more`, `learn_more_cta_text`, …), so key off the BUTTON
            # CLASS, which is consistent, rather than the column class. Fall back
            # to any anchor inside a Learn More column. Collect candidates, then
            # PREFER a real external http(s) href (a monetised affiliate CTA);
            # only if none exists do we fall back to an in-page "#…_section" jump
            # anchor (non-monetised "View More" that scrolls to the review). The
            # col-0 product-name anchor (which may also be a "#…_section" jump) is
            # excluded — we only look at button-class / learn-more-column anchors.
            cta_candidates: list[Tag] = []
            seen_anchor_ids: set[int] = set()

            def _add_cta(a: Tag) -> None:
                if id(a) in seen_anchor_ids:
                    return
                if not (a.get("href") or "").strip():
                    return
                seen_anchor_ids.add(id(a))
                cta_candidates.append(a)

            for a in tr.select("a.view-more-btn, a.nt_btn"):
                _add_cta(a)
            for td in tr.select("td[class*='learn_more']"):
                for a in td.find_all("a", href=True):
                    _add_cta(a)

            lm_anchor: Tag | None = None
            # Prefer a real external affiliate URL over an in-page jump.
            for a in cta_candidates:
                if (a.get("href") or "").strip().lower().startswith("http"):
                    lm_anchor = a
                    break
            if lm_anchor is None and cta_candidates:
                lm_anchor = cta_candidates[0]

            dest = _link_obj_from_anchor(lm_anchor) if lm_anchor is not None else _empty_link()
            button_links = [dest] if dest.get("url") else []
            link_signals = {
                "image_link": _empty_link(),
                "name_link": _empty_link(),
                "button_links": button_links,
                "phone_links": [],
                "other_links": [],
            }

            row_num += 1
            # Pack rows just before the next gathered product context, in row order.
            synth_dom_idx = ecom_seen - 1.0 + row_num * 0.01

            tr_html = str(tr)
            if len(tr_html) > MAX_PRODUCT_HTML_CHARS:
                tr_html = tr_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

            synthesized.append({
                "item_id": name,
                "item_name": name,
                "item_brand": "",
                "star_rating": rating,
                "affiliation": "",
                "widget_type_hint": "table_widget",
                "widget_signal": "table:ninja_footable",
                "is_image_only": False,
                "is_text_only": False,
                "is_most_popular": _is_most_popular(tr),
                "ancestor_context": _ancestor_context(tr),
                "link_signals": link_signals,
                "superlative_hint": superlative,
                "title_text_hint": name,
                "html_snippet": tr_html,
                "_synthetic": True,  # debug flag — not part of the schema
                "_dom_idx": synth_dom_idx,
                "_article_section_id": "",
            })

    return synthesized


def _synthesize_external_partner_widgets(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Backfill Featured-Partner widgets that render via an EXTERNAL ad network
    (e.g. MyFinance) and therefore carry no `data-ecom-product` node.

    A Forbes "Featured Partners" block is sometimes a third-party widget whose
    real content is injected client-side by an external script. In the archived
    DOM all that survives is a stub `<div data-ecom-external-widget=...>` inside a
    `#featured-partners` section — there is NO `data-ecom-product` attribute, so
    `gather_product_contexts` never sees it and the whole FPO is dropped.

    This pass finds every `data-ecom-external-widget` node that lives inside a
    Featured-Partner container (detected by the shared `_fpo_label` markers — the
    `featured-partners` id/class or the CMS "Featured Partner(s)" label) and
    synthesizes one `fpo` context per widget so it appears in the catalogue.
    Requiring an FPO marker keeps this scoped: a bare external widget elsewhere
    on the page is not promoted.
    """
    soup = BeautifulSoup(html, "lxml")
    synthesized: list[dict[str, Any]] = []

    # Walk product + external-widget nodes together in document order so each
    # synthesized FPO gets a `_dom_idx` that sorts it into the right position
    # relative to the gathered `data-ecom-product` contexts.
    ecom_seen = 0
    for node in soup.find_all(
        lambda t: isinstance(t, Tag)
        and (t.has_attr("data-ecom-product") or t.has_attr("data-ecom-external-widget"))
    ):
        if node.has_attr("data-ecom-product"):
            ecom_seen += 1
            continue

        # External widget — only synthesize when it sits inside a Featured-Partner
        # block. `_fpo_label` walks ancestors and fires on the `featured-partners`
        # id/class or the CMS "Featured Partner(s)" container label.
        fpo_label = _fpo_label(node)
        if not fpo_label:
            continue

        ext_meta: dict[str, Any] = {}
        try:
            ext_meta = json.loads(node.get("data-ecom-external-widget") or "")
        except Exception:
            ext_meta = {}
        partner = str(ext_meta.get("partnerName") or "").strip()
        reference = str(ext_meta.get("referenceText") or "").strip()
        title = reference or partner or _ecom_container_label(node) or "Featured Partner"

        # Sort just before the next gathered product context (or to the front of
        # the page when no product node precedes this widget).
        synth_dom_idx = ecom_seen - 0.5

        node_html = str(node)
        if len(node_html) > MAX_PRODUCT_HTML_CHARS:
            node_html = node_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

        synthesized.append({
            "item_id": title,
            "item_name": title,
            # MyFinance / Impact / etc. are ad NETWORKS, not product brands —
            # leave brand empty and let the LLM route the partner into `network`.
            "item_brand": "",
            "star_rating": "",
            "affiliation": "",
            "widget_type_hint": "fpo",
            "widget_signal": "synth:external-partner",
            "fpo_label": fpo_label,
            "is_image_only": False,
            "is_text_only": False,
            "is_most_popular": _is_most_popular(node),
            "ancestor_context": _ancestor_context(node),
            "link_signals": _extract_link_signals(node),
            "superlative_hint": "",
            "title_text_hint": title,
            "html_snippet": node_html,
            "_synthetic": True,  # debug flag — not part of the schema
            "_dom_idx": synth_dom_idx,
            "_article_section_id": "",
        })

    return synthesized


def _synthesize_finder_iframe_widgets(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Backfill Featured-Partner comparison tables that render inside a finder.com
    cross-origin <iframe> and therefore carry NO `data-ecom-product` /
    `data-ecom-external-widget` node.

    A finder.com network widget (e.g. `<iframe class="finder-widget-iframe"
    src="https://www.finder.com/uk/network/forbes_uk/best-current-accounts-table?…">`)
    injects all of its product content client-side from another origin, so the
    archived DOM only preserves the iframe element and its `src`. There is nothing
    for `gather_product_contexts` to see, and the whole FPO is silently dropped.

    Rather than lose the widget entirely, recover the two identifiers the URL path
    encodes — the publisher/network slug (`forbes_uk`) and the widget slug
    (`best-current-accounts-table`) — and synthesize one `fpo` context per iframe.
    The widget slug becomes the product name; the network slug becomes the brand;
    the iframe src is kept as the (external, monetised) destination link.
    """
    soup = BeautifulSoup(html, "lxml")
    synthesized: list[dict[str, Any]] = []

    # Walk product + finder-iframe nodes together in document order so each
    # synthesized FPO gets a `_dom_idx` that sorts it into the right position
    # relative to the gathered `data-ecom-product` contexts.
    ecom_seen = 0
    for node in soup.find_all(
        lambda t: isinstance(t, Tag)
        and (
            t.has_attr("data-ecom-product")
            or (t.name == "iframe" and _FINDER_IFRAME_SRC_RE.search(t.get("src") or ""))
        )
    ):
        if node.has_attr("data-ecom-product"):
            ecom_seen += 1
            continue

        src = (node.get("src") or "").strip()
        m = _FINDER_IFRAME_SRC_RE.search(src)
        if not m:
            continue
        network_slug = m.group(1).strip()
        widget_slug = m.group(2).strip()

        # The iframe src is the affiliate destination — record it as an external
        # button link so the URL is preserved and `is_monetised` computes true.
        dest_link = {
            "url": src,
            "link_type": "external",
            "nofollow": True,
            "follow": False,
            "text": "Go to site",
        }
        link_signals = {
            "image_link": _empty_link(),
            "name_link": _empty_link(),
            "button_links": [dest_link],
            "phone_links": [],
            "other_links": [],
        }

        # Sort just before the next gathered product context (or to the front of
        # the page when no product node precedes this widget).
        synth_dom_idx = ecom_seen - 0.5

        node_html = str(node)
        if len(node_html) > MAX_PRODUCT_HTML_CHARS:
            node_html = node_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

        synthesized.append({
            "item_id": widget_slug,
            # Widget slug → product name (the value the user asked to store).
            "item_name": widget_slug,
            # Publisher/network slug (e.g. "forbes_uk") → surfaces as brand_name.
            "item_brand": network_slug,
            "star_rating": "",
            "affiliation": "",
            "widget_type_hint": "fpo",
            "widget_signal": "synth:finder-iframe",
            "fpo_label": "Featured Partner",
            "is_image_only": False,
            "is_text_only": False,
            "is_most_popular": False,
            "ancestor_context": _ancestor_context(node),
            "link_signals": link_signals,
            "superlative_hint": "",
            "title_text_hint": widget_slug,
            "html_snippet": node_html,
            "_synthetic": True,  # debug flag — not part of the schema
            "_dom_idx": synth_dom_idx,
            "_article_section_id": "",
        })

    return synthesized


def _synthesize_finder_banner_widgets(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Backfill finder.com "niche-builder" Featured-Partner banners.

    Despite the `wlIframe__container` class name these banners are NOT iframed —
    the whole offer is rendered inline in the page DOM (product image, headline,
    bullets and a `rel="sponsored"` finder.com destination link). They carry no
    `data-ecom-product` node, so `gather_product_contexts` and the external-widget
    pass both miss them and the FPO is dropped — even though, unlike the
    cross-origin finder iframe, there is real content to catalogue here.

    Detect the banner root (class token `finder_network_frbs_bnnr`) and synthesize
    one `fpo` context: product name from the offer image alt / headline, the
    sponsored anchor kept as the external (monetised) destination link, and the
    "Featured Partner" ribbon as the FPO badge.
    """
    soup = BeautifulSoup(html, "lxml")
    synthesized: list[dict[str, Any]] = []

    ecom_seen = 0
    for node in soup.find_all(
        lambda t: isinstance(t, Tag)
        and (
            t.has_attr("data-ecom-product")
            or "finder_network_frbs_bnnr" in (t.get("class") or [])
        )
    ):
        if node.has_attr("data-ecom-product"):
            ecom_seen += 1
            continue

        # FPO badge from the "Featured Partner" ribbon (fallback to canonical).
        fpo_label = "Featured Partner"
        ribbon = node.find(class_=re.compile(r"ribbon-label", re.IGNORECASE))
        if ribbon is not None:
            m = _FPO_TEXT_RE.search(ribbon.get_text(" ", strip=True))
            if m:
                fpo_label = m.group(0).strip()

        # Product name: prefer the offer image alt ("Revolut Standard"), then the
        # visible headline ("Get a £20 sign-up bonus with Revolut").
        img = node.find("img", alt=True)
        alt = (img.get("alt") or "").strip() if img is not None else ""
        title_el = node.find(class_=re.compile(r"finder_network_frbs_bnnr_ttl", re.IGNORECASE))
        headline = title_el.get_text(" ", strip=True) if title_el is not None else ""
        name = alt or headline or "Featured Partner"

        # Destination link: the sponsored "Go to site" finder anchor. Keep it as
        # an external button link so the URL survives and is_monetised computes true.
        anchor = node.find("a", class_=re.compile(r"finder_network_frbs_bttn", re.IGNORECASE), href=True)
        if anchor is None:
            for a in node.find_all("a", href=True):
                rel = a.get("rel") or []
                rel_tokens = rel.split() if isinstance(rel, str) else [str(r) for r in rel]
                if "sponsored" in [r.lower() for r in rel_tokens] or "finder.com" in (a.get("href") or "").lower():
                    anchor = a
                    break
        dest = _link_obj_from_anchor(anchor) if anchor is not None else _empty_link()
        button_links = [dest] if dest.get("url") else []
        link_signals = {
            "image_link": _empty_link(),
            "name_link": _empty_link(),
            "button_links": button_links,
            "phone_links": [],
            "other_links": [],
        }

        synth_dom_idx = ecom_seen - 0.5

        # Strip the inline <style>/<script> blobs (large CSS) before snapshotting
        # the snippet so we don't waste LLM tokens on stylesheet text.
        for junk in node.find_all(["style", "script"]):
            junk.decompose()
        node_html = str(node)
        if len(node_html) > MAX_PRODUCT_HTML_CHARS:
            node_html = node_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

        synthesized.append({
            "item_id": name,
            "item_name": name,
            # Leave brand empty — the LLM infers it from the start of the product
            # name (e.g. "Revolut Standard" -> "Revolut"), as for normal cards.
            "item_brand": "",
            "star_rating": "",
            "affiliation": "",
            "widget_type_hint": "fpo",
            "widget_signal": "synth:finder-banner",
            "fpo_label": fpo_label,
            "is_image_only": False,
            "is_text_only": False,
            "is_most_popular": False,
            "ancestor_context": _ancestor_context(node),
            "link_signals": link_signals,
            "superlative_hint": "",
            "title_text_hint": name,
            "html_snippet": node_html,
            "_synthetic": True,  # debug flag — not part of the schema
            "_dom_idx": synth_dom_idx,
            "_article_section_id": "",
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
                # Synthetic rows are complete product contexts, not cells —
                # stop collecting here so they're not merged into the preceding row.
                if nxt.get("_synthetic"):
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
    phone_links: list[dict[str, Any]] = []
    other_links: list[dict[str, Any]] = []
    for c in cells:
        ls = c.get("link_signals") or {}
        for bl in ls.get("button_links") or []:
            if _has_url(bl):
                button_links.append(bl)
        for pl in ls.get("phone_links") or []:
            if pl.get("phone_number") or pl.get("url"):
                phone_links.append(pl)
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
        "phone_links": phone_links,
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


def _dedupe_table_row_contexts(contexts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Drop duplicate table rows that name the SAME product.

    Forbes comparison tables sometimes render the same product row more than once
    in the (desktop) DOM — a "top picks" summary table alongside the full table,
    or stray product_card siblings promoted into the table family by
    `_promote_section_siblings`. `_collapse_table_rows` merges the cells *within*
    a single render but does NOT deduplicate two separate renders of the same
    row, so the same item_id reaches the LLM (and the stored cards array) twice.

    Those duplicates are later hidden by the UI's item_id dedup
    (`_deduped_card_count` / `cardsByType`), which is exactly what produces the
    visible position gaps (1, 2, 4, 5, 8 instead of 1-5) and inflates
    `cards_returned`. Removing them here — before the LLM call — means they never
    exist downstream: positions come out contiguous and the count is honest.

    Keep the FIRST occurrence in DOM order; drop any later table-family context
    whose identity key (item_id, else item_name) was already seen. Non-table
    contexts and rows with no identity key pass through untouched. This mirrors
    the UI's existing item_id-keyed dedup across the whole table family.
    """
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for c in contexts:
        if not (c.get("widget_type_hint") or "").startswith("table_widget"):
            out.append(c)
            continue
        key = (c.get("item_id") or c.get("item_name") or "").strip().lower()
        if not key:
            out.append(c)
            continue
        if key in seen:
            continue
        seen.add(key)
        out.append(c)
    return out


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
                        "context_number": {"type": "integer"},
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
                                "header_cta",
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
                        "context_number", "item_id", "card_type", "is_image_only", "is_text_only",
                        "is_most_popular", "listing_section", "carousel_rail_index", "position",
                        "is_monetised", "network", "brand_name", "product_name", "superlative",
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
   - "fpo"               if widget_type_hint is "fpo", OR fpo_label is non-empty,
                          OR ancestor_context shows a "Featured Partner" /
                          "Featured Sponsor" banner. The banner lives in an
                          ANCESTOR, NOT in html_snippet, so do NOT require it to
                          appear in html_snippet — trust widget_type_hint and
                          fpo_label here.
   - "product_card"      otherwise

   item_id:         copy from the input context VERBATIM (string). The server
                    has already cleaned this field — never infer it from the
                    html_snippet or data-ecom-product JSON. If the context has
                    item_id="" (empty), output "".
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
   - has_cta / cta_text: the visible label on the primary CTA button — read
     it verbatim from `html_snippet`. Examples: "Learn More", "Shop Now",
     "View Rates", "Apply Now".
     Widget-specific guidance:
       • table_widget: the CTA anchor is in a `.table-cta-wrap` or
         `.table-cta` element — read its visible text (e.g. "Learn More").
         Ignore any `<p class="below-cta">` subtext below the button.
       • fpo: the CTA button is in `.btn-wrapper` — read the text inside
         `.arrow-wrapper` or `<span>` inside the `<a>`. Ignore heading text
         like the product name or any `.cta-subtext` paragraph beneath it.
       • carousel_card: look for the `.er-cta-label` span or `.er-card-cta-link`.
       • product_card: read whatever the visible button or CTA link says.
     If no CTA button is visible in the snippet, set has_cta=false, cta_text="".
   - superlative: the EDITORIAL classification of the product.
     Widget-specific guidance:
       • table_widget: the superlative is in the dedicated "best for" column
         — a plain `<td>` cell containing text like "Best Value for Your Money",
         "Best for Families", etc. Use `superlative_hint` if present (it was
         extracted from that cell). Do NOT use pricing, feature text, or
         column headers as the superlative.
       • fpo: superlatives rarely appear on FPO cards. Only emit one if
         there is an explicit badge or callout text visible (e.g.
         `data-product-badge`, a `<span class="badge">` element). If none
         is present, set superlative="".
       • carousel_card: look for `<strong class="er-card-superlative">` or
         similar. Do NOT use LTO/promo banner text (e.g. "Forbes Readers
         Save Up To X%") — that belongs in has_promotion/promotion_text.
   - is_monetised: leave as false. The server computes this deterministically
     after extraction: true if any of `link_signals.button_links[*]`,
     `link_signals.image_link`, or `link_signals.name_link` has
     link_type=="external". `other_links` is intentionally excluded — only the
     primary product/CTA surfaces drive monetisation.
   - DO NOT emit image_link, name_link, button_links, or other_links in your
     output. The server will inject those deterministically from the input
     `link_signals` after you respond. This keeps responses compact and
     prevents URL truncation.
   - network: ONLY one of Rakuten/Impact/CJ/Fintel/Tune/Short.io if affiliation
     field matches. Otherwise "".
   - has_promotion / promotion_text: LTO or promo banner text if visible
     (e.g. "Forbes Readers Save Up To 68% on Family Plans"). Usually false/"".

3. POSITION:
   - listing_section: "carousel" for carousel_card, "main" for all others.
   - carousel_rail_index: 1 for first carousel, 2 for second, 0 for non-carousel.
   - position: 1-based within each card_type family, preserving input order.
     (all product_card share one counter, all table_widget share one, etc.)
     NOTE: the server RECOMPUTES this deterministically after the call, so just
     do your best to preserve input order — exact contiguity is handled for you.
"""


# ─── main extraction function ─────────────────────────────────────────────────

async def extract_beta(
    url: str,
    html: str,
    *,
    model_override: str | None = None,
    page_type: str | None = None,
    vertical: str | None = None,
) -> dict[str, Any]:
    """Beta extraction: collect all data-ecom-product nodes → single LLM classification + extraction call.

    Args:
        url, html: as before.
        model_override: optional OpenAI model name.
        page_type, vertical: path identifiers for prompt routing. If provided,
            the system prompt is BASE + the matching addendum from
            extract_beta_prompts.PATH_ADDENDA. If absent, the BASE prompt is
            used unchanged. The matched path is recorded in the debug dict.

    Returns content-catalogue-compatible {url, cards, other_promotions, debug} dict.
    """
    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")

    import time
    started_at = time.time()

    raw_contexts = gather_product_contexts(html)
    # Two backfill passes BEFORE collapsing:
    #   1. _promote_section_siblings: when an article-section has BOTH a
    #      table render (mob/desk) and stray product_card renders of the
    #      same rows, copy the product_card contexts up into the table
    #      type so they collapse properly. Item-id deduped — won't double-count.
    #   2. _synthesize_missing_table_rows: walk every product table and
    #      synthesize a context for any <tr> that lacks its own
    #      data-ecom-product (unmonetised editorial picks Forbes still
    #      lists, e.g. "Cash App Taxes" in a Best Tax Apps comparison).
    #
    # Both functions were defined but never called — Cash App Taxes-style
    # rows were silently dropped and product_card↔table dual renders
    # produced duplicate-looking cards in the UI.
    raw_contexts.extend(_promote_section_siblings(raw_contexts))
    raw_contexts.extend(_synthesize_missing_table_rows(html, raw_contexts))
    # Recover WordPress "Ninja Tables" (footable) comparison tables — these carry
    # NO data-ecom-product node (only data-ecom-link), so the passes above skip
    # the whole table and every product in it. Synthesize one row context each.
    raw_contexts.extend(_synthesize_ninja_table_rows(html, raw_contexts))
    # Recover Featured-Partner blocks rendered by an external ad-network widget
    # (e.g. MyFinance) — these carry no data-ecom-product node, so they are
    # invisible to gather_product_contexts and would otherwise be dropped.
    raw_contexts.extend(_synthesize_external_partner_widgets(html, raw_contexts))
    # Recover finder.com Featured-Partner comparison tables rendered inside a
    # cross-origin <iframe> — no data-ecom node survives, so only the iframe src
    # (network + widget slug) is recoverable. Without this the whole FPO is lost.
    raw_contexts.extend(_synthesize_finder_iframe_widgets(html, raw_contexts))
    # Recover finder.com "niche-builder" Featured-Partner banners — inline
    # (NOT iframed despite the wlIframe class), so they carry real content but no
    # data-ecom node. Catalogue them as proper FPOs.
    raw_contexts.extend(_synthesize_finder_banner_widgets(html, raw_contexts))
    # Re-sort by document order so synthesized/promoted rows appear at the
    # correct positions (e.g. an unmonetised first row like "Cash App Taxes"
    # gets _dom_idx < all captured rows and sorts to position #1).
    # Non-table contexts that carry no _dom_idx sort to the end (inf), but
    # those contexts are never table rows so they aren't affected by collapsing.
    raw_contexts.sort(key=lambda c: c.get("_dom_idx", float("inf")))
    contexts = _collapse_table_rows(raw_contexts)
    # Drop mobile-table renders outright. Forbes comparison tables render twice
    # in the DOM (mobile + desktop); the mobile render duplicates the desktop
    # rows and is never shown on the desktop screenshot we validate against. We
    # used to emit both and strip the mobile cards at the edges (validation
    # filter, count dedup, UI) — but they still lived in the raw cards array,
    # wasting LLM tokens and adding noise. Cutting them here, before the LLM
    # call, means they never exist downstream (one filter point covers gather,
    # promote, and synthesize outputs).
    contexts = [c for c in contexts if c.get("widget_type_hint") != "table_widget_mob"]
    # Collapse duplicate desktop table renders of the same product row (two
    # tables listing the same product, or promoted product_card siblings). Left
    # in, they reach the LLM and the cards array twice, only to be hidden by the
    # UI's item_id dedup — which is what leaves visible position gaps and inflates
    # the card count. Cut here so positions stay contiguous downstream.
    contexts = _dedupe_table_row_contexts(contexts)
    if not contexts:
        return {
            "url": url,
            "cards": [],
            "other_promotions": [],
            "debug": {"note": "no data-ecom-product nodes found"},
        }

    # Explicit timeout — the SDK's default is ~10 minutes which, under bulk
    # parallel cataloguing (10 URLs in flight), means a single stuck connection
    # can park a background worker indefinitely. 180s is generous for slow
    # models / large page contexts but tight enough that a hung run fails loud.
    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=180.0)
    model_name = model_override or settings.openai_model
    schema = _build_schema()

    # Resolve the system prompt for this path. resolve_prompt() returns the
    # full BASE + addendum text plus metadata we surface in debug.
    from app.ai.extract_beta_prompts import resolve_prompt as _resolve_extract_prompt  # noqa: PLC0415
    prompt_info = _resolve_extract_prompt(page_type, vertical)
    system_prompt_text = prompt_info["prompt"]
    matched_path = prompt_info["matched_path"]

    # Number each context explicitly so the model can map input → output
    numbered = [{"#": i + 1, **c} for i, c in enumerate(contexts)]
    contexts_text = json.dumps(numbered, ensure_ascii=False, indent=2)
    n = len(contexts)

    # Belt-and-braces: even with the AsyncOpenAI client-level timeout above,
    # we wrap in asyncio.wait_for so a misbehaving SDK / proxy can't park the
    # background worker. Hits whichever timeout fires first.
    logger.info(f"[LLM] → Sending {n} contexts to {model_name} | url={url}")
    _t0 = time.perf_counter()
    resp = await asyncio.wait_for(
        client.responses.create(
            model=model_name,
            input=[
                {
                    "role": "system",
                    "content": [{"type": "input_text", "text": system_prompt_text}],
                },
                {
                    "role": "user",
                    "content": [
                        {"type": "input_text", "text": f"Page URL: {url}"},
                        {
                            "type": "input_text",
                            "text": f"Total contexts: {n}. Output EXACTLY {n} cards — one per context, "
                                    f"in the same order, with no exceptions. Every context was already "
                                    f"validated server-side as a real product/widget, so do NOT second-guess "
                                    f"or skip any of them: include rows that have no links, no CTA, no brand "
                                    f"or no rating (e.g. an unmonetised editorial pick in a comparison table "
                                    f"is still a card). Never skip, merge, or add. "
                                    f"Set context_number to the input # value for each card.\n"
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
        ),
        timeout=200.0,
    )

    _elapsed = time.perf_counter() - _t0
    resp_status = getattr(resp, "status", None)
    logger.info(f"[LLM] ← Response received | url={url} status={resp_status} took={_elapsed:.1f}s")
    text = getattr(resp, "output_text", None) or (
        resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
    )
    incomplete = getattr(resp, "incomplete_details", None)
    usage = getattr(resp, "usage", None)
    try:
        data = json.loads(text)
    except Exception:
        data = {"cards": []}

    cards = data.get("cards", []) or []

    # Deterministic CTA-builder backstop. The legacy pipeline
    # (process_content._extract_cta_builder_from_html) extracted every
    # .cta-builder block straight from the DOM and ALWAYS emitted a card for it.
    # The beta pipeline instead routes CTA builders through the single LLM call,
    # where the "output one card per genuine product/service" framing makes the
    # model silently skip them ("Find The Best CD Rates" isn't a product). That
    # regressed CTA cataloguing on Finserv pages. The generic placeholder funnel
    # boxes (itemId/itemName "forbes"/"advisor") are already dropped in
    # gather_product_contexts, so every cta_builder context that reaches here is
    # a real widget the user wants. Guarantee a card for each one the LLM omitted,
    # synthesizing from the context exactly like legacy did. The link-injection
    # loop below then fills links / is_monetised / has_cta uniformly.
    _emitted_ctx_nums = {
        c.get("context_number") for c in cards if c.get("context_number")
    }
    _existing_cta_positions = [
        c.get("position") or 0 for c in cards if (c.get("card_type") == "cta_builder")
    ]
    _next_cta_pos = (max(_existing_cta_positions) if _existing_cta_positions else 0)
    for _i, _ctx in enumerate(contexts, start=1):
        if _ctx.get("widget_type_hint") != "cta_builder":
            continue
        if _i in _emitted_ctx_nums:
            continue  # LLM already produced a card for this CTA builder
        _next_cta_pos += 1
        _item_name = (_ctx.get("item_name") or "").strip()
        _title = (_ctx.get("title_text_hint") or "").strip()
        _iid = (_ctx.get("item_id") or "").strip()
        _product_name = _item_name or _title or _iid
        _brand = (_ctx.get("item_brand") or "").strip() or _product_name
        cards.append({
            "context_number": _i,
            "item_id": _iid,
            "card_type": "cta_builder",
            "is_image_only": bool(_ctx.get("is_image_only")),
            "is_text_only": bool(_ctx.get("is_text_only")),
            "is_most_popular": bool(_ctx.get("is_most_popular")),
            "listing_section": "main",
            "carousel_rail_index": 0,
            "position": _next_cta_pos,
            "is_monetised": False,        # recomputed in link-injection loop
            "network": "",
            "brand_name": _brand,
            "product_name": _product_name,
            "superlative": "",
            "star_rating": (_ctx.get("star_rating") or "").strip(),
            "has_cta": False,             # recomputed in link-injection loop
            "cta_text": "",
            "has_promotion": False,
            "promotion_text": "",
            "_synthesized_cta": True,     # provenance marker for debugging
        })

    # Inject link_signals back into each card. The LLM echoes context_number
    # so we look up by that rather than relying on positional index — this
    # correctly handles cases where the LLM skipped non-product contexts.
    # Falls back to positional index if context_number is missing (defensive).
    _ctx_by_num: dict[int, dict] = {i + 1: c for i, c in enumerate(contexts)}
    for i, card in enumerate(cards):
        ctx_num = card.get("context_number")
        ctx = _ctx_by_num.get(ctx_num) if ctx_num else (contexts[i] if i < len(contexts) else None)
        if ctx is None:
            continue
        ls = ctx.get("link_signals") or {}
        image_link = ls.get("image_link") or _empty_link()
        name_link = ls.get("name_link") or _empty_link()
        button_links = list(ls.get("button_links") or [])
        phone_links = list(ls.get("phone_links") or [])
        other_links = list(ls.get("other_links") or [])

        card["image_link"] = image_link
        card["name_link"] = name_link
        card["button_links"] = button_links
        card["phone_links"] = phone_links
        card["other_links"] = other_links

        # Component fingerprint: the specific DOM token that decided card_type
        # (e.g. "table:mkpl-market-table"). Injected server-side from the context
        # — the LLM never sees or sets it. Lets a miscatalogued layout variant be
        # found across pages even though card_type is a coarse bucket.
        card["widget_signal"] = ctx.get("widget_signal") or ""

        # superlative for FPO cards: the visible "Featured Partner Offer" badge
        # IS the card's superlative. That label is a deterministic, DOM-derived
        # value (already computed as `fpo_label` from the marker class / CMS
        # `data-ecom-container` title), so inject it server-side rather than
        # trusting the LLM — which has no reliable badge text to read inside the
        # html_snippet and tends to either blank the field or echo the product
        # name into it. Only override when we actually have a label and the node
        # is an FPO, so non-FPO cards keep the LLM's editorial superlative.
        #
        # `fpo_label` may carry more than the badge: when it comes from the CMS
        # `data-ecom-container` it is the joined componentTitle + componentType
        # (e.g. "Featured Partner Offer Featured Credit Card Global Widget"), so
        # narrow it to just the canonical "Featured Partner(s) (Offer)" badge
        # phrase via the same anchored regex used for detection. `_fpo_label`
        # itself is left unchanged so its boolean use in classification stands.
        if card.get("card_type") == "fpo":
            fpo_label = (ctx.get("fpo_label") or "").strip()
            badge_match = _FPO_TEXT_RE.search(fpo_label) if fpo_label else None
            if badge_match:
                card["superlative"] = badge_match.group(0).strip()
            elif fpo_label:
                card["superlative"] = fpo_label

        # is_monetised: an external link on the IMAGE, NAME, BUTTON, or PHONE
        # surface (i.e. the primary product anchors). `other_links` is excluded
        # by design — secondary anchors like in-body editorial links shouldn't
        # mark a card as monetised. Phone CTAs with a data-url (affiliate
        # tracking URL) have link_type=="external" and therefore count.
        primary_external = (
            (image_link.get("link_type") == "external")
            or (name_link.get("link_type") == "external")
            or any((b or {}).get("link_type") == "external" for b in button_links)
            or any((p or {}).get("link_type") == "external" for p in phone_links)
        )
        card["is_monetised"] = bool(primary_external)

        # has_cta / cta_text: prefer the DOM-captured visible text from the
        # first button anchor when we have one (this is reliable on table
        # widgets and CTA-builder blocks where buttons carry an explicit
        # data-link-placement). For product cards the CTA anchor is often a
        # bare <a> with neither data-link-placement nor a recognised CTA verb,
        # so _extract_link_signals leaves button_links empty — in that case we
        # KEEP the LLM's has_cta / cta_text, which reads the visible button
        # copy from the html_snippet. Don't zero out the LLM's answer just
        # because we lack a DOM-side button — that regressed product cards.
        # Phone CTAs are a further fallback: if there are no button links but
        # there is a phone CTA, use its display_text as the CTA label.
        primary_btn = next(
            (
                b for b in button_links
                if (b or {}).get("url") and ((b or {}).get("text") or "").strip()
            ),
            None,
        )
        if primary_btn:
            card["has_cta"] = True
            card["cta_text"] = (primary_btn.get("text") or "").strip()
        elif phone_links and not (card.get("has_cta") and (card.get("cta_text") or "").strip()):
            # Phone-only CTA: no button link found and LLM didn't fill in CTA text.
            # Use the display_text from the first phone link as the CTA label.
            first_phone = phone_links[0] or {}
            phone_text = (first_phone.get("display_text") or first_phone.get("text") or "").strip()
            if phone_text:
                card["has_cta"] = True
                card["cta_text"] = phone_text
        # else: leave card["has_cta"] / card["cta_text"] as the LLM emitted.

    duration_ms = int((time.time() - started_at) * 1000)

    # Surface every token field the Responses API exposes — useful for evals
    # later (cost analysis, cache-hit rate, reasoning vs output split, etc.).
    def _opt_attr(obj: Any, name: str) -> Any:
        return getattr(obj, name, None) if obj else None

    in_details = _opt_attr(usage, "input_tokens_details") if usage else None
    out_details = _opt_attr(usage, "output_tokens_details") if usage else None

    # Sort cards into correct display order: within each card_type, sort by
    # position. This normalises the output regardless of which order the LLM
    # happened to emit the cards — position is already correct (the model was
    # given contexts in DOM order), but array order may differ.
    cards.sort(key=lambda c: (c.get("card_type") or "", c.get("position") or 999))

    # Renumber position contiguously within each card_type family (1-based, in
    # the DOM/sort order above). With duplicate table rows already removed at the
    # context stage, this guarantees positions have no gaps and don't depend on
    # the model getting its per-family counter exactly right — "position" becomes
    # a deterministic, server-owned value like is_monetised / cta_text.
    _pos_counter: dict[str, int] = {}
    for c in cards:
        ct = c.get("card_type") or ""
        _pos_counter[ct] = _pos_counter.get(ct, 0) + 1
        c["position"] = _pos_counter[ct]

    return {
        "url": url,
        "cards": cards,
        # The exact components the LLM saw, one per context_number (the model
        # never sees the page — only these). Persisted on the run so the UI and
        # self-heal can diagnose against like-for-like input rather than the page.
        "contexts": [
            {"context_number": c["#"], **{k: v for k, v in c.items() if k != "#"}}
            for c in numbered
        ],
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
            # Prompt routing info (audit trail for which path was used)
            "matched_path_page_type": matched_path[0],
            "matched_path_vertical": matched_path[1],
            "matched_path_has_addendum": prompt_info["addendum"] is not None,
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
