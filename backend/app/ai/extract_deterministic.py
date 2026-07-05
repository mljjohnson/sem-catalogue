"""Deterministic extraction pipeline — the "no-LLM" experiment.

This is a PARALLEL extractor to ``extract_beta.extract_beta``. It deliberately
reuses the *same* deterministic component-gathering machinery
(``gather_product_contexts`` + the promote / synthesize / collapse / dedupe
passes) so the two pipelines see an identical set of widget contexts. The ONLY
difference is what turns a context into a card:

    extract_beta          contexts → ONE OpenAI call → cards
    extract_deterministic contexts → pure-Python heuristics → cards

The premise (see the boundary audit in the runs UI): almost every card field is
already backed by a deterministic signal that ``gather_product_contexts`` put on
the context. The LLM mostly *transcribes* those hints. This module tests how far
we get by transcribing them ourselves:

    card_type            ← widget_type_hint           (DOM-derived)
    item_id / is_*       ← copied verbatim
    star_rating          ← DOM-extracted
    product_name         ← title_text_hint → item_name → visible heading
    brand_name           ← item_brand (if not a network) else leading-token guess
    network              ← affiliate-network lookup on item_brand / affiliation
    superlative          ← superlative_hint (FPO badge injected like extract_beta)
    has_cta / cta_text   ← DOM button_links first, snippet CTA verb as fallback
    has_promotion / text ← conservative LTO/promo phrase scan of the snippet
    links / is_monetised ← injected from link_signals, identical to extract_beta
    position             ← recomputed server-side, identical to extract_beta

Everything here is stdlib + BeautifulSoup. No OpenAI key required, no network
call, sub-second per page. Output shape is byte-for-byte compatible with
``extract_beta`` so it drops straight into the existing run row, validation, and
runs UI.
"""
from __future__ import annotations

import asyncio
import functools
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from bs4 import BeautifulSoup
from bs4.element import Tag
from loguru import logger

# Reuse the deterministic component machinery verbatim — this is the whole point
# of the experiment: identical context gathering, different field derivation.
from app.ai.extract_beta import (
    _CTA_TEXT_RE,
    _DIV_TABLE_VARIANTS,
    _FPO_TEXT_RE,
    _SPURIOUS_ITEM_ID_RE,
    MAX_PRODUCT_HTML_CHARS,
    _ancestor_context,
    _classify_parent_widget,
    _collapse_table_rows,
    _dedupe_table_row_contexts,
    _ecom_container_label,
    _empty_link,
    _extract_link_signals,
    _extract_superlative,
    _extract_title_text,
    _fpo_label,
    _is_anchor_only_node,
    _is_footnote_node,
    _is_image_only_node,
    _is_inline_content_link_node,
    _is_most_popular,
    _is_product_specific_ecom_node,
    _is_text_only_node,
    _promote_section_siblings,
    _synthesize_missing_table_rows,
    _synthesize_ninja_table_rows,
    gather_product_contexts,
)

# ─── network / brand heuristics ──────────────────────────────────────────────

# Affiliate-network / tracking labels that Forbes puts in `itemBrand` or
# `affiliation`. When the brand field is one of these it is NOT the consumer
# brand — it's the partner network the click routes through. Maps a lowercased
# substring to the canonical network name we surface in `network`. Mirrors the
# list the LLM prompt enumerates in extract_beta._SYSTEM_PROMPT.
_NETWORK_LOOKUP: list[tuple[str, str]] = [
    ("rakuten", "Rakuten"),
    ("pepperjam", "Pepperjam"),
    ("impact", "Impact"),
    ("commission junction", "CJ"),
    ("cj affiliate", "CJ"),
    ("fintel", "Fintel"),
    ("tune", "Tune"),
    ("short.io", "Short.io"),
    ("shortio", "Short.io"),
    ("awin", "Awin"),
    ("ziphearing", "ZipHearing"),
    ("partnerize", "Partnerize"),
    ("sovrn", "Sovrn"),
    ("myfinance", "MyFinance"),
    ("has offers", "Has Offers"),
    ("advisor internal journey", "Advisor Internal Journey"),
]

# Multi-word consumer brands whose first token alone would be wrong/ambiguous.
# Sorted longest-first at match time so "Bank of America" wins over "Bank".
_KNOWN_MULTIWORD_BRANDS = [
    "American Express",
    "Bank of America",
    "Capital One",
    "Wells Fargo",
    "Goldman Sachs",
    "U.S. Bank",
    "US Bank",
    "TD Bank",
    "Ally Bank",
    "Charles Schwab",
    "Morgan Stanley",
    "State Farm",
    "Liberty Mutual",
    "American Family",
    "Blue Cross",
    "Western Union",
    "Rocket Mortgage",
    "New York Life",
    "Citizens Bank",
    "Truist Bank",
]

_TM_RE = re.compile(r"[®™℠]")

# Conservative limited-time-offer / promo phrasing. Kept tight on purpose: a
# false promotion is worse than a missed one, and the LLM rarely emits these.
_PROMO_RES = [
    re.compile(r"forbes\s+readers?\s+save[^.<\n]{0,60}", re.IGNORECASE),
    re.compile(r"save\s+up\s+to\s+\$?\d[\d.,]*\s*%?[^.<\n]{0,40}", re.IGNORECASE),
    re.compile(r"\b\d{1,3}%\s*(?:off|back)\b[^.<\n]{0,40}", re.IGNORECASE),
    re.compile(r"limited[\s-]*time\s+offer[^.<\n]{0,40}", re.IGNORECASE),
]


def _clean(s: str | None) -> str:
    return (s or "").strip()


def _network_label(value: str) -> str:
    low = value.lower()
    for needle, canonical in _NETWORK_LOOKUP:
        if needle in low:
            return canonical
    return ""


def _is_network(value: str) -> bool:
    return bool(value) and bool(_network_label(value))


def _visible_heading(snippet: str) -> str:
    """First visible heading/title text in the (data-attr-stripped) snippet.

    Last-resort product_name source, mirroring the LLM prompt's step 3 fallback
    ("the visible H3/H4 title in html_snippet as a last resort").
    """
    if not snippet:
        return ""
    try:
        soup = BeautifulSoup(snippet, "lxml")
    except Exception:  # noqa: BLE001
        return ""
    # Prefer explicit Forbes title classes, then generic headings.
    for sel in (
        "[class*='product-card-title']",
        "[class*='cc-card__title']",
        "[class*='mkpl-product-name']",
        "[class*='card__title']",
        "[class*='product-name']",
        "h2", "h3", "h4",
    ):
        el = soup.select_one(sel)
        if el:
            txt = el.get_text(" ", strip=True)
            if txt:
                return txt
    return ""


# Leading rank/list number on ranked listicles, e.g. "1 Howard University",
# "2. North Carolina A&T", "10) Virginia State". Requires whitespace AFTER the
# number (and optional separator) so integral names like "7-Eleven" or "23andMe"
# (no space) are never touched.
_RANK_PREFIX_RE = re.compile(r"^\s*\d{1,3}\s*[.)\-:]?\s+(?=\S)")


def _strip_rank_prefix(name: str) -> str:
    """Drop a leading rank number from a ranked-listicle title."""
    if not name:
        return name
    stripped = _RANK_PREFIX_RE.sub("", name, count=1).strip()
    return stripped or name


def _infer_brand(product_name: str) -> str:
    """Guess the consumer brand from the start of the product name.

    Heuristic stand-in for the LLM's brand inference: match a known multi-word
    brand prefix, else take the leading token. Good enough for the experiment;
    this is exactly the kind of field we expect to be weakest deterministically.
    """
    name = _TM_RE.sub("", product_name or "").strip()
    if not name:
        return ""
    low = name.lower()
    for brand in sorted(_KNOWN_MULTIWORD_BRANDS, key=len, reverse=True):
        if low.startswith(brand.lower()):
            return brand
    # Leading token (drop a trailing possessive/punctuation).
    first = name.split()[0]
    return first.strip(",.:;").strip()


def _cta_from_snippet(snippet: str) -> tuple[bool, str]:
    """Fallback CTA read for product cards whose button anchor carries no
    data-link-placement (so _extract_link_signals left button_links empty).

    The DOM-derived button_links, when present, override this in the injection
    loop — same precedence rule as extract_beta.
    """
    if not snippet:
        return False, ""
    try:
        soup = BeautifulSoup(snippet, "lxml")
    except Exception:  # noqa: BLE001
        return False, ""
    for el in soup.find_all(["a", "button", "span"]):
        txt = el.get_text(" ", strip=True)
        if txt and _CTA_TEXT_RE.match(txt):
            return True, txt
    return False, ""


def _promotion_from_snippet(snippet: str) -> tuple[bool, str]:
    if not snippet:
        return False, ""
    try:
        text = BeautifulSoup(snippet, "lxml").get_text(" ", strip=True)
    except Exception:  # noqa: BLE001
        return False, ""
    for rx in _PROMO_RES:
        m = rx.search(text)
        if m:
            return True, " ".join(m.group(0).split())[:120]
    return False, ""


# ─── per-context card derivation ─────────────────────────────────────────────
#
# Card derivation is split by COMPONENT type, not by vertical. The deterministic
# engine reads DOM structure, and Forbes' structure is driven by which CMS widget
# rendered the card (fpo / product_card / table row / cta_builder / carousel), not
# by whether the page is Health or FinServ.
#
# IMPORTANT — component type is a COARSE bucket, not a guarantee that everything
# under it is identical. Tables especially come in several layouts. So when a
# component needs layout-specific handling, the rule is:
#
#     look at the card's actual HTML (classes / attributes / structure) and only
#     branch when that pattern is present. Never branch on the vertical.
#
# A fix gated on a real markup signal physically can't fire on a different layout,
# because the HTML won't match — that's how we avoid "fix one section, break
# another". If you can't find a DOM signal to tell two cases apart, stop: that's a
# genuine limit of the no-LLM approach, not a heuristic to force.
#
# Each handler below is the home for its component's layout branches. They all
# currently defer to _derive_common (identical behaviour); add HTML-gated
# branches inside the relevant handler as issues are worked.

def _derive_common(ctx: dict[str, Any], ctx_num: int, widget: str) -> dict[str, Any]:
    """Shared field derivation used by every component handler.

    Produces the card from the context's deterministic signals. Component-specific
    overrides happen in the per-component handlers AFTER this returns.
    """
    item_id = _clean(ctx.get("item_id"))
    item_name = _clean(ctx.get("item_name"))
    item_brand = _clean(ctx.get("item_brand"))
    title_hint = _clean(ctx.get("title_text_hint"))
    affiliation = _clean(ctx.get("affiliation"))
    snippet = ctx.get("html_snippet") or ""

    # Ranked listicles ("ranked-widget") render a rank number next to the title,
    # so the visible-heading-derived title_text_hint arrives as "1 Brand Name".
    # Drop that leading number, gated two ways so a legit leading number in a
    # real name is never eaten:
    #   (a) stripping it makes title_hint match the clean data-layer item_name, or
    #   (b) the card markup is a ranked-widget (explicit DOM signal).
    if title_hint:
        candidate = _strip_rank_prefix(title_hint)
        if candidate != title_hint:
            confirmed_by_item_name = bool(item_name) and candidate.casefold() == item_name.casefold()
            is_ranked_widget = "ranked-widget" in snippet
            if confirmed_by_item_name or is_ranked_widget:
                title_hint = candidate

    product_name = title_hint or item_name or _visible_heading(snippet) or item_id

    network = _network_label(item_brand) or _network_label(affiliation)
    # Forbes' data layer sometimes stamps the affiliate-marketplace / click-routing
    # partner into BOTH itemBrand and affiliation (e.g. Credible on personal-loan
    # cards, Rakuten/Impact on credit-card tables). When the two fields are
    # identical that value is the routing partner, not the consumer brand — the
    # real brand lives in itemName/title. Treat duplicated itemBrand==affiliation
    # the same as a recognised network and fall back to the visible product name.
    _brand_is_partner = bool(item_brand) and item_brand.casefold() == affiliation.casefold()
    if item_brand and not _is_network(item_brand) and not _brand_is_partner:
        # A real consumer brand in the data layer — authoritative.
        brand_name = item_brand
    else:
        # No usable item_brand (typical for table rows / services). The LLM
        # defaults the brand to the FULL visible name here — for lenders, banks,
        # insurers and credit-card issuers the whole name IS the brand
        # ("Fairway Independent Mortgage", not "Fairway"). We can't reliably
        # tell a retail product with a model suffix ("Sennheiser All-Day Clear")
        # apart from a service brand deterministically, and the latter dominate
        # Forbes Advisor, so full-name is the higher-accuracy default. (The
        # leading-token guess in _infer_brand is kept as a last resort only.)
        brand_name = product_name or _infer_brand(product_name)
    if not product_name:
        product_name = brand_name

    superlative = _clean(ctx.get("superlative_hint"))
    has_cta, cta_text = _cta_from_snippet(snippet)
    has_promotion, promotion_text = _promotion_from_snippet(snippet)

    return {
        "context_number": ctx_num,
        "item_id": item_id,
        "card_type": widget,
        # Queryable component fingerprint: the specific DOM token that decided
        # card_type (e.g. "table:mkpl-market-table"). Lets a miscatalogued layout
        # *variant* be found across pages even though card_type is coarse.
        "widget_signal": _clean(ctx.get("widget_signal")),
        "is_image_only": bool(ctx.get("is_image_only")),
        "is_text_only": bool(ctx.get("is_text_only")),
        "is_most_popular": bool(ctx.get("is_most_popular")),
        "listing_section": "carousel" if widget == "carousel_card" else "main",
        "carousel_rail_index": 1 if widget == "carousel_card" else 0,
        "position": 0,  # recomputed below, like extract_beta
        "is_monetised": False,  # recomputed in injection loop
        "network": network,
        "brand_name": brand_name,
        "product_name": product_name,
        "superlative": superlative,
        "star_rating": _clean(ctx.get("star_rating")),
        "has_cta": has_cta,
        "cta_text": cta_text,
        "has_promotion": has_promotion,
        "promotion_text": promotion_text,
    }


def _derive_product_card(ctx: dict[str, Any], ctx_num: int, widget: str) -> dict[str, Any]:
    """Standalone product cards. Layout-specific fixes for product cards go here."""
    return _derive_common(ctx, ctx_num, widget)


def _derive_fpo(ctx: dict[str, Any], ctx_num: int, widget: str) -> dict[str, Any]:
    """Featured-Partner offers (fpo / credit_card_fpo). The FPO superlative badge
    is injected later in the link/injection loop. Layout-specific fixes go here."""
    return _derive_common(ctx, ctx_num, widget)


def _derive_table(ctx: dict[str, Any], ctx_num: int, widget: str) -> dict[str, Any]:
    """Comparison-table rows. Tables have several distinct layouts — branch on the
    row's actual HTML here (cell classes, presence of data-ecom-product vs an
    HTML-only row, etc.), never on the vertical."""
    return _derive_common(ctx, ctx_num, widget)


def _derive_cta_builder(ctx: dict[str, Any], ctx_num: int, widget: str) -> dict[str, Any]:
    """CTA-builder blocks. Layout-specific fixes for CTA builders go here."""
    return _derive_common(ctx, ctx_num, widget)


def _derive_carousel(ctx: dict[str, Any], ctx_num: int, widget: str) -> dict[str, Any]:
    """Carousel cards. Layout-specific fixes for carousels go here."""
    return _derive_common(ctx, ctx_num, widget)


# Component type → handler. Anything unrecognised falls back to product_card.
_DERIVERS: dict[str, Any] = {
    "product_card": _derive_product_card,
    "fpo": _derive_fpo,
    "credit_card_fpo": _derive_fpo,
    "table_widget": _derive_table,
    "table_widget_desk": _derive_table,
    "cta_builder": _derive_cta_builder,
    "carousel_card": _derive_carousel,
}


def _derive_card(ctx: dict[str, Any], ctx_num: int) -> dict[str, Any]:
    """Dispatch a context to its component handler based on widget_type_hint."""
    widget = _clean(ctx.get("widget_type_hint")) or "product_card"
    handler = _DERIVERS.get(widget, _derive_product_card)
    return handler(ctx, ctx_num, widget)


# ─── deterministic-only context recovery ─────────────────────────────────────
#
# These passes run ONLY in the deterministic engine (added to the raw context
# list in _extract_deterministic_sync, never in extract_beta). They exist because
# the shared gather_product_contexts is tuned for the LLM pipeline and discards
# some real components that the deterministic catalogue is expected to keep. We
# can't loosen gather itself without changing the LLM engine, so we re-derive the
# dropped contexts here from the same DOM, gated purely on markup structure.


def _per_product_row(el: Tag) -> Tag:
    """Tightest-but-maximal ancestor of el that still scopes a single product.

    Walk up from el while each ancestor's subtree carries only ONE distinct
    product-specific ``data-ecom-product`` identity (el's own). Stop just before
    the ancestor that first pulls in a sibling product. The last single-identity
    ancestor is the true per-product row.

    Why this and not "direct child of the table container" (the rule gather and
    the old ``_table_container_row_div`` used): some Forbes div-tables nest every
    product row inside ONE intermediate wrapper (e.g. ``div.cc-list-wrapper``
    holding six ``div.cc-list-card-wrapper`` rows). There the container's direct
    child is that shared wrapper, so the boundary spanned all six products and
    ``_extract_link_signals`` collected every product's CTA for every row — the
    "links for one product appearing in other rows" bug (best/travel-insurance-
    benefits, run #2123). Counting distinct identities finds the real row
    regardless of how many wrapper divs sit between container and row.

    Identity is counted across the whole subtree, so:
      • whole-row layouts (``div.table-row[data-ecom-product]``) — the parent
        table body already holds many identities, so this returns el itself;
      • cell-split rows (image/name/button cells all sharing one item_id) — the
        row div has one identity, the table body many, so it returns the row div
        exactly as before;
      • wrapper-nested rows (cc-list-card-wrapper) — returns the per-product
        wrapper, not the shared list wrapper.
    """
    best = el
    cur: Tag | None = el.parent
    while isinstance(cur, Tag):
        ids: set[str] = set()
        for n in cur.select("[data-ecom-product]"):
            if not _is_product_specific_ecom_node(n):
                continue
            try:
                s = json.loads(n.get("data-ecom-product") or "{}")
            except Exception:  # noqa: BLE001
                s = {}
            key = (s.get("itemId") or s.get("itemName") or "").strip().lower()
            if key:
                ids.add(key)
        if len(ids) <= 1:
            best = cur
            cur = cur.parent
        else:
            break
    return best


def _table_container_row_div(el: Tag) -> Tag:
    """The per-product row element for a comparison-table node.

    Thin alias for :func:`_per_product_row` — used when widening a recovered
    row's link_signals so its sibling CTA/rating cells are visible. For
    row-level data-ecom-product nodes this returns el (a no-op).
    """
    return _per_product_row(el)


def _rescope_table_link_signals(
    html: str, contexts: list[dict[str, Any]]
) -> None:
    """Re-derive per-row link signals for whole-row comparison-table contexts.

    Deterministic-only repair for the cross-contamination bug: gather widens a
    div-table node's link scope to "the direct child of the table container",
    which on wrapper-nested layouts (``div.cc-list-wrapper`` → six
    ``div.cc-list-card-wrapper`` rows) is a single element spanning every
    product, so every row context comes back carrying all products' button
    links (best/travel-insurance-benefits, run #2123).

    For each already-gathered table context we recompute the true per-product
    row via :func:`_per_product_row` and, **only when that row contains exactly
    one product-specific node** (the whole-row layout), replace its link_signals
    with the row-scoped extraction. The single-node guard is what keeps this off
    cell-split tables (us-bank): there a row holds multiple data-ecom-product
    cells, so we leave gather's per-cell signals untouched for
    ``_collapse_table_rows`` to merge. Synthetic / recovered rows already set
    their own row-scoped signals and are skipped.

    Mutates ``contexts`` in place. No-op on any page without the wrapper-nested
    layout, since the recomputed signals equal what gather already produced.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return
    nodes = soup.select("[data-ecom-product]")
    rescoped = 0
    for ctx in contexts:
        if not (ctx.get("widget_type_hint") or "").startswith("table_widget"):
            continue
        if ctx.get("_synthetic") or ctx.get("_recovered_table_row"):
            continue
        idx = ctx.get("_dom_idx")
        if not isinstance(idx, int) or idx < 0 or idx >= len(nodes):
            continue
        el = nodes[idx]
        row = _per_product_row(el)
        prod_nodes = [
            n for n in row.select("[data-ecom-product]")
            if _is_product_specific_ecom_node(n)
        ]
        if len(prod_nodes) != 1:
            continue  # cell-split row — leave gather's signals for collapse
        new_signals = _extract_link_signals(row)
        if new_signals != ctx.get("link_signals"):
            ctx["link_signals"] = new_signals
            rescoped += 1
    if rescoped:
        logger.info(
            f"[deterministic] rescoped link signals for {rescoped} "
            f"wrapper-nested table row(s)"
        )


def _clean_table_snippet(node: Tag) -> str:
    """Compact, data-attr-stripped HTML for a recovered table row.

    Same idea as gather's snippet build: drop display:none skeletons and the
    bulky data-ecom-product JSON so the snippet carries visible text only. The
    deterministic deriver only reads this as a *fallback* (visible heading / CTA
    verb / promo scan), so it stays scoped to the row node to avoid pulling a
    neighbouring row's CTA in.
    """
    try:
        clone = BeautifulSoup(str(node), "lxml").find(node.name)
    except Exception:  # noqa: BLE001
        clone = None
    if clone is None:
        return ""
    for hidden in clone.find_all(style=re.compile(r"display\s*:\s*none", re.IGNORECASE)):
        hidden.decompose()
    out = re.sub(
        r"""\s*data-ecom-product=(?:"[^"]*"|'[^']*')""",
        ' data-ecom-product="[...]"',
        str(clone),
    )
    if len(out) > MAX_PRODUCT_HTML_CHARS:
        out = out[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"
    return out


def _recover_header_cta(
    html: str, existing: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Re-capture top-of-article CTA banners (header_cta + hero cta_builder)
    that gather dropped.

    TWO BUGS THIS FIXES, both standalone CTA banners gather discards:

    1. Header CTA (Forbes ``div.analyze-button-wrap``, e.g. "Find A Financial
       Advisor / Via Datalign Advisory" on best-annuity-companies, run #2083):
       its ``data-ecom-product`` has ``itemId == itemName`` as an all-lowercase
       slug ("datalignadvisory"). gather treats that shape as a CTA tracking-slug
       ranking entry and skips it (extract_beta ~1116-1128).

    2. Hero CTA-builder banner (Forbes ``div.hb-cta-wrapper``, e.g. the
       "Compare Rates" banner on best-fast-personal-loans): its
       ``data-ecom-product`` has an EMPTY itemId and ``itemName == "Compare
       Rates"``. gather builds item_id from the fallback chain → "Compare
       Rates", which matches the CTA-verb regex, so it's dropped as a bare CTA
       button (extract_beta ~1329-1330).

    The gate is 100% structural. ``header_cta`` is granted by
    ``_classify_parent_widget`` ONLY via explicit header-CTA class hooks
    (``analyze-button-wrap`` & siblings). ``cta_builder`` is admitted here ONLY
    when its signal is an explicit ``hook:`` class match (the hero-banner
    wrappers in ``_CTA_BUILDER_TOKENS`` — ``hb-cta-wrapper`` etc.), NEVER the
    ``generic-cta-id`` fallback that fires on the funnel placeholders sprinkled
    through an article. Placeholder ids (forbes / advisor) are skipped outright.

    The CTA anchor is classified by ``_extract_link_signals`` as an *other* link
    (it has no button/CTA class), but for these banners that single anchor IS the
    button. We promote it to ``button_links`` so the downstream injection loop
    sets ``is_monetised`` / ``has_cta`` / ``cta_text`` from it.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return []

    _RECOVERABLE_CTA_TYPES = {"header_cta", "cta_builder"}
    _PLACEHOLDER_IDS = {"forbes", "advisor"}

    def _norm_key(v: Any) -> str:
        return (v or "").strip().lower()

    # The CTA contexts gather already kept. We dedup the recovered banners against
    # these so the SAME node isn't emitted twice. Crucially we match on BOTH the
    # structured itemId AND itemName: gather sometimes keys a CTA builder off its
    # itemName (the banner heading) while this recovery keys off the numeric
    # itemId, so a single-field comparison misses the duplicate (run #2969 on
    # the allergies health page: gather kept "Struggling with Allergies?..." and
    # this pass re-added the same node as id 349095).
    recoverable_existing = [
        c for c in existing
        if (c.get("widget_type_hint") or "") in _RECOVERABLE_CTA_TYPES
    ]

    def _ctx_cta_keys(c: dict[str, Any]) -> set[str]:
        return {k for k in (_norm_key(c.get("item_id")), _norm_key(c.get("item_name"))) if k}

    recovered: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for dom_idx, el in enumerate(soup.select("[data-ecom-product]")):
        wtype, wsignal = _classify_parent_widget(el)
        if wtype not in _RECOVERABLE_CTA_TYPES:
            continue
        # cta_builder is admitted ONLY via an explicit class-hook signal
        # (hero-banner wrappers), never the generic-cta-id funnel fallback.
        if wtype == "cta_builder" and not wsignal.startswith("hook:"):
            continue
        if _is_footnote_node(el) or _is_inline_content_link_node(el):
            continue

        try:
            structured = json.loads((el.get("data-ecom-product") or "").strip())
        except Exception:  # noqa: BLE001
            structured = {}

        title_hint = _extract_title_text(el)
        raw_iid = (structured.get("itemId") or "").strip()
        raw_iname = (structured.get("itemName") or "").strip()
        # Funnel placeholders ("forbes" / "advisor") are not real banners — drop.
        # EXCEPT for header_cta: that bucket is only ever reached via an explicit
        # top-of-article hook (analyze-button-wrap & friends in _HEADER_CTA_TOKENS),
        # which IS a real banner that legitimately carries a forbes/advisor
        # placeholder itemId (e.g. tax-relief "Get a Free Consultation"). The skip
        # stays for hook cta_builder banners, where the placeholder marks a generic
        # journey funnel rather than a distinct widget.
        if wtype != "header_cta" and (
            raw_iid.lower() in _PLACEHOLDER_IDS or raw_iname.lower() in _PLACEHOLDER_IDS
        ):
            continue
        # Visible CTA label — Forbes uses .cta-text-wrap (header CTA) or
        # .vw-cta-text (hero cta_builder banner) for the button copy.
        cta_wrap = el.select_one(".cta-text-wrap, .vw-cta-text")
        cta_text = cta_wrap.get_text(" ", strip=True) if cta_wrap else ""
        item_id = (
            (raw_iid if not _SPURIOUS_ITEM_ID_RE.match(raw_iid) else "")
            or raw_iname
            or cta_text
            or title_hint
            or ""
        ).strip()
        if not item_id:
            continue

        dedup_key = item_id.lower()
        cand_keys = {k for k in (dedup_key, _norm_key(raw_iname)) if k}
        match = next(
            (c for c in recoverable_existing if cand_keys & _ctx_cta_keys(c)),
            None,
        )
        if match is not None:
            # Same banner gather already kept (matched on itemId OR itemName). If
            # gather keyed it off the heading (a title-like id) and THIS render
            # carries the real structured itemId, upgrade the kept context in
            # place so the surviving card shows the real product id rather than
            # the banner sentence. Either way, drop this duplicate render.
            if raw_iid and not _SPURIOUS_ITEM_ID_RE.match(raw_iid):
                if _norm_key(match.get("item_id")) != raw_iid.lower():
                    match["item_id"] = raw_iid
            continue
        if dedup_key in seen_ids:
            continue
        seen_ids.add(dedup_key)
        # Track this recovered banner so a second recovered render of it (e.g.
        # mobile + desktop) also dedups against it.
        recoverable_existing.append({"item_id": item_id, "item_name": raw_iname})

        link_signals = _extract_link_signals(el)
        # Header CTA: the lone anchor is the button. Promote any external other_link
        # so monetisation / CTA text are derived from it.
        if not (link_signals.get("button_links") or []):
            promoted = [
                ol for ol in (link_signals.get("other_links") or [])
                if (ol or {}).get("url")
            ]
            if promoted:
                if cta_text:
                    for pl in promoted:
                        if not (pl.get("text") or "").strip():
                            pl["text"] = cta_text
                link_signals = dict(link_signals)
                link_signals["button_links"] = promoted
                link_signals["other_links"] = []

        recovered.append(
            {
                "item_id": item_id,
                "item_name": raw_iname,
                "item_brand": structured.get("itemBrand", ""),
                "star_rating": "",
                "affiliation": structured.get("affiliation", ""),
                "widget_type_hint": wtype,
                "widget_signal": f"recovered:{wtype}",
                "fpo_label": _fpo_label(el),
                "is_image_only": _is_image_only_node(el),
                "is_text_only": _is_text_only_node(el),
                "is_most_popular": _is_most_popular(el),
                "ancestor_context": _ancestor_context(el),
                "_article_section_id": "",
                "link_signals": link_signals,
                "superlative_hint": _extract_superlative(el),
                "title_text_hint": cta_text or title_hint,
                "html_snippet": _clean_table_snippet(el),
                "_dom_idx": dom_idx,
                "_synthetic": True,
                "_recovered_header_cta": True,
            }
        )

    if recovered:
        logger.info(
            f"[deterministic] recovered {len(recovered)} CTA banner(s) "
            f"dropped by gather"
        )
    return recovered


def _synthesize_cta_builder_banners(
    html: str, existing: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Synthesize CTA Builder banners whose only monetised node is a
    ``data-ecom-link`` anchor — no ``data-ecom-product`` anywhere.

    THE BUG THIS FIXES: the Forbes sticky CTA bar (e.g. "Save up to 70% on our
    top-rated protection! / Try AVAST Now" on best-antivirus-iphone, run #29195)
    is a ``<div data-ecom-container='{"componentType":"CTA Builder"}'>`` whose CTA
    is an ``<a data-ecom-link>`` — it carries NO ``data-ecom-product`` node, so
    ``gather_product_contexts`` never sees it and ``_recover_header_cta`` (which
    also iterates ``[data-ecom-product]``) can't reach it either. The whole
    banner is dropped.

    Gate is structural + specific: the wrapping ``data-ecom-container`` names
    ``componentType == "CTA Builder"``, the block contains a ``data-ecom-link``
    (or ``.cta-builder-button``) anchor with an href, AND it holds ZERO
    ``data-ecom-product`` nodes (so the normal path / header-CTA recovery already
    produced nothing — no overlap). Deduped against already-captured
    cta_builder / header_cta contexts by the CTA click URL.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return []

    def _norm_url(u: str) -> str:
        return (u or "").strip().rstrip("/").lower()

    # CTA click URLs already captured on a CTA-type card — so a banner that is
    # also rendered elsewhere WITH a data-ecom-product isn't emitted twice.
    captured_cta_urls: set[str] = set()
    for c in existing:
        if (c.get("widget_type_hint") or "") not in ("cta_builder", "header_cta"):
            continue
        ls = c.get("link_signals") or {}
        for grp in ("button_links", "other_links"):
            for lk in ls.get(grp) or []:
                u = _norm_url((lk or {}).get("url"))
                if u:
                    captured_cta_urls.add(u)

    order = {id(t): i for i, t in enumerate(soup.find_all(True))}
    all_ecom = soup.select("[data-ecom-product]")

    recovered: list[dict[str, Any]] = []
    seen_urls: set[str] = set()

    for cont in soup.select("[data-ecom-container]"):
        try:
            meta = json.loads((cont.get("data-ecom-container") or "").strip() or "{}")
        except Exception:  # noqa: BLE001
            meta = {}
        if str(meta.get("componentType") or "").strip().lower() != "cta builder":
            continue
        # A CTA Builder that carries its own product node is handled by the normal
        # path / _recover_header_cta — skip here to avoid a duplicate.
        if cont.select_one("[data-ecom-product]"):
            continue

        anchor = None
        for a in cont.select("a[data-ecom-link], a.cta-builder-button, a.cta-builder__btn"):
            if (a.get("href") or "").strip():
                anchor = a
                break
        if anchor is None:
            continue

        click_url = _norm_url(anchor.get("href"))
        if not click_url or click_url in captured_cta_urls or click_url in seen_urls:
            continue
        seen_urls.add(click_url)

        # Title: CMS componentTitle wins; fall back to the visible heading.
        title = str(meta.get("componentTitle") or "").strip()
        if not title:
            heading = cont.select_one("h1, h2, h3, .cta-builder__title, .sticky-cta-heading")
            if heading is not None:
                title = heading.get_text(" ", strip=True)
        if not title:
            continue

        # CTA label: data-cta-text attr → data-ecom-link clickText → anchor text.
        cta_text = (anchor.get("data-cta-text") or "").strip()
        if not cta_text:
            try:
                cta_text = str(json.loads(anchor.get("data-ecom-link") or "{}").get("clickText") or "").strip()
            except Exception:  # noqa: BLE001
                cta_text = ""
        if not cta_text:
            cta_text = anchor.get_text(" ", strip=True)

        # The lone anchor IS the button — promote it so the injection loop derives
        # is_monetised / has_cta / cta_text from it (mirrors _recover_header_cta).
        link_signals = _extract_link_signals(cont)
        if not (link_signals.get("button_links") or []):
            promoted = [
                ol for ol in (link_signals.get("other_links") or [])
                if (ol or {}).get("url")
            ]
            if promoted:
                if cta_text:
                    for pl in promoted:
                        if not (pl.get("text") or "").strip():
                            pl["text"] = cta_text
                link_signals = dict(link_signals)
                link_signals["button_links"] = promoted
                link_signals["other_links"] = []

        cont_ord = order.get(id(cont), 0)
        base = sum(1 for ep in all_ecom if order.get(id(ep), 0) < cont_ord)

        recovered.append(
            {
                "item_id": title,
                "item_name": title,
                "item_brand": "",
                "star_rating": "",
                "affiliation": "",
                "widget_type_hint": "cta_builder",
                "widget_signal": "recovered:cta-builder-link",
                "fpo_label": _fpo_label(cont),
                "is_image_only": False,
                "is_text_only": False,
                "is_most_popular": False,
                "ancestor_context": _ancestor_context(cont),
                "_article_section_id": "",
                "link_signals": link_signals,
                "superlative_hint": _extract_superlative(cont),
                "title_text_hint": cta_text or title,
                "html_snippet": _clean_table_snippet(cont),
                "_dom_idx": base + 0.5,
                "_synthetic": True,
                "_recovered_cta_builder": True,
            }
        )

    if recovered:
        logger.info(
            f"[deterministic] recovered {len(recovered)} CTA Builder banner(s) "
            f"with data-ecom-link only (no product node)"
        )
    return recovered


def _order_table_rows_by_full_render(
    html: str, contexts: list[dict[str, Any]]
) -> None:
    """Re-key comparison-table rows to their order in the fullest DOM render.

    Forbes often renders a table twice: a 'featured' summary render (only the
    monetised rows, appearing FIRST in the DOM) and the full desktop render
    (every row, later in the DOM). gather keeps the CTA rows from the featured
    render (low ``_dom_idx``); ``_recover_dropped_table_rows`` re-adds the
    non-CTA rows from the desktop render (high ``_dom_idx``). Sorting the family
    by raw ``_dom_idx`` therefore lists all CTA rows, then all non-CTA rows —
    the visible-ordering regression on best/us-bank.

    Fix: map every table row to the LAST DOM occurrence of its item_id across
    table renders (= its slot in the full render) and write that back as
    ``_dom_idx`` so the downstream sort interleaves them correctly. Mutates
    ``contexts`` in place.

    Cell-split tables (one product = several data-ecom-product cells, so an
    item_id appears multiple times within a single render) are left untouched:
    overwriting per-cell ``_dom_idx`` would break ``_collapse_table_rows``.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return

    occ: dict[str, list[int]] = {}
    per_render: dict[str, dict[str, int]] = {}
    for i, n in enumerate(soup.select("[data-ecom-product]")):
        if not _is_product_specific_ecom_node(n):
            continue
        wt = _classify_parent_widget(n)[0]
        if not wt.startswith("table_widget"):
            continue
        try:
            structured = json.loads(n.get("data-ecom-product") or "{}")
        except Exception:  # noqa: BLE001
            structured = {}
        key = (structured.get("itemId") or structured.get("itemName") or "").strip().lower()
        if not key:
            continue
        occ.setdefault(key, []).append(i)
        per_render.setdefault(key, {})
        per_render[key][wt] = per_render[key].get(wt, 0) + 1
    if not occ:
        return

    last_idx = {k: max(v) for k, v in occ.items()}
    for ctx in contexts:
        if not (ctx.get("widget_type_hint") or "").startswith("table_widget"):
            continue
        key = (ctx.get("item_id") or ctx.get("item_name") or "").strip().lower()
        if not key or key not in last_idx:
            continue
        # Cell-split row → leave per-cell ordering alone.
        if any(cnt > 1 for cnt in per_render.get(key, {}).values()):
            continue
        ctx["_dom_idx"] = last_idx[key]


def _recover_dropped_table_rows(
    html: str, existing: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Re-capture comparison-table product rows the shared gatherer dropped.

    THE BUG THIS FIXES: Forbes renders a comparison table where every product is
    a ``div.table-row[data-ecom-product]``. The monetised (paying-partner) rows
    carry an external "Apply Now" Button Link; the non-monetised rows carry only
    a same-page ``#jump`` name link. gather_product_contexts runs every node
    through ``_is_anchor_only_node`` and skips the jump-link-only rows as
    table-of-contents noise — so the catalogued table keeps ONLY the rows with a
    paid CTA and silently loses the rest (see issue bucket: best/us-bank, the
    U.S. Bank Cash+ row 254686 and six siblings).

    This re-derives exactly those skipped rows. The gate is 100% structural and
    cannot fire on a layout that gather already handles:

      • node classifies as a table widget (``table_widget`` / ``table_widget_desk``),
        i.e. it physically lives inside a comparison-table container;
      • it names a real product (``_is_product_specific_ecom_node``), not a
        generic per-row CTA / tracking slug;
      • it is NOT a footnote / inline cross-link;
      • ``_is_anchor_only_node`` is True — i.e. gather DID drop it for the
        jump-link reason. On any table whose rows have real CTAs this is False,
        so nothing is recovered and output is byte-identical.

    The mobile render (``table_widget_mob``) is deliberately excluded: its row
    boundary wraps a shared CTA column that mis-attributes an "Apply Now" to
    non-monetised rows. The desktop/`table_widget` render carries the
    data-ecom-product on the row div itself, so its link signals are accurate.

    Recovered rows are relabelled ``table_widget`` (the canonical family label the
    surviving rows collapse to) and marked ``_synthetic`` so _collapse_table_rows
    won't fold them into an adjacent image cell. They re-enter the normal
    collapse → drop-mob → dedupe pipeline, so any genuine duplicate is removed.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return []

    # Identities already captured as a table-family row — don't re-add them.
    existing_table_ids = {
        (c.get("item_id") or c.get("item_name") or "").strip().lower()
        for c in existing
        if (c.get("widget_type_hint") or "").startswith("table_widget")
    }

    recovered: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for dom_idx, el in enumerate(soup.select("[data-ecom-product]")):
        widget_type, widget_signal = _classify_parent_widget(el)
        # Structural gate — only comparison-table rows, desktop/canonical render.
        if widget_type not in ("table_widget", "table_widget_desk"):
            continue
        if not _is_product_specific_ecom_node(el):
            continue
        if _is_footnote_node(el) or _is_inline_content_link_node(el):
            continue
        # Only rows gather actually dropped for the jump-link reason. On tables
        # whose rows have real CTAs this is False → zero behaviour change.
        if not _is_anchor_only_node(el):
            continue

        raw_attr = (el.get("data-ecom-product") or "").strip()
        try:
            structured = json.loads(raw_attr)
        except Exception:  # noqa: BLE001
            structured = {}

        title_hint = _extract_title_text(el)
        raw_iid = (structured.get("itemId") or "").strip()
        raw_iname = (structured.get("itemName") or "").strip()
        item_id = (
            (raw_iid if not _SPURIOUS_ITEM_ID_RE.match(raw_iid) else "")
            or raw_iname
            or title_hint
            or ""
        ).strip()
        if not item_id or _CTA_TEXT_RE.match(item_id):
            continue

        dedup_key = item_id.lower()
        if dedup_key in existing_table_ids or dedup_key in seen_ids:
            continue
        seen_ids.add(dedup_key)

        row_root = _table_container_row_div(el)

        # Star rating: JSON value, else a sibling rating cell in the row.
        star_raw = structured.get("starRating")
        star_str = "" if star_raw in (None, 0, "0", "") else str(star_raw)
        if not star_str:
            for rel in row_root.select("[class*='rating']"):
                m = re.search(r"\b\d+(?:\.\d+)?\b", rel.get_text(" ", strip=True))
                if m and 0 < float(m.group(0)) <= 5.0:
                    star_str = m.group(0)
                    break

        recovered.append(
            {
                "item_id": item_id,
                "item_name": raw_iname,
                "item_brand": structured.get("itemBrand", ""),
                "star_rating": star_str,
                "affiliation": structured.get("affiliation", ""),
                # Canonical table label so these merge with the surviving rows
                # into one card_type group instead of a stray *_desk group.
                "widget_type_hint": "table_widget",
                "widget_signal": widget_signal or "table-ancestor",
                "fpo_label": _fpo_label(el),
                "is_image_only": _is_image_only_node(el),
                "is_text_only": _is_text_only_node(el),
                "is_most_popular": _is_most_popular(el),
                "ancestor_context": _ancestor_context(el),
                "_article_section_id": "",
                "link_signals": _extract_link_signals(row_root),
                "superlative_hint": _extract_superlative(el),
                "title_text_hint": title_hint,
                "html_snippet": _clean_table_snippet(el),
                "_dom_idx": dom_idx,
                "_synthetic": True,
                "_recovered_table_row": True,
            }
        )

    if recovered:
        logger.info(
            f"[deterministic] recovered {len(recovered)} jump-link-only table "
            f"row(s) dropped by gather"
        )
    return recovered


# A Forbes mkpl "Simple Table" product widget: `id="mkpl-market-table"` or a
# `mkpl-simple_tables` / `simple_tables` class token on the <table>.
_MKPL_SIMPLE_TABLE_RE = re.compile(
    r"mkpl-simple_tables|mkpl-market-table|simple_tables", re.IGNORECASE
)


def _is_mkpl_simple_product_table(table: Tag) -> bool:
    """True for a Forbes mkpl "Simple Table" product widget whose rows carry no
    ``data-ecom-product`` node AND no ``.mkpl-product-name`` cell — the monetised
    simple-table variant (e.g. best-scotiabank-chequing-accounts, run #31810)
    where the product name sits in a plain ``<td class="wysiwyg-editor">`` cell
    and each row's affiliate CTA lives in a ``.product-cta`` cell.

    The gate is structural and specific: an mkpl/simple_tables id-or-class AND at
    least one ``.product-cta`` cell (the affiliate CTA column). Both together are
    unique to Forbes marketplace product tables, so this cannot fire on an
    editorial prose table.
    """
    ident = f"{table.get('id') or ''} {' '.join(table.get('class') or [])}"
    if not _MKPL_SIMPLE_TABLE_RE.search(ident):
        return False
    return table.select_one(".product-cta") is not None


def _simple_table_row_name(tr: Tag) -> str:
    """Product name for an mkpl simple-table row: the text of the first content
    ``<td>`` that is not the rating or CTA column. "" for header / empty rows."""
    for td in tr.find_all("td", recursive=False):
        cls = " ".join(td.get("class") or [])
        if "product-cta" in cls or "ratings" in cls:
            continue
        txt = td.get_text(" ", strip=True)
        if txt and len(txt) < 150 and not _CTA_TEXT_RE.match(txt):
            return txt
    return ""


def _recover_html_only_tables(
    html: str, existing: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Synthesize rows for Forbes marketplace tables that carry NO data-ecom-product.

    THE BUG THIS FIXES: a purely informational Forbes "Simple Table" (e.g. the
    jumbo money-market rates table on best-jumbo-money-market-rates, run #2137)
    has no monetised rows, no CTA cells and therefore not a single
    ``data-ecom-product`` node anywhere in the table — the product name lives in
    a plain ``div.mkpl-product-name`` cell. The shared
    ``_synthesize_missing_table_rows`` requires at least one ecom node in the
    table to fire (``if not _all_ecom_in_table: continue``), so a zero-ecom table
    is skipped entirely and the whole comparison table is lost.

    A second variant (best-scotiabank-chequing-accounts, run #31810) is ALSO
    zero-ecom but is monetised: the CTA is an ``<a data-ecom-conversion>`` inside
    a ``.product-cta`` cell (no ``data-ecom-product`` anywhere) and the name is in
    a plain ``<td class="wysiwyg-editor">`` cell rather than ``.mkpl-product-name``.
    ``_is_mkpl_simple_product_table`` recognises it so those rows are recovered too.

    The gate is 100% structural and cannot fire on a table the existing passes
    already handle:

      • the table carries ZERO ``data-ecom-product`` nodes (so gather /
        ``_synthesize_missing_table_rows`` produced nothing for it — no overlap);
      • it is a Forbes marketplace table — either at least one
        ``.mkpl-product-name`` cell (the classic HTML-only table) OR an mkpl
        simple-table id/class with a ``.product-cta`` cell (the monetised variant).

    Only ``<table>`` elements are scanned, so the div-based mobile render of the
    same table (a sibling ``*-mob`` container) is never double-synthesized; the
    rows re-enter the normal collapse → drop-mob → dedupe pipeline regardless.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return []

    existing_table_ids = {
        (c.get("item_id") or c.get("item_name") or "").strip().lower()
        for c in existing
        if (c.get("widget_type_hint") or "").startswith("table_widget")
    }

    # Document-order index for every tag — lets us anchor synthesized rows at the
    # table's DOM position relative to the page's real ecom nodes.
    order = {id(t): i for i, t in enumerate(soup.find_all(True))}
    all_ecom = soup.select("[data-ecom-product]")

    recovered: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for table in soup.find_all("table"):
        # Structural gate: zero ecom nodes anywhere in the table.
        if table.select("[data-ecom-product]"):
            continue

        # Build (tr, title) pairs for this table's product rows. Two variants:
        #  1. classic HTML-only table — name in a .mkpl-product-name cell;
        #  2. monetised simple-table — name in a plain <td>, CTA in .product-cta.
        row_pairs: list[tuple[Tag, str]] = []
        name_cells = table.select(".mkpl-product-name")
        if name_cells:
            for name_div in name_cells:
                tr = name_div.find_parent("tr")
                if tr is None:
                    continue
                title = name_div.get_text(" ", strip=True)
                if title:
                    row_pairs.append((tr, title))
        elif _is_mkpl_simple_product_table(table):
            for tr in table.find_all("tr"):
                if not tr.find("td"):
                    continue  # header / <th>-only row
                title = _simple_table_row_name(tr)
                if title:
                    row_pairs.append((tr, title))
        if not row_pairs:
            continue

        # Anchor _dom_idx in the gap just before the (base)-th page ecom node so
        # these rows sort into the table's real DOM position.
        tbl_ord = order.get(id(table), 0)
        base = sum(1 for ep in all_ecom if order.get(id(ep), 0) < tbl_ord)

        row_num = 0
        for tr, title in row_pairs:
            dedup_key = title.lower()
            if dedup_key in existing_table_ids or dedup_key in seen_ids:
                continue
            seen_ids.add(dedup_key)
            row_num += 1

            star_str = ""
            for rel in tr.select("[class*='rating']"):
                m = re.search(r"\b\d+(?:\.\d+)?\b", rel.get_text(" ", strip=True))
                if m and 0 < float(m.group(0)) <= 5.0:
                    star_str = m.group(0)
                    break

            recovered.append(
                {
                    "item_id": title,
                    "item_name": title,
                    "item_brand": "",
                    "star_rating": star_str,
                    "affiliation": "",
                    "widget_type_hint": "table_widget",
                    "widget_signal": "recovered:html-only-table",
                    "fpo_label": _fpo_label(tr),
                    "is_image_only": False,
                    "is_text_only": False,
                    "is_most_popular": _is_most_popular(tr),
                    "ancestor_context": _ancestor_context(tr),
                    "_article_section_id": "",
                    "link_signals": _extract_link_signals(tr),
                    "superlative_hint": _extract_superlative(tr),
                    "title_text_hint": title,
                    "html_snippet": _clean_table_snippet(tr),
                    "_dom_idx": base - 1.0 + row_num * 0.1,
                    "_synthetic": True,
                    "_recovered_table_row": True,
                }
            )

    if recovered:
        logger.info(
            f"[deterministic] recovered {len(recovered)} row(s) from "
            f"HTML-only marketplace table(s) with no ecom nodes"
        )
    return recovered


# Forbes mkpl CTA subtext shapes: "On <Brand>'s Website" / "Via <Brand>'s Website".
# The captured group is the consumer brand; "Via Forbes Advisor" (a generic
# Forbes-journey routing label) carries no brand and is handled via the logo.
_MKPL_SUBTEXT_BRAND_RE = re.compile(
    r"^\s*(?:on|via)\s+(.+?)(?:['’`]s)?\s+website\b", re.IGNORECASE
)
# Asset-pipeline noise that shows up in Forbes logo filenames. Dropped tokenwise
# when we have to recover a brand from the <img> src (the journey rows whose
# subtext is the generic "Via Forbes Advisor").
_LOGO_JUNK_TOKENS = {
    "logo", "logos", "removebg", "preview", "crop", "cropped", "typelogo",
    "final", "copy", "small", "large", "transparent", "official", "vector",
    "header", "icon", "img", "image", "web", "rgb",
}
# A "product name" that is really a rating cell read as a last-resort fallback
# when the row's .mkpl-product-name is empty, e.g. "4.3 Rating" / "5 Rating".
_RATING_NAME_RE = re.compile(r"^\s*\d+(?:\.\d+)?\s*rating\s*$", re.IGNORECASE)
# Logo srcs that are NOT the product's brand mark (Forbes chrome + star sprites).
_NON_BRAND_LOGO_RE = re.compile(
    r"forbes-advisor|filled-star|half-star|outline-star|empty-star|tooltip",
    re.IGNORECASE,
)


def _brand_from_logo_src(src: str) -> str:
    """Best-effort brand name from a product-logo image filename.

    Only used for mkpl table rows whose CTA subtext is the generic Forbes
    routing label ("Via Forbes Advisor") and thus names no brand — the logo
    asset is then the row's own remaining brand signal. Conservative: split the
    basename on separators, drop asset-pipeline noise / hashes / pure numbers,
    Title-Case the rest. Imperfect names (e.g. "Fora" for Fora Financial) are
    accepted — we do not invent or cross-reference brands the markup omits.
    """
    if not src:
        return ""
    base = src.split("?")[0].rstrip("/").split("/")[-1]
    base = re.sub(r"\.[a-z0-9]{2,5}$", "", base, flags=re.IGNORECASE)  # strip ext
    out: list[str] = []
    for tok in re.split(r"[-_.\s]+", base):
        if not tok:
            continue
        low = tok.lower()
        if low in _LOGO_JUNK_TOKENS:
            continue
        if tok.isdigit():
            continue
        if len(tok) >= 6 and any(ch.isdigit() for ch in tok) and tok.isalnum():
            continue  # hash-ish suffix e.g. e1593077015512
        out.append(tok)
    name = " ".join(out).strip()
    if not name:
        return ""
    # Title-case only tokens that are all-lower / all-upper; leave mixed-case
    # tokens (already branded, e.g. "OnDeck") untouched.
    return " ".join(
        w.capitalize() if (w.islower() or w.isupper()) else w for w in name.split()
    )


def _normalize_mkpl_empty_name_tables(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Rebuild mkpl desktop tables whose product-name cells are ALL empty.

    THE BUG THIS FIXES: on some Forbes marketplace pages (e.g. best-startup-
    business-loans, run #1829) the desktop ``<table id="mkpl-market-table">``
    renders every ``.mkpl-product-name`` cell EMPTY — the brand only survives in
    the per-row ``.mkpl-cta-subtext`` ("On Fundbox's Website") and the product
    logo. The ecom nodes carry empty itemId/itemName too, so the normal pipeline
    falls back to whatever stray text is in each cell: rating numbers ("4.9"),
    CTA tracking-domain slugs ("ondeckcapital") or nothing. The result is ~20
    garbage rows for 10 products.

    Structural gate (cannot fire on a healthy table): the ``<table>`` contains
    ``.mkpl-product-name`` cells, ALL of them are textually empty, AND it carries
    ``.mkpl-cta-subtext`` cells (the brand-bearing signal we rebuild from). The
    all-empty requirement excludes the HTML-only jumbo table (real names) and
    every normal mkpl table.

    Runs on the FINAL contexts list: drops the garbage table-family contexts that
    fall within this table's ecom DOM span and appends one clean context per
    product row.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return contexts

    all_ecom = soup.select("[data-ecom-product]")
    if not all_ecom:
        return contexts
    ecom_order = {id(e): i for i, e in enumerate(all_ecom)}

    drop_spans: list[tuple[float, float]] = []
    rebuilt: list[dict[str, Any]] = []

    for table in soup.find_all("table"):
        name_cells = table.select(".mkpl-product-name")
        if not name_cells:
            continue
        # ALL product-name cells empty — the corruption fingerprint.
        if any(nd.get_text(" ", strip=True) for nd in name_cells):
            continue
        if not table.select(".mkpl-cta-subtext"):
            continue
        tbl_ecom = [ecom_order[id(e)] for e in table.select("[data-ecom-product]") if id(e) in ecom_order]
        if not tbl_ecom:
            continue
        lo, hi = min(tbl_ecom), max(tbl_ecom)
        drop_spans.append((lo - 0.5, hi + 0.5))

        row_num = 0
        for name_div in name_cells:
            tr = name_div.find_parent("tr")
            if tr is None:
                continue
            sub_el = tr.select_one(".mkpl-cta-subtext")
            sub_txt = sub_el.get_text(" ", strip=True).split("\n")[0].strip() if sub_el else ""
            brand = ""
            m = _MKPL_SUBTEXT_BRAND_RE.match(sub_txt)
            if m:
                brand = m.group(1).strip()
            if not brand or brand.casefold() == "forbes advisor":
                # Generic Forbes-journey routing row — recover from the logo.
                logo = next(
                    (
                        im for im in tr.select("img")
                        if (im.get("data-src") or im.get("src") or "")
                        and not _NON_BRAND_LOGO_RE.search(im.get("data-src") or im.get("src") or "")
                    ),
                    None,
                )
                if logo is not None:
                    brand = _brand_from_logo_src(logo.get("data-src") or logo.get("src") or "")
            if not brand:
                continue
            row_num += 1

            rating_el = tr.select_one(".mkpl-product-rating-txt")
            star_str = ""
            if rating_el is not None:
                rm = re.search(r"\b\d+(?:\.\d+)?\b", rating_el.get_text(" ", strip=True))
                if rm and 0 < float(rm.group(0)) <= 5.0:
                    star_str = rm.group(0)

            rebuilt.append(
                {
                    "item_id": brand,
                    "item_name": brand,
                    "item_brand": brand,
                    "star_rating": star_str,
                    "affiliation": "",
                    "widget_type_hint": "table_widget_desk",
                    "widget_signal": "normalized:mkpl-empty-name-table",
                    "fpo_label": _fpo_label(tr),
                    "is_image_only": False,
                    "is_text_only": False,
                    "is_most_popular": _is_most_popular(tr),
                    "ancestor_context": _ancestor_context(tr),
                    "_article_section_id": "",
                    "link_signals": _extract_link_signals(tr),
                    "superlative_hint": _extract_superlative(tr),
                    "title_text_hint": brand,
                    "html_snippet": _clean_table_snippet(tr),
                    "_dom_idx": lo + row_num * 0.01,
                    "_synthetic": True,
                    "_recovered_table_row": True,
                }
            )

    if not rebuilt:
        return contexts

    def _in_drop_span(idx: float) -> bool:
        return any(lo <= idx <= hi for lo, hi in drop_spans)

    kept = [
        c for c in contexts
        if not (
            (c.get("widget_type_hint") or "").startswith("table_widget")
            and _in_drop_span(float(c.get("_dom_idx", float("inf"))))
        )
    ]
    kept.extend(rebuilt)
    kept.sort(key=lambda c: c.get("_dom_idx", float("inf")))
    logger.info(
        f"[deterministic] normalized empty-name mkpl table(s): "
        f"rebuilt {len(rebuilt)} row(s), dropped {len(contexts) - (len(kept) - len(rebuilt))} garbage row(s)"
    )
    return kept


def _repair_mkpl_partial_empty_name_tables(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Strip rating-text "product" rows from mkpl tables with logo-only rows.

    THE BUG THIS FIXES: best-cat-insurance (run #16133) renders a
    ``table#mkpl-market-table.mkpl-simple_tables`` whose rows mostly carry a real
    ``.mkpl-product-name`` (Spot, Pets Best, ...) but TWO rows are logo-only — the
    ``.mkpl-product-name`` cell is EMPTY (Lemonade, MetLife). With no name text,
    the pipeline falls back to the next visible cell in the row, which is the
    rating, so each logo-only row emits a card NAMED after its rating
    ("4.3 Rating") AND a second blank-named card — two junk rows per product.

    ``_normalize_mkpl_empty_name_tables`` only fires when EVERY name cell is empty,
    so partially-empty tables fall through. This surgical pass leaves the healthy
    rows untouched and, within the affected table's DOM span, drops only the junk:
    contexts whose identity is neither a real product name nor blank (i.e. the
    "X.X Rating" fallbacks). It keeps ONE blank-named row per logo-only product so
    the table count stays right; the brand genuinely isn't in the markup (only the
    logo image), so we deliberately do not invent one from the filename.

    Structural gate (cannot fire on a healthy table): a ``<table>`` whose
    ``.mkpl-product-name`` cells are PARTLY empty, i.e. ``0 < empty < total``. A
    healthy table has zero empties; the all-empty case is left to the sibling.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return contexts

    all_ecom = soup.select("[data-ecom-product]")
    if not all_ecom:
        return contexts
    ecom_order = {id(e): i for i, e in enumerate(all_ecom)}

    drop_spans: list[tuple[float, float]] = []
    real_names: set[str] = set()

    for table in soup.find_all("table"):
        name_cells = table.select(".mkpl-product-name")
        if len(name_cells) < 2:
            continue
        empties = [nd for nd in name_cells if not nd.get_text(" ", strip=True)]
        # Partial fingerprint: at least one empty AND at least one populated.
        if not empties or len(empties) == len(name_cells):
            continue
        tbl_ecom = [
            ecom_order[id(e)]
            for e in table.select("[data-ecom-product]")
            if id(e) in ecom_order
        ]
        if not tbl_ecom:
            continue
        drop_spans.append((min(tbl_ecom) - 0.5, max(tbl_ecom) + 0.5))
        for nd in name_cells:
            t = nd.get_text(" ", strip=True)
            if t:
                real_names.add(t.casefold())

    if not drop_spans:
        return contexts

    def _in_drop_span(idx: float) -> bool:
        return any(lo <= idx <= hi for lo, hi in drop_spans)

    kept: list[dict[str, Any]] = []
    dropped = 0
    for c in contexts:
        if (c.get("widget_type_hint") or "").startswith("table_widget"):
            ident = (c.get("item_id") or c.get("item_name") or "").strip().casefold()
            # Drop the rating-text fallback rows. Two complementary gates, because
            # the shared synthesizer sometimes slots these just BELOW the table's
            # ecom span: (a) a literal "<n> Rating" name is unambiguous junk once
            # the page shows the partial-empty fingerprint; (b) any other non-empty
            # name that is not a real product, but only INSIDE the table span. Real
            # products and the one blank-named row per logo-only product are kept.
            if ident and ident not in real_names and (
                _RATING_NAME_RE.match(ident)
                or _in_drop_span(float(c.get("_dom_idx", float("inf"))))
            ):
                dropped += 1
                continue
        kept.append(c)
    if dropped:
        logger.info(
            f"[deterministic] stripped {dropped} rating-text row(s) from "
            f"partial-empty mkpl table(s)"
        )
    return kept


def _normalize_mkpl_superlative_tables(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Rebuild mkpl desktop tables whose row identity is a "Best For" column.

    THE BUG THIS FIXES: on some Forbes marketplace pages (e.g. are-cds-taxable,
    run #2255) the desktop ``<table id="mkpl-market-table">`` is keyed on a
    ``BEST FOR`` column — the SAME bank legitimately appears on several rows, one
    per CD term ("Best 1-Month CD" ... "Best 10-Year CD"). Two things then go
    wrong in the normal pipeline:
      1. Rows beyond ``data-initial-visible-rows="N"`` carry inline
         ``display: none`` and never survive gather's visibility filter, so 7 of
         13 offerings silently vanish.
      2. ``_dedupe_table_row_contexts`` keys on product name/itemId and collapses
         the repeated banks, dropping the distinct CD-term offerings outright.
    The result: 13 distinct offerings extract to ~6 rows, losing every repeated
    term and every hidden row.

    Structural gate (cannot fire on a healthy table): the ``<table>`` has
    ``.mkpl-product-name`` cells with text, a column header that reads exactly
    ``BEST FOR``, AND at least one product name REPEATS across its data rows. A
    normal mkpl table lists each product once, so the repeat is the fingerprint
    that the row axis is the superlative, not the product. (The all-empty-name
    case is left to ``_normalize_mkpl_empty_name_tables``.)

    Runs on the FINAL contexts list: drops every table-family context inside this
    table's ecom DOM span (covers visible + hidden + the no-ecom rows the
    synthesizer slotted in there) and appends one clean context per data ``<tr>``
    — read straight off the DOM so hidden rows survive and repeated banks stay
    distinct. item_id is left blank so the downstream count/render dedup keys on
    (brand, product, position) and keeps every term-distinct row.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return contexts

    all_ecom = soup.select("[data-ecom-product]")
    if not all_ecom:
        return contexts
    ecom_order = {id(e): i for i, e in enumerate(all_ecom)}

    drop_spans: list[tuple[float, float]] = []
    rebuilt: list[dict[str, Any]] = []

    for table in soup.find_all("table"):
        name_cells = table.select(".mkpl-product-name")
        if not name_cells:
            continue
        # Must have at least some real names (all-empty -> empty-name normalizer).
        named_rows: list[tuple[Any, str]] = []
        for nd in name_cells:
            tr = nd.find_parent("tr")
            txt = nd.get_text(" ", strip=True)
            if tr is not None and txt:
                named_rows.append((tr, txt))
        if len(named_rows) < 2:
            continue
        # Locate the "BEST FOR" header column — the superlative axis.
        headers = table.select("thead th") or table.select("tr th")
        best_for_col = next(
            (i for i, th in enumerate(headers)
             if th.get_text(" ", strip=True).strip().casefold() == "best for"),
            None,
        )
        if best_for_col is None:
            continue
        # Fingerprint: a product name repeats across rows.
        names = [t for _, t in named_rows]
        if len(names) == len(set(names)):
            continue

        tbl_ecom = [ecom_order[id(e)] for e in table.select("[data-ecom-product]") if id(e) in ecom_order]
        if not tbl_ecom:
            continue
        lo, hi = min(tbl_ecom), max(tbl_ecom)
        drop_spans.append((lo - 0.5, hi + 0.5))

        for row_num, (tr, name) in enumerate(named_rows, start=1):
            tds = tr.find_all("td", recursive=False)
            superlative = ""
            if best_for_col < len(tds):
                cell = tds[best_for_col]
                cc = cell.select_one(".cell-content")
                superlative = (cc or cell).get_text(" ", strip=True)

            rating_el = tr.select_one(".mkpl-product-rating-txt")
            star_str = ""
            if rating_el is not None:
                rm = re.search(r"\b\d+(?:\.\d+)?\b", rating_el.get_text(" ", strip=True))
                if rm and 0 < float(rm.group(0)) <= 5.0:
                    star_str = rm.group(0)

            rebuilt.append(
                {
                    "item_id": "",
                    "item_name": "",
                    "item_brand": "",
                    "star_rating": star_str,
                    "affiliation": "",
                    "widget_type_hint": "table_widget_desk",
                    "widget_signal": "normalized:mkpl-superlative-table",
                    "fpo_label": _fpo_label(tr),
                    "is_image_only": False,
                    "is_text_only": False,
                    "is_most_popular": _is_most_popular(tr),
                    "ancestor_context": _ancestor_context(tr),
                    "_article_section_id": "",
                    "link_signals": _extract_link_signals(tr),
                    "superlative_hint": superlative,
                    "title_text_hint": name,
                    "html_snippet": _clean_table_snippet(tr),
                    "_dom_idx": lo + row_num * 0.01,
                    "_synthetic": True,
                    "_recovered_table_row": True,
                }
            )

    if not rebuilt:
        return contexts

    def _in_drop_span(idx: float) -> bool:
        return any(lo <= idx <= hi for lo, hi in drop_spans)

    kept = [
        c for c in contexts
        if not (
            (c.get("widget_type_hint") or "").startswith("table_widget")
            and _in_drop_span(float(c.get("_dom_idx", float("inf"))))
        )
    ]
    kept.extend(rebuilt)
    kept.sort(key=lambda c: c.get("_dom_idx", float("inf")))
    logger.info(
        f"[deterministic] normalized superlative-axis mkpl table(s): "
        f"rebuilt {len(rebuilt)} row(s), dropped "
        f"{len(contexts) - (len(kept) - len(rebuilt))} collapsed row(s)"
    )
    return kept


# "Read <Brand> Review" CTA cell — the other product-naming shape (besides
# "On <Brand>'s Website") that a transposed comparison grid carries per column.
_READ_REVIEW_BRAND_RE = re.compile(r"^\s*read\s+(.+?)\s+review\s*$", re.IGNORECASE)


def _cta_brand_from_text(txt: str) -> str:
    """Brand named by a Forbes CTA cell: "On Clover's Website" / "Read Clover
    Review" -> "Clover". Empty when the text is not a CTA shape."""
    if not txt:
        return ""
    m = _MKPL_SUBTEXT_BRAND_RE.match(txt)
    if m and m.group(1).strip().casefold() != "forbes advisor":
        return m.group(1).strip()
    m = _READ_REVIEW_BRAND_RE.match(txt)
    if m:
        return m.group(1).strip()
    return ""


def _drop_transposed_mkpl_simple_tables(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Drop rows from mkpl "Simple Tables" rendered TRANSPOSED (attributes as rows).

    THE BUG THIS FIXES: some Forbes marketplace pages render the comparison grid
    TRANSPOSED in a ``table#mkpl-market-table.mkpl-simple_tables`` — the products
    are the COLUMN headers (``<th>``: LastPass, NordPass...) and the page
    *attributes* are the rows ("Free Option", "G2 Rating", "Read More"...). The
    shared ``_synthesize_missing_table_rows`` reads each row's first
    ``td.wysiwyg-editor > .cell-content`` cell as a product name and emits one
    bogus card per attribute (e.g. "Starting Price", "Storage", "Customer
    Support"). Two shapes occur:
      * best-X pages (run #17664) ALSO render the standard products-as-rows table,
        so the products survive as ``.mkpl-product-name`` cells elsewhere.
      * brand-vs-brand / single-review pages (runs #13914, #17442, #17240,
        #22742, #17325) render the transposed grid as the ONLY table — there are
        ZERO ``.mkpl-product-name`` cells anywhere; the compared products are
        catalogued separately as FPO / product_card widgets.
    Either way the transposed grid's rows are noise (it is a feature-comparison
    grid, not a product listing).

    Structural gate (cannot fire on a healthy products-as-rows mkpl table, nor on
    an ordinary HTML-only comparison table whose header columns are ATTRIBUTES):
      * a ``<table>`` classed ``mkpl-simple_tables`` (or ``#mkpl-market-table``)
        with ZERO ``.mkpl-product-name`` cells in it, AND
      * its header row's ``<th>`` columns ARE THE PRODUCTS — >= 2 of the non-empty
        ``<th>`` texts match a known product. "Known product" is sourced two ways:
        (a) any ``.mkpl-product-name`` cell rendered elsewhere on the page, OR
        (b) the brand named by THIS table's own CTA cells ("On Clover's Website",
        "Read Clover Review" -> "Clover") — every monetised comparison column
        carries one, so a transposed-only grid still self-identifies. This is the
        load-bearing test: it tells a transposed grid (headers = "Clover",
        "Square"...) apart from a normal products-as-rows table whose headers are
        attribute names ("CD", "APY", "Storage"...). A normal products-as-rows
        table names its products in the FIRST COLUMN, not the header, so its
        header never matches the brand set.

    When matched, every table-family context whose identity is one of the table's
    first-column attribute labels OR one of its CTA ecom node names (e.g. "Read
    Shopify Review") is dropped. Matched on the label set (not ``_dom_idx``) and
    restricted to ``table_widget`` contexts so it can't touch the legit
    products-as-rows render or any FPO / product_card capturing the real products.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return contexts

    # The page's real products: every non-empty .mkpl-product-name cell (the
    # standard products-as-rows / desktop renders), used as a cross-render
    # reference when one exists.
    product_names = {
        t.casefold()
        for el in soup.select(".mkpl-product-name")
        if (t := el.get_text(" ", strip=True))
    }

    def _header_is_product(h: str, cta_brands: set[str]) -> bool:
        hl = h.casefold()
        if hl in product_names:
            return True
        # CTA brands are matched loosely (substring either way) because a header
        # column may carry the full product name ("Insperity Workforce
        # Optimization") while the CTA names only the brand ("Insperity").
        return any(hl == b or b in hl or hl in b for b in cta_brands)

    bogus_labels: set[str] = set()
    for table in soup.find_all("table"):
        cls = " ".join(table.get("class") or [])
        if "mkpl-simple_tables" not in cls and table.get("id") != "mkpl-market-table":
            continue
        # Healthy mkpl tables (products as rows) always have product-name cells.
        if table.select(".mkpl-product-name"):
            continue
        header = table.find("tr")
        if header is None:
            continue
        header_cells = [t for th in header.find_all("th") if (t := th.get_text(" ", strip=True))]

        # Brands named by THIS table's own CTA cells (ecom node names + any
        # .mkpl-cta-subtext text). Lets a transposed-only grid self-identify.
        cta_brands: set[str] = set()
        ecom_names: set[str] = set()
        for e in table.select("[data-ecom-product]"):
            try:
                d = json.loads(e.get("data-ecom-product") or "{}")
            except Exception:  # noqa: BLE001
                d = {}
            for raw in (d.get("itemName"), d.get("itemId")):
                raw = (raw or "").strip()
                if not raw:
                    continue
                ecom_names.add(raw.casefold())
                b = _cta_brand_from_text(raw)
                if b:
                    cta_brands.add(b.casefold())
        for sub in table.select(".mkpl-cta-subtext"):
            b = _cta_brand_from_text(sub.get_text(" ", strip=True))
            if b:
                cta_brands.add(b.casefold())

        # Transposed iff >= 2 header columns are products (page-render or CTA-brand
        # sourced). A normal products-as-rows table fails this — its headers are
        # attributes and its ecom names are bare products, not CTA shapes.
        if sum(1 for h in header_cells if _header_is_product(h, cta_brands)) < 2:
            continue

        # Collect EVERY data-cell's text (skip the product-header row). A
        # transposed grid's cells are all attribute labels ("Free Trial"), values
        # ("Yes, seven days", "4.2"), or CTA text — none is a real product
        # identity — and the synthesizer can name a row after any of them (e.g.
        # the value cell when the first column is a bold attribute title), so the
        # first-column label alone misses some. Restricting the drop below to
        # `table_widget` contexts keeps this from touching FPO / product cards.
        for tr in table.find_all("tr"):
            if tr is header:
                continue
            for cell in tr.find_all(["td", "th"]):
                t = cell.get_text(" ", strip=True)
                if t:
                    bogus_labels.add(t.casefold())
        # … plus the CTA ecom node names ("Read Shopify Review"), which may differ
        # from the visible cell text (leading whitespace etc.).
        bogus_labels |= ecom_names

    if not bogus_labels:
        return contexts

    kept: list[dict[str, Any]] = []
    dropped = 0
    for c in contexts:
        ident = (c.get("item_id") or c.get("item_name") or "").strip().casefold()
        if (c.get("widget_type_hint") or "").startswith("table_widget") and ident in bogus_labels:
            dropped += 1
            continue
        kept.append(c)

    if dropped:
        logger.info(
            f"[deterministic] dropped {dropped} transposed mkpl simple-table "
            f"attribute-row(s) (products were the column headers)"
        )
    return kept


# Forbes' credit-card "Featured Partner Offer" widget uses a card template the
# shared FPO detector misses: the wrapper class is `cc-wrapper featured-card`
# (not in _FPO_CLASS_RE) and the visible badge lives in a SIBLING
# `.featured-card-label` element — outside the data-ecom-product node's own text
# and not on any ancestor's class/id — so `_is_fpo` returns False and the card
# falls through to product_card.
_FEATURED_CARD_LABEL_RE = re.compile(r"featured-card-label", re.IGNORECASE)


def _reclassify_featured_card_fpos(html: str, contexts: list[dict[str, Any]]) -> None:
    """Re-tag `.cc-wrapper.featured-card` "Featured Partner Offer" cards as FPO.

    Structural + textual gate (cannot fire on an ordinary product card): the
    product node lives inside a ``.featured-card`` wrapper AND that wrapper
    carries a ``.featured-card-label`` whose text is the literal Featured-Partner
    badge (``_FPO_TEXT_RE``). Mutates the matching context in place.

    Matched by DOM-order index (``_dom_idx``), NOT item_id: the same card often
    appears both as the featured offer and as a normal listing lower down with an
    identical itemId, so only the featured render (its specific ecom node) must
    flip.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return

    fpo_idx: dict[int, str] = {}
    for idx, el in enumerate(soup.select("[data-ecom-product]")):
        wrapper = el.find_parent(class_="featured-card")
        if wrapper is None:
            continue
        label = wrapper.find(class_=_FEATURED_CARD_LABEL_RE)
        badge = label.get_text(" ", strip=True) if label else ""
        m = _FPO_TEXT_RE.search(badge)
        if not m:
            continue
        fpo_idx[idx] = " ".join(w.capitalize() for w in m.group(0).split())

    if not fpo_idx:
        return

    n = 0
    for c in contexts:
        if (c.get("widget_type_hint") or "") != "product_card":
            continue
        di = c.get("_dom_idx")
        if di is None or float(di) != float(int(round(di))):
            continue  # synthesized/fractional rows never map to a featured card
        key = int(round(di))
        if key in fpo_idx:
            c["widget_type_hint"] = "fpo"
            c["widget_signal"] = "fpo:featured-card"
            c["fpo_label"] = fpo_idx[key]
            n += 1
    if n:
        logger.info(
            f"[deterministic] reclassified {n} featured-card product card(s) as FPO"
        )


# Forbes renders some Featured Partner Offer widgets as an `er-slide` carousel —
# the FPO cards sit inside a `featured-partners-container` / `featured-partners-
# card` ancestor but each slide also carries the `er-slide` class. In
# `_classify_parent_widget` the carousel check (er-slide ∈ _CAROUSEL_TOKENS) runs
# BEFORE the FPO check, so these get stamped `carousel_card` and the FPO evidence
# (fpo_label + featured-partners ancestor, already on the context) is shadowed.
# NOT every er-slide carousel is an FPO though — best-X comparison sliders
# (insurance/credit-card/education listings) use the same er-slide class with NO
# featured-partners ancestor and must stay carousels. So gate per-card on the
# FPO container, never on the er-slide class alone.
_FEATURED_PARTNERS_ANC_RE = re.compile(
    r"featured-partners-(?:card|container)", re.IGNORECASE
)


def _reclassify_er_slide_fpos(contexts: list[dict[str, Any]]) -> None:
    """Re-tag `er-slide` carousel cards that are actually Featured Partner Offers.

    Per-card structural gate (cannot fire on a genuine comparison carousel): the
    context was classified `carousel_card` via the `class:er-slide` signal AND it
    carries an FPO marker the gather step already computed — a non-empty
    ``fpo_label`` or a ``featured-partners-card`` / ``featured-partners-container``
    ancestor. Mutates the matching context in place; leaves er-slide carousels
    that lack the FPO container untouched.
    """
    n = 0
    for c in contexts:
        if (c.get("widget_type_hint") or "") != "carousel_card":
            continue
        if (c.get("widget_signal") or "") != "class:er-slide":
            continue
        label = (c.get("fpo_label") or "").strip()
        anc = c.get("ancestor_context") or ""
        if not (label or _FEATURED_PARTNERS_ANC_RE.search(anc)):
            continue
        c["widget_type_hint"] = "fpo"
        c["widget_signal"] = "fpo:er-slide-featured-partners"
        if not label:
            c["fpo_label"] = "Featured Partner"
        n += 1
    if n:
        logger.info(
            f"[deterministic] reclassified {n} er-slide carousel card(s) as FPO"
        )


# ─── main entrypoint ─────────────────────────────────────────────────────────

# Dedicated worker pool for the CPU-bound parse. We deliberately do NOT use
# ``asyncio.to_thread`` (which runs on the event loop's shared default executor):
# that pool is also used by other offloaded blocking work (S3 archive reads in
# fetch_html, the queue's claim query, etc.), so a burst of parses would starve
# those and the whole app would stall. A separate, explicitly-sized pool keeps
# parsing isolated.
#
# The pipeline is BeautifulSoup(lxml) parse + a lot of pure-Python DOM traversal.
# lxml releases the GIL while parsing, but the traversal is GIL-bound, so running
# more parses than the box has cores buys no speedup and just steals GIL time
# from the event loop (the SSE progress banner + dashboard go unresponsive). We
# leave one core for the loop. Override with CATALOGUE_DET_PARSE_WORKERS.
def _default_parse_workers() -> int:
    env = os.environ.get("CATALOGUE_DET_PARSE_WORKERS")
    if env and env.strip().isdigit() and int(env) > 0:
        return int(env)
    return max(2, (os.cpu_count() or 4) - 1)


DET_PARSE_WORKERS = _default_parse_workers()
_DET_PARSE_POOL = ThreadPoolExecutor(
    max_workers=DET_PARSE_WORKERS, thread_name_prefix="det-parse"
)


# ─── Forbes-hosted Featured-Partner iframe FPOs (deterministic-only) ──────────
# Some Featured-Partner sections render their offers through a Forbes-hosted
# geo-widget IFRAME rather than inline `data-ecom-product` cards:
#
#   <div data-ecom-container='{"componentTitle":"Featured Partner", ...}' …>
#     <div id="featured_partner_section" …>
#       <div class="fadv-widgets" data-src=".../widgets/embed/geo-widget-broadband/"
#            data-header-title="Featured Partner Offers" data-count="13" …>
#         <iframe src=".../widgets/embed/geo-widget-broadband/?…"></iframe>
#       </div>
#     </div>
#   </div>
#
# The real partner cards live INSIDE the iframe (a separate Forbes page), so the
# archived DOM has no `data-ecom-product` here and `gather_product_contexts`
# never sees it — the whole FPO is dropped. Reported missing on Home > internet
# pages (runs #10269, #11797). This synthesizes ONE `fpo` per such widget.
#
# This is the inverse of the `data-ecom-external-widget` (Archer / MyFinance)
# stubs we deliberately ignore: those are THIRD-PARTY ad-network iframes with no
# Forbes ranking data, whereas `fadv-widgets` is Forbes' OWN Featured-Partner
# embed (it even carries the `data-rankings` ordering) — the user wants it
# catalogued.
_FADV_WIDGET_SRC_RE = re.compile(r"widgets/embed", re.IGNORECASE)


def _synthesize_fadv_widget_fpos(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    synthesized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    # Walk product + fadv-widget nodes together in document order so each
    # synthesized FPO gets a `_dom_idx` that sorts it into the right position
    # relative to the gathered `data-ecom-product` contexts.
    ecom_seen = 0
    for node in soup.find_all(
        lambda t: isinstance(t, Tag)
        and (
            t.has_attr("data-ecom-product")
            or ("fadv-widgets" in (t.get("class") or []) and t.has_attr("data-src"))
        )
    ):
        if node.has_attr("data-ecom-product"):
            ecom_seen += 1
            continue

        # Only Forbes-hosted widget embeds (data-src -> /widgets/embed/...).
        if not _FADV_WIDGET_SRC_RE.search(node.get("data-src") or ""):
            continue
        # Must sit inside a Featured-Partner container (CMS componentTitle or a
        # Forbes FPO marker id/class) — keeps a bare embed elsewhere off the list.
        fpo_label = _fpo_label(node)
        if not fpo_label:
            continue
        # If the surrounding FPO container ALSO has real `data-ecom-product`
        # cards, those already cover the section — don't add a phantom on top.
        container = node.find_parent(attrs={"data-ecom-container": True}) or node
        if container.select("[data-ecom-product]"):
            continue
        # Dedupe by the widget's data-id (distinct sections carry distinct ids;
        # this only collapses an exact duplicate render of the same embed).
        wid = (node.get("data-id") or node.get("data-src") or "").strip()
        if wid and wid in seen_ids:
            continue
        if wid:
            seen_ids.add(wid)

        title = (
            (node.get("data-header-title") or "").strip()
            or _ecom_container_label(container)
            or fpo_label
            or "Featured Partner Offers"
        )

        synth_dom_idx = ecom_seen - 0.5
        node_html = str(node)
        if len(node_html) > MAX_PRODUCT_HTML_CHARS:
            node_html = node_html[:MAX_PRODUCT_HTML_CHARS] + "…[truncated]"

        synthesized.append({
            "item_id": title,
            "item_name": title,
            "item_brand": "",
            "star_rating": "",
            "affiliation": "",
            "widget_type_hint": "fpo",
            "widget_signal": "synth:fadv-widget",
            "fpo_label": fpo_label,
            "is_image_only": False,
            "is_text_only": False,
            "is_most_popular": _is_most_popular(node),
            "ancestor_context": _ancestor_context(node),
            "link_signals": _extract_link_signals(node),
            "superlative_hint": "",
            "title_text_hint": title,
            "html_snippet": node_html,
            "_synthetic": True,
            "_dom_idx": synth_dom_idx,
            "_article_section_id": "",
        })

    return synthesized


def _is_bare_slug_ecom(node: Tag) -> bool:
    """True iff this data-ecom-product node carries the bare-slug CTA shape that
    ``gather_product_contexts`` skips for non-table widgets: itemId == itemName,
    all-lowercase, no spaces, length >= 4 (e.g. "revoffers"/"revoffers"). These
    are affiliate-network routing slugs, not product definitions — mirror the
    exact gate from extract_beta so we only fire where gather actually dropped.
    """
    try:
        data = json.loads(node.get("data-ecom-product") or "{}")
    except Exception:  # noqa: BLE001
        return False
    iid = (data.get("itemId") or "").strip()
    iname = (data.get("itemName") or "").strip()
    return bool(
        iid
        and iid == iname
        and iid == iid.lower()
        and " " not in iid
        and len(iid) >= 4
    )


def _synthesize_mkpl_fpo_tables(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Synthesize FPO cards for Featured-Partner blocks rendered as an mkpl
    "Simple Table" whose product nodes are all bare affiliate-slug CTAs.

    THE BUG THIS FIXES (run #22737, cbdMD CBD oil review): a Featured-Partner
    section ("Explore CBD Oils From Our Featured Partner", componentType
    "Simple Table") renders 3 distinct products in a desktop ``<table
    id="mkpl-market-table">``. Every ``data-ecom-product`` node carries
    itemId == itemName == "revoffers" (the RevOffers affiliate network slug), so
    ``_classify_parent_widget`` tags them ``fpo`` (the FPO check shadows the table
    check) and then the non-table bare-slug skip in ``gather_product_contexts``
    drops all of them — the section produces ZERO contexts and is catalogued as
    neither an FPO nor a table. The product identity, however, is fully present:
    ``.mkpl-product-name`` cells name each product and ``.mkpl-cta-subtext``
    ("On cbdMD's Website") names the brand.

    Structural gate (cannot fire on a normal comparison table): a ``<table>``
    that (a) sits inside a Featured-Partner container (``_fpo_label`` truthy),
    (b) has ``data-ecom-product`` nodes that are ALL bare-slug — i.e. gather
    dropped every one of them — and (c) has non-empty ``.mkpl-product-name``
    cells. A healthy comparison table has real (numeric/hyphenated) itemIds, so
    the all-bare-slug requirement excludes it; the FPO-label requirement excludes
    bare-slug tables outside a Featured-Partner block.

    Emits one ``fpo`` context per desktop ``<tr>`` (the mobile ``.mkpl-single-row``
    renders carry the same bare-slug nodes but live outside the ``<table>``, so
    iterating table rows avoids mobile duplicates). Deterministic-only.
    """
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        return []

    all_ecom = soup.select("[data-ecom-product]")
    if not all_ecom:
        return []
    ecom_order = {id(e): i for i, e in enumerate(all_ecom)}
    # Indices already represented by an existing (gathered/recovered) context, so
    # we never double-synthesize over a table the normal pipeline did capture.
    existing_idx = {
        int(c["_dom_idx"])
        for c in contexts
        if isinstance(c.get("_dom_idx"), (int, float))
    }

    synthesized: list[dict[str, Any]] = []
    for table in soup.find_all("table"):
        tbl_ecom = [e for e in table.select("[data-ecom-product]") if id(e) in ecom_order]
        if not tbl_ecom:
            continue
        # ALL of the table's product nodes must be bare-slug (gather dropped every
        # one) — a single real product node means the normal pipeline handled it.
        if not all(_is_bare_slug_ecom(e) for e in tbl_ecom):
            continue
        fpo_label = _fpo_label(table) or _fpo_label(tbl_ecom[0])
        if not fpo_label:
            continue
        name_cells = [
            nd for nd in table.select(".mkpl-product-name")
            if nd.get_text(" ", strip=True)
        ]
        if not name_cells:
            continue
        idxs = [ecom_order[id(e)] for e in tbl_ecom]
        lo = min(idxs)
        if any(lo <= i <= max(idxs) for i in existing_idx):
            continue

        row_num = 0
        for name_div in name_cells:
            tr = name_div.find_parent("tr")
            if tr is None:
                continue
            product_name = name_div.get_text(" ", strip=True)

            sub_el = tr.select_one(".mkpl-cta-subtext")
            sub_txt = (
                sub_el.get_text(" ", strip=True).split("\n")[0].strip()
                if sub_el else ""
            )
            brand = ""
            m = _MKPL_SUBTEXT_BRAND_RE.match(sub_txt)
            if m and m.group(1).strip().casefold() != "forbes advisor":
                brand = m.group(1).strip()

            rating_el = tr.select_one(".mkpl-product-rating-txt")
            star_str = ""
            if rating_el is not None:
                rm = re.search(r"\b\d+(?:\.\d+)?\b", rating_el.get_text(" ", strip=True))
                if rm and 0 < float(rm.group(0)) <= 5.0:
                    star_str = rm.group(0)

            row_num += 1
            synthesized.append({
                "item_id": product_name,
                "item_name": product_name,
                "item_brand": brand,
                "star_rating": star_str,
                "affiliation": "",
                "widget_type_hint": "fpo",
                "widget_signal": "synth:mkpl-fpo-table",
                "fpo_label": fpo_label,
                "is_image_only": False,
                "is_text_only": False,
                "is_most_popular": _is_most_popular(tr),
                "ancestor_context": _ancestor_context(tr),
                "link_signals": _extract_link_signals(tr),
                "superlative_hint": _extract_superlative(tr),
                "title_text_hint": product_name,
                "html_snippet": _clean_table_snippet(tr),
                "_synthetic": True,
                "_dom_idx": lo + row_num * 0.01,
                "_article_section_id": "",
            })

    if synthesized:
        logger.info(
            f"[deterministic] synthesized {len(synthesized)} FPO row(s) from "
            f"bare-slug mkpl Featured-Partner Simple Table(s)"
        )
    return synthesized


# ─── Hidden-node drop (deterministic-only) ───────────────────────────────────
# Forbes stamps `data-ecom-product` on geo-targeted / experiment widgets that are
# hidden by default — class `exp-hidden`, a boolean `hidden` attribute, or inline
# `display:none` — and only revealed client-side for a subset of visitors. The
# catalogue records what a page actually shows, so a hidden widget must not be
# catalogued (user rule: "if it's hidden, we shouldn't catalogue it"). Concrete
# false positive this removes: the "Forbes Advisor Attorney Network" geo-widget
# (`<article class="… exp-hidden" data-location="geo-widget">`) on
# best-truck-accident-lawyers pages, which surfaced as a phantom product card.
#
# Scope: NON-table contexts only. Comparison tables deliberately render hidden
# mobile/desktop variants and hidden mkpl rows that the pipeline captures-then-
# dedupes / normalizes straight off the DOM, so `table_widget*` nodes are left
# untouched to avoid disturbing that machinery.
def _is_hidden_ecom_node(el: Tag, max_depth: int = 8) -> bool:
    cur: Tag | None = el
    depth = 0
    while isinstance(cur, Tag) and depth <= max_depth:
        if cur.has_attr("hidden"):
            return True
        if "exp-hidden" in (cur.get("class") or []):
            return True
        if re.search(r"display\s*:\s*none", (cur.get("style") or ""), re.IGNORECASE):
            return True
        cur = cur.parent
        depth += 1
    return False


def _drop_hidden_contexts(
    html: str, contexts: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Drop non-table contexts whose DOM node is hidden by default.

    `contexts` must be the freshly gathered list — its integer `_dom_idx` is the
    index into ``soup.select('[data-ecom-product]')`` — so call this BEFORE any
    recovery/synthesis pass appends fractional-idx rows.
    """
    nodes = BeautifulSoup(html, "lxml").select("[data-ecom-product]")
    kept: list[dict[str, Any]] = []
    dropped = 0
    for c in contexts:
        wt = c.get("widget_type_hint") or ""
        idx = c.get("_dom_idx")
        if (
            not wt.startswith("table_widget")
            and isinstance(idx, int)
            and 0 <= idx < len(nodes)
            and _is_hidden_ecom_node(nodes[idx])
        ):
            dropped += 1
            continue
        kept.append(c)
    if dropped:
        logger.info(
            f"[deterministic] dropped {dropped} hidden node(s) "
            f"(exp-hidden / display:none / hidden attr)"
        )
    return kept


async def extract_deterministic(
    url: str,
    html: str,
    *,
    model_override: str | None = None,  # accepted for signature parity; unused
    page_type: str | None = None,
    vertical: str | None = None,
) -> dict[str, Any]:
    """Async wrapper — offloads the CPU-bound parse to a dedicated worker pool.

    The whole pipeline (BeautifulSoup parse + heuristics) is synchronous and
    CPU-heavy. Running it inline on the event loop blocks ALL request handling,
    so a large batch pins the loop at 100% CPU and the workspace pages stop
    loading. We run it on ``_DET_PARSE_POOL`` (sized to cores − 1) so parsing is
    bounded and isolated from the shared default executor.
    """
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _DET_PARSE_POOL,
        functools.partial(
            _extract_deterministic_sync, url, html, page_type=page_type, vertical=vertical
        ),
    )


def _extract_deterministic_sync(
    url: str,
    html: str,
    *,
    page_type: str | None = None,
    vertical: str | None = None,
) -> dict[str, Any]:
    """Deterministic counterpart to extract_beta.extract_beta.

    Same component gathering, no LLM. Returns the same
    {url, cards, other_promotions, contexts, debug} dict so it slots straight
    into the run row + validation + runs UI. Synchronous (CPU-bound); always
    invoke via the ``extract_deterministic`` async wrapper off the event loop.
    """
    started_at = time.time()

    # Identical context pipeline to extract_beta (gather → promote → synthesize →
    # external partners → sort → collapse → drop mobile → dedupe).
    raw_contexts = gather_product_contexts(html)
    # Deterministic-only: drop hidden-by-default widgets (geo/experiment widgets
    # carrying `exp-hidden` / `display:none` / `hidden`). Runs FIRST, while every
    # _dom_idx is still the integer index into soup.select('[data-ecom-product]'),
    # i.e. before the recovery/synthesis passes append fractional-idx rows.
    raw_contexts = _drop_hidden_contexts(html, raw_contexts)
    # Deterministic-only: fix per-row link scoping for wrapper-nested div tables
    # (gather over-widens to a shared row wrapper, cross-contaminating CTAs).
    _rescope_table_link_signals(html, raw_contexts)
    # Deterministic-only: re-add comparison-table rows gather dropped because
    # their only in-row link is a same-page jump anchor (non-monetised rows).
    raw_contexts.extend(_recover_dropped_table_rows(html, raw_contexts))
    # Deterministic-only: re-add the header CTA banner gather drops because its
    # data-ecom-product itemId == itemName (a CTA tracking-slug shape).
    raw_contexts.extend(_recover_header_cta(html, raw_contexts))
    # Deterministic-only: CTA Builder banners (e.g. the sticky "Save up to 70% /
    # Try AVAST Now" bar) whose only monetised node is a data-ecom-link anchor —
    # no data-ecom-product, so gather and _recover_header_cta both miss them.
    raw_contexts.extend(_synthesize_cta_builder_banners(html, raw_contexts))
    # Deterministic-only: recovered (non-CTA) rows come from the full desktop
    # render while the kept (CTA) rows were deduped from a 'featured' summary
    # render earlier in the DOM, so a raw _dom_idx sort lists all CTA rows then
    # all non-CTA rows. Re-key table rows to the fullest render to restore order.
    _order_table_rows_by_full_render(html, raw_contexts)
    raw_contexts.extend(_promote_section_siblings(raw_contexts))
    raw_contexts.extend(_synthesize_missing_table_rows(html, raw_contexts))
    # Deterministic-only: synthesize rows for Forbes marketplace tables that
    # carry NO data-ecom-product at all (purely informational comparison tables);
    # the shared synthesizer requires an ecom node to fire and skips them.
    raw_contexts.extend(_recover_html_only_tables(html, raw_contexts))
    # Recover WordPress "Ninja Tables" (footable) comparison tables — these carry
    # NO data-ecom-product node and NO .mkpl-product-name cell, so neither
    # _synthesize_missing_table_rows nor _recover_html_only_tables fires and the
    # whole comparison table (e.g. best-business-charge-cards) is dropped. Reuses
    # the shared extract_beta synthesizer (pure DOM → table_widget contexts).
    raw_contexts.extend(_synthesize_ninja_table_rows(html, raw_contexts))
    # Deterministic-only: external partner widgets (`data-ecom-external-widget`,
    # e.g. an Archer / MyFinance iframe stub inside a Featured-Partners block) are
    # NOT catalogued. Their real content is injected client-side by a third party,
    # so the archived DOM is an empty stub and synthesizing it produces a content-
    # less phantom FPO (user rule: "external partner widgets can be ignored").
    # NOTE: extract_beta still synthesizes these for the LLM path; this skip is
    # deliberately deterministic-only and the two paths are not kept in sync.
    # Deterministic-only: synthesize an FPO for Forbes-hosted Featured-Partner
    # iframe widgets (`fadv-widgets` / geo-widget embed) that carry no
    # data-ecom-product because the offers render inside the iframe.
    raw_contexts.extend(_synthesize_fadv_widget_fpos(html, raw_contexts))
    # Deterministic-only: synthesize FPO cards for Featured-Partner blocks
    # rendered as an mkpl "Simple Table" whose product nodes are all bare
    # affiliate-network slugs (itemId == itemName, e.g. "revoffers"). Gather
    # drops every such node, so the section is otherwise catalogued as neither an
    # FPO nor a table; the product names live in `.mkpl-product-name` cells.
    raw_contexts.extend(_synthesize_mkpl_fpo_tables(html, raw_contexts))
    raw_contexts.sort(key=lambda c: c.get("_dom_idx", float("inf")))
    contexts = _collapse_table_rows(raw_contexts)
    contexts = [c for c in contexts if c.get("widget_type_hint") != "table_widget_mob"]
    contexts = _dedupe_table_row_contexts(contexts)
    # Deterministic-only: rebuild mkpl desktop tables whose product-name cells are
    # ALL empty (brand only in .mkpl-cta-subtext / logo); otherwise they emit ~2x
    # garbage rows named after ratings / CTA tracking slugs. Runs on the final
    # collapsed+deduped list so it replaces, not augments.
    contexts = _normalize_mkpl_empty_name_tables(html, contexts)
    # Deterministic-only: strip rating-text rows from mkpl tables where only SOME
    # product-name cells are empty (best-cat-insurance #16133: Lemonade/MetLife
    # render logo-only with an empty name cell, so the pipeline names the card
    # after the row's rating -> "4.3 Rating" + a blank dup). The all-empty
    # normalizer above skips these; this keeps the healthy rows and one blank-named
    # row per logo-only product, and drops the "X.X Rating" junk.
    contexts = _repair_mkpl_partial_empty_name_tables(html, contexts)
    # Deterministic-only: rebuild mkpl desktop tables keyed on a "BEST FOR" column
    # (same bank repeats per CD term). The normal pipeline drops hidden rows
    # (display:none beyond data-initial-visible-rows) and dedupes the repeated
    # banks, so distinct term-offerings vanish; rebuild every <tr> from the DOM.
    contexts = _normalize_mkpl_superlative_tables(html, contexts)
    # Deterministic-only: drop rows from mkpl "Simple Tables" rendered TRANSPOSED
    # (products are the column <th> headers, page attributes are the rows). The
    # shared synthesizer turns each attribute row into a bogus product card; the
    # real products are captured by the products-as-rows render.
    contexts = _drop_transposed_mkpl_simple_tables(html, contexts)
    # Deterministic-only: re-tag Forbes credit-card "Featured Partner Offer"
    # widgets (.cc-wrapper.featured-card) that the shared FPO detector misses.
    _reclassify_featured_card_fpos(html, contexts)
    # Deterministic-only: re-tag `er-slide` carousel cards that are really FPOs
    # (inside a featured-partners container) — the carousel check shadows the FPO
    # check in _classify_parent_widget. Genuine er-slide comparison carousels
    # (no featured-partners ancestor) are left as carousels.
    _reclassify_er_slide_fpos(contexts)

    if not contexts:
        return {
            "url": url,
            "cards": [],
            "other_promotions": [],
            "contexts": [],
            "debug": {
                "engine": "deterministic",
                "note": "no data-ecom-product nodes found",
                "contexts_sent": 0,
            },
        }

    logger.info(f"[deterministic] Deriving {len(contexts)} cards | url={url}")

    cards = [_derive_card(ctx, i + 1) for i, ctx in enumerate(contexts)]

    # Inject link_signals + recompute is_monetised / has_cta / cta_text / FPO
    # superlative — byte-for-byte the same logic as extract_beta so the two
    # pipelines differ ONLY in how the non-link fields were produced.
    _ctx_by_num = {i + 1: c for i, c in enumerate(contexts)}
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

        # FPO superlative = the Featured-Partner badge (DOM-derived fpo_label).
        if card.get("card_type") == "fpo":
            fpo_label = _clean(ctx.get("fpo_label"))
            badge_match = _FPO_TEXT_RE.search(fpo_label) if fpo_label else None
            if badge_match:
                card["superlative"] = badge_match.group(0).strip()
            elif fpo_label:
                card["superlative"] = fpo_label

        primary_external = (
            (image_link.get("link_type") == "external")
            or (name_link.get("link_type") == "external")
            or any((b or {}).get("link_type") == "external" for b in button_links)
            or any((p or {}).get("link_type") == "external" for p in phone_links)
        )
        card["is_monetised"] = bool(primary_external)

        # has_cta / cta_text: DOM button first, phone fallback, else keep the
        # snippet-derived value set in _derive_card.
        primary_btn = next(
            (b for b in button_links if (b or {}).get("url") and ((b or {}).get("text") or "").strip()),
            None,
        )
        if primary_btn:
            card["has_cta"] = True
            card["cta_text"] = (primary_btn.get("text") or "").strip()
        elif phone_links and not (card.get("has_cta") and (card.get("cta_text") or "").strip()):
            first_phone = phone_links[0] or {}
            phone_text = (first_phone.get("display_text") or first_phone.get("text") or "").strip()
            if phone_text:
                card["has_cta"] = True
                card["cta_text"] = phone_text

    # ── Drop non-product rows the DOM harvest swept in ───────────────────────
    # gather() keys off `data-ecom-product`, which Forbes also stamps on a few
    # non-product nodes that then surface as junk rows/cards:
    #   1. Table source citations — a `.main-cta-wrap` whose only content is a
    #      footnote link ("Source: IPEDS"). It has NO product identity
    #      (item_id/brand/name all empty) and its sole link is an `other_links`
    #      citation, so it renders as a blank table row with one link.
    #   2. Empty cards — a node with `data-ecom-product` but no identity and no
    #      links at all (a hidden/placeholder element that resolves to nothing).
    # A genuine row/card always has at least a name/brand OR a real
    # image/name/button/phone link, so requiring one of those is safe.
    # NOTE: `other_links` deliberately does NOT count as "real" — a lone citation
    # link is exactly the false positive we're removing.
    def _has_identity(c: dict[str, Any]) -> bool:
        return bool((c.get("brand_name") or "").strip() or (c.get("product_name") or "").strip())

    def _has_real_link(c: dict[str, Any]) -> bool:
        if (c.get("image_link") or {}).get("url"):
            return True
        if (c.get("name_link") or {}).get("url"):
            return True
        if any((b or {}).get("url") for b in (c.get("button_links") or [])):
            return True
        if any((p or {}).get("url") or (p or {}).get("phone_number") for p in (c.get("phone_links") or [])):
            return True
        return False

    def _is_nonproduct(c: dict[str, Any]) -> bool:
        if _has_identity(c) or _has_real_link(c):
            return False
        ct = c.get("card_type") or ""
        if ct.startswith("table_widget"):
            # Blank table row: no identity, no monetisable/CTA link. A lone
            # `other_links` citation ("Source: …") is allowed to be dropped.
            return True
        # Any other card with no identity AND no link whatsoever is empty.
        return not any((o or {}).get("url") for o in (c.get("other_links") or []))

    _drop_ctx_nums = {c.get("context_number") for c in cards if _is_nonproduct(c)}
    if _drop_ctx_nums:
        before = len(cards)
        cards = [c for c in cards if not _is_nonproduct(c)]
        contexts = [c for i, c in enumerate(contexts) if (i + 1) not in _drop_ctx_nums]
        logger.info(
            f"[deterministic] dropped {before - len(cards)} non-product row(s) "
            f"(blank table citation / empty card) | url={url}"
        )

    # Sort + contiguous position renumber within each card_type family — same as
    # extract_beta's tail.
    cards.sort(key=lambda c: (c.get("card_type") or "", c.get("position") or 999))
    _pos_counter: dict[str, int] = {}
    for c in cards:
        ct = c.get("card_type") or ""
        _pos_counter[ct] = _pos_counter.get(ct, 0) + 1
        c["position"] = _pos_counter[ct]

    duration_ms = int((time.time() - started_at) * 1000)
    logger.info(
        f"[deterministic] Done | url={url} contexts={len(contexts)} cards={len(cards)} "
        f"took={duration_ms}ms"
    )

    return {
        "url": url,
        "cards": cards,
        "other_promotions": [],
        "contexts": contexts,
        "debug": {
            "engine": "deterministic",
            "contexts_sent": len(contexts),
            "duration_ms": duration_ms,
            "model": "deterministic-v1",
            "matched_path": {"page_type": page_type, "vertical": vertical},
        },
    }
