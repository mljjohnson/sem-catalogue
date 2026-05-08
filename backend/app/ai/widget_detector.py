"""
Structural widget detection for content-catalogue extraction.

Identifies widget *containers* on a rendered HTML page using DOM shape and UI
affordances (NOT template-specific CSS class allowlists). The output is a list
of WidgetContainer objects that downstream code (per-widget LLM extraction)
treats as ground truth: each container's widget type is fixed at detection
time, so the LLM never has to disambiguate between table / carousel / product
card based on content alone.

Detected types:
  - "product_card"   — standalone vertical product block (single product + CTA)
  - "table_widget"   — comparison table (HTML <table> or div-grid) with product rows
  - "carousel"       — horizontal slide rail (swiper/slick/aria-carousel)

Duplicate renders (same logical widget rendered for mobile + desktop) are
detected and marked via `duplicate_of`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from bs4 import BeautifulSoup, Tag

CTA_TEXT_RE = re.compile(
    r"^\s*(shop\s*now|view\s*more|view\s*rates|learn\s*more|apply(\s*now)?|"
    r"compare(\s*rates)?|go\s*to\s*site|see\s*(details|more|rates)|read\s*review)\s*$",
    re.IGNORECASE,
)

CAROUSEL_LIBRARY_SPECS: list[tuple[str, str, str]] = [
    # (container_selector, slide_selector, library_label)
    (".swiper, .swiper-container", '[class~="swiper-slide"]', "swiper"),
    (".slick-slider, .slick-list", '[class~="slick-slide"]', "slick"),
    ('[aria-roledescription="carousel"]', '[class*="carousel-item"], [role="group"]', "aria-carousel"),
    ('[class*="carousel"]:not([class*="carousel-item"])', '[class*="carousel-item"]', "carousel-class"),
]


@dataclass
class WidgetContainer:
    """One detected widget instance."""

    type: str  # "product_card" | "table_widget" | "carousel"
    path: str  # short DOM path for human readability
    html: str  # outer HTML of the container, used as input to per-widget LLM
    meta: dict[str, Any] = field(default_factory=dict)
    duplicate_of: str | None = None  # path of an earlier container with same logical content

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "path": self.path,
            "meta": self.meta,
            "duplicate_of": self.duplicate_of,
            "html_size": len(self.html),
        }


# ─── helpers ────────────────────────────────────────────────────────────────


def _short_path(el: Tag, max_depth: int = 6) -> str:
    parts: list[str] = []
    cur: Tag | None = el
    depth = 0
    while cur is not None and getattr(cur, "name", None) and depth < max_depth:
        seg = cur.name
        if cur.get("id"):
            seg += f"#{cur.get('id')}"
        else:
            cls = [c for c in (cur.get("class") or []) if c]
            if cls:
                seg += "." + cls[0]
        parts.append(seg)
        cur = cur.parent if isinstance(cur.parent, Tag) else None
        depth += 1
    return " > ".join(reversed(parts))


def _has_product_identity(el: Tag) -> bool:
    if el.find(attrs={"data-ecom-product": True}):
        return True
    for img in el.find_all("img", limit=5):
        alt = (img.get("alt") or "").strip()
        if 1 <= len(alt) <= 60 and not re.search(
            r"\b(icon|logo|arrow|chevron|placeholder|author|byline)\b", alt, re.I
        ):
            return True
    return False


def _has_cta_descendant(el: Tag) -> bool:
    for a in el.find_all(["a", "button"], limit=30):
        txt = a.get_text(" ", strip=True)
        if txt and CTA_TEXT_RE.match(txt):
            return True
    return False


def _is_inside(el: Tag, predicate) -> bool:
    cur = el.parent
    while isinstance(cur, Tag):
        if predicate(cur):
            return True
        cur = cur.parent
    return False


def _row_signature(row: Tag) -> str:
    texts: list[str] = []
    for img in row.find_all("img", limit=3):
        alt = (img.get("alt") or "").strip()
        if alt:
            texts.append(alt)
    for h in row.find_all(["h1", "h2", "h3", "h4", "h5", "strong"], limit=3):
        t = h.get_text(" ", strip=True)
        if t:
            texts.append(t)
    if not texts:
        texts.append(row.get_text(" ", strip=True)[:60])
    return "|".join(t.lower() for t in texts)[:200]


def _slide_label(s: Tag) -> str:
    for img in s.find_all("img", limit=2):
        alt = (img.get("alt") or "").strip()
        if alt:
            return alt[:80]
    for h in s.find_all(["h1", "h2", "h3", "h4", "strong"], limit=2):
        t = h.get_text(" ", strip=True)
        if t:
            return t[:80]
    return s.get_text(" ", strip=True)[:80]


def _is_cta_builder(el: Tag) -> bool:
    if (el.get("id") or "").lower() == "cta-builder":
        return True
    cls_text = " ".join(el.get("class") or []).lower()
    return "cta-builder" in cls_text or "cta_builder" in cls_text


# ─── detectors ──────────────────────────────────────────────────────────────


def _detect_carousels(soup: BeautifulSoup) -> list[WidgetContainer]:
    out: list[WidgetContainer] = []
    seen: set[int] = set()
    for container_sel, slide_sel, label in CAROUSEL_LIBRARY_SPECS:
        for container in soup.select(container_sel):
            if id(container) in seen:
                continue
            slides = container.select(slide_sel)
            product_slides = [s for s in slides if _has_product_identity(s)]
            if len(product_slides) < 2:
                continue
            seen.add(id(container))
            out.append(
                WidgetContainer(
                    type="carousel",
                    path=_short_path(container),
                    html=str(container),
                    meta={
                        "library": label,
                        "slide_count": len(product_slides),
                        "total_slides_in_dom": len(slides),
                        "slides": [_slide_label(s) for s in product_slides],
                    },
                )
            )
    return out


def _detect_table_widgets(soup: BeautifulSoup) -> list[WidgetContainer]:
    out: list[WidgetContainer] = []
    sigs: list[tuple[frozenset, WidgetContainer]] = []

    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        product_rows = [r for r in rows if _has_product_identity(r) and _has_cta_descendant(r)]
        if len(product_rows) < 2:
            continue
        sig = frozenset(_row_signature(r) for r in product_rows)
        duplicate_of = next((p.path for s, p in sigs if s == sig), None)
        wc = WidgetContainer(
            type="table_widget",
            path=_short_path(table),
            html=str(table),
            meta={
                "row_count": len(product_rows),
                "total_tr": len(rows),
                "row_signatures": [_row_signature(r) for r in product_rows],
                "evidence": ["html_table"],
            },
            duplicate_of=duplicate_of,
        )
        out.append(wc)
        if duplicate_of is None:
            sigs.append((sig, wc))

    # Div-grid tables (no <table>) — uniform repeated row blocks under a container
    for el in soup.find_all(["div", "section", "ul", "ol"]):
        if el.find_parent("table"):
            continue
        children = [c for c in el.find_all(recursive=False) if isinstance(c, Tag)]
        if len(children) < 3:
            continue
        if len({c.name for c in children}) > 2:
            continue
        product_rows = [c for c in children if _has_product_identity(c) and _has_cta_descendant(c)]
        if len(product_rows) < 3 or len(product_rows) / len(children) < 0.66:
            continue
        cls_text = " ".join(el.get("class") or []).lower()
        if not re.search(r"(table|grid|comparison|matrix|summary)", cls_text):
            first_classes = {(" ".join(c.get("class") or [])).split(" ")[0] for c in children}
            if len(first_classes) > 1 or re.search(r"(swiper|slick|carousel|slider)", cls_text):
                continue
        sig = frozenset(_row_signature(r) for r in product_rows)
        duplicate_of = next((p.path for s, p in sigs if s == sig), None)
        wc = WidgetContainer(
            type="table_widget",
            path=_short_path(el),
            html=str(el),
            meta={
                "row_count": len(product_rows),
                "row_signatures": [_row_signature(r) for r in product_rows],
                "evidence": ["div_grid"],
            },
            duplicate_of=duplicate_of,
        )
        out.append(wc)
        if duplicate_of is None:
            sigs.append((sig, wc))
    return out


def _detect_product_cards(
    soup: BeautifulSoup, exclusion_containers: list[Tag]
) -> list[WidgetContainer]:
    excluded_ids = {id(c) for c in exclusion_containers}

    def in_excluded(el: Tag) -> bool:
        cur = el.parent
        while isinstance(cur, Tag):
            if id(cur) in excluded_ids:
                return True
            cur = cur.parent
        return False

    seen_paths: set[str] = set()
    out: list[WidgetContainer] = []
    for el in soup.select("[data-ecom-product]"):
        if el.find_parent("table") or in_excluded(el):
            continue
        cur: Tag | None = el
        depth = 0
        card_root: Tag | None = None
        while isinstance(cur, Tag) and depth < 6:
            if (
                _has_cta_descendant(cur)
                and len(cur.find_all(attrs={"data-ecom-product": True})) == 1
            ):
                card_root = cur
                break
            cur = cur.parent
            depth += 1
        if card_root is None or _is_cta_builder(card_root) or _is_inside(card_root, _is_cta_builder):
            continue
        path = _short_path(card_root)
        if path in seen_paths:
            continue
        seen_paths.add(path)
        out.append(
            WidgetContainer(
                type="product_card",
                path=path,
                html=str(card_root),
                meta={"evidence": ["data-ecom-product"]},
            )
        )
    return out


# ─── public API ─────────────────────────────────────────────────────────────


def detect_widgets(html: str, *, include_duplicates: bool = False) -> list[WidgetContainer]:
    """Detect widget containers on the page.

    Args:
        html: rendered HTML of the page.
        include_duplicates: if False (default), table widgets that are duplicate
            renders of an earlier-detected one (mobile vs desktop) are excluded.
    """
    soup = BeautifulSoup(html, "lxml")
    carousels = _detect_carousels(soup)
    tables = _detect_table_widgets(soup)

    # Containers to exclude when detecting standalone product cards
    exclusion: list[Tag] = []
    for sel, _slide_sel, _label in CAROUSEL_LIBRARY_SPECS:
        exclusion.extend(soup.select(sel))
    for table in soup.find_all("table"):
        exclusion.append(table)

    cards = _detect_product_cards(soup, exclusion)

    all_widgets = cards + carousels + tables
    if not include_duplicates:
        all_widgets = [w for w in all_widgets if w.duplicate_of is None]
    return all_widgets
