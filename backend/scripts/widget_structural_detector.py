#!/usr/bin/env python3
"""
Prototype: structural widget detector.

Goal: find widget *containers* on a rendered HTML page using structural patterns
(DOM shape + UI affordances) rather than template-specific CSS classes.

Outputs a per-page report listing detected widget instances:
  - carousel  (horizontal slide rails)
  - table_widget  (product comparison tables / grids)
  - product_card  (standalone vertical product blocks)

Usage:
    python scripts/widget_structural_detector.py <path-to-html>
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any

from bs4 import BeautifulSoup, Tag

CTA_TEXT_RE = re.compile(
    r"^\s*(shop\s*now|view\s*more|view\s*rates|learn\s*more|apply(\s*now)?|"
    r"compare(\s*rates)?|go\s*to\s*site|see\s*(details|more|rates)|read\s*review)\s*$",
    re.IGNORECASE,
)

CAROUSEL_NAV_SEL = [
    '[class*="swiper-button-next"]',
    '[class*="swiper-button-prev"]',
    '[class*="swiper-pagination"]',
    '[class*="slick-next"]',
    '[class*="slick-prev"]',
    '[class*="slick-dots"]',
    '[class*="carousel-next"]',
    '[class*="carousel-prev"]',
    '[class*="carousel-dots"]',
    'button[aria-label*="next" i]',
    'button[aria-label*="previous" i]',
    '[aria-roledescription="carousel"]',
]
CAROUSEL_CONTAINER_SEL = [
    ".swiper",
    ".slick-slider",
    '[class*="carousel"]',
    '[class*="slider"]',
]


def short_path(el: Tag, max_depth: int = 6) -> str:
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


def has_product_identity(el: Tag) -> bool:
    """Strong signal: subtree has a product-identifying marker."""
    if el.find(attrs={"data-ecom-product": True}):
        return True
    # img with brand-ish alt
    for img in el.find_all("img", limit=5):
        alt = (img.get("alt") or "").strip()
        if 1 <= len(alt) <= 60 and not re.search(r"\b(icon|logo|arrow|chevron|placeholder)\b", alt, re.I):
            return True
    return False


def has_cta_descendant(el: Tag) -> bool:
    for a in el.find_all(["a", "button"], limit=30):
        txt = a.get_text(" ", strip=True)
        if txt and CTA_TEXT_RE.match(txt):
            return True
    return False


def is_inside(el: Tag, ancestor_predicate) -> bool:
    cur = el.parent
    while isinstance(cur, Tag):
        if ancestor_predicate(cur):
            return True
        cur = cur.parent
    return False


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


def detect_carousels(soup: BeautifulSoup) -> list[dict[str, Any]]:
    """Anchor on the carousel container itself, then enumerate its slide elements.

    Slides are identified by class tokens (swiper-slide / slick-slide / carousel-item)
    rather than by walking up from nav markers — that walk is too noisy.
    """
    found: list[dict[str, Any]] = []
    seen: set[int] = set()

    library_specs = [
        # (container_selector, slide_selector, library_label)
        (".swiper, .swiper-container", '[class~="swiper-slide"]', "swiper"),
        (".slick-slider, .slick-list", '[class~="slick-slide"]', "slick"),
        ('[aria-roledescription="carousel"]', '[class*="carousel-item"], [role="group"]', "aria-carousel"),
        ('[class*="carousel"]:not([class*="carousel-item"])', '[class*="carousel-item"]', "carousel-class"),
    ]

    for container_sel, slide_sel, label in library_specs:
        for container in soup.select(container_sel):
            if id(container) in seen:
                continue
            slides = container.select(slide_sel)
            # filter to slides that contain product identity
            product_slides = [s for s in slides if has_product_identity(s)]
            if len(product_slides) < 2:
                continue
            seen.add(id(container))
            found.append(
                {
                    "type": "carousel",
                    "evidence": [f"library:{label}"],
                    "slide_count": len(product_slides),
                    "total_slides_in_dom": len(slides),
                    "slides": [_slide_label(s) for s in product_slides],
                    "path": short_path(container),
                    "text_snippet": container.get_text(" ", strip=True)[:140],
                }
            )

    return found


def _row_signature(row: Tag) -> str:
    """Stable signature for a row: brand-ish text + first CTA text, lowercased."""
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
        # fall back to first 60 chars of cell text
        texts.append(row.get_text(" ", strip=True)[:60])
    return "|".join(t.lower() for t in texts)[:200]


def detect_table_widgets(soup: BeautifulSoup) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    seen_signatures: list[tuple[frozenset, dict[str, Any]]] = []

    # Strategy 1: real <table> elements
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        product_rows = [r for r in rows if has_product_identity(r) and has_cta_descendant(r)]
        if len(product_rows) >= 2:
            sig = frozenset(_row_signature(r) for r in product_rows)
            # dedupe: if a previously detected table has same row-set, mark as duplicate render
            duplicate_of = None
            for prev_sig, prev in seen_signatures:
                if sig == prev_sig:
                    duplicate_of = prev["path"]
                    break
            entry = {
                "type": "table_widget",
                "evidence": ["html_table_with_product_rows"],
                "row_count": len(product_rows),
                "total_tr": len(rows),
                "path": short_path(table),
                "text_snippet": table.get_text(" ", strip=True)[:140],
                "row_brands": [_row_signature(r) for r in product_rows],
                "duplicate_of": duplicate_of,
            }
            found.append(entry)
            if duplicate_of is None:
                seen_signatures.append((sig, entry))

    # Strategy 2: div grids — repeated row blocks with same shape under one container.
    # Heuristic: a container whose direct same-tag children include ≥3 product-row-like blocks.
    for el in soup.find_all(["div", "section", "ul", "ol"]):
        # cap traversal — skip body / very deep / inside an already-detected <table>
        if el.find_parent("table"):
            continue
        children = [c for c in el.find_all(recursive=False) if isinstance(c, Tag)]
        if len(children) < 3:
            continue
        tag_set = {c.name for c in children}
        if len(tag_set) > 2:
            continue
        product_rows = [c for c in children if has_product_identity(c) and has_cta_descendant(c)]
        if len(product_rows) < 3:
            continue
        # require at least two-thirds of children to be product rows
        if len(product_rows) / len(children) < 0.66:
            continue
        cls_text = " ".join(el.get("class") or []).lower()
        # disambiguator: only emit if container has table/grid/comparison class hints
        # OR children are all uniform (same first class). Otherwise we can't tell from carousel.
        if not re.search(r"(table|grid|comparison|matrix|summary)", cls_text):
            # only accept if children's first classes are uniform AND container is not carousel-y
            first_classes = {(" ".join(c.get("class") or [])).split(" ")[0] for c in children}
            if len(first_classes) > 1 or re.search(r"(swiper|slick|carousel|slider)", cls_text):
                continue
        found.append(
            {
                "type": "table_widget",
                "evidence": ["div_grid_uniform_rows"],
                "row_count": len(product_rows),
                "path": short_path(el),
                "text_snippet": el.get_text(" ", strip=True)[:140],
            }
        )
    return found


def detect_product_cards(
    soup: BeautifulSoup, exclude_containers: list[Tag]
) -> list[dict[str, Any]]:
    """Standalone product blocks NOT contained within an already-detected table or carousel."""
    found: list[dict[str, Any]] = []
    excluded_ids = {id(c) for c in exclude_containers}

    def inside_excluded(el: Tag) -> bool:
        cur = el.parent
        while isinstance(cur, Tag):
            if id(cur) in excluded_ids:
                return True
            cur = cur.parent
        return False

    seen_paths: set[str] = set()

    def is_cta_builder(el: Tag) -> bool:
        """A CTA Builder block has a CTA but no product-card structure (no Pros & Cons, no rating, no tabs)."""
        if (el.get("id") or "").lower() == "cta-builder":
            return True
        cls_text = " ".join(el.get("class") or []).lower()
        if "cta-builder" in cls_text or "cta_builder" in cls_text:
            return True
        return False

    # Anchor on data-ecom-product nodes (strongest product-identity signal)
    for el in soup.select("[data-ecom-product]"):
        if el.find_parent("table"):
            continue
        if inside_excluded(el):
            continue
        # walk up to a card-sized container (one with a CTA, not a giant section)
        cur: Tag | None = el
        depth = 0
        card_root: Tag | None = None
        while isinstance(cur, Tag) and depth < 6:
            if has_cta_descendant(cur) and len(cur.find_all(attrs={"data-ecom-product": True})) == 1:
                card_root = cur
                break
            cur = cur.parent
            depth += 1
        if card_root is None:
            continue
        if is_cta_builder(card_root):
            continue
        # also reject if any ancestor up the chain is a CTA builder block
        if is_inside(card_root, is_cta_builder):
            continue
        path = short_path(card_root)
        if path in seen_paths:
            continue
        seen_paths.add(path)
        found.append(
            {
                "type": "product_card",
                "evidence": ["data-ecom-product+cta+single-product-ancestor"],
                "path": path,
                "text_snippet": card_root.get_text(" ", strip=True)[:140],
            }
        )
    return found


def main() -> None:
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    html_path = Path(sys.argv[1])
    html = html_path.read_text(encoding="utf-8")
    soup = BeautifulSoup(html, "lxml")

    carousels = detect_carousels(soup)
    tables = detect_table_widgets(soup)
    # product cards exclude the containers detected as carousel/table

    excluded_containers: list[Tag] = []
    # rebuild by re-querying — quick + dirty for prototype
    for sel in CAROUSEL_CONTAINER_SEL:
        excluded_containers.extend(soup.select(sel))
    for t in soup.find_all("table"):
        excluded_containers.append(t)

    cards = detect_product_cards(soup, excluded_containers)

    bar = "=" * 80
    print(bar)
    print("STRUCTURAL WIDGET DETECTION")
    print(f"File: {html_path}")
    print(f"HTML size: {len(html):,} bytes")
    print(bar)

    print(f"\n## CAROUSELS detected: {len(carousels)}")
    for i, c in enumerate(carousels[:10], 1):
        print(f"  [{i}] slides={c['slide_count']}  evidence={c['evidence']}")
        print(f"      path: {c['path']}")
        for j, s in enumerate(c.get("slides", []), 1):
            print(f"        slide {j}: {s}")

    unique_tables = [t for t in tables if not t.get("duplicate_of")]
    duplicate_tables = [t for t in tables if t.get("duplicate_of")]
    print(f"\n## TABLE WIDGETS detected: {len(tables)} ({len(unique_tables)} unique, {len(duplicate_tables)} duplicate-render)")
    for i, t in enumerate(tables[:10], 1):
        marker = "  (DUPLICATE)" if t.get("duplicate_of") else ""
        print(f"  [{i}] rows={t['row_count']}  evidence={t['evidence']}{marker}")
        print(f"      path: {t['path']}")
        if t.get("duplicate_of"):
            print(f"      duplicate_of: {t['duplicate_of']}")
        for j, b in enumerate(t.get("row_brands", []), 1):
            print(f"        row {j}: {b[:80]}")

    print(f"\n## PRODUCT CARDS detected: {len(cards)} (showing up to 12)")
    for i, c in enumerate(cards[:12], 1):
        print(f"  [{i}] evidence={c['evidence']}")
        print(f"      path: {c['path']}")
        print(f"      text: {c['text_snippet']}")
    if len(cards) > 12:
        print(f"  ... and {len(cards) - 12} more")

    print(f"\n{bar}")
    print(
        f"SUMMARY: carousels={len(carousels)}  table_widgets={len(tables)}  product_cards={len(cards)}"
    )
    print(bar)


if __name__ == "__main__":
    main()
