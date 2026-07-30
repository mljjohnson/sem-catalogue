"""Flatten Scrapy structured_content into matchable editorial segments.

A *segment* is one contiguous piece of editorial text with:
  - text          whitespace-normalised (NBSP → space) — offsets in the
                  mentions table refer to THIS string
  - links         anchors within the text, with char offsets
  - container_*   where it lives (body prose vs inside a card / faq / table…)
  - heading_context  nearest preceding heading, for reporting

Key spike finding (2026-07-09): `card` blocks CONTAIN editorial prose (review
tabs, pros/cons, consumer sentiment) full of brand mentions — so we extract
from them and tag the container rather than masking them. The card *itself*
(its identity/links/CTA) remains the component catalogue's territory.
"""
from __future__ import annotations

import logging
import re
from typing import Any, Dict, List, Optional, Tuple

from app.mentions.navfilter import is_link_list

logger = logging.getLogger(__name__)

_WS_RE = re.compile(r"[\s ​]+")
_TAG_RE = re.compile(r"<[^>]+>")
_ANCHOR_RE = re.compile(r"<a\b[^>]*href=[\"']([^\"']+)[\"'][^>]*>(.*?)</a>", re.IGNORECASE | re.DOTALL)


def _norm(text: str) -> str:
    """Collapse all whitespace (incl. NBSP) to single spaces."""
    return _WS_RE.sub(" ", text or "").strip()


class _SegmentBuilder:
    def __init__(self, page_url: Optional[str] = None) -> None:
        self.segments: List[Dict[str, Any]] = []
        self.heading: Optional[str] = None
        self.skipped_types: Dict[str, int] = {}
        # Needed to tell a table-of-contents jump list (links back to this page)
        # from a recirculation module (links away). See navfilter.
        self.page_url = page_url
        self.skipped_nav_lists = 0

    def add(
        self,
        text_parts: List[Tuple[str, Optional[Dict[str, str]]]],
        *,
        block_id: Optional[str],
        block_idx: int,
        block_type: str,
        container_type: str = "body",
        container_title: Optional[str] = None,
    ) -> None:
        """text_parts: list of (text, link_or_None). Joined with single spaces;
        link offsets computed against the joined, normalised text."""
        text = ""
        links: List[Dict[str, Any]] = []
        for raw, link in text_parts:
            part = _norm(raw)
            if not part:
                continue
            if text:
                text += " "
            start = len(text)
            text += part
            if link is not None:
                links.append(
                    {
                        "url": link.get("url", ""),
                        "text": part,
                        "start": start,
                        "end": len(text),
                    }
                )
        if not text:
            return
        self.segments.append(
            {
                "seg_idx": len(self.segments),
                "block_id": block_id,
                "block_idx": block_idx,
                "block_type": block_type,
                "container_type": container_type,
                "container_title": container_title,
                "heading_context": self.heading,
                "text": text,
                "links": links,
            }
        )

    def is_nav_list(
        self, item_parts: List[List[Tuple[str, Optional[Dict[str, str]]]]]
    ) -> bool:
        """True if this whole list block is a recirculation link module.

        Judged across ALL the block's items at once, never per item: Forbes'
        "Next Up In Credit Cards" emits one <li> per link, so any per-segment
        test sees a single anchor and can't reach the 3-link threshold.
        """
        total = 0
        texts: List[str] = []
        urls: List[str] = []
        for parts in item_parts:
            for raw, link in parts:
                part = _norm(raw)
                if not part:
                    continue
                total += len(part)
                if link is not None:
                    texts.append(part)
                    urls.append(link.get("url", ""))
        if is_link_list(total, texts, urls, self.page_url):
            self.skipped_nav_lists += 1
            return True
        return False


def _span_parts(spans: Any) -> List[Tuple[str, Optional[Dict[str, str]]]]:
    """Scrapy paragraph/list/faq content: list of {type: text|link} spans."""
    parts: List[Tuple[str, Optional[Dict[str, str]]]] = []
    if not isinstance(spans, list):
        return parts
    for span in spans:
        if not isinstance(span, dict):
            continue
        if span.get("type") == "link":
            parts.append((span.get("text", ""), {"url": span.get("url", "")}))
        else:
            parts.append((span.get("content", ""), None))
    return parts


def _html_cell_parts(cell_html: str) -> List[Tuple[str, Optional[Dict[str, str]]]]:
    """Table cells are raw HTML strings — pull anchors out, strip the rest."""
    parts: List[Tuple[str, Optional[Dict[str, str]]]] = []
    pos = 0
    for m in _ANCHOR_RE.finditer(cell_html or ""):
        before = _TAG_RE.sub(" ", cell_html[pos : m.start()])
        if before.strip():
            parts.append((before, None))
        anchor_text = _TAG_RE.sub(" ", m.group(2))
        if anchor_text.strip():
            parts.append((anchor_text, {"url": m.group(1)}))
        pos = m.end()
    tail = _TAG_RE.sub(" ", (cell_html or "")[pos:])
    if tail.strip():
        parts.append((tail, None))
    return parts


def _tab_paragraph_parts(tab_content: Any) -> List[List[Tuple[str, Optional[Dict[str, str]]]]]:
    """Card/methodology tabs hold [{type: paragraph, text: str}] items.

    `text` is RAW HTML (verified 2026-07-10: card tabs carry literal
    `<a href=...>` markup) — parse it like a table cell so anchors become
    links and tags don't leak into segment text.
    """
    out = []
    if not isinstance(tab_content, list):
        return out
    for item in tab_content:
        if not isinstance(item, dict):
            continue
        if "text" in item:
            out.append(_html_cell_parts(str(item.get("text", ""))))
        elif isinstance(item.get("content"), list):  # nested span-style content
            out.append(_span_parts(item["content"]))
    return out


def _str_list_parts(value: Any) -> List[List[Tuple[str, Optional[Dict[str, str]]]]]:
    """Card pros/cons/attributes: plain (occasionally HTML) string lists."""
    out = []
    if not isinstance(value, list):
        return out
    for item in value:
        if isinstance(item, str) and item.strip():
            out.append(_html_cell_parts(item))
    return out


# Keys whose values are never editorial text — skipped when building the
# "already captured" probe corpus (urls would otherwise split span sequences).
_KNOWN_SKIP_KEYS = {"url", "id", "type", "heading_level", "timestamp", "link_type"}


def _known_text(blocks: Any) -> str:
    """All human-readable text in the given blocks, tag-stripped, normalised
    and joined — the corpus for 'did the engine already capture this?' probes.
    Span sequences join contiguously so a probe doesn't break at a link
    boundary, and raw-HTML fields (table cells, card tabs) match their
    rendered text."""
    parts: List[str] = []

    def walk(v: Any) -> None:
        if isinstance(v, str):
            s = _norm(_TAG_RE.sub(" ", v))
            if s:
                parts.append(s)
        elif isinstance(v, dict):
            for k, x in v.items():
                if k not in _KNOWN_SKIP_KEYS:
                    walk(x)
        elif isinstance(v, list):
            for x in v:
                walk(x)

    walk(blocks)
    return " ".join(parts)


def extract_accordion_blocks(html: str, existing_blocks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Supplement the Scrapy engine: standalone `.accordion-item` sections
    (e.g. "Transferable Rewards Credit Cards" explainers) appear in ZERO
    engine blocks (verified 2026-07-10), so whole editorial sections were
    invisible to the mentions pipeline. Parse them ourselves into
    `{type: "accordion", title, items: [html, ...]}` blocks.

    Some templates mark FAQ content up as accordions and the engine DOES
    capture those as `faq` blocks — a text-presence probe against the existing
    blocks skips anything already captured, so we never double-count.
    """
    from bs4 import BeautifulSoup  # noqa: PLC0415

    soup = BeautifulSoup(html, "lxml")
    items = soup.select(".accordion-item")
    if not items:
        return []

    known = _known_text(existing_blocks)
    out: List[Dict[str, Any]] = []
    for item in items:
        content_el = item.select_one(".accordion-item__content")
        if content_el is None:
            continue
        probe = _norm(content_el.get_text())[:80]
        if not probe or probe in known:
            continue  # empty, or already captured by the engine (faq etc.)
        title_el = item.select_one(".accordion-item__title")
        title = _norm(title_el.get_text()) if title_el else ""
        # top-level paragraphs/list items only (a <li> nested under a captured
        # <p>/<li> would double its text)
        paras = [p for p in content_el.find_all(["p", "li"]) if not p.find_parent(["p", "li"])]
        parts = [str(p) for p in paras] if paras else [content_el.decode_contents()]
        out.append({"type": "accordion", "id": None, "title": title, "items": parts})
    if out:
        logger.info(f"[mentions] Supplemented {len(out)} accordion sections the engine skipped")
    return out


# Ancestor classes that mark "this text belongs to a product card" on
# templates the engine can't parse (best-listing-v2 top-ten widgets and
# editor-recommendation swiper cards).
_CARD_CONTAINER_CLASSES = ("credit-card-widget", "cc-widget-wrapper", "er-card-wrap")

# A div is only harvested when it's a text leaf — no block-level descendants.
_LEAF_DIV_BLOCKERS = ["div", "p", "ul", "ol", "li", "table", "h2", "h3", "h4", "td"]


def extract_fallback_blocks(html: str, existing_blocks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Generic DOM supplement for templates the Scrapy engine can't parse.

    best-listing-v2 pages (verified 2026-07-13 on best-0-apr-credit-cards)
    carry ~90% of their editorial content in markup the engine emits ZERO
    blocks for: `.credit-card-widget` top-ten cards, `.er-card-*` swiper
    cards, div-based summary tables, and even the plain h2/p prose between
    them — run #7 produced 10 blocks / 38 segments from 1.7MB of HTML and
    every toc-content-wrap heading was missing.

    Walk the article body in document order and pick up any heading /
    paragraph / list item / table cell / leaf-div text the engine didn't
    capture. Same known-text probe as the accordion supplement, plus an
    internal `seen` set so Forbes' duplicate mobile/desktop renders collapse
    to one copy. Card-widget content is grouped per card (container 'card',
    the card's own title) so mentions report where they really live.
    """
    from bs4 import BeautifulSoup  # noqa: PLC0415

    soup = BeautifulSoup(html, "lxml")
    body = soup.select_one(".article-body") or soup.find("article")
    if body is None:
        return []
    for t in body(["script", "style", "noscript", "svg", "template"]):
        t.decompose()

    known = _known_text(existing_blocks)
    seen: set = set()

    def is_new(text: str) -> bool:
        probe = _norm(text)[:80]
        if len(probe) < 12 or probe in known or probe in seen:
            return False
        seen.add(probe)
        return True

    def container_of(el: Any) -> Tuple[str, Optional[str], Any]:
        """(container_type, card_title, card_title_element) for a node."""
        in_table = el.name == "td"
        a = el
        while a is not None and getattr(a, "get", None) is not None:
            joined = " ".join(a.get("class") or [])
            if any(c in joined for c in _CARD_CONTAINER_CLASSES):
                t = a.select_one(".card-title, .er-card-brand-name")
                return "card", (_norm(t.get_text(" ", strip=True)) if t else None), t
            if a.name == "table" or "table-row" in joined or "summary-table" in joined:
                in_table = True
            a = a.parent
        return ("table" if in_table else "body"), None, None

    out: List[Dict[str, Any]] = []
    cur: Optional[Dict[str, Any]] = None

    def flush() -> None:
        nonlocal cur
        if cur is not None and cur["items"]:
            out.append(cur)
        cur = None

    for el in body.find_all(["h2", "h3", "h4", "p", "li", "td", "div"]):
        name = el.name
        if name == "div":
            # only text leaves; anything structured is reached via its children
            if el.find(_LEAF_DIV_BLOCKERS) is not None or el.find_parent(["p", "li", "td"]) is not None:
                continue
        elif name in ("p", "li"):
            if el.find_parent(["p", "li"]) is not None:
                continue  # nested — the outer element carries the text
        elif name == "td":
            if el.find(["p", "li"]) is not None or el.find_parent("td") is not None:
                continue  # inner p/li are walked individually

        ctype, title, title_el = container_of(el)

        if name in ("h2", "h3", "h4") and ctype == "body":
            text = _norm(el.get_text(" ", strip=True))
            if text and is_new(text):
                flush()
                out.append({"type": "heading", "content": text, "id": None})
            continue

        if not is_new(el.get_text(" ", strip=True)):
            continue
        if cur is None or cur["container"] != ctype or cur["title"] != title:
            flush()
            cur = {"type": "html_section", "id": None, "container": ctype, "title": title, "items": []}
            # the card's name usually lives in an <a> the walk doesn't visit —
            # inject it so the name itself is matchable text (with its link)
            if title_el is not None and is_new(title_el.get_text(" ", strip=True)):
                cur["items"].append(str(title_el))
        cur["items"].append(str(el))
    flush()

    if out:
        logger.info(f"[mentions] Fallback DOM supplement added {len(out)} blocks the engine missed")
    return out


# ── Deterministic-v2 ResolvedPage adapter ──────────────────────────────────
#
# The v2 pipeline (scrapy_local.extract_resolved_page) returns TYPED blocks with
# a different shape from v1 structured_content:
#   heading   {text, inner_html, level}
#   paragraph {inner_html, plain_text}
#   list      {items_html[], items_text[], ordered}
#   table     {outer_html, caption}
#   image     {url, alt}
#   container {kind, subkind, title, roles{}, cta_url, content[recursive], tags}
# All inline formatting (anchors included) lives in the *_html fields, so
# _html_cell_parts does the anchor-splitting the v1 span parser used to do.
# Because v2 is universal (LLM classifier + verbatim DOM + table synthesis) it
# subsumes the accordion/fallback DOM supplements v1 needed — the mentions
# orchestrator no longer runs those.

# Roles whose value is a linkable name/CTA — when the container carries a
# cta_url and the role text has no inline anchor of its own, we attach the
# cta_url so monetisation link-typing still works for the brand/product name.
_LINKY_ROLES = {"name", "title", "cta_text", "brand", "brand_name", "product", "product_name", "tagline"}


def _resolved_table_rows(outer_html: str) -> List[List[Tuple[str, Optional[Dict[str, str]]]]]:
    """Parse a v2 table's outer_html into per-row (text, link) part lists."""
    from bs4 import BeautifulSoup  # noqa: PLC0415

    soup = BeautifulSoup(outer_html or "", "lxml")
    rows: List[List[Tuple[str, Optional[Dict[str, str]]]]] = []
    for tr in soup.find_all("tr"):
        parts: List[Tuple[str, Optional[Dict[str, str]]]] = []
        for cell in tr.find_all(["td", "th"]):
            parts.extend(_html_cell_parts(cell.decode_contents()))
        if parts:
            rows.append(parts)
    return rows


def _walk_resolved(
    blocks: List[Dict[str, Any]],
    b: "_SegmentBuilder",
    state: Dict[str, int],
    container_type: str,
    container_title: Optional[str],
) -> None:
    for block in blocks or []:
        if not isinstance(block, dict):
            continue
        btype = block.get("type") or "unknown"
        bid = block.get("extract_id")
        idx = state["idx"]
        state["idx"] += 1

        if btype == "heading":
            text = _norm(str(block.get("text", "")))
            # Only body-level headings define the running heading_context;
            # container headings are localised to their card/section title.
            if container_type == "body" and text:
                b.heading = text
            parts = _html_cell_parts(str(block.get("inner_html") or ""))
            if not parts and text:
                parts = [(text, None)]
            if parts:
                b.add(parts, block_id=bid, block_idx=idx, block_type="heading",
                      container_type=container_type, container_title=container_title)

        elif btype == "paragraph":
            parts = _html_cell_parts(str(block.get("inner_html") or ""))
            if not parts:
                pt = _norm(str(block.get("plain_text", "")))
                parts = [(pt, None)] if pt else []
            b.add(parts, block_id=bid, block_idx=idx, block_type="paragraph",
                  container_type=container_type, container_title=container_title)

        elif btype == "list":
            items_html = block.get("items_html") or []
            items_text = block.get("items_text") or []
            if items_html:
                item_parts = [_html_cell_parts(str(item)) for item in items_html]
                # "Next Up In…", right-rail "Bottom Line" stacks, "Other Cards
                # To Consider" — navigation, not editorial. A Table of Contents
                # survives because its links are same-page anchors.
                if b.is_nav_list(item_parts):
                    continue
                for parts in item_parts:
                    b.add(parts, block_id=bid, block_idx=idx,
                          block_type="list", container_type=container_type,
                          container_title=container_title)
            else:
                for item in items_text:
                    txt = _norm(str(item))
                    if txt:
                        b.add([(txt, None)], block_id=bid, block_idx=idx,
                              block_type="list", container_type=container_type,
                              container_title=container_title)

        elif btype == "table":
            for parts in _resolved_table_rows(str(block.get("outer_html") or "")):
                b.add(parts, block_id=bid, block_idx=idx, block_type="table",
                      container_type="table", container_title=container_title)
            cap = _norm(str(block.get("caption") or ""))
            if cap:
                b.add([(cap, None)], block_id=bid, block_idx=idx, block_type="table",
                      container_type="table", container_title=container_title)

        elif btype == "container":
            kind = _norm(str(block.get("kind") or "")) or "container"
            title = _norm(str(block.get("title") or "")) or None
            cta_url = str(block.get("cta_url") or "")
            ctitle = title or container_title
            # The container's own title/name is matchable text; link it to the
            # CTA so a monetised card's brand name gets an external link_type.
            if title:
                link = {"url": cta_url} if cta_url else None
                b.add([(title, link)], block_id=bid, block_idx=idx, block_type="container",
                      container_type=kind, container_title=title)
            roles = block.get("roles") or {}
            if isinstance(roles, dict):
                title_norm = _norm(title or "")
                for rname, rval in roles.items():
                    if not isinstance(rval, str) or not rval.strip():
                        continue
                    # The name/title role usually echoes the container title we
                    # already emitted above — don't duplicate that segment.
                    if title_norm and _norm(_TAG_RE.sub(" ", rval)) == title_norm:
                        continue
                    parts = _html_cell_parts(rval)
                    if cta_url and rname in _LINKY_ROLES and not any(p[1] for p in parts):
                        flat = _TAG_RE.sub(" ", rval)
                        parts = [(flat, {"url": cta_url})]
                    b.add(parts, block_id=bid, block_idx=idx, block_type="container",
                          container_type=kind, container_title=ctitle)
            _walk_resolved(block.get("content") or [], b, state, kind, ctitle)

        else:  # image, unknown
            b.skipped_types[btype] = b.skipped_types.get(btype, 0) + 1


def flatten_resolved_page(
    blocks: List[Dict[str, Any]], page_url: Optional[str] = None
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """deterministic-v2 ResolvedPage blocks → (segments, debug_info).

    Same segment contract as ``flatten_blocks`` (text, links, container_*,
    heading_context) so the mentions orchestrator is agnostic to which
    extractor produced the blocks.

    ``page_url`` lets the recirculation filter tell a same-page jump list
    (table of contents — kept) from an off-page link module (dropped)."""
    b = _SegmentBuilder(page_url)
    state = {"idx": 0}
    _walk_resolved(blocks or [], b, state, "body", None)
    debug = {
        "blocks_in": len(blocks or []),
        "segments_out": len(b.segments),
        "skipped_block_types": b.skipped_types,
        "skipped_nav_lists": b.skipped_nav_lists,
    }
    return b.segments, debug


def flatten_blocks(
    blocks: List[Dict[str, Any]], page_url: Optional[str] = None
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """structured_content → (segments, debug_info)."""
    b = _SegmentBuilder(page_url)

    for idx, block in enumerate(blocks or []):
        btype = block.get("type") or "unknown"
        bid = block.get("id")

        if btype == "heading":
            b.heading = _norm(str(block.get("content", "")))
            if b.heading:
                b.add([(b.heading, None)], block_id=bid, block_idx=idx, block_type="heading")

        elif btype == "paragraph":
            b.add(_span_parts(block.get("content")), block_id=bid, block_idx=idx, block_type="paragraph")

        elif btype == "list":
            item_parts = [_span_parts(item) for item in block.get("items") or []]
            if b.is_nav_list(item_parts):
                continue  # recirculation module — see navfilter
            for parts in item_parts:
                b.add(parts, block_id=bid, block_idx=idx, block_type="list")

        elif btype == "faq":
            q = _norm(str(block.get("question", "")))
            if q:
                b.add([(q, None)], block_id=bid, block_idx=idx, block_type="faq", container_type="faq")
            b.add(
                _span_parts(block.get("answer")),
                block_id=bid,
                block_idx=idx,
                block_type="faq",
                container_type="faq",
                container_title=q or None,
            )

        elif btype == "card":
            content = block.get("content") or {}
            title = _norm(str(content.get("title", ""))) or None
            overview = _norm(str(content.get("overview", "")))
            if overview:
                b.add([(overview, None)], block_id=bid, block_idx=idx, block_type="card",
                      container_type="card", container_title=title)
            # Expandable per-card panels: tabs AND extra_tabs ("Our Expert
            # Take", "Rewards", ...). Verified 2026-07-10 that pros/cons etc.
            # were previously dropped entirely — "Chase Travel℠" lived in a
            # cons list and never reached the segments.
            for tab in (content.get("tabs") or []) + (content.get("extra_tabs") or []):
                if not isinstance(tab, dict):
                    continue
                for parts in _tab_paragraph_parts(tab.get("content")):
                    b.add(parts, block_id=bid, block_idx=idx, block_type="card",
                          container_type="card", container_title=title)
            for field in ("pros", "cons", "attributes"):
                for parts in _str_list_parts(content.get(field)):
                    b.add(parts, block_id=bid, block_idx=idx, block_type="card",
                          container_type="card", container_title=title)
            for parts in _tab_paragraph_parts(content.get("why_we_picked")):
                b.add(parts, block_id=bid, block_idx=idx, block_type="card",
                      container_type="card", container_title=title)
            for field in ("consumer_sentiment", "plans_text"):
                val = content.get(field)
                if isinstance(val, str) and val.strip():
                    b.add(_html_cell_parts(val), block_id=bid, block_idx=idx, block_type="card",
                          container_type="card", container_title=title)

        elif btype in ("methodology_section", "ask_the_expert", "article_section"):
            title = _norm(str(block.get("title", ""))) or None
            ctype = "methodology" if btype == "methodology_section" else btype
            for tab in block.get("tabs") or []:
                for parts in _tab_paragraph_parts(tab.get("content")):
                    b.add(parts, block_id=bid, block_idx=idx, block_type=btype,
                          container_type=ctype, container_title=title)
            # some variants carry span content directly
            if isinstance(block.get("content"), list):
                b.add(_span_parts(block["content"]), block_id=bid, block_idx=idx,
                      block_type=btype, container_type=ctype, container_title=title)

        elif btype == "accordion":
            # Supplemental blocks from extract_accordion_blocks() — the Scrapy
            # engine skips standalone .accordion-item sections entirely.
            title = _norm(str(block.get("title", ""))) or None
            if title:
                b.add([(title, None)], block_id=bid, block_idx=idx, block_type="accordion",
                      container_type="accordion", container_title=title)
            for item_html in block.get("items") or []:
                b.add(_html_cell_parts(item_html), block_id=bid, block_idx=idx,
                      block_type="accordion", container_type="accordion", container_title=title)

        elif btype == "html_section":
            # Supplemental blocks from extract_fallback_blocks() — generic DOM
            # pickup for templates the engine can't parse (best-listing-v2).
            title = _norm(str(block.get("title", ""))) or None
            ctype = str(block.get("container") or "body")
            for item_html in block.get("items") or []:
                b.add(_html_cell_parts(item_html), block_id=bid, block_idx=idx,
                      block_type="html_section", container_type=ctype, container_title=title)

        elif btype == "table":
            for row in block.get("content") or []:
                parts: List[Tuple[str, Optional[Dict[str, str]]]] = []
                for cell in row or []:
                    parts.extend(_html_cell_parts(cell.get("html", "")))
                b.add(parts, block_id=bid, block_idx=idx, block_type="table", container_type="table")

        elif btype in ("metadata", "image", "table_of_contents", "author-section", "summary_table"):
            b.skipped_types[btype] = b.skipped_types.get(btype, 0) + 1

        else:
            b.skipped_types[btype] = b.skipped_types.get(btype, 0) + 1
            logger.debug(f"[mentions] Unhandled block type '{btype}' at idx={idx}")

    debug = {
        "blocks_in": len(blocks or []),
        "segments_out": len(b.segments),
        "skipped_block_types": b.skipped_types,
        "skipped_nav_lists": b.skipped_nav_lists,
    }
    return b.segments, debug
