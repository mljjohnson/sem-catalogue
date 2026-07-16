#!/usr/bin/env python3
"""
Component-naming discovery (read-only, S3-archive-only — NO ScrapingBee spend).

Purpose
-------
Before we restructure how we tag/name components, understand the ground truth:
  1. What naming signals actually EXIST on each component in the real HTML
     (Forbes' own CMS labels, wrapper classes/ids, data-* attributes), and
  2. What we CAPTURE today (our card_type + the single freeform widget_signal),
     and how well the two line up.

It samples already-catalogued URLs from ``content_beta_runs``, pulls each page's
HTML **from the S3 archive only** (skips anything not archived — never calls
ScrapingBee), finds every ``data-ecom-product`` node, and for each records:

  - our current classification:  card_type + widget_signal (via the live
    _classify_parent_widget) and the widget_signal "source" prefix
    (class:/hook:/table:/card:/fpo:/recovered:/normalized:/…),
  - Forbes CMS label:  nearest ``data-ecom-container`` componentType /
    componentTitle (the authoritative widget name we currently only use for FPO),
  - the ``data-ecom-product`` JSON field names present on the node,
  - the nearest meaningful wrapper class / id (candidate fallback signal),
  - an inventory of every ``data-*`` attribute name on the node + ancestors.

Then it prints aggregate tables (coverage %, frequencies, cross-tabs) and,
optionally, dumps the full per-node detail + aggregates to a JSON file.

This is a discovery tool, not a migration. It writes nothing to the DB.

Usage
-----
  python scripts/component_naming_discovery.py                 # sample 80 recent URLs
  python scripts/component_naming_discovery.py --sample 200    # bigger sample
  python scripts/component_naming_discovery.py --out out/naming.json
  python scripts/component_naming_discovery.py --engine llm    # default: deterministic

Run from backend/ (or anywhere; it fixes sys.path). Needs DB + S3 env (the same
ones the app uses); over the VPN for staging RDS / S3.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from collections import Counter, defaultdict
from typing import Any, Optional

# Make `app...` importable when run as a bare script.
_backend_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _backend_dir not in sys.path:
    sys.path.insert(0, _backend_dir)

from sqlalchemy import func, select  # noqa: E402
from bs4 import BeautifulSoup, Tag  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentBetaRun  # noqa: E402
from app.utils.s3_utils import ARCHIVE_HIT, fetch_html_from_s3_ex  # noqa: E402
from app.ai.extract_beta import _classify_parent_widget  # noqa: E402


# ─── helpers ─────────────────────────────────────────────────────────────────

def _signal_source(widget_signal: str) -> str:
    """The 'how did we classify it' part of widget_signal.

    Today widget_signal overloads three things into one string. The bit before
    the first ':' is (loosely) the match method/provenance: class / hook / table
    / card / fpo / recovered / normalized / tag. Bare descriptors with no ':'
    (fpo-container, table-ancestor, generic-cta-id) and empty signals are bucketed
    explicitly so we can see how big each is.
    """
    s = (widget_signal or "").strip()
    if not s:
        return "(empty)"
    if ":" in s:
        return s.split(":", 1)[0]
    return f"(bare) {s}"


def _nearest_ecom_container(el: Tag) -> Optional[dict[str, Any]]:
    """Parsed JSON of the nearest ``data-ecom-container`` (self + ancestors).

    Returns the decoded dict, or {"_raw": <str>} if it won't parse, or None if no
    ancestor carries the attribute. This is Forbes' own per-widget CMS descriptor
    (componentTitle / componentType) — the authoritative name we want to evaluate.
    """
    for node in [el] + [p for p in el.parents if isinstance(p, Tag)]:
        if node.name == "body":
            break
        raw = node.get("data-ecom-container")
        if not raw:
            continue
        try:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
            return {"_raw": str(data)}
        except Exception:
            return {"_raw": str(raw)[:300]}
    return None


def _ecom_product_keys(el: Tag) -> list[str]:
    """Field names present in this node's own ``data-ecom-product`` JSON."""
    raw = (el.get("data-ecom-product") or "").strip()
    if not raw:
        return []
    try:
        d = json.loads(raw)
        if isinstance(d, dict):
            return sorted(str(k) for k in d.keys())
    except Exception:
        pass
    return ["(unparseable)"]


def _nearest_wrapper_class(el: Tag, window: int = 7) -> str:
    """Closest class token containing 'widget' or 'card' on self/ancestors.

    Mirrors the spirit of the product-card fingerprint: the most likely
    candidate for a heuristic fallback name when there's no CMS componentType.
    """
    nodes = ([el] + [p for p in el.parents if isinstance(p, Tag)])[:window]
    for needle in ("widget", "card"):
        for node in nodes:
            for tok in (node.get("class") or []):
                t = str(tok).strip().lower()
                if needle in t and t not in {
                    "hide-widget", "fadv-widgets", "fadv-widgets-iframe", "card-layout-wrapper",
                }:
                    return t
    return ""


def _data_attr_names(el: Tag, window: int = 10) -> set[str]:
    """All ``data-*`` attribute names on the node + its nearest ancestors.

    Inventories the raw attribute surface so we can see *what to look at* beyond
    the few attributes we use today.
    """
    names: set[str] = set()
    nodes = ([el] + [p for p in el.parents if isinstance(p, Tag)])[:window]
    for node in nodes:
        for attr in node.attrs:
            if isinstance(attr, str) and attr.startswith("data-"):
                names.add(attr)
    return names


def _select_urls(engine: str, sample: int, offset: int, has_card_type: str = "") -> list[str]:
    """Most-recently-catalogued distinct URLs for the engine (latest run wins).

    When ``has_card_type`` is given, restrict to URLs whose most-recent run stored
    at least one card with that ``card_type`` (e.g. "carousel_card"). This lets us
    target rare component layouts the random sample misses.
    """
    with get_session() as session:
        sub = (
            select(ContentBetaRun.url, func.max(ContentBetaRun.id).label("max_id"))
            .where(ContentBetaRun.engine == engine)
            .group_by(ContentBetaRun.url)
            .subquery()
        )
        rows = session.execute(
            select(ContentBetaRun.url, ContentBetaRun.cards)
            .join(sub, ContentBetaRun.id == sub.c.max_id)
            .order_by(ContentBetaRun.id.desc())
        ).all()

    urls: list[str] = []
    for url, cards in rows:
        if not url:
            continue
        if has_card_type:
            cards = cards or []
            if not any(
                isinstance(c, dict) and c.get("card_type") == has_card_type
                for c in cards
            ):
                continue
        urls.append(url)
    return urls[offset: offset + sample]


def _print_counter(title: str, counter: Counter, top: int = 40, total: Optional[int] = None) -> None:
    print(f"\n{title}")
    print("-" * len(title))
    if not counter:
        print("  (none)")
        return
    denom = total if total is not None else sum(counter.values())
    for name, n in counter.most_common(top):
        pct = (100.0 * n / denom) if denom else 0.0
        print(f"  {n:>6}  {pct:5.1f}%  {name}")
    if len(counter) > top:
        print(f"  … and {len(counter) - top} more")


# ─── main ────────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--engine", default="deterministic", help="content_beta_runs.engine to sample (default: deterministic)")
    ap.add_argument("--sample", type=int, default=80, help="how many distinct URLs to pull from S3 (default: 80)")
    ap.add_argument("--offset", type=int, default=0, help="skip the N most-recent URLs first (for paging through the corpus)")
    ap.add_argument("--max-nodes", type=int, default=400, help="cap data-ecom-product nodes scanned per page (default: 400)")
    ap.add_argument("--out", default=None, help="optional path to dump full JSON (per-node detail + aggregates)")
    ap.add_argument("--examples", type=int, default=0, help="print N example nodes per componentType (0 = none)")
    ap.add_argument("--has-card-type", default="", help="only sample URLs whose latest run contains this card_type (e.g. carousel_card)")
    args = ap.parse_args()

    urls = _select_urls(args.engine, args.sample, args.offset, args.has_card_type)
    if not urls:
        print(f"No URLs found for engine={args.engine!r}.", file=sys.stderr)
        return 1

    print("=" * 80)
    print("COMPONENT-NAMING DISCOVERY  (read-only, S3-archive-only)")
    print("=" * 80)
    print(f"engine={args.engine}  candidate_urls={len(urls)}  (offset={args.offset})")

    # Aggregates
    pages_hit = 0
    pages_miss = 0
    pages_error = 0
    total_nodes = 0

    card_type_ct: Counter = Counter()
    signal_ct: Counter = Counter()
    signal_source_ct: Counter = Counter()
    comp_type_ct: Counter = Counter()
    comp_title_ct: Counter = Counter()
    container_key_ct: Counter = Counter()
    product_key_ct: Counter = Counter()
    data_attr_ct: Counter = Counter()
    wrapper_no_cms_ct: Counter = Counter()

    nodes_with_type = 0
    nodes_with_title = 0
    nodes_with_neither = 0

    # cross-tabs
    type_by_cardtype: dict[str, Counter] = defaultdict(Counter)   # componentType -> our card_type
    cardtype_by_type: dict[str, Counter] = defaultdict(Counter)   # our card_type -> componentType

    examples_by_type: dict[str, list[dict]] = defaultdict(list)
    per_node_rows: list[dict] = []

    for i, url in enumerate(urls):
        try:
            html, _last_mod, status, _detail = fetch_html_from_s3_ex(url)
        except Exception as e:  # noqa: BLE001
            pages_error += 1
            print(f"  [{i+1}/{len(urls)}] ERROR {type(e).__name__} {url}")
            continue
        if status != ARCHIVE_HIT or not html:
            pages_miss += 1
            continue
        pages_hit += 1

        soup = BeautifulSoup(html, "lxml")
        nodes = soup.select("[data-ecom-product]")[: args.max_nodes]
        for el in nodes:
            if not isinstance(el, Tag):
                continue
            total_nodes += 1

            card_type, widget_signal = _classify_parent_widget(el)
            card_type_ct[card_type] += 1
            signal_ct[widget_signal or "(empty)"] += 1
            signal_source_ct[_signal_source(widget_signal)] += 1

            container = _nearest_ecom_container(el)
            comp_type = ""
            comp_title = ""
            if container:
                for k in container.keys():
                    container_key_ct[str(k)] += 1
                comp_type = str(container.get("componentType") or "").strip()
                comp_title = str(container.get("componentTitle") or "").strip()

            if comp_type:
                nodes_with_type += 1
                comp_type_ct[comp_type] += 1
                type_by_cardtype[comp_type][card_type] += 1
                cardtype_by_type[card_type][comp_type] += 1
            if comp_title:
                nodes_with_title += 1
                comp_title_ct[comp_title] += 1
            if not comp_type and not comp_title:
                nodes_with_neither += 1
                wrapper = _nearest_wrapper_class(el)
                wrapper_no_cms_ct[wrapper or "(no widget/card wrapper)"] += 1

            for k in _ecom_product_keys(el):
                product_key_ct[k] += 1
            for nm in _data_attr_names(el):
                data_attr_ct[nm] += 1

            row = {
                "url": url,
                "card_type": card_type,
                "widget_signal": widget_signal,
                "signal_source": _signal_source(widget_signal),
                "cms_component_type": comp_type,
                "cms_component_title": comp_title,
                "wrapper_class": _nearest_wrapper_class(el),
                "product_keys": _ecom_product_keys(el),
            }
            if args.out:
                per_node_rows.append(row)
            if args.examples and comp_type and len(examples_by_type[comp_type]) < args.examples:
                examples_by_type[comp_type].append(row)

    # ── report ───────────────────────────────────────────────────────────────
    print("\n" + "=" * 80)
    print("SUMMARY")
    print("=" * 80)
    print(f"  pages: archive_hit={pages_hit}  archive_miss={pages_miss}  error={pages_error}")
    print(f"  data-ecom-product nodes scanned: {total_nodes}")
    if total_nodes == 0:
        print("\nNo component nodes found in archived HTML. Try a larger --sample or different --engine.")
        return 0

    cov_type = 100.0 * nodes_with_type / total_nodes
    cov_title = 100.0 * nodes_with_title / total_nodes
    cov_neither = 100.0 * nodes_with_neither / total_nodes
    print("\nCMS data-ecom-container coverage (the key question):")
    print(f"  componentType present : {nodes_with_type:>6} / {total_nodes}  ({cov_type:.1f}%)")
    print(f"  componentTitle present: {nodes_with_title:>6} / {total_nodes}  ({cov_title:.1f}%)")
    print(f"  NEITHER present       : {nodes_with_neither:>6} / {total_nodes}  ({cov_neither:.1f}%)")

    _print_counter("WHAT WE CAPTURE TODAY — card_type", card_type_ct, total=total_nodes)
    _print_counter("WHAT WE CAPTURE TODAY — widget_signal 'source' prefix", signal_source_ct, total=total_nodes)
    _print_counter("WHAT WE CAPTURE TODAY — widget_signal (full)", signal_ct, top=50, total=total_nodes)

    _print_counter("WHAT FORBES GIVES — componentType (authoritative CMS name)", comp_type_ct, top=60, total=total_nodes)
    _print_counter("WHAT FORBES GIVES — componentTitle", comp_title_ct, top=40, total=total_nodes)
    _print_counter("data-ecom-container JSON keys seen", container_key_ct, total=nodes_with_type or total_nodes)
    _print_counter("data-ecom-product JSON field names seen", product_key_ct, total=total_nodes)
    _print_counter("ALL data-* attribute names on/above component nodes", data_attr_ct, top=60, total=total_nodes)

    print("\nCROSS-TAB — componentType → our card_type (how Forbes' names map to our buckets)")
    print("-" * 78)
    for ctype, sub in sorted(type_by_cardtype.items(), key=lambda kv: -sum(kv[1].values()))[:30]:
        mapping = ", ".join(f"{k}={v}" for k, v in sub.most_common())
        print(f"  {sum(sub.values()):>5}  {ctype}\n           -> {mapping}")

    print("\nCROSS-TAB — our card_type → componentType (what CMS names live in each bucket)")
    print("-" * 78)
    for card_type, sub in sorted(cardtype_by_type.items(), key=lambda kv: -sum(kv[1].values())):
        top = ", ".join(f"{k}={v}" for k, v in sub.most_common(6))
        print(f"  {sum(sub.values()):>5}  {card_type}\n           -> {top or '(none)'}")

    _print_counter(
        "NODES WITH NO CMS LABEL — nearest wrapper class (fallback-signal candidates)",
        wrapper_no_cms_ct, top=40, total=nodes_with_neither or 1,
    )

    if args.examples:
        print("\nEXAMPLES per componentType")
        print("-" * 40)
        for ctype, rows in list(examples_by_type.items())[:30]:
            print(f"\n  {ctype}:")
            for r in rows:
                print(f"    card_type={r['card_type']:<16} signal={r['widget_signal']!r}")
                print(f"      {r['url']}")

    if args.out:
        out_path = os.path.abspath(args.out)
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        payload = {
            "params": {"engine": args.engine, "sample": args.sample, "offset": args.offset},
            "summary": {
                "pages_hit": pages_hit, "pages_miss": pages_miss, "pages_error": pages_error,
                "total_nodes": total_nodes,
                "coverage": {
                    "componentType_pct": cov_type, "componentTitle_pct": cov_title,
                    "neither_pct": cov_neither,
                },
            },
            "card_type": dict(card_type_ct),
            "widget_signal": dict(signal_ct),
            "signal_source": dict(signal_source_ct),
            "component_type": dict(comp_type_ct),
            "component_title": dict(comp_title_ct),
            "container_keys": dict(container_key_ct),
            "product_keys": dict(product_key_ct),
            "data_attr_names": dict(data_attr_ct),
            "type_by_cardtype": {k: dict(v) for k, v in type_by_cardtype.items()},
            "cardtype_by_type": {k: dict(v) for k, v in cardtype_by_type.items()},
            "wrapper_no_cms": dict(wrapper_no_cms_ct),
            "nodes": per_node_rows,
        }
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)
        print(f"\nFull detail written to {out_path}  ({len(per_node_rows)} node rows)")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
