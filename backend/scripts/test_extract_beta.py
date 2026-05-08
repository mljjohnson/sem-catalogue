#!/usr/bin/env python3
"""
Test driver for the beta extraction pipeline (extract_beta.py).

Usage:
    # From saved HTML (no network):
    python scripts/test_extract_beta.py --html-file data/html_inspection/.../page.html --url https://...

    # Live fetch:
    python scripts/test_extract_beta.py --url https://...
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections import defaultdict
from pathlib import Path

backend_dir = Path(__file__).parent.parent
sys.path.insert(0, str(backend_dir))

from app.ai.extract_beta import extract_beta, gather_product_contexts  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentBetaRun  # noqa: E402
from app.core.config import settings  # noqa: E402


async def main() -> None:
    parser = argparse.ArgumentParser(description="Test beta extraction pipeline.")
    parser.add_argument("--url", required=True)
    parser.add_argument("--html-file", help="Path to saved HTML. If omitted, URL is fetched live.")
    parser.add_argument("--model", help="Override openai_model.")
    parser.add_argument("--json-out", help="Dump full result as JSON to this path.")
    parser.add_argument("--contexts-only", action="store_true", help="Only show contexts, skip LLM call.")
    args = parser.parse_args()

    if args.html_file:
        html = Path(args.html_file).read_text(encoding="utf-8")
        print(f"Loaded HTML: {args.html_file} ({len(html):,} bytes)")
    else:
        from app.crawler.scrape import fetch_html
        status, html, _ = await fetch_html(args.url, render_js=True)
        print(f"Fetched: status={status} bytes={len(html or 0):,}")
        if not html:
            sys.exit(1)

    bar = "=" * 80

    # Always show the context summary
    contexts = gather_product_contexts(html)
    print(f"\n{bar}")
    print(f"PRODUCT CONTEXTS  total={len(contexts)}")
    print(bar)
    by_type: dict[str, list] = defaultdict(list)
    for c in contexts:
        by_type[c["widget_type_hint"]].append(c)
    for wtype, items in sorted(by_type.items()):
        print(f"\n  {wtype} ({len(items)})")
        for item in items:
            print(f"    item_id={item['item_id']!r}")
            print(f"    ancestor: {item['ancestor_context'][:100]}")

    if args.contexts_only:
        return

    print(f"\nSending {len(contexts)} contexts to LLM …")
    result = await extract_beta(args.url, html, model_override=args.model)

    cards = result["cards"]
    print(f"\n{bar}")
    print(f"EXTRACTED CARDS  total={len(cards)}")
    print(bar)

    by_card_type: dict[str, list] = defaultdict(list)
    for c in cards:
        by_card_type[c["card_type"]].append(c)

    for card_type in ("product_card", "table_widget", "carousel_card", "fpo", "cta_builder", "credit_card_fpo"):
        rows = by_card_type.get(card_type, [])
        if not rows:
            continue
        print(f"\n## {card_type}  ({len(rows)})")
        for r in rows:
            sup = f"  [{r['superlative']}]" if r.get("superlative") else ""
            rail = f"  rail={r['carousel_rail_index']}" if card_type == "carousel_card" else ""
            star = f"  ★{r['star_rating']}" if r.get("star_rating") else ""
            cta_url = (
                r.get("button_link", {}).get("url", "")
                or r.get("name_link", {}).get("url", "")
            )
            cta_url_disp = (cta_url[:80] + "…") if len(cta_url) > 80 else cta_url
            print(
                f"  P{r['position']}{rail}  "
                f"{r['brand_name'] or '?'} / {r['product_name'] or '?'}"
                f"{star}{sup}"
            )
            if r.get("cta_text"):
                print(f"          cta={r['cta_text']!r}  {cta_url_disp}")

    print(f"\n{bar}")
    print(f"DEBUG: {result['debug']}")

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"Full result written to {args.json_out}")

    # Always save to DB
    debug = result.get("debug", {})
    with get_session() as session:
        run = ContentBetaRun(
            url=args.url,
            model_name=args.model or settings.openai_model,
            contexts_sent=debug.get("contexts_sent", len(contexts)),
            cards_returned=len(cards),
            cards=cards,
            debug=debug,
        )
        session.add(run)
        session.commit()
        print(f"Saved to DB: content_beta_runs id={run.id}")


if __name__ == "__main__":
    asyncio.run(main())
