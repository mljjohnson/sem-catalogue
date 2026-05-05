#!/usr/bin/env python3
"""
Test driver for the per-widget extraction pipeline.

Two input modes:
  1. From a saved HTML file (no network):
        python scripts/test_widget_extraction.py --html-file path/to/page.html --url https://...

  2. From a live URL (fetches HTML via the existing crawler):
        python scripts/test_widget_extraction.py --url https://...

Prints the detector report + the assembled cards[] grouped by widget type.
Does NOT write to the database.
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

from app.ai.extract_widgets import extract_widgets_from_page  # noqa: E402


async def main() -> None:
    parser = argparse.ArgumentParser(description="Test per-widget extraction.")
    parser.add_argument("--url", required=True, help="Page URL (used as a label and for live fetch).")
    parser.add_argument("--html-file", help="Path to a saved HTML file. If omitted, the URL is fetched live.")
    parser.add_argument("--model", help="Override openai_model (e.g. gpt-4.1-mini).")
    parser.add_argument("--json-out", help="Path to dump the full result as JSON.")
    args = parser.parse_args()

    if args.html_file:
        html = Path(args.html_file).read_text(encoding="utf-8")
        print(f"Loaded HTML from {args.html_file} ({len(html):,} bytes)")
    else:
        from app.crawler.scrape import fetch_html

        status, html, _resolved = await fetch_html(args.url, render_js=True)
        print(f"Fetched HTML status={status} bytes={len(html or 0):,}")
        if not html:
            print("No HTML — aborting")
            sys.exit(1)

    print(f"\nRunning per-widget extraction for: {args.url}")
    result = await extract_widgets_from_page(args.url, html, model_override=args.model)

    bar = "=" * 80
    print(f"\n{bar}")
    print("DETECTOR REPORT")
    print(bar)
    for w in result["debug"]["detector_report"]:
        print(f"  - {w['type']:14s} path={w['path']}  meta={w['meta']}")

    print(f"\n{bar}")
    print(f"EXTRACTED CARDS  total={len(result['cards'])}")
    print(bar)
    by_type: dict[str, list] = defaultdict(list)
    for c in result["cards"]:
        by_type[c["card_type"]].append(c)

    for card_type in ("product_card", "table_widget", "carousel_card"):
        rows = by_type.get(card_type, [])
        print(f"\n## {card_type}  ({len(rows)})")
        for r in rows:
            sup = f"  superlative={r['superlative']!r}" if r.get("superlative") else ""
            rail = f"  rail={r['carousel_rail_index']}" if card_type == "carousel_card" else ""
            cta = r.get("button_link", {}).get("url", "") or r.get("name_link", {}).get("url", "")
            cta_disp = (cta[:90] + "…") if len(cta) > 90 else cta
            print(
                f"  P{r['position']}{rail}  {r['brand_name']!r}  /  {r['product_name']!r}"
                f"  ★{r['star_rating'] or '-'}{sup}"
            )
            if cta_disp:
                print(f"          cta={r['cta_text']!r}  link={cta_disp}")

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(f"\nFull result written to {args.json_out}")


if __name__ == "__main__":
    asyncio.run(main())
