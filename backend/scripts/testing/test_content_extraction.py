#!/usr/bin/env python3
"""
Test script for the content catalogue extraction pipeline.

Accepts URLs interactively, from --urls, or from a file (one per line / JSON list).
Runs each URL through the full pipeline: fetch → screenshot → LLM extraction → DB save.
Prints a clear summary of every card extracted.

Usage:
  # Interactive prompt
  python scripts/testing/test_content_extraction.py

  # Pass URLs directly
  python scripts/testing/test_content_extraction.py --urls https://www.forbes.com/advisor/banking/best-online-banks/

  # From a text file (one URL per line)
  python scripts/testing/test_content_extraction.py --file urls.txt

  # Force re-extraction even if already catalogued
  python scripts/testing/test_content_extraction.py --urls <url> --force
"""

import asyncio
import json
import sys
import argparse
from pathlib import Path

# ── Bootstrap path so we can import from app/ ────────────────────────────────
backend_dir = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend_dir))

from loguru import logger
from app.ai.process_content import process_content_url
from app.models.db import get_session
from app.models.tables import ContentPage, ContentListing, ContentPageExtract
from sqlalchemy import select


# ── Display helpers ───────────────────────────────────────────────────────────

CARD_TYPE_LABELS = {
    "fpo":               "FPO (Featured Partner Offer)",
    "credit_card_fpo":   "Credit Card FPO",
    "product_card":      "Product Card",
    "llm_template_card": "LLM Template Card",
}

LINK_TYPE_ICONS = {"internal": "🔵", "external": "🔗", "none": "—"}


def _link_str(url, link_type, nofollow) -> str:
    if not url or link_type == "none":
        return "—"
    icon = LINK_TYPE_ICONS.get(link_type or "none", "?")
    nf = " [nofollow ✓]" if nofollow else (" [⚠ NO NOFOLLOW]" if link_type == "external" else "")
    short = url[:80] + ("…" if len(url) > 80 else "")
    return f"{icon} {short}{nf}"


def print_card(i: int, listing: ContentListing) -> None:
    card_label = CARD_TYPE_LABELS.get(listing.card_type, listing.card_type)
    pos = f"Position {listing.position}" if listing.position is not None else "Position —"

    print(f"\n  ┌─ Card {i}: {card_label} | {pos} | {'💰 Monetised' if listing.is_monetised else 'Organic'}")
    print(f"  │  Brand:       {listing.brand_name or '—'}")
    print(f"  │  Product:     {listing.product_name or '—'}")
    if listing.superlative:
        print(f"  │  Superlative: [{listing.superlative}]")
    if listing.star_rating:
        print(f"  │  Rating:      ⭐ {listing.star_rating}")
    if listing.has_cta:
        print(f"  │  CTA:         {listing.cta_text or '—'}")
    else:
        print(f"  │  CTA:         ⚠  No CTA button")
    print(f"  │  Image link:  {_link_str(listing.image_link_url, listing.image_link_type, listing.image_link_nofollow)}")
    print(f"  │  Button link: {_link_str(listing.button_link_url, listing.button_link_type, listing.button_link_nofollow)}")
    if listing.name_link_url:
        print(f"  │  Name link:   {_link_str(listing.name_link_url, listing.name_link_type, listing.name_link_nofollow)}")
    if listing.has_promotion:
        print(f"  │  ⚠  LTO/Promo: {listing.promotion_text}")
    print(f"  └{'─' * 70}")


def print_result(url: str, result: dict, extract_id: int | None) -> None:
    sep = "═" * 80
    print(f"\n{sep}")
    print(f"  URL: {url}")
    print(sep)

    if result.get("skipped"):
        redirect = result.get("redirect")
        print(f"  ⏭  Skipped — {'redirect to ' + redirect if redirect else 'already catalogued'}")
        return

    status = result.get("status", "?")
    page_id = result.get("page_id", "?")
    cards = result.get("cards", 0)
    fpo = result.get("fpo_count", 0)
    product = result.get("product_card_count", 0)
    has_promo = result.get("has_promotions", False)

    print(f"  ✅ Catalogued  |  Status: {status}  |  page_id: {page_id}")
    print(f"  Cards: {cards} total  ({fpo} FPO, {product} product)  |  Promotions: {'Yes ⚠' if has_promo else 'No'}")

    if extract_id is None:
        return

    with get_session() as session:
        listings = session.execute(
            select(ContentListing)
            .where(ContentListing.extract_id == extract_id)
            .order_by(ContentListing.position)
        ).scalars().all()

    if not listings:
        print("\n  No listings saved.")
        return

    print(f"\n  Listings ({len(listings)}):")
    for i, listing in enumerate(listings, 1):
        print_card(i, listing)

    # Compliance summary
    nofollow_issues = [
        l for l in listings
        if (l.image_link_type == "external" and not l.image_link_nofollow)
        or (l.button_link_type == "external" and not l.button_link_nofollow)
        or (l.name_link_type == "external" and not l.name_link_nofollow)
    ]
    no_cta = [l for l in listings if not l.has_cta and l.card_type not in ("fpo", "credit_card_fpo")]

    if nofollow_issues or no_cta:
        print(f"\n  ⚠  Compliance flags:")
        for l in nofollow_issues:
            print(f"     • Missing nofollow on external link — {l.brand_name} (pos {l.position})")
        for l in no_cta:
            print(f"     • No CTA button — {l.brand_name} (pos {l.position})")


# ── Pipeline ──────────────────────────────────────────────────────────────────

async def run_url(url: str, force: bool) -> None:
    print(f"\n▶ Processing: {url}")
    try:
        result = await process_content_url(url.strip(), skip_if_exists=not force)
    except Exception as e:
        print(f"\n❌ Extraction failed for {url}: {e}")
        logger.exception("Extraction error")
        return

    # Fetch the extract_id that was just written so we can display listings
    extract_id = None
    page_id = result.get("page_id")
    if page_id and not result.get("skipped"):
        with get_session() as session:
            row = session.execute(
                select(ContentPageExtract)
                .where(ContentPageExtract.page_id == page_id)
                .order_by(ContentPageExtract.id.desc())
                .limit(1)
            ).scalars().first()
            if row:
                extract_id = row.id

    print_result(url, result, extract_id)


async def main() -> None:
    parser = argparse.ArgumentParser(
        description="Test the content catalogue extraction pipeline.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--urls", nargs="+", help="One or more URLs to process")
    parser.add_argument("--file", type=Path, help="File with URLs (one per line, or JSON list/object)")
    parser.add_argument("--force", action="store_true", help="Re-extract even if already catalogued")
    args = parser.parse_args()

    urls: list[str] = []

    if args.file:
        text = args.file.read_text(encoding="utf-8").strip()
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                urls = parsed
            elif isinstance(parsed, dict) and "urls" in parsed:
                urls = parsed["urls"]
        except json.JSONDecodeError:
            urls = [l.strip() for l in text.splitlines() if l.strip()]
        print(f"Loaded {len(urls)} URLs from {args.file}")

    elif args.urls:
        urls = [u.strip() for u in args.urls if u.strip()]

    else:
        # Interactive mode
        print("Content Catalogue — Extraction Test")
        print("Enter URLs one per line. Empty line to start processing.\n")
        while True:
            try:
                line = input("URL: ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not line:
                break
            urls.append(line)

    if not urls:
        print("No URLs provided. Exiting.")
        return

    print(f"\n{'═' * 80}")
    print(f"  Running content extraction on {len(urls)} URL(s)  |  force={args.force}")
    print(f"{'═' * 80}")

    for url in urls:
        await run_url(url, force=args.force)

    print(f"\n{'═' * 80}")
    print(f"  Done — {len(urls)} URL(s) processed")
    print(f"{'═' * 80}\n")


if __name__ == "__main__":
    asyncio.run(main())
