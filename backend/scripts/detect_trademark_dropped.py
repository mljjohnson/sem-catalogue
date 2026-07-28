#!/usr/bin/env python3
"""Find already-catalogued pages that LIKELY dropped a trademarked product name.

The bug: a product printed as "Bank of America® Travel Rewards credit card"
used to be dropped because the LLM strips the ® and the old locator did a
literal find that missed the span. This script surfaces the pages most likely
affected, WITHOUT spending an LLM call — so we can re-catalogue a small,
high-signal SAMPLE first and confirm the fix recovers mentions before running
the whole folder.

Signature (per page), computed on the SAME editorial text the extractor sees:
  1. The lexicon matches a known BRAND at some span (longest-match-wins, so a
     bare brand is left exactly where a longer catalogue product alias is
     absent — the shape the LLM was supposed to fill and the bug dropped).
  2. The character(s) IMMEDIATELY after that brand are a trademark mark
     (®/™/…) followed by one or more Capitalised words → a longer product
     name embedded around the mark.
  3. CROSS-CHECK: the page's latest complete run has NO stored product mention
     covering "<brand> <next-word>". If it's already stored, the fix (or a
     prior run) caught it — not a candidate. If nothing covers it → LIKELY
     DROPPED.

Pages are ranked by uncovered-hit count. The top --sample-size are written to
--out (one URL per line) to feed:
    python scripts/run_mentions_batch.py --url-file <out> \
        --snapshot-before before.json --snapshot-after after.json

Usage (from backend/, venv active, VPN up for DB/S3):
    python scripts/detect_trademark_dropped.py --limit 400 --sample-size 40 \
        --out /tmp/tm_sample.txt
Reads S3 archive only (force_live=False) — zero ScrapingBee credits, no LLM.
"""
from __future__ import annotations

import argparse
import asyncio
import re
import sys
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import select  # noqa: E402

from app.crawler.scrape import fetch_html  # noqa: E402
from app.mentions.blocks import (  # noqa: E402
    extract_accordion_blocks,
    extract_fallback_blocks,
    flatten_blocks,
)
from app.mentions.lexicon import _norm_alias, load_lexicon  # noqa: E402
from app.mentions.scrapy_local import extract_structured_content  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.mentions import Mention, MentionRun  # noqa: E402
from app.models.tables import ContentPage  # noqa: E402

# Trademark marks that get printed mid-name. Default to the true registered/TM
# marks (®™) to keep the sample tight; widen with --marks if a footnote-style
# mark (*^†‡) is suspected. Kept a superset-compatible subset of the pipeline's
# _MARK_CLASS so behaviour never diverges from what the extractor tolerates.
DEFAULT_MARKS = "®™"


async def _build_segments(html: str) -> list[dict]:
    blocks = await extract_structured_content(html)
    accordion = extract_accordion_blocks(html, blocks)
    fallback = extract_fallback_blocks(html, blocks + accordion)
    segments, _ = flatten_blocks(blocks + accordion + fallback)
    return segments


def _stored_surfaces_by_url() -> dict[str, list[str]]:
    """ONE pass over the DB: {url-key -> mark-normalised product surfaces from
    that URL's latest complete run}. Replaces the old per-URL query (which
    scanned the whole mention_runs table once for every URL — O(urls x runs));
    this is O(runs) total, built up front and shared across all scans."""
    with get_session() as session:
        best: dict[str, tuple] = {}  # url-key -> (rank, run_id)
        for rid, url, created in (
            session.query(MentionRun.id, MentionRun.url, MentionRun.created_at)
            .filter(MentionRun.status == "complete")
            .all()
        ):
            key = (url or "").rstrip("/")
            rank = (created or datetime.min, rid)
            if key not in best or rank > best[key][0]:
                best[key] = (rank, rid)
        rid_to_key = {rid: key for key, (_rank, rid) in best.items()}
        surfaces: dict[str, list[str]] = defaultdict(list)
        if rid_to_key:
            for run_id, s in (
                session.query(Mention.run_id, Mention.surface_text)
                .filter(Mention.run_id.in_(list(rid_to_key)), Mention.kind == "product")
                .all()
            ):
                if s:
                    surfaces[rid_to_key[run_id]].append(_norm_alias(s))
    return surfaces


def _corpus(url_filter: str, limit: int | None) -> list[str]:
    with get_session() as session:
        rows = session.execute(
            select(ContentPage.url).where(ContentPage.url.ilike(f"%{url_filter}%"))
        ).all()
    seen: set[str] = set()
    out: list[str] = []
    for (u,) in rows:
        k = (u or "").rstrip("/")
        if k and k not in seen:
            seen.add(k)
            out.append(u)
    return out[:limit] if limit else out


async def _scan_one(url: str, lex, tail_re: re.Pattern, force_live: bool,
                    stored_by_url: dict[str, list[str]]) -> dict:
    """Return {url, hits, uncovered, examples[]} or an error marker."""
    meta: dict = {}
    try:
        status, html, _resolved = await fetch_html(url, render_js=True, force_live=force_live, meta=meta)
    except Exception as e:  # noqa: BLE001
        return {"url": url, "error": f"fetch {type(e).__name__}: {str(e)[:120]}"}
    if status >= 400 or not html or len(html) < 1000:
        return {"url": url, "error": f"fetch http {status} ({len(html or '')} bytes)"}

    segments = await _build_segments(html)
    stored = stored_by_url.get((url or "").rstrip("/"), [])

    hits = 0
    uncovered = 0
    examples: list[str] = []
    for seg in segments:
        text = seg.get("text") or ""
        for m in lex.find_mentions(text):
            tail = tail_re.match(text, m["char_end"])
            if not tail:
                continue
            hits += 1
            brand_norm = _norm_alias(m["surface_text"])
            first_word = tail.group("first")
            probe = f"{brand_norm} {_norm_alias(first_word)}".strip()
            covered = any(probe and probe in s for s in stored)
            if not covered:
                uncovered += 1
                if len(examples) < 5:
                    span = text[m["char_start"] : min(len(text), tail.end())]
                    examples.append(re.sub(r"\s+", " ", span).strip()[:120])
    return {"url": url, "hits": hits, "uncovered": uncovered, "examples": examples,
            "archive": meta.get("archive_status")}


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--filter", default="forbes.com/advisor/credit-cards/",
                    help="URL substring selecting the folder (default: US credit-cards)")
    ap.add_argument("--limit", type=int, default=None,
                    help="scan only the first N corpus URLs (trial slice)")
    ap.add_argument("--concurrency", type=int, default=12, help="parallel fetches")
    ap.add_argument("--marks", default=DEFAULT_MARKS,
                    help=f"trademark marks that trigger the signature (default {DEFAULT_MARKS!r})")
    ap.add_argument("--sample-size", type=int, default=40,
                    help="how many top-ranked URLs to write to --out")
    ap.add_argument("--out", default=None,
                    help="write the ranked candidate URLs here (one per line)")
    ap.add_argument("--force-live", action="store_true",
                    help="bypass S3 archive and hit ScrapingBee (COSTS credits)")
    args = ap.parse_args()

    marks = re.escape(args.marks)
    # After a brand: one+ marks, then 1..6 Capitalised/numeric words. `first`
    # captures the first such word for the coverage probe.
    tail_re = re.compile(
        rf"[{marks}]+\s+(?P<first>[A-Z0-9][\w'&./-]*)"
        rf"(?:\s+[A-Z0-9][\w'&./-]*){{0,5}}"
    )

    with get_session() as s:
        lex = load_lexicon(s)
    stored_by_url = _stored_surfaces_by_url()  # ONE DB pass, shared across scans
    corpus = _corpus(args.filter, args.limit)
    print(f"scanning {len(corpus)} URLs (filter '{args.filter}', marks {args.marks!r}, "
          f"source {'LIVE' if args.force_live else 'S3 archive'})", flush=True)
    if not corpus:
        print("Nothing to scan.", flush=True)
        return 0

    sem = asyncio.Semaphore(max(1, args.concurrency))
    results: list[dict] = []
    done = {"n": 0}
    t0 = time.monotonic()

    async def one(url: str) -> None:
        async with sem:
            r = await _scan_one(url, lex, tail_re, args.force_live, stored_by_url)
        results.append(r)
        done["n"] += 1
        if "error" in r:
            tag = f"ERR {r['error']}"
        else:
            tag = f"hits={r['hits']} uncovered={r['uncovered']} ({r.get('archive')})"
        print(f"[{done['n']:>4}/{len(corpus)}] {tag}  {url}", flush=True)

    await asyncio.gather(*(one(u) for u in corpus))

    scanned = [r for r in results if "error" not in r]
    errors = [r for r in results if "error" in r]
    candidates = sorted(
        (r for r in scanned if r["uncovered"] > 0),
        key=lambda r: (r["uncovered"], r["hits"]),
        reverse=True,
    )
    mins = (time.monotonic() - t0) / 60
    print(f"\nscanned {len(scanned)} ok, {len(errors)} errored in {mins:.1f} min", flush=True)
    print(f"{len(candidates)} pages have >=1 UNCOVERED trademark signature "
          f"(likely dropped a product mention)\n", flush=True)

    top = candidates[: args.sample_size]
    for r in top:
        print(f"  uncovered={r['uncovered']:>2} hits={r['hits']:>2}  {r['url']}", flush=True)
        for ex in r["examples"]:
            print(f"        e.g. {ex!r}", flush=True)

    if args.out:
        Path(args.out).write_text(
            "\n".join(r["url"] for r in top) + "\n", encoding="utf-8"
        )
        print(f"\nwrote {len(top)} candidate URLs to {args.out}", flush=True)
        print("Next: python scripts/run_mentions_batch.py --url-file "
              f"{args.out} --snapshot-before before.json --snapshot-after after.json",
              flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
