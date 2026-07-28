#!/usr/bin/env python3
"""Name-level before/after audit for a mentions re-catalogue.

WHY: counting mentions is the wrong invariant. A CORRECT re-catalogue legitimately
LOWERS the count while raising quality, because it (a) merges a bare brand into a
longer product ("One Key" -> "One Key+ Card"), (b) purges generic-word noise the
old run mis-caught ("Silver", "Gold"), and (c) drops names the page no longer
contains (the article was edited). The count-based "only-gains" check flags all
three as regressions — false alarms.

This audits the actual NAME SETS between each URL's before-run and after-run
(run_ids come from the snapshot JSONs) and classifies every LOST name:

  MERGED   a longer name in the AFTER run contains it (brand upgraded to product,
           or short product absorbed into a longer one)         -> benign
  ABSENT   the name (mark-normalised) no longer appears in the page's CURRENT
           archived HTML — the article changed                  -> benign
  GARBAGE  the name contains JSON/structural junk ({ } [ ] ") — a corrupted
           dictionary entry, worth cleaning but not a drop       -> flagged separately
  SUSPICIOUS  still present in the page HTML and simply gone     -> REAL potential loss

Exit non-zero iff any SUSPICIOUS loss exists. GARBAGE is reported but does not
fail the run (it's a pre-existing data-quality issue, not a re-catalogue loss).

Usage (from backend/, venv active, VPN up):
    python scripts/audit_mentions_diff.py --before /tmp/b.json --after /tmp/a.json
    python scripts/audit_mentions_diff.py --before /tmp/b.json --after /tmp/a.json --kinds product
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bs4 import BeautifulSoup  # noqa: E402

from app.crawler.scrape import fetch_html  # noqa: E402
from app.mentions.lexicon import _norm_alias, mark_tolerant_pattern  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.mentions import Mention  # noqa: E402

_GARBAGE_CHARS = set('{}[]"')


def _names(run_id: int, kind: str) -> Counter:
    """Distinct display names (product_name or brand_name) for a run+kind."""
    with get_session() as s:
        rows = (
            s.query(Mention.brand_name, Mention.product_name)
            .filter(Mention.run_id == run_id, Mention.kind == kind)
            .all()
        )
    return Counter((p or b or "?") for b, p in rows)


def _all_after_names(run_id: int) -> list[str]:
    with get_session() as s:
        rows = s.query(Mention.brand_name, Mention.product_name).filter(
            Mention.run_id == run_id
        ).all()
    return [(p or b or "") for b, p in rows]


def _is_garbage(name: str) -> bool:
    return any(c in _GARBAGE_CHARS for c in name)


def _merged_into(lost: str, after_names: list[str]) -> str | None:
    """If a longer AFTER name contains the lost name (mark-normalised substring),
    return it — the mention was upgraded/absorbed, not dropped."""
    ln = _norm_alias(lost)
    if not ln:
        return None
    for n in after_names:
        nn = _norm_alias(n)
        if nn and ln != nn and ln in nn:
            return n
    return None


async def _fetch(url: str) -> tuple[int, str | None]:
    meta: dict = {}
    try:
        status, html, _ = await fetch_html(url, render_js=True, force_live=False, meta=meta)
    except Exception:  # noqa: BLE001
        return 0, None
    return status, html


async def _html_text(url: str) -> str | None:
    """Fetch archived HTML as plain text. Snapshot URL-keys are stored WITHOUT a
    trailing slash, but Forbes review/article URLs 301 no-slash -> slash and
    fetch_html DISCARDS an S3 hit on any first-hop redirect. So if the bare URL
    yields nothing, retry with the slash toggled — otherwise every presence
    check fails and every lost name is (wrongly) flagged UNVERIFIED-suspicious."""
    status, html = await _fetch(url)
    if (status >= 400 or not html) and "?" not in url and "#" not in url:
        alt = url.rstrip("/") + "/" if not url.endswith("/") else url.rstrip("/")
        status, html = await _fetch(alt)
    if status >= 400 or not html:
        return None
    soup = BeautifulSoup(html, "lxml")
    for t in soup(["script", "style", "noscript"]):
        t.decompose()
    return soup.get_text(" ")


def _present_in_text(name: str, text: str) -> bool:
    pat = mark_tolerant_pattern(name, flags=2)  # 2 = re.IGNORECASE
    return bool(pat and pat.search(text))


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--before", required=True, help="snapshot-before JSON")
    ap.add_argument("--after", required=True, help="snapshot-after JSON")
    ap.add_argument("--kinds", default="product,brand",
                    help="comma list of kinds to audit (default product,brand)")
    ap.add_argument("--concurrency", type=int, default=6,
                    help="parallel HTML fetches for presence checks")
    ap.add_argument("--ui-base", default="http://localhost:3000/content/mentions/highlight",
                    help="highlight-view base URL; the audit prints <base>/<run_id> "
                         "links so you can eyeball before-vs-after in the UI")
    args = ap.parse_args()

    before = json.loads(Path(args.before).read_text())
    after = json.loads(Path(args.after).read_text())
    kinds = [k.strip() for k in args.kinds.split(",") if k.strip()]

    # Phase 1 (DB only): per URL, find lost names and pre-classify MERGED/GARBAGE.
    # Whatever's left ("unexplained") needs an HTML presence check in phase 2.
    per_url: dict[str, dict] = {}
    for key, binfo in before.items():
        ainfo = after.get(key)
        if not ainfo:
            continue
        b_run, a_run = binfo.get("run_id"), ainfo.get("run_id")
        if not b_run or not a_run or b_run == a_run:
            continue  # never re-run, or no baseline
        after_all = _all_after_names(a_run)
        garbage: list[str] = []
        merged: list[tuple[str, str]] = []
        unexplained: dict[str, str] = {}  # name -> kind
        for kind in kinds:
            lost = _names(b_run, kind) - _names(a_run, kind)
            for name in lost:
                if _is_garbage(name):
                    garbage.append(name)
                    continue
                m = _merged_into(name, after_all)
                if m:
                    merged.append((name, m))
                else:
                    unexplained[name] = kind
        if garbage or unexplained:
            per_url[key] = {"garbage": garbage, "merged": merged,
                            "unexplained": unexplained, "suspicious": [],
                            "b_run": b_run, "a_run": a_run}

    # Phase 2 (HTML): only fetch URLs that still have unexplained losses.
    to_check = [k for k, v in per_url.items() if v["unexplained"]]
    sem = asyncio.Semaphore(max(1, args.concurrency))

    async def check(key: str) -> None:
        url = "https://" + key if not key.startswith("http") else key
        async with sem:
            text = await _html_text(url)
        info = per_url[key]
        if text is None:
            # can't verify -> treat as suspicious so it's not silently cleared
            info["suspicious"] = [(n, k, "UNVERIFIED-fetch-failed")
                                  for n, k in info["unexplained"].items()]
            return
        for name, kind in info["unexplained"].items():
            if _present_in_text(name, text):
                info["suspicious"].append((name, kind, "still-on-page"))
        # names not flagged suspicious are ABSENT (page changed) -> benign

    if to_check:
        await asyncio.gather(*(check(k) for k in to_check))

    # Report.
    n_suspicious = 0
    n_garbage = 0
    print("── name-level re-catalogue audit ──\n")
    for key, info in sorted(per_url.items()):
        susp = info["suspicious"]
        garb = info["garbage"]
        if not susp and not garb:
            continue
        print(key)
        for name, kind, why in susp:
            n_suspicious += 1
            print(f"    SUSPICIOUS [{kind}] {name!r} — {why}")
        for name in garb:
            n_garbage += 1
            print(f"    garbage    {name!r} (corrupted dictionary entry)")
        # Click-links to eyeball this page before vs after in the highlight UI.
        print(f"    before: {args.ui_base}/{info['b_run']}")
        print(f"    after : {args.ui_base}/{info['a_run']}")
    if not per_url:
        print("(no URLs with any lost names — nothing to audit)")

    print(f"\nSUMMARY: {n_suspicious} suspicious loss(es), {n_garbage} garbage name(s) "
          f"across {len(per_url)} url(s) with changes")
    if n_suspicious:
        print("REAL LOSSES found — a name still present on the page disappeared. Investigate.")
    else:
        print("No real losses: every lost name was a merge/upgrade or the page no "
              "longer contains it. Re-catalogue is trustworthy.")
    if n_garbage:
        print(f"Note: {n_garbage} corrupted dictionary name(s) (e.g. JSON junk) — "
              "clean the learned-brand table separately; not a re-catalogue loss.")
    return 1 if n_suspicious else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
