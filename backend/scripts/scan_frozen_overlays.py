"""Corpus scan: find mention runs whose archived snapshot renders a blocking overlay.

WHY: a render_js snapshot is a mid-JS DOM. Any modal that happened to be open at
capture time is serialized into the archive with its JS-applied open state, and
because the highlight view strips scripts nothing can ever close it — the audit
view shows a permanent interstitial over the article (the Forbes "What's your
credit score?" gate on /advisor/credit-cards/ is the case that prompted this).

`app.mentions.highlight._close_frozen_overlays` handles the cases where the
snapshot's OWN stylesheet proves the element is a hidden-by-default fixed
overlay. This script answers the follow-up question: across the whole corpus,
what is LEFT? Anything it reports is either a new open-state mechanism the
closer doesn't recognise, or a genuinely broken snapshot that needs re-archiving.

Reads S3 only. Touches no database rows. Safe to interrupt.

Usage (from backend/, VPN up for S3):
    PYTHONPATH=$PWD ../.venv/bin/python scripts/scan_frozen_overlays.py \
        --limit 400 --out /tmp/frozen_overlays.csv

    # whole corpus (slow — one S3 GET per run)
    PYTHONPATH=$PWD ../.venv/bin/python scripts/scan_frozen_overlays.py \
        --out /tmp/frozen_overlays.csv --concurrency 8

Output CSV columns:
    run_id, url, closed_by_rule, suspects, root_scroll_lock
`suspects` is a ";"-joined list of `tag#id.class(z=INDEX)` for every element the
snapshot's CSS makes position:fixed with z-index >= 1000 that is NOT hidden by
default — i.e. still painting over the article after the closer has run.
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

from bs4 import BeautifulSoup
from sqlalchemy import text

from app.mentions.highlight import (
    _CHROME_TAGS,
    _CSS_COMMENT_RE,
    _CSS_RULE_RE,
    _DISPLAY_NONE_RE,
    _POSITION_FIXED_RE,
    _SCROLL_LOCK_TOKENS,
    _SIMPLE_KEY_RE,
    _close_frozen_overlays,
)
from app.models.db import get_session
from app.utils.s3_utils import ARCHIVE_HIT, fetch_html_from_s3_ex

_Z_RE = re.compile(r"z-index\s*:\s*(\d+)", re.I)
# A blocking layer spans the viewport height. A sticky nav / cookie strip /
# floating CTA is fixed with a high z-index too but is only a band, so height is
# what separates "covers the article" from "site chrome doing its job".
_FULL_HEIGHT_RE = re.compile(
    r"height\s*:\s*(?:100%|100vh|100dvh)|inset\s*:\s*0", re.I
)


def _describe(el) -> str:
    bits = el.name
    if el.get("id"):
        bits += f"#{el['id']}"
    cls = el.get("class") or []
    if cls:
        bits += "." + ".".join(cls[:3])
    return bits


def _remaining_overlays(soup: BeautifulSoup) -> List[str]:
    """Elements the page's CSS makes a high-z fixed layer that is NOT hidden by default."""
    css = "\n".join(t.get_text() or "" for t in soup.find_all("style"))
    if not css:
        return []
    css = _CSS_COMMENT_RE.sub("", css)

    hidden: set[str] = set()
    fixed_z: Dict[str, int] = {}
    for sel_list, body in _CSS_RULE_RE.findall(css):
        has_none = bool(_DISPLAY_NONE_RE.search(body))
        has_fixed = bool(_POSITION_FIXED_RE.search(body))
        if not (has_none or has_fixed):
            continue
        # Only viewport-height fixed layers can hide the article.
        if has_fixed and not _FULL_HEIGHT_RE.search(body):
            has_fixed = False
        zm = _Z_RE.search(body)
        for sel in sel_list.split(","):
            sel = sel.strip()
            m = _SIMPLE_KEY_RE.match(sel) if sel and not sel.startswith("@") else None
            if not m:
                continue
            key = m.group(1)
            if has_none:
                hidden.add(key)
            if has_fixed:
                fixed_z[key] = max(fixed_z.get(key, 0), int(zm.group(1)) if zm else 0)

    live = {k: z for k, z in fixed_z.items() if k not in hidden and z >= 1000}
    if not live:
        return []

    out: List[str] = []
    for el in soup.find_all(True):
        keys = [f".{c}" for c in (el.get("class") or [])]
        if el.get("id"):
            keys.append(f"#{el['id']}")
        hit = [k for k in keys if k in live]
        if not hit:
            continue
        # An inline display:none means JS already closed it before capture.
        if re.search(r"display\s*:\s*none", el.get("style") or "", re.I):
            continue
        # Site chrome (sticky header/nav/footer) is fixed and high-z by design.
        if el.name in _CHROME_TAGS or el.find_parent(list(_CHROME_TAGS)):
            continue
        out.append(f"{_describe(el)}(z={max(live[k] for k in hit)})")
    return out


def _scan_one(row: Tuple[int, str]) -> Optional[Dict[str, Any]]:
    run_id, url = row
    try:
        html, _lm, status, _detail = fetch_html_from_s3_ex(url)
    except Exception as exc:  # noqa: BLE001 - a single bad archive must not kill the scan
        return {"run_id": run_id, "url": url, "closed_by_rule": "", "suspects": f"ERROR {exc}", "root_scroll_lock": ""}
    if status != ARCHIVE_HIT or not html:
        return None

    soup = BeautifulSoup(html, "lxml")
    for t in soup(["script", "noscript", "iframe"]):
        t.decompose()

    lock_before = [
        c
        for root in (soup.html, soup.body)
        if root is not None
        for c in (root.get("class") or [])
        if c in _SCROLL_LOCK_TOKENS
    ]
    closed = _close_frozen_overlays(soup)
    suspects = _remaining_overlays(soup)

    if not closed and not suspects and not lock_before:
        return None
    return {
        "run_id": run_id,
        "url": url,
        "closed_by_rule": ";".join(closed),
        "suspects": ";".join(suspects[:8]),
        "root_scroll_lock": ";".join(lock_before),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="0 = every complete run")
    ap.add_argument("--concurrency", type=int, default=6)
    ap.add_argument("--out", default="/tmp/frozen_overlays.csv")
    ap.add_argument("--run-ids", default="", help="comma-separated run ids (skips the corpus query)")
    args = ap.parse_args()

    if args.run_ids:
        ids = ",".join(str(int(x)) for x in args.run_ids.split(",") if x.strip())
        with get_session() as s:
            rows = [
                (int(r[0]), r[1])
                for r in s.execute(
                    text(f"SELECT id, url FROM mention_runs WHERE id IN ({ids})")
                ).all()
            ]
        return _run(rows, args)

    sql = """
        SELECT r.id, r.url
        FROM mention_runs r
        JOIN (SELECT url, MAX(id) AS id FROM mention_runs
              WHERE status='complete' GROUP BY url) latest
          ON latest.id = r.id
        ORDER BY r.id
    """
    if args.limit:
        sql += f" LIMIT {int(args.limit)}"
    with get_session() as s:
        rows = [(int(r[0]), r[1]) for r in s.execute(text(sql)).all()]
    return _run(rows, args)


def _run(rows: List[Tuple[int, str]], args: argparse.Namespace) -> int:
    print(f"scanning {len(rows)} runs with concurrency {args.concurrency}", flush=True)

    findings: List[Dict[str, Any]] = []
    done = 0
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        for res in pool.map(_scan_one, rows):
            done += 1
            if done % 50 == 0:
                print(f"  {done}/{len(rows)}  findings={len(findings)}", flush=True)
            if res:
                findings.append(res)

    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(
            fh, fieldnames=["run_id", "url", "closed_by_rule", "suspects", "root_scroll_lock"]
        )
        w.writeheader()
        w.writerows(findings)

    n_closed = sum(1 for f in findings if f["closed_by_rule"])
    n_susp = sum(1 for f in findings if f["suspects"])
    print(
        f"\ndone. {len(findings)} runs with something to report\n"
        f"  {n_closed} had a frozen modal the closer fixed\n"
        f"  {n_susp} still have a high-z fixed layer (investigate / re-archive)\n"
        f"  -> {args.out}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
