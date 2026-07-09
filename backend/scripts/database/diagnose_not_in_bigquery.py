#!/usr/bin/env python3
"""Diagnose WHY content_pages rows ended up not_in_bigquery (sessions IS NULL).

Loads the on-disk BigQuery cache (bigquery_cache.json) -- NO BigQuery cost -- and
re-tests every currently-missed content_pages URL against the BQ path set under
progressively looser matching. Tells you how many misses are recoverable by a
normalization tweak vs genuinely absent from the GA window.

The production matcher (_base_norm below, copied from
sync_content_sessions_from_bigquery.py) already lowercases, strips scheme+host,
strips query/fragment, and strips the trailing slash. So a plain trailing-slash
difference is NOT the cause. This script tests the *other* usual suspects:

  * percent-encoding      (%20 / accented chars decoded both sides)
  * .html / trailing 'index' suffixes
  * /amp or amp query variants
  * collapsed duplicate slashes

Run from backend/ with the venv python:

    ../.venv/bin/python scripts/database/diagnose_not_in_bigquery.py
    ../.venv/bin/python scripts/database/diagnose_not_in_bigquery.py --examples 30
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from urllib.parse import unquote

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

CACHE_FILE = backend_dir / "bigquery_cache.json"


def _base_norm(url_or_path: str) -> str:
    """EXACT copy of the production normaliser used by the sync script."""
    if not url_or_path:
        return ""
    s = str(url_or_path).strip().lower()
    if s.startswith("http://") or s.startswith("https://"):
        s = s.split("://", 1)[1]
        slash = s.find("/")
        s = s[slash:] if slash != -1 else "/"
    for sep in ("?", "#"):
        if sep in s:
            s = s.split(sep, 1)[0]
    s = s.rstrip("/")
    return s or "/"


# --- looser candidate transforms, tried on top of the base normalisation ---

def v_decode(p: str) -> str:
    return unquote(p)


def v_strip_html(p: str) -> str:
    for suf in (".html", "/index", "/index.html"):
        if p.endswith(suf):
            return p[: -len(suf)] or "/"
    return p


def v_strip_amp(p: str) -> str:
    if p.endswith("/amp"):
        return p[:-4] or "/"
    return p


def v_collapse_slashes(p: str) -> str:
    while "//" in p:
        p = p.replace("//", "/")
    return p


VARIANTS = {
    "url-decoded": v_decode,
    "strip .html/index": v_strip_html,
    "strip /amp": v_strip_amp,
    "collapse //": v_collapse_slashes,
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--examples", type=int, default=15,
                    help="how many still-unmatched example paths to print")
    args = ap.parse_args()

    if not CACHE_FILE.exists():
        sys.exit(f"cache not found: {CACHE_FILE}\n(run the sync once from backend/ to populate it)")

    print(f"Loading BQ cache: {CACHE_FILE} ...")
    data = json.loads(CACHE_FILE.read_text())
    records = data if isinstance(data, list) else data.get("data", data)
    print(f"  {len(records)} BQ records")

    # Build the BQ path set exactly as the sync does (visit_page -> base_norm),
    # plus a decoded variant of every BQ path so decode-only mismatches match.
    bq_paths = set()
    bq_paths_decoded = set()
    for r in records:
        pp = r.get("visit_page") or r.get("page_path")
        if not pp:
            continue
        key = _base_norm(str(pp))
        if key:
            bq_paths.add(key)
            bq_paths_decoded.add(v_decode(key))
    print(f"  {len(bq_paths)} unique BQ paths")

    import sqlalchemy as sa
    from app.models.db import get_session
    with get_session() as s:
        misses = s.execute(sa.text(
            "SELECT url FROM content_pages WHERE sessions IS NULL"
        )).fetchall()
    print(f"\ncontent_pages misses (sessions IS NULL): {len(misses)}")

    still_unmatched = []
    recovered = {name: 0 for name in VARIANTS}
    recovered["url-decoded (BQ side too)"] = 0
    for (url,) in misses:
        base = _base_norm(url)
        # sanity: base should NOT be in bq_paths (that's why it's a miss)
        matched_by = None
        # 1) transforms on the content_pages side against raw bq set
        for name, fn in VARIANTS.items():
            if fn(base) in bq_paths:
                matched_by = name
                break
        # 2) decode BOTH sides
        if matched_by is None and v_decode(base) in bq_paths_decoded:
            matched_by = "url-decoded (BQ side too)"
        if matched_by:
            recovered[matched_by] += 1
        else:
            still_unmatched.append(base)

    print("\n=== recoverable by a normalisation tweak ===")
    tot = 0
    for name, n in sorted(recovered.items(), key=lambda kv: -kv[1]):
        if n:
            print(f"  {name:30s}: {n}")
            tot += n
    print(f"  {'TOTAL recoverable':30s}: {tot}")
    print(f"\n=== genuinely absent from BQ window (no tweak helps): {len(still_unmatched)} ===")
    print("If this is most of them, they simply have no GA sessions in the query")
    print("window (new/dead pages), not a URL bug.\n")
    print(f"Sample still-unmatched paths (first {args.examples}):")
    for p in still_unmatched[: args.examples]:
        print("  ", p)


if __name__ == "__main__":
    main()
