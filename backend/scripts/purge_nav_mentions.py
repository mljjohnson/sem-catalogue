"""Retro-clean mentions that came from recirculation nav modules.

WHY: until 2026-07-30 the extractor treated Forbes' right-rail "Bottom Line"
link stacks, "Next Up In Credit Cards", "You May Also Like" and "Other Cards
To Consider" as editorial. `app.mentions.navfilter` now excludes them at
extraction time, but the ~1.6k runs already in the table still carry those
rows — measured at ~19% of ALL mention rows.

Re-running the corpus would cost an LLM call per URL and could churn other
results. This script instead applies the SAME predicate to each run's stored
`segments` blob (which already carries every anchor's url + char offsets), so
the cleanup is deterministic and reverses exactly what the new rule would have
excluded — nothing else.

What it does per run:
  1. group segments by block_idx, keep the `list` blocks (blocks.py drops whole
     list blocks, never individual items — one <li> per link means a per-item
     test could never reach the 3-link threshold)
  2. run navfilter.is_link_list over each group
  3. DELETE the mentions whose seg_idx falls in a flagged group
  4. recompute `debug.occurrences` from the S3 archive with the surviving
     mentions — that JSON is what the UI reads, so leaving it stale would show
     counts for brands that no longer have rows (same class of bug as the
     content_beta_runs debug drift documented in CLAUDE.md)

`segments` is deliberately NOT rewritten: every surviving mention's seg_idx
indexes into it, so removing entries would corrupt the offsets.

DRY RUN BY DEFAULT. Nothing is written without --commit.

Usage (from backend/, VPN up for S3):
    # see what it would do
    PYTHONPATH=$PWD ../.venv/bin/python scripts/purge_nav_mentions.py --limit 25

    # whole corpus, for real
    PYTHONPATH=$PWD ../.venv/bin/python scripts/purge_nav_mentions.py --commit
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import text

from app.mentions.highlight import count_occurrences
from app.mentions.navfilter import is_link_list
from app.models.db import get_session
from app.utils.s3_utils import ARCHIVE_HIT, fetch_html_from_s3_ex


def _nav_seg_idxs(segments: List[Dict[str, Any]], page_url: str) -> Tuple[set, List[str]]:
    """seg_idxs belonging to recirculation list blocks, plus a human summary."""
    # `list` is what the live v2 extractor emits. `html_section` only exists on
    # runs old enough to predate deterministic-v2 (its DOM-fallback supplement),
    # and carried the same "Other Credit Cards To Consider" modules — so the
    # cleanup covers it even though blocks.py no longer produces it.
    groups: Dict[Any, List[Dict[str, Any]]] = defaultdict(list)
    for seg in segments or []:
        if seg.get("block_type") in ("list", "html_section"):
            groups[(seg.get("block_type"), seg.get("block_idx"))].append(seg)

    hits: set = set()
    notes: List[str] = []
    for (btype, block_idx), segs in groups.items():
        total = sum(len(s.get("text") or "") for s in segs)
        links = [l for s in segs for l in (s.get("links") or [])]
        texts = [l.get("text") or "" for l in links]
        urls = [l.get("url") or "" for l in links]
        if not is_link_list(total, texts, urls, page_url):
            continue
        hits.update(s["seg_idx"] for s in segs)
        head = (segs[0].get("heading_context") or "")[:40]
        notes.append(f"{btype} blk={block_idx} links={len(links)} head={head!r}")
    return hits, notes


def _process(run: Tuple[int, str, Any], commit: bool) -> Optional[Dict[str, Any]]:
    run_id, url, segments = run
    if isinstance(segments, str):
        segments = json.loads(segments)
    nav_idxs, notes = _nav_seg_idxs(segments or [], url)
    if not nav_idxs:
        return None

    with get_session() as s:
        rows = s.execute(
            text(
                "SELECT id, seg_idx, kind, brand_name, product_name, surface_text "
                "FROM mentions WHERE run_id = :rid"
            ),
            {"rid": run_id},
        ).all()
        doomed = [r for r in rows if r[1] in nav_idxs]
        if not doomed:
            return None
        survivors = [
            {
                "kind": r[2],
                "brand_name": r[3],
                "product_name": r[4],
                "surface_text": r[5],
            }
            for r in rows
            if r[1] not in nav_idxs
        ]

        occ = None
        try:
            html, _lm, status, _detail = fetch_html_from_s3_ex(url)
            if status == ARCHIVE_HIT and html:
                occ = count_occurrences(html, survivors, blocked_phrases={}, page_url=url)
        except Exception as exc:  # noqa: BLE001 - one bad archive must not stop the sweep
            notes.append(f"occurrence recompute skipped: {exc}")

        if commit:
            # ids come straight from the DB and are cast to int — safe to inline,
            # and avoids the expanding-bindparam footgun on this SQLAlchemy version.
            id_list = ",".join(str(int(r[0])) for r in doomed)
            s.execute(text(f"DELETE FROM mentions WHERE id IN ({id_list})"))
            if occ is not None:
                dbg = s.execute(
                    text("SELECT debug FROM mention_runs WHERE id = :rid"), {"rid": run_id}
                ).scalar()
                dbg = json.loads(dbg) if isinstance(dbg, str) else (dbg or {})
                dbg["occurrences"] = occ
                dbg["nav_mentions_purged"] = len(doomed)
                s.execute(
                    text("UPDATE mention_runs SET debug = :d WHERE id = :rid"),
                    {"d": json.dumps(dbg), "rid": run_id},
                )
            s.commit()

    return {
        "run_id": run_id,
        "url": url,
        "deleted": len(doomed),
        "kept": len(survivors),
        "occ_total": (occ or {}).get("total"),
        "notes": notes,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="0 = every latest-per-URL complete run")
    ap.add_argument("--run-ids", default="", help="comma-separated run ids (skips the corpus query)")
    ap.add_argument("--commit", action="store_true", help="actually delete (default: dry run)")
    args = ap.parse_args()

    if args.run_ids:
        ids = ",".join(str(int(x)) for x in args.run_ids.split(",") if x.strip())
        sql = f"SELECT id, url, segments FROM mention_runs WHERE id IN ({ids})"
    else:
        sql = """
            SELECT r.id, r.url, r.segments
            FROM mention_runs r
            JOIN (SELECT url, MAX(id) AS id FROM mention_runs
                  WHERE status='complete' GROUP BY url) latest
              ON latest.id = r.id
            ORDER BY r.id
        """
        if args.limit:
            sql += f" LIMIT {int(args.limit)}"

    with get_session() as s:
        runs = [(int(r[0]), r[1], r[2]) for r in s.execute(text(sql)).all()]

    mode = "COMMIT" if args.commit else "DRY RUN"
    print(f"[{mode}] {len(runs)} runs to inspect", flush=True)

    total_deleted = touched = 0
    for i, run in enumerate(runs, 1):
        res = _process(run, args.commit)
        if i % 25 == 0:
            print(f"  {i}/{len(runs)}  runs cleaned={touched} rows={total_deleted}", flush=True)
        if not res:
            continue
        touched += 1
        total_deleted += res["deleted"]
        print(
            f"  run {res['run_id']:>5}  -{res['deleted']:>3} rows "
            f"(kept {res['kept']}, occ->{res['occ_total']})  {res['url']}"
        )
        for n in res["notes"]:
            print(f"        {n}")

    print(
        f"\n[{mode}] {touched} runs affected, {total_deleted} nav mention rows "
        + ("deleted." if args.commit else "would be deleted. Re-run with --commit.")
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
