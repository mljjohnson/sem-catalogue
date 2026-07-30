#!/usr/bin/env python3
"""Run editorial-mentions extraction over a whole URL folder, in-process.

No HTTP, no running backend required: this imports the SAME pipeline the API
uses (extract_and_persist in routes_mentions) and talks to MySQL / S3 /
ScrapingBee / the LLM directly. Kill it, reboot, whatever — rerunning resumes,
because any URL that already has a COMPLETE mention run is skipped and only
failures/gaps are retried.

Usage (from backend/, venv active):

    python scripts/run_mentions_batch.py                       # /credit-cards/, 3 workers
    python scripts/run_mentions_batch.py --filter /pet-insurance/
    python scripts/run_mentions_batch.py --limit 20            # trial slice
    python scripts/run_mentions_batch.py --concurrency 2

Progress prints live to the terminal, one line per page:
    [   12/2331 ok=11 fail=1] complete  mentions=37  s3    12.4s  https://...
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import select, text  # noqa: E402
from sqlalchemy.exc import OperationalError  # noqa: E402

from app.api.routes_mentions import ensure_mention_tables, extract_and_persist  # noqa: E402
from app.models.db import get_session  # noqa: E402
from app.models.mentions import Mention, MentionRun  # noqa: E402
from app.models.tables import ContentPage  # noqa: E402


def _db_ok() -> bool:
    """Cheap 'is the staging DB reachable right now?' probe (SELECT 1).

    The batch's circuit breaker calls this before each URL's ~60-90s extraction:
    the ONLY step that needs the VPN is the final persist, so if the tunnel has
    dropped we want to skip immediately rather than spend an OpenAI classifier +
    mention call on a run that will just crash at commit. Extraction (S3 HTML,
    ScrapingBee, OpenAI) is all VPN-free; persistence is not."""
    try:
        with get_session() as session:
            session.execute(text("SELECT 1"))
        return True
    except Exception:  # noqa: BLE001
        return False


def build_todo(url_filter: str, *, include_complete: bool = False) -> tuple[int, int, list[str]]:
    """(corpus_size, already_complete, todo_urls) via two direct DB queries.

    include_complete=True (the --recatalogue path) keeps pages that already have
    a COMPLETE run in the todo list, so a whole folder can be re-extracted to
    recover mentions that a fixed detector bug used to drop. The normal path
    (False) skips complete pages so reruns only fill gaps/failures.
    """
    with get_session() as session:
        rows = session.execute(
            select(ContentPage.url).where(ContentPage.url.ilike(f"%{url_filter}%"))
        ).all()
        done = {
            (u or "").rstrip("/")
            for (u,) in session.query(MentionRun.url)
            .filter(MentionRun.status == "complete")
            .all()
        }
    seen: set[str] = set()
    corpus: list[str] = []
    for (u,) in rows:
        key = (u or "").rstrip("/")
        if not key or key in seen:
            continue
        seen.add(key)
        corpus.append(u)
    if include_complete:
        todo = list(corpus)
    else:
        todo = [u for u in corpus if u.rstrip("/") not in done]
    return len(corpus), len(corpus) - len(todo), todo


def load_url_file(path: str) -> list[str]:
    """One URL per line (blank lines and #comments ignored). Used to feed a
    targeted verification sample (the Phase 1 detector's output)."""
    out: list[str] = []
    for raw in Path(path).read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#"):
            out.append(line)
    return out


def _latest_complete_run_by_url(session, urls: list[str]) -> dict[str, int]:
    """Map url-key -> id of its most recent COMPLETE MentionRun (max created_at,
    id tiebreak). Only for the URLs we care about."""
    wanted = {(u or "").rstrip("/") for u in urls}
    best: dict[str, tuple] = {}
    for rid, url, created in (
        session.query(MentionRun.id, MentionRun.url, MentionRun.created_at)
        .filter(MentionRun.status == "complete")
        .all()
    ):
        key = (url or "").rstrip("/")
        if key not in wanted:
            continue
        rank = (created or datetime.min, rid)
        if key not in best or rank > best[key][0]:
            best[key] = (rank, rid)
    return {k: v[1] for k, v in best.items()}


def snapshot_urls(urls: list[str]) -> dict[str, dict]:
    """Per-URL {run_id, mentions, products} from the CURRENT DB state — the
    latest complete run for each URL. URLs with no complete run snapshot as
    zeros. This is the before/after evidence for the only-gains invariant."""
    with get_session() as session:
        run_by_key = _latest_complete_run_by_url(session, urls)
        snap: dict[str, dict] = {}
        for key, rid in run_by_key.items():
            total = session.query(Mention).filter(Mention.run_id == rid).count()
            products = (
                session.query(Mention)
                .filter(Mention.run_id == rid, Mention.kind == "product")
                .count()
            )
            snap[key] = {"run_id": rid, "mentions": total, "products": products}
    for u in urls:
        snap.setdefault((u or "").rstrip("/"), {"run_id": None, "mentions": 0, "products": 0})
    return snap


def _write_snapshot(path: str, snap: dict[str, dict]) -> None:
    Path(path).write_text(json.dumps(snap, indent=2, sort_keys=True), encoding="utf-8")
    print(f"snapshot written: {path} ({len(snap)} urls)", flush=True)


def audit_only_gains(before: dict[str, dict], after: dict[str, dict]) -> int:
    """Print a before/after audit and enforce the only-gains invariant: a
    re-catalogue should only ADD mentions (recovering dropped ones), never lose
    them. Returns the number of regressed URLs (0 = clean)."""
    keys = sorted(set(before) | set(after))
    regressed: list[str] = []
    gained = 0
    unchanged = 0
    for k in keys:
        b = before.get(k, {"mentions": 0, "products": 0})
        a = after.get(k, {"mentions": 0, "products": 0})
        dm = a["mentions"] - b["mentions"]
        dp = a["products"] - b["products"]
        if dm < 0 or dp < 0:
            regressed.append(k)
            print(f"  REGRESSED  mentions {b['mentions']}->{a['mentions']} "
                  f"products {b['products']}->{a['products']}  {k}", flush=True)
        elif dm > 0 or dp > 0:
            gained += 1
            print(f"  gained +{dm} mentions (+{dp} products)  "
                  f"{b['mentions']}->{a['mentions']}  {k}", flush=True)
        else:
            unchanged += 1
    print(f"\nAUDIT: {gained} gained, {unchanged} unchanged, {len(regressed)} REGRESSED",
          flush=True)
    if regressed:
        print("Only-gains invariant VIOLATED — investigate the regressed URLs "
              "above before trusting this batch.", flush=True)
    else:
        print("Only-gains invariant HELD (no URL lost mentions).", flush=True)
    return len(regressed)


async def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    # Default pins the US folder: a bare "/credit-cards/" substring also drags
    # in /uk/advisor/ and /advisor/ca/ pages (444 of them at last count).
    ap.add_argument("--filter", default="forbes.com/advisor/credit-cards/",
                    help="URL substring selecting the folder "
                         "(default: forbes.com/advisor/credit-cards/ = US only)")
    # DB sessions are short-scoped inside the pipeline (never held through the
    # ~90s LLM wait), so concurrency is bounded by OpenAI rate limits, not the
    # connection pool. 12 is a safe aggressive default; push higher via flag.
    ap.add_argument("--concurrency", type=int, default=12,
                    help="parallel extractions (default: 12)")
    ap.add_argument("--limit", type=int, default=None,
                    help="only run the first N pending URLs (trial slice)")
    ap.add_argument("--recatalogue", action="store_true",
                    help="re-run pages that already have a COMPLETE run "
                         "(recover mentions a fixed bug used to drop). Without "
                         "this, complete pages are skipped.")
    ap.add_argument("--url-file", default=None,
                    help="run exactly the URLs in this file (one per line, "
                         "#comments ok) instead of a folder — e.g. the Phase 1 "
                         "targeted verification sample. Implies --recatalogue.")
    ap.add_argument("--snapshot-before", default=None,
                    help="write per-URL (mentions, products) JSON from the "
                         "current DB BEFORE running (baseline for the audit)")
    ap.add_argument("--snapshot-after", default=None,
                    help="write per-URL (mentions, products) JSON AFTER running")
    args = ap.parse_args()

    ensure_mention_tables()

    if args.url_file:
        # A targeted list overrides folder selection; we always want to run
        # exactly these (the whole point is to re-extract them), so force
        # recatalogue semantics regardless of prior complete runs.
        file_urls = load_url_file(args.url_file)
        seen: set[str] = set()
        todo = []
        for u in file_urls:
            key = (u or "").rstrip("/")
            if key and key not in seen:
                seen.add(key)
                todo.append(u)
        corpus_n, skipped = len(todo), 0
        print(f"url-file {args.url_file}: {len(todo)} urls (recatalogue forced)", flush=True)
    else:
        corpus_n, skipped, todo = build_todo(args.filter, include_complete=args.recatalogue)
        mode = "re-catalogue (incl. complete)" if args.recatalogue else "gaps only"
        print(f"corpus {corpus_n} URLs matching '{args.filter}' | "
              f"already complete {skipped} | to run {len(todo)} | mode: {mode}", flush=True)

    if args.limit is not None:
        todo = todo[: max(0, args.limit)]
    total = len(todo)
    if not total:
        print("Nothing to do.", flush=True)
        return 0

    before_snap = None
    if args.snapshot_before:
        before_snap = snapshot_urls(todo)
        _write_snapshot(args.snapshot_before, before_snap)

    sem = asyncio.Semaphore(max(1, args.concurrency))
    counts = {"done": 0, "ok": 0, "fail": 0, "skipped_db": 0}
    t_start = time.monotonic()

    # Circuit breaker: the ONLY VPN-dependent step is the final DB persist. When
    # the tunnel drops mid-batch, every remaining URL would still run the full
    # ~60-90s extraction (S3 + scrapy classifier + mention LLM — all VPN-free)
    # and only THEN crash at commit, burning OpenAI spend on runs that can't be
    # saved. Once tripped, we stop starting new extractions: bounded waste is
    # just the ~concurrency already in flight. Reconnect the VPN and rerun the
    # SAME command — resumability skips everything already persisted.
    db_down = asyncio.Event()

    async def one(url: str) -> None:
        async with sem:
            if db_down.is_set():
                counts["skipped_db"] += 1
                return
            # Cheap SELECT 1 before spending an LLM call: if the VPN is already
            # down, don't pay for extraction we can't persist.
            if not await asyncio.to_thread(_db_ok):
                if not db_down.is_set():
                    db_down.set()
                    print("\n!! DB unreachable (VPN likely dropped) — pausing: no "
                          "new extractions will start. Reconnect the VPN and rerun "
                          "the SAME command to resume.\n", flush=True)
                counts["skipped_db"] += 1
                return
            t0 = time.monotonic()
            try:
                res = await extract_and_persist(url)
                status = res.get("status") or "failed"
                extra = f"mentions={res.get('mention_count')}  {res.get('source') or '-'}"
                err = res.get("error")
            except OperationalError as e:  # noqa: BLE001
                # A commit-time DB failure IS the VPN drop signature — trip the
                # breaker so the rest of the batch skips instead of burning LLM.
                if not db_down.is_set():
                    db_down.set()
                    print("\n!! DB persist failed (VPN likely dropped) — pausing: no "
                          "new extractions will start. Reconnect the VPN and rerun "
                          "the SAME command to resume.\n", flush=True)
                status, extra, err = "db-down", "-", str(e)[:200]
            except Exception as e:  # noqa: BLE001
                status, extra, err = "crashed", "-", str(e)[:200]
            counts["done"] += 1
            counts["ok" if status == "complete" else "fail"] += 1
            secs = time.monotonic() - t0
            line = (f"[{counts['done']:>5}/{total} ok={counts['ok']} fail={counts['fail']}] "
                    f"{status:<9} {extra}  {secs:5.1f}s  {url}")
            if err:
                line += f"  ERR={err}"
            print(line, flush=True)

    await asyncio.gather(*(one(u) for u in todo))

    mins = (time.monotonic() - t_start) / 60
    print(f"\nDONE in {mins:.1f} min: {counts['ok']}/{total} complete, "
          f"{counts['fail']} failed.", flush=True)
    if db_down.is_set():
        print(f"PAUSED: DB was unreachable — {counts['skipped_db']} URLs skipped "
              "without running. Reconnect the VPN and rerun the SAME command to "
              "resume (already-persisted URLs are skipped automatically).", flush=True)
    elif counts["fail"]:
        print("Rerun the same command to retry failures.", flush=True)

    regressed = 0
    if args.snapshot_after:
        after_snap = snapshot_urls(todo)
        _write_snapshot(args.snapshot_after, after_snap)
        if before_snap is not None:
            print("\n── only-gains audit (before vs after) ──", flush=True)
            regressed = audit_only_gains(before_snap, after_snap)

    # Non-zero exit on any failure, only-gains violation, OR a tripped DB
    # breaker, so a wrapping script/CI treats an incomplete/mention-losing batch
    # as a hard failure (and a resume is clearly still owed).
    ok = counts["fail"] == 0 and regressed == 0 and not db_down.is_set()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
