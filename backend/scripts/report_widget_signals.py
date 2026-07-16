"""Read-only report: widget_signal coverage & distribution across the
LATEST beta run per URL. No DB writes, no network beyond the DB.

Answers: how much component-template specificity do we already hold in the
stored cards, without any re-cataloguing?

Usage (from backend/):
    ../.venv/bin/python scripts/report_widget_signals.py
    ../.venv/bin/python scripts/report_widget_signals.py --top 60
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import sqlalchemy as sa  # noqa: E402

from app.models.db import get_session  # noqa: E402
from app.models.tables import ContentBetaRun  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--top", type=int, default=40, help="top N signals to print")
    ap.add_argument(
        "--pairs-csv",
        default=None,
        help="write every unique (card_type, widget_signal) pair to this CSV "
        "with card/page counts and an example URL",
    )
    args = ap.parse_args()

    with get_session() as session:
        # Latest run id per URL, then pull only (id, url, cards) for those.
        latest = (
            sa.select(
                ContentBetaRun.url,
                sa.func.max(ContentBetaRun.id).label("mid"),
            ).group_by(ContentBetaRun.url)
        ).subquery()
        q = sa.select(ContentBetaRun.id, ContentBetaRun.url, ContentBetaRun.cards).join(
            latest, ContentBetaRun.id == latest.c.mid
        )
        rows = session.execute(q).all()

    total_runs = len(rows)
    total_cards = 0
    missing_key = 0  # card predates widget_signal entirely
    empty_signal = 0  # key present but ""
    sig_counts: Counter[str] = Counter()
    sig_pages: defaultdict[str, set] = defaultdict(set)
    by_card_type: defaultdict[str, Counter] = defaultdict(Counter)
    pair_counts: Counter[tuple[str, str]] = Counter()
    pair_pages: defaultdict[tuple[str, str], set] = defaultdict(set)
    pair_example: dict[tuple[str, str], str] = {}

    for run_id, url, cards in rows:
        if isinstance(cards, str):
            try:
                cards = json.loads(cards)
            except Exception:
                continue
        for c in cards or []:
            if not isinstance(c, dict):
                continue
            total_cards += 1
            ct = c.get("card_type") or "?"
            if "widget_signal" not in c:
                missing_key += 1
                sig = "<no key (old run)>"
            else:
                sig = (c.get("widget_signal") or "").strip()
                if not sig:
                    empty_signal += 1
                    sig = "<empty>"
            by_card_type[ct][sig] += 1
            pair = (ct, sig)
            pair_counts[pair] += 1
            pair_pages[pair].add(url)
            pair_example.setdefault(pair, url)
            if not sig.startswith("<"):
                sig_counts[sig] += 1
                sig_pages[sig].add(url)

    print(f"latest runs (pages):        {total_runs}")
    print(f"cards in latest runs:       {total_cards}")
    with_sig = total_cards - missing_key - empty_signal
    pct = (100 * with_sig / total_cards) if total_cards else 0
    print(f"cards WITH widget_signal:   {with_sig} ({pct:.1f}%)")
    print(f"cards, key absent (old):    {missing_key}")
    print(f"cards, empty signal:        {empty_signal}")
    print(f"distinct signals:           {len(sig_counts)}")

    print(f"\n=== TOP {args.top} SIGNALS (cards / pages) ===")
    for sig, n in sig_counts.most_common(args.top):
        print(f"  {n:6d} cards  {len(sig_pages[sig]):5d} pages   {sig}")

    print("\n=== SIGNALS PER card_type (top 8 each) ===")
    for ct in sorted(by_card_type):
        print(f"\n  {ct}:")
        for sig, n in by_card_type[ct].most_common(8):
            print(f"    {n:6d}  {sig}")

    if args.pairs_csv:
        out = Path(args.pairs_csv)
        out.parent.mkdir(parents=True, exist_ok=True)
        with open(out, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["card_type", "widget_signal", "cards", "pages", "example_url"])
            for (ct, sig), n in sorted(
                pair_counts.items(), key=lambda kv: (kv[0][0], -kv[1])
            ):
                w.writerow([ct, sig, n, len(pair_pages[(ct, sig)]), pair_example[(ct, sig)]])
        print(f"\n{len(pair_counts)} unique (card_type, widget_signal) pairs -> {out}")


if __name__ == "__main__":
    main()
