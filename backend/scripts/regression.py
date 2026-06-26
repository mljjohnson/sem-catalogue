#!/usr/bin/env python3
"""CLI for the extraction regression harness.

Examples:
    # Freeze an approved run as a golden fixture
    python scripts/regression.py capture 1234
    python scripts/regression.py capture 1234 --section credit-cards --notes "FPO edge case"

    # List fixtures (optionally one section)
    python scripts/regression.py list
    python scripts/regression.py list --section health

    # Replay + score (needs OPENAI_API_KEY; HTML is read offline from fixtures)
    python scripts/regression.py run                 # everything
    python scripts/regression.py run --section banking
    python scripts/regression.py run --model gpt-5.4 --json out.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.ai.regression import (  # noqa: E402
    capture_from_run,
    list_fixtures,
    run_all,
    run_section,
)


def _cmd_capture(args: argparse.Namespace) -> None:
    meta = capture_from_run(
        args.run_id,
        section=args.section,
        approved_by=args.approved_by,
        notes=args.notes,
        require_approved=not args.allow_unapproved,
    )
    print(f"Captured fixture: section={meta['section']} case_id={meta['case_id']}")
    print(f"  url={meta['url']}")
    print(f"  page_type={meta['page_type']} vertical={meta['vertical']} region={meta['region']}")
    print(f"  golden cards={len(meta['expected_cards'])}")


def _cmd_list(args: argparse.Namespace) -> None:
    fixtures = list_fixtures(args.section)
    if not fixtures:
        print("No fixtures found.")
        return
    by_section: dict[str, int] = {}
    for fx in fixtures:
        by_section[fx["section"]] = by_section.get(fx["section"], 0) + 1
    print(f"{len(fixtures)} fixtures across {len(by_section)} sections:")
    for sec, n in sorted(by_section.items()):
        print(f"  {sec:20s} {n} cases")
    if args.verbose:
        print()
        for fx in fixtures:
            print(f"  [{fx['section']}] {fx['case_id']}  "
                  f"({len(fx.get('expected_cards', []))} cards)  run={fx.get('source_run_id')}")


def _cmd_run(args: argparse.Namespace) -> None:
    rollup = run_section(args.section, model=args.model) if args.section else run_all(model=args.model)
    print(f"\nOverall mean score: {rollup['overall_mean_score']}  ({rollup['n_cases']} cases)")
    print("-" * 60)
    for sec, row in sorted(rollup["sections"].items()):
        print(f"  {sec:20s} mean={row['mean_score']:.3f}  min={row['min_score']:.3f}  n={row['n_cases']}")
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump(rollup, fh, indent=2, ensure_ascii=False)
        print(f"\nFull results written to {args.json}")


def main() -> None:
    p = argparse.ArgumentParser(description="Extraction regression harness")
    sub = p.add_subparsers(dest="cmd", required=True)

    pc = sub.add_parser("capture", help="Freeze an approved run as a golden fixture")
    pc.add_argument("run_id", type=int)
    pc.add_argument("--section", default=None, help="Override the auto-detected section")
    pc.add_argument("--approved-by", default=None)
    pc.add_argument("--notes", default=None)
    pc.add_argument("--allow-unapproved", action="store_true",
                    help="Capture even if the run isn't human-approved")
    pc.set_defaults(func=_cmd_capture)

    pl = sub.add_parser("list", help="List fixtures")
    pl.add_argument("--section", default=None)
    pl.add_argument("-v", "--verbose", action="store_true")
    pl.set_defaults(func=_cmd_list)

    pr = sub.add_parser("run", help="Replay + score fixtures")
    pr.add_argument("--section", default=None, help="Only this section (default: all)")
    pr.add_argument("--model", default=None, help="OpenAI model override")
    pr.add_argument("--json", default=None, help="Write full results to this path")
    pr.set_defaults(func=_cmd_run)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
