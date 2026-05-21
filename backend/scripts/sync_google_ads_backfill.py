"""
CLI to backfill / refresh Google Ads landing_page_view traffic into
page_ads_traffic, then regenerate page_publish_status.

Examples:
    # Initial backfill from 2025-09-01 → today
    cd backend && ../.venv/bin/python -m scripts.sync_google_ads_backfill --start 2025-09-01

    # Re-sync just the last 3 days (daily cron pattern)
    cd backend && ../.venv/bin/python -m scripts.sync_google_ads_backfill --days 3

    # Test against one CID only
    cd backend && ../.venv/bin/python -m scripts.sync_google_ads_backfill --start 2026-05-01 --customer-id 4269915733

    # Skip the API sync, just rebuild the derived status table
    cd backend && ../.venv/bin/python -m scripts.sync_google_ads_backfill --status-only
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.services.google_ads_sync import (  # noqa: E402
    DEFAULT_BACKFILL_START,
    recompute_publish_status,
    sync_all,
)


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=lambda s: date.fromisoformat(s), default=None)
    p.add_argument("--end", type=lambda s: date.fromisoformat(s), default=None)
    p.add_argument("--days", type=int, default=None,
                   help="Sync the last N days (overrides --start/--end)")
    p.add_argument("--customer-id", action="append", default=None,
                   help="Limit to specific CID(s). May be repeated.")
    p.add_argument("--all-leaf-accounts", action="store_true",
                   help="Include leaves with has_campaigns=False (slow, mostly empty)")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--status-only", action="store_true",
                   help="Skip the API sync; only recompute page_publish_status.")
    p.add_argument("--log-level", default="INFO")
    args = p.parse_args()

    # force=True overrides any handlers added by imported libraries
    # (the Google Ads SDK adds its own root handler on import, which would
    # otherwise make this call a no-op and silently drop our INFO logs).
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s %(levelname)s %(message)s",
        force=True,
    )
    # The SDK's gRPC interceptor floods logs with "Request made: ..." lines
    # on every API call (especially loud during failures-with-retry). Mute it.
    logging.getLogger("google.ads.googleads.client").setLevel(logging.ERROR)
    log = logging.getLogger("ads_backfill")
    # Belt and braces — also print to stdout so progress is visible even if
    # something further mangles the logging config.
    print(f"[ads_backfill] starting, log_level={args.log_level}", flush=True)

    if not args.status_only:
        if args.days is not None:
            end = date.today()
            start = end - timedelta(days=args.days - 1)
        else:
            start = args.start or DEFAULT_BACKFILL_START
            end = args.end or date.today()
        log.info("Sync range: %s → %s", start, end)
        print(f"[ads_backfill] sync range: {start} → {end}", flush=True)
        if args.customer_id:
            print(f"[ads_backfill] limited to CIDs: {args.customer_id}", flush=True)

        results = sync_all(
            start=start,
            end=end,
            customer_ids=args.customer_id,
            only_with_campaigns=not args.all_leaf_accounts,
            max_workers=args.workers,
        )

        total_fetched = sum(r.rows_fetched for r in results)
        total_written = sum(r.rows_written for r in results)
        errors = [r for r in results if r.error]
        log.info(
            "Sync done. accounts=%d fetched=%d written=%d errors=%d",
            len(results), total_fetched, total_written, len(errors),
        )
        print(
            f"[ads_backfill] sync done. accounts={len(results)} "
            f"fetched={total_fetched} written={total_written} errors={len(errors)}",
            flush=True,
        )
        if errors:
            log.warning("First 10 errors:")
            for r in errors[:10]:
                log.warning("  %s (%s) — %s", r.name, r.customer_id, r.error)

    log.info("Recomputing page_publish_status ...")
    print("[ads_backfill] recomputing page_publish_status ...", flush=True)
    n = recompute_publish_status()
    log.info("page_publish_status upserted rows: %d", n)
    print(f"[ads_backfill] page_publish_status upserted rows: {n}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
