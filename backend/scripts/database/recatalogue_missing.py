#!/usr/bin/env python3
"""Enqueue only the content URLs that did NOT get a definitive run recently.

Context: a full deterministic recatalogue was kicked off on staging, but the
staging task was CPU-starved and only got ~part-way through in many hours. After
bumping the task's resources we want to finish the job WITHOUT re-running the
pages that already completed — just the ones still outstanding.

"Outstanding" here means: a URL in the catalogued universe (any URL that already
has a content_beta_runs row) that has NO row reaching a *definitive* status
within the look-back window. Definitive = complete / no_data / redirected /
unreachable (re-running those yields the same answer). By default 'failed' is
NOT treated as definitive, so transient failures (network/CPU-starvation induced)
get retried. Pass --treat-failed-as-done to also skip failed URLs.

How it enqueues: it reuses the app's own enqueue path
(`_enqueue_catalogue_runs`), which writes 'pending' rows tagged source="queue".
The persistent dispatcher already running inside the staging FastAPI app claims
and drains them at the per-engine concurrency cap. The enqueue path itself skips
URLs that are already pending/running (in flight) and excluded URLs, so this is
idempotent and safe to run repeatedly.

Point your environment at the SAME database the staging app uses (i.e. run it
where the app's DB env resolves to staging RDS). Dry-run by default.

    ../.venv/bin/python scripts/database/recatalogue_missing.py            # counts only
    ../.venv/bin/python scripts/database/recatalogue_missing.py --apply    # enqueue
    ../.venv/bin/python scripts/database/recatalogue_missing.py --hours 24 --engine deterministic --apply
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

# Statuses that mean "we already have a definitive answer for this URL".
# 'failed' is intentionally excluded by default (usually transient) so it retries.
_DEFINITIVE = ("complete", "no_data", "redirected", "unreachable")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24,
                    help="Look-back window; a URL is 'done' if it reached a definitive "
                         "status with run_at within this many hours (default 24).")
    ap.add_argument("--engine", default="deterministic",
                    choices=["deterministic", "llm"])
    ap.add_argument("--treat-failed-as-done", action="store_true",
                    help="Also skip URLs whose recent run ended 'failed' (default: retry them).")
    ap.add_argument("--chunk", type=int, default=500,
                    help="Enqueue INSERT batch size (default 500).")
    ap.add_argument("--limit", type=int, default=0,
                    help="Cap how many outstanding URLs to enqueue (0 = no cap).")
    ap.add_argument("--apply", action="store_true",
                    help="Actually enqueue. Without this, prints counts only.")
    ap.add_argument("--check", action="store_true",
                    help="Coverage report only: is every URL catalogued (ANY outcome, "
                         "incl. failed) within the window? Prints a per-status breakdown "
                         "and the list of URLs with no run in the window. Never enqueues.")
    ap.add_argument("--only-latest-failed", action="store_true",
                    help="Target ONLY URLs whose CURRENT (latest) run ended 'failed'. "
                         "Reports how many were last attempted inside the window vs older; "
                         "with --apply, re-enqueues them. Ignores universe/coverage.")
    args = ap.parse_args()

    import sqlalchemy as sa
    from app.models.db import get_session
    from app.api.routes_content_beta import _enqueue_catalogue_runs

    definitive = list(_DEFINITIVE) + (["failed"] if args.treat_failed_as_done else [])
    cutoff = datetime.utcnow() - timedelta(hours=args.hours)
    in_list = ",".join(f":s{i}" for i in range(len(definitive)))
    status_expr = "JSON_UNQUOTE(JSON_EXTRACT(debug, '$.status'))"

    with get_session() as session:
        dialect = session.bind.dialect.name
        if dialect != "mysql":
            status_expr = "json_extract(debug, '$.status')"

        if args.only_latest_failed:
            # Latest row per URL (highest id = most recent attempt); keep those whose
            # current status is 'failed'. run_at is the attempt time; we never read
            # the `cards` blob.
            rows = session.execute(
                sa.text(
                    f"SELECT x.url AS url, x.run_at AS run_at FROM ("
                    f"  SELECT r.url AS url, r.run_at AS run_at, {status_expr} AS status "
                    f"  FROM content_beta_runs r "
                    f"  JOIN (SELECT url, MAX(id) mx FROM content_beta_runs GROUP BY url) t "
                    f"    ON r.id = t.mx"
                    f") x WHERE x.status = 'failed'"
                )
            ).fetchall()
            latest_failed = [(r[0], r[1]) for r in rows if r[0]]
            in_window = [u for u, ts in latest_failed if ts is not None and ts >= cutoff]
            stale = [u for u, ts in latest_failed if ts is None or ts < cutoff]

            print(f"look-back            : {args.hours}h (cutoff {cutoff.isoformat()}Z)")
            print(f"currently failed     : {len(latest_failed)}")
            print(f"  last tried IN window : {len(in_window)}  (failed despite a recent attempt)")
            print(f"  last tried >window   : {len(stale)}  (NOT redone recently -> should re-run)")
            for u in [u for u, _ in latest_failed][:20]:
                print(f"    {u}")

            if not latest_failed:
                print("\nNo URLs are currently in a failed state. Nothing to do.")
                return
            if not args.apply:
                print("\nDry run. Re-run with --apply to re-enqueue ALL currently-failed URLs "
                      "(a failed page never succeeded, so all are worth retrying).")
                return

            targets = [u for u, _ in latest_failed]
            res = _enqueue_catalogue_runs(args.engine, targets)
            print(f"\nqueued          : {res.get('queued', 0)}")
            print(f"skipped in-flight: {res.get('skipped_in_flight', 0)}  (already pending/running)")
            print(f"skipped excluded : {res.get('skipped_excluded', 0)}")
            print("\nThe staging dispatcher will drain these.")
            return

        # Universe: every URL we've ever catalogued (url column only — never touch
        # the big `cards` blob; reading it over the VPN is what caused prior hangs).
        universe = {
            r[0] for r in session.execute(
                sa.text("SELECT DISTINCT url FROM content_beta_runs")
            ).fetchall() if r[0]
        }

        # Done: URLs with a definitive-status row inside the window. Filtering on
        # `debug` (small JSON) is cheap; we deliberately do NOT read `cards`.
        params = {"cutoff": cutoff}
        params.update({f"s{i}": v for i, v in enumerate(definitive)})
        done = {
            r[0] for r in session.execute(
                sa.text(
                    f"SELECT DISTINCT url FROM content_beta_runs "
                    f"WHERE run_at >= :cutoff AND {status_expr} IN ({in_list})"
                ),
                params,
            ).fetchall() if r[0]
        }

        if args.check:
            # Coverage = URL has ANY run (any outcome, incl. failed/pending) in the
            # window. This answers "was everything re-done in the last N hours?".
            covered_any = {
                r[0] for r in session.execute(
                    sa.text("SELECT DISTINCT url FROM content_beta_runs WHERE run_at >= :cutoff"),
                    {"cutoff": cutoff},
                ).fetchall() if r[0]
            }
            breakdown = session.execute(
                sa.text(
                    f"SELECT {status_expr} AS status, COUNT(DISTINCT url) AS urls "
                    f"FROM content_beta_runs WHERE run_at >= :cutoff GROUP BY status "
                    f"ORDER BY urls DESC"
                ),
                {"cutoff": cutoff},
            ).fetchall()
            # Authoritative: each URL's CURRENT status = its highest-id (most recent)
            # row. A retry inserts a new row, so MAX(id) is the latest attempt. This
            # is the true "state of the catalogue now" — unlike the any-status count
            # above, a URL that failed then succeeded shows only as 'complete'.
            latest = session.execute(
                sa.text(
                    f"SELECT {status_expr} AS status, COUNT(*) AS urls FROM ("
                    f"  SELECT r.url AS url, r.debug AS debug FROM content_beta_runs r "
                    f"  JOIN (SELECT url, MAX(id) mx FROM content_beta_runs GROUP BY url) t "
                    f"    ON r.id = t.mx"
                    f") x GROUP BY status ORDER BY urls DESC"
                )
            ).fetchall()

    if args.check:
        missed = sorted(universe - covered_any)
        pct = (len(covered_any) * 100.0 / len(universe)) if universe else 0.0
        print(f"look-back            : {args.hours}h (cutoff {cutoff.isoformat()}Z)")
        print(f"universe (urls)      : {len(universe)}")
        print(f"catalogued in window : {len(covered_any)}  ({pct:.2f}%)  [any outcome]")
        print(f"NOT run in window    : {len(missed)}")
        print("\nper-status in window (distinct URLs; a retried URL appears twice):")
        for status, urls in breakdown:
            print(f"  {str(status):<14}: {urls}")
        print("\nCURRENT status (each URL's latest run — the authoritative state):")
        for status, urls in latest:
            print(f"  {str(status):<14}: {urls}")
        if not missed:
            print("\nAll URLs have at least one run in the window. Fully recatalogued.")
        else:
            print(f"\n{len(missed)} URL(s) have NO run in the window. Sample:")
            for u in missed[:20]:
                print(f"  {u}")
            print("\nEnqueue these with: recatalogue_missing.py --apply "
                  f"(or --hours {args.hours} to match this window).")
        return

    outstanding = sorted(universe - done)
    print(f"engine              : {args.engine}")
    print(f"look-back           : {args.hours}h (cutoff {cutoff.isoformat()}Z)")
    print(f"failed treated as   : {'done (skipped)' if args.treat_failed_as_done else 'outstanding (retried)'}")
    print(f"universe (urls)     : {len(universe)}")
    print(f"done in window      : {len(done)}")
    print(f"outstanding         : {len(outstanding)}")
    if args.limit and args.limit > 0:
        outstanding = outstanding[: args.limit]
        print(f"capped to           : {len(outstanding)} (--limit {args.limit})")

    if not outstanding:
        print("\nNothing outstanding. All URLs have a definitive run in the window.")
        return

    if not args.apply:
        print("\nDry run. Sample of outstanding URLs:")
        for u in outstanding[:10]:
            print(f"  {u}")
        print("\nRe-run with --apply to enqueue these (the running staging dispatcher will drain them).")
        return

    total_queued = total_excluded = total_in_flight = 0
    for i in range(0, len(outstanding), args.chunk):
        batch = outstanding[i:i + args.chunk]
        res = _enqueue_catalogue_runs(args.engine, batch)
        total_queued += res.get("queued", 0)
        total_excluded += res.get("skipped_excluded", 0)
        total_in_flight += res.get("skipped_in_flight", 0)
        print(f"  enqueued {i + len(batch)}/{len(outstanding)} "
              f"(queued={total_queued} in_flight={total_in_flight} excluded={total_excluded})")

    print(f"\nqueued          : {total_queued}")
    print(f"skipped in-flight: {total_in_flight}  (already pending/running)")
    print(f"skipped excluded : {total_excluded}")
    print("\nThe staging dispatcher will drain these at the per-engine concurrency cap.")


if __name__ == "__main__":
    main()
