#!/usr/bin/env python3
"""
Version 4.0.1

Master orchestrator for daily tasks — phased SEM / Content / Brand Coverage.

See ``backend/docs/daily_tasks_restructure.md`` for the design.

Phases
------
A0  Product Catalogue refresh (prodcat_lookup + products)
A1  Airtable sync (SEM) → pages_sem_inventory
A2  Airtable sync (Content) → content_pages
A3  Crawler + Partner Hubs update check (SEM mark + Content enqueue)
A4  ONE BigQuery sessions pull (all paths) → SEM + Content matchers
A5  check=b sessions (SEM, reuses cache)
A6  Low sessions (SEM, DB-only)
A7  Google Ads traffic sync → page_ads_traffic / page_publish_status
A8  Ads landing pages → SEM inventory (uncatalogued rows)
B1  SEM LLM cataloguing (process_uncatalogued)
C1  Content deterministic cataloguing (content_beta_runs)
C0  (ONE-TIME) 14d crawler/PH catch-up → catalogued=0 + enqueue (remove after prod)
C2  Brand refresh (brand==product normalisation)

**DB kill switch:** ``daily_tasks_control`` id=1, ``stop_requested=1``.
Checked on every ORM commit, on a background poll every 5 minutes
(``DAILY_TASKS_KILL_POLL_SECONDS``), and between long-running steps.

  python scripts/daily_tasks/run_daily_tasks.py
  python scripts/daily_tasks/run_daily_tasks.py --skip-ads --skip-prodcat
  python scripts/daily_tasks/run_daily_tasks.py --no-content-catalogue
  python scripts/daily_tasks/run_daily_tasks.py --skip-preflight
"""
from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import logging
import os
import sys
from datetime import date, datetime, timedelta
from typing import Any, Dict, Optional

backend_dir = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.abspath(backend_dir))

# Load MYSQL_* etc. from Secrets Manager (backend/.env wiring) before any Settings().
from app.core.secrets_loader import bootstrap_secrets  # noqa: E402

bootstrap_secrets()

from app.services.task_logger import log_task_execution
from app.services.daily_tasks_control import ensure_daily_tasks_control_row
from app.services.daily_tasks_killswitch import (
    DailyTasksKilled,
    daily_tasks_kill_context,
    install_daily_tasks_kill_listener,
    kill_poll_interval_seconds,
    note_if_stop_requested,
    raise_if_daily_tasks_killed,
)

from scripts.daily_tasks.scheduled_airtable_sync_optimized import sync_airtable_data
from scripts.daily_tasks.check_updated_urls import check_updated_urls
from scripts.database.sync_sessions_from_bigquery import sync_sessions
from scripts.database.sync_content_sessions_from_bigquery import sync_content_sessions
from scripts.check_and_sync_check_b_sessions import check_and_sync_check_b_sessions
from scripts.daily_tasks.check_low_sessions_db import check_and_update_low_sessions_db
from app.tools.process_uncatalogued import process_uncatalogued

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config (edit here; no env vars required for scheduled runs)
# ---------------------------------------------------------------------------
CATALOGUER_CONCURRENCY = 10
CONTENT_CATALOGUE_CONCURRENCY = 10
CONTENT_CATALOGUE_MAX_URLS = 10000
ADS_TRAFFIC_DAYS = 3  # A7 overlap window (--days 3)
ADS_INVENTORY_DAYS = 30  # A8 look-back for missing landing pages
BRAND_REFRESH_SINCE_HOURS = 48

# ONE-TIME (remove after one successful prod daily run):
# 14-day crawler/PH catch-up → catalogued=0 + source=crawler enqueue, then C1 drains.
# Override off: ONE_TIME_CONTENT_14D_CATCHUP=0  or  --skip-one-time-14d-catchup
_ONE_TIME_14D_ENV = (os.getenv("ONE_TIME_CONTENT_14D_CATCHUP") or "1").strip().lower()
RUN_ONE_TIME_CONTENT_14D_CATCHUP = _ONE_TIME_14D_ENV not in ("0", "false", "no", "off")
ONE_TIME_CONTENT_14D_CATCHUP_DAYS = int(os.getenv("ONE_TIME_CONTENT_14D_CATCHUP_DAYS") or "14")
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Daily tasks orchestrator (phased SEM + Content + Brand Coverage)"
    )
    p.add_argument(
        "--skip-preflight",
        action="store_true",
        help="Skip connector preflight gate (not recommended).",
    )
    p.add_argument(
        "--skip-prodcat",
        action="store_true",
        help="Skip A0 Product Catalogue refresh.",
    )
    p.add_argument(
        "--skip-ads",
        action="store_true",
        help="Skip A7 Google Ads traffic sync and A8 ads→inventory.",
    )
    p.add_argument(
        "--no-content-catalogue",
        action="store_true",
        help="Skip Phase C (deterministic content catalogue + brand refresh).",
    )
    p.add_argument(
        "--skip-one-time-14d-catchup",
        action="store_true",
        help="Skip the one-time 14d content catch-up step (temporary; remove after prod run).",
    )
    p.add_argument(
        "--skip-content-airtable",
        action="store_true",
        help="Skip A2 Content Airtable sync.",
    )
    p.add_argument(
        "--skip-bq",
        action="store_true",
        help="Skip A4–A6 BigQuery / sessions tasks (also skipped outside prod by default).",
    )
    p.add_argument(
        "--content-catalogue-max",
        type=int,
        default=None,
        metavar="N",
        help="Optional cap on content URLs for C1 (default: hardcoded CONTENT_CATALOGUE_MAX_URLS).",
    )
    p.add_argument(
        "--content-catalogue-concurrency",
        type=int,
        default=None,
        help=f"C1 concurrency (default: {CONTENT_CATALOGUE_CONCURRENCY}).",
    )
    p.add_argument(
        "--sem-concurrency",
        type=int,
        default=None,
        help=f"B1 SEM cataloguer concurrency (default: {CATALOGUER_CONCURRENCY}).",
    )
    p.add_argument(
        "--brand-refresh-dry-run",
        action="store_true",
        help="Run C2 brand refresh without writing (apply=False).",
    )
    # Legacy flags kept so old CLI / task defs don't crash
    p.add_argument("--content-catalogue-batch", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--content-catalogue-file", type=str, default=None, help=argparse.SUPPRESS)
    p.add_argument("--content-catalogue-only-uncatalogued", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--content-catalogue-all", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--content-catalogue-reextract", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--content-catalogue-generate-queue", action="store_true", help=argparse.SUPPRESS)
    return p.parse_args()


def _mute_google_ads_sdk_logging() -> None:
    """Google Ads SDK adds noisy root/gRPC handlers on import — mute them."""
    logging.getLogger("google.ads.googleads.client").setLevel(logging.ERROR)
    logging.getLogger("google.ads.googleads").setLevel(logging.ERROR)


def _run_step(name: str, all_stats: Dict[str, Any], task_log, fn):
    """Run a sync step; re-check kill every poll interval while it runs."""
    try:
        raise_if_daily_tasks_killed()
        interval = kill_poll_interval_seconds()
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        fut = pool.submit(fn)
        try:
            while True:
                try:
                    stats = fut.result(timeout=interval)
                    break
                except concurrent.futures.TimeoutError:
                    raise_if_daily_tasks_killed()
        except DailyTasksKilled:
            # Do not wait for in-flight ScrapingBee/LLM/BQ — process exit kills the worker.
            pool.shutdown(wait=False, cancel_futures=True)
            raise
        else:
            pool.shutdown(wait=True)
        all_stats[name] = stats
        task_log.update_stats({name: stats})
        return stats
    except DailyTasksKilled:
        raise
    except Exception as e:
        logger.error("❌ %s failed: %s", name, e, exc_info=True)
        all_stats[name] = {"error": str(e)}
        task_log.update_stats({name: all_stats[name]})
        return all_stats[name]


async def _run_step_async(name: str, all_stats: Dict[str, Any], task_log, coro):
    """Await an async step; re-check kill every poll interval while it runs."""
    task = asyncio.ensure_future(coro)
    try:
        raise_if_daily_tasks_killed()
        interval = kill_poll_interval_seconds()
        while True:
            done, _pending = await asyncio.wait({task}, timeout=interval)
            if task in done:
                stats = task.result()
                break
            raise_if_daily_tasks_killed()
        all_stats[name] = stats
        task_log.update_stats({name: stats})
        return stats
    except DailyTasksKilled:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):  # noqa: BLE001
            pass
        raise
    except Exception as e:
        if not task.done():
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        logger.error("❌ %s failed: %s", name, e, exc_info=True)
        all_stats[name] = {"error": str(e)}
        task_log.update_stats({name: all_stats[name]})
        return all_stats[name]


def _phase_banner(title: str) -> None:
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


async def main(args: Optional[argparse.Namespace] = None) -> Dict[str, Any]:
    if args is None:
        args = parse_args()

    print("=" * 80)
    print("STARTING DAILY TASKS v4.0.1 (phased SEM / Content / Brand Coverage)")
    print("=" * 80)

    runtime_env = (
        os.getenv("ENVIRONMENT")
        or os.getenv("environment")
        or os.getenv("ENV")
        or ""
    ).strip().lower()
    run_bq_session_tasks = (
        runtime_env in ("prod", "production") and not args.skip_bq
    )
    logger.info(
        "Daily tasks environment=%r | run_bq_session_tasks=%s",
        runtime_env or "(unset)",
        run_bq_session_tasks,
    )

    ensure_daily_tasks_control_row()
    all_stats: Dict[str, Any] = {"version": "4.0.1"}

    # ------------------------------------------------------------------
    # Preflight gate — abort before any phase if a critical connector fails.
    # Page Groups Airtable is non-blocking (table deprecated / 403 OK to ignore).
    # ------------------------------------------------------------------
    if not args.skip_preflight:
        from scripts.daily_tasks.preflight_connectors import run_preflight

        _phase_banner("PREFLIGHT: EXTERNAL CONNECTORS")
        # Align skips with what this run will actually execute
        pre = run_preflight(
            skip_bq=not run_bq_session_tasks,
            skip_ads=args.skip_ads,
            skip_prodcat=args.skip_prodcat,
            skip_content_airtable=args.skip_content_airtable,
        )
        all_stats["preflight"] = {
            "ok": pre["ok"],
            "counts": pre["counts"],
            "blocking": pre["blocking"],
            # Full per-connector detail for the daily-tasks UI
            "results": pre.get("results", []),
        }
        if not pre["ok"]:
            logger.error(
                "Preflight failed — aborting daily tasks. Blocking: %s",
                [b.get("name") for b in pre["blocking"]],
            )
            print("\n" + "=" * 80)
            print("DAILY TASKS ABORTED — preflight gate failed")
            print("=" * 80)
            for b in pre["blocking"]:
                print(f"  - {b['name']}: {b['detail']}")
            print("Fix the connector(s) above, or pass --skip-preflight to override.")
            print("=" * 80)
            # Still record a short task_log so the dashboard sees the abort
            with log_task_execution("daily_tasks_orchestrator") as task_log:
                task_log.update_stats({"preflight": all_stats["preflight"]})
                task_log.update_stats({"aborted": True, "abort_reason": "preflight"})
            return {
                "success": False,
                "timestamp": datetime.utcnow().isoformat(),
                "stats": all_stats,
                "aborted": True,
                "abort_reason": "preflight",
            }
    else:
        all_stats["preflight"] = {"skipped": True, "reason": "--skip-preflight"}

    def _abort_return() -> Dict[str, Any]:
        return {
            "success": True,
            "timestamp": datetime.utcnow().isoformat(),
            "stats": all_stats,
            "aborted": True,
        }

    def _on_kill_print() -> None:
        print(
            "Daily tasks stop (MySQL: daily_tasks_control id=1, stop_requested=1) — "
            "in-flight work rolled back; run ending."
        )

    def _killed() -> bool:
        # Phase boundaries: latch, poller event, or live DB peek (not only prior commit).
        return note_if_stop_requested(all_stats)

    install_daily_tasks_kill_listener()
    try:
        with daily_tasks_kill_context(all_stats):
            with log_task_execution("daily_tasks_orchestrator") as task_log:
                if "preflight" in all_stats:
                    task_log.update_stats({"preflight": all_stats["preflight"]})

                # ============================================================
                # PHASE A (REF) — Product Catalogue
                # ============================================================
                if not args.skip_prodcat:
                    _phase_banner("A0: PRODUCT CATALOGUE REFRESH")
                    def _a0():
                        from scripts.refresh_prodcat import run_prodcat_refresh
                        return run_prodcat_refresh(affiliate=True, workers=8)
                    _run_step("prodcat_refresh", all_stats, task_log, _a0)
                else:
                    all_stats["prodcat_refresh"] = {"skipped": True, "reason": "--skip-prodcat"}
                    task_log.update_stats({"prodcat_refresh": all_stats["prodcat_refresh"]})

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                # ============================================================
                # PHASE A — Shared discovery
                # ============================================================
                _phase_banner("A1: AIRTABLE SYNC (SEM)")
                _run_step("airtable", all_stats, task_log, sync_airtable_data)

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                if not args.skip_content_airtable:
                    _phase_banner("A2: AIRTABLE SYNC (CONTENT)")
                    def _a2():
                        from app.api.routes_content import _run_content_airtable_sync
                        return _run_content_airtable_sync(fix=True, force_refetch=False)
                    _run_step("content_airtable", all_stats, task_log, _a2)
                else:
                    all_stats["content_airtable"] = {
                        "skipped": True,
                        "reason": "--skip-content-airtable",
                    }
                    task_log.update_stats({"content_airtable": all_stats["content_airtable"]})

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                _phase_banner("A3: CRAWLER + PARTNER HUBS (SEM + CONTENT)")
                _run_step(
                    "crawler",
                    all_stats,
                    task_log,
                    lambda: check_updated_urls(days=1),
                )
                # Keep legacy key for metrics/daily dashboard
                if "crawler" in all_stats and isinstance(all_stats["crawler"], dict):
                    task_log.update_stats({"updates_check": all_stats["crawler"]})

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                # ============================================================
                # A4–A6 — Sessions (one BQ pull when possible)
                # ============================================================
                if run_bq_session_tasks:
                    _phase_banner("A4: BIGQUERY SESSIONS (ONE PULL → SEM + CONTENT)")
                    try:
                        from scripts.daily_tasks.shared_bq_sessions import (
                            fetch_all_path_sessions_df,
                        )

                        df, _svc = fetch_all_path_sessions_df(use_cache=False)
                        all_stats["bq_sessions_pull"] = {
                            "rows": int(len(df)) if df is not None else 0,
                            "listicle_only": False,
                        }
                        task_log.update_stats({"bq_sessions_pull": all_stats["bq_sessions_pull"]})

                        sessions_stats = sync_sessions(use_cache=False, df=df)
                        all_stats["sessions_sync"] = sessions_stats
                        task_log.update_stats({"sessions_sync": sessions_stats})
                        print(f"SEM sessions sync: {sessions_stats}")

                        content_sessions_stats = sync_content_sessions(
                            use_cache=False, df=df
                        )
                        all_stats["content_sessions_sync"] = content_sessions_stats
                        task_log.update_stats(
                            {"content_sessions_sync": content_sessions_stats}
                        )
                        print(f"Content sessions sync: {content_sessions_stats}")
                    except DailyTasksKilled:
                        raise
                    except Exception as e:
                        logger.error("❌ A4 shared BQ sessions failed: %s", e, exc_info=True)
                        err = {"error": str(e)}
                        all_stats["bq_sessions_pull"] = err
                        all_stats["sessions_sync"] = err
                        all_stats["content_sessions_sync"] = err
                        task_log.update_stats(
                            {
                                "bq_sessions_pull": err,
                                "sessions_sync": err,
                                "content_sessions_sync": err,
                            }
                        )

                    if _killed():
                        _on_kill_print()
                        task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                        raise DailyTasksKilled(
                            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                        )

                    _phase_banner("A5: CHECK=B SESSIONS SYNC")
                    _run_step(
                        "check_b_sync",
                        all_stats,
                        task_log,
                        lambda: check_and_sync_check_b_sessions(
                            use_cache=True, dry_run=False
                        ),
                    )

                    if _killed():
                        _on_kill_print()
                        task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                        raise DailyTasksKilled(
                            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                        )

                    _phase_banner("A6: LOW SESSIONS CHECK (DB)")
                    _run_step(
                        "low_sessions",
                        all_stats,
                        task_log,
                        lambda: check_and_update_low_sessions_db(threshold=60),
                    )
                else:
                    skip_reason = (
                        f"skipped (--skip-bq or outside prod; ENV={runtime_env or 'unset'})"
                    )
                    _phase_banner("A4–A6: BQ SESSION TASKS SKIPPED")
                    print(f"Reason: {skip_reason}")
                    for key in (
                        "bq_sessions_pull",
                        "sessions_sync",
                        "content_sessions_sync",
                        "check_b_sync",
                        "low_sessions",
                    ):
                        all_stats[key] = {"skipped": True, "reason": skip_reason}
                    task_log.update_stats(
                        {k: all_stats[k] for k in (
                            "bq_sessions_pull",
                            "sessions_sync",
                            "content_sessions_sync",
                            "check_b_sync",
                            "low_sessions",
                        )}
                    )

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                # ============================================================
                # PHASE A (SEM) — Google Ads discovery
                # ============================================================
                if not args.skip_ads:
                    _phase_banner("A7: GOOGLE ADS TRAFFIC SYNC")
                    def _a7():
                        _mute_google_ads_sdk_logging()
                        from app.services.google_ads_sync import (
                            sync_all,
                            recompute_publish_status,
                        )

                        end = date.today()
                        start = end - timedelta(days=ADS_TRAFFIC_DAYS - 1)
                        per_account = sync_all(start=start, end=end)
                        n_status = recompute_publish_status()
                        ok = [s for s in per_account if not s.error]
                        err = [s for s in per_account if s.error]
                        return {
                            "start": start.isoformat(),
                            "end": end.isoformat(),
                            "accounts_ok": len(ok),
                            "accounts_error": len(err),
                            "rows_fetched": sum(s.rows_fetched for s in per_account),
                            "rows_written": sum(s.rows_written for s in per_account),
                            "page_publish_status_rows": n_status,
                            "errors": [
                                {"customer_id": s.customer_id, "error": s.error}
                                for s in err[:20]
                            ],
                        }

                    _run_step("google_ads_sync", all_stats, task_log, _a7)

                    if _killed():
                        _on_kill_print()
                        task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                        raise DailyTasksKilled(
                            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                        )

                    _phase_banner("A8: ADS PAGES → SEM INVENTORY")
                    def _a8():
                        from scripts.daily_tasks.sync_ads_pages_to_inventory import (
                            find_missing_ads_pages,
                            insert_missing_pages,
                        )

                        # SEM inventory only — publisher landing pages missing from
                        # pages_sem_inventory. Inserted as catalogued=0 so B1 picks them up.
                        missing = find_missing_ads_pages(
                            ADS_INVENTORY_DAYS, include_external=False
                        )
                        page_ids = insert_missing_pages(missing, dry_run=False)
                        urls_marked = [
                            {
                                "url": m["url_normalized"],
                                "page_id": pid,
                                "total_clicks": m.get("total_clicks", 0),
                                "marked_for_catalogue": True,
                            }
                            for m, pid in zip(missing, page_ids)
                        ]
                        return {
                            "scope": "SEM inventory only",
                            "days": ADS_INVENTORY_DAYS,
                            "missing_found": len(missing),
                            "missing_urls": [m["url_normalized"] for m in missing],
                            "inserted": len(page_ids),
                            "marked_for_catalogue": len(page_ids),
                            "urls_marked_for_catalogue": urls_marked,
                            "note": (
                                "Missing Ads LPs inserted into pages_sem_inventory "
                                "as uncatalogued (catalogued=0) for the SEM cataloguer"
                            ),
                            "page_ids_sample": page_ids[:20],
                        }

                    _run_step("ads_inventory_sync", all_stats, task_log, _a8)
                else:
                    skip = {"skipped": True, "reason": "--skip-ads"}
                    all_stats["google_ads_sync"] = skip
                    all_stats["ads_inventory_sync"] = skip
                    task_log.update_stats(
                        {
                            "google_ads_sync": skip,
                            "ads_inventory_sync": skip,
                        }
                    )

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                # ============================================================
                # PHASE B — SEM cataloguing
                # ============================================================
                _phase_banner("B1: SEM LLM CATALOGUING")
                sem_conc = int(args.sem_concurrency or CATALOGUER_CONCURRENCY)
                print(f"Using SEM cataloguer concurrency: {sem_conc}")
                await _run_step_async(
                    "cataloguer",
                    all_stats,
                    task_log,
                    process_uncatalogued(
                        count=None,
                        concurrency=sem_conc,
                        enable_logging=True,
                    ),
                )

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                # ============================================================
                # PHASE C — Content cataloguing
                # ============================================================
                if not args.no_content_catalogue:
                    # --- ONE-TIME: remove this block after one successful prod run ---
                    run_14d = (
                        RUN_ONE_TIME_CONTENT_14D_CATCHUP
                        and not args.skip_one_time_14d_catchup
                    )
                    if run_14d:
                        _phase_banner(
                            f"C0 (ONE-TIME): 14D UPDATED → catalogued=0 "
                            f"(days={ONE_TIME_CONTENT_14D_CATCHUP_DAYS})"
                        )

                        def _c0_14d_catchup():
                            from app.services.content_updated_recatalogue import (
                                run_mark_updated_uncatalogued,
                            )

                            return run_mark_updated_uncatalogued(
                                days=ONE_TIME_CONTENT_14D_CATCHUP_DAYS,
                                apply=True,
                                enqueue_crawler=True,
                                sample_limit=20,
                            )

                        _run_step(
                            "content_14d_catchup",
                            all_stats,
                            task_log,
                            _c0_14d_catchup,
                        )
                        if _killed():
                            _on_kill_print()
                            task_log.update_stats(
                                {"aborted": True, "stopped_by": "daily_tasks_control"}
                            )
                            raise DailyTasksKilled(
                                "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                            )
                    else:
                        skip_c0 = {
                            "skipped": True,
                            "reason": (
                                "--skip-one-time-14d-catchup or "
                                "ONE_TIME_CONTENT_14D_CATCHUP=0"
                            ),
                        }
                        all_stats["content_14d_catchup"] = skip_c0
                        task_log.update_stats({"content_14d_catchup": skip_c0})

                    _phase_banner("C1: CONTENT DETERMINISTIC CATALOGUING")
                    c_max = (
                        args.content_catalogue_max
                        if args.content_catalogue_max is not None
                        else CONTENT_CATALOGUE_MAX_URLS
                    )
                    c_conc = int(
                        args.content_catalogue_concurrency
                        or CONTENT_CATALOGUE_CONCURRENCY
                    )
                    print(f"Content max_urls={c_max} concurrency={c_conc}")

                    from scripts.daily_tasks.process_content_deterministic import (
                        process_content_deterministic,
                    )

                    await _run_step_async(
                        "content_catalogue",
                        all_stats,
                        task_log,
                        process_content_deterministic(
                            max_urls=c_max,
                            concurrency=c_conc,
                            include_pending_crawler=True,
                            include_uncatalogued=True,
                        ),
                    )
                    # Alias for older dashboard key if anything still looks for it
                    if "content_catalogue" in all_stats:
                        all_stats["content_catalogue_batch"] = all_stats["content_catalogue"]
                        task_log.update_stats(
                            {"content_catalogue_batch": all_stats["content_catalogue"]}
                        )

                    if _killed():
                        _on_kill_print()
                        task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                        raise DailyTasksKilled(
                            "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                        )

                    _phase_banner("C2: BRAND REFRESH")
                    def _c2():
                        from scripts.database.refresh_brands import run_brand_refresh

                        return run_brand_refresh(
                            since_hours=BRAND_REFRESH_SINCE_HOURS,
                            apply=not args.brand_refresh_dry_run,
                            use_llm=True,
                        )

                    _run_step("brand_refresh", all_stats, task_log, _c2)
                else:
                    skip = {"skipped": True, "reason": "--no-content-catalogue"}
                    all_stats["content_catalogue"] = skip
                    all_stats["content_catalogue_batch"] = skip
                    all_stats["brand_refresh"] = skip
                    task_log.update_stats(
                        {
                            "content_catalogue": skip,
                            "content_catalogue_batch": skip,
                            "brand_refresh": skip,
                        }
                    )

                if _killed():
                    _on_kill_print()
                    task_log.update_stats({"aborted": True, "stopped_by": "daily_tasks_control"})
                    raise DailyTasksKilled(
                        "Daily tasks stopped via daily_tasks_control.stop_requested (id=1)"
                    )

                # Final summary
                print("\n" + "=" * 80)
                print("DAILY TASKS COMPLETED (v4.0.1)")
                print("=" * 80)
                for key in (
                    "preflight",
                    "prodcat_refresh",
                    "airtable",
                    "content_airtable",
                    "crawler",
                    "sessions_sync",
                    "content_sessions_sync",
                    "google_ads_sync",
                    "ads_inventory_sync",
                    "cataloguer",
                    "content_catalogue",
                    "brand_refresh",
                ):
                    if key in all_stats:
                        print(f"  {key}: {all_stats[key]}")
                print("=" * 80)

                return {
                    "success": True,
                    "timestamp": datetime.utcnow().isoformat(),
                    "stats": all_stats,
                    "aborted": False,
                }
    except DailyTasksKilled:
        _on_kill_print()
        if all_stats.get("stopped_by") != "daily_tasks_control":
            all_stats["stopped_by"] = "daily_tasks_control"
        return _abort_return()


if __name__ == "__main__":
    _cli = parse_args()
    _result = asyncio.run(main(_cli))
    if not _result.get("success") or _result.get("abort_reason") == "preflight":
        sys.exit(1)
    sys.exit(0)
