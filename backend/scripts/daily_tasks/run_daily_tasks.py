#!/usr/bin/env python3
"""
Version 3.2.0

Master orchestrator for daily tasks v 1.2.0
Runs in sequence:
1. Airtable sync - Check for new URLs in Airtable
2. Crawler + Partner Hubs - Updated URLs from both APIs (deduped), mark for recatalogue
3. Cataloguing - Process all uncatalogued URLs through LLM (SEM / process_uncatalogued)

Task 7 (content catalogue) — see ``CONTENT_CATALOGUE_DEFAULTS`` and ``CATALOGUER_CONCURRENCY`` below
(hardcoded so scheduled runs do not need env vars). Default input: ``content_catalogue_batch.default_content_catalogue_input_path()``
(``scripts/daily_tasks/data/`` — ``Working Finserve URLs - Sheet2`` .xlsx / .xls / .csv).

**CLI (optional overrides):** ``--no-content-catalogue``, ``--content-catalogue-batch``,
``--content-catalogue-file``, ``--content-catalogue-max N``, ``--content-catalogue-concurrency N``,
``--content-catalogue-only-uncatalogued``, ``--content-catalogue-reextract``,
``--content-catalogue-all`` (include URLs already content-catalogued),
``--content-catalogue-generate-queue`` (write ``data/content_queue_uncatalogued.csv`` from Finserve, then batch that;
or set env ``CONTENT_CATALOGUE_GENERATE_QUEUE=1``, or ``CONTENT_CATALOGUE_DEFAULTS['use_generated_queue']=True``).

Manual export only: ``python scripts/daily_tasks/export_uncatalogued_content_urls.py``.

**Task 7 input in Docker/ECS:** bundle a file under ``data/`` or set env ``CONTENT_CATALOGUE_FILE`` to a path
inside the container (or EFS mount). If no file exists, task 7 is skipped with a stats entry (no traceback).

**DB kill switch (same MySQL as the app):** insert/update row ``id=1`` in ``daily_tasks_control``
``SET stop_requested=1`` while the job is running. While the orchestrator is active, every ORM
``commit`` is checked (see ``app/services/daily_tasks_killswitch.py``); the row is cleared when the
run's kill context ends. See ``app/services/daily_tasks_control.py``.

HTML fetch (cataloguing): ScrapingBee. See app/crawler/scrape.py fetch_html.

  python scripts/daily_tasks/run_daily_tasks.py
  python scripts/daily_tasks/run_daily_tasks.py --no-content-catalogue
"""
import argparse
import asyncio
import logging
import os
import sys
from pathlib import Path
from datetime import datetime
from typing import Any, Dict, Optional

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.task_logger import log_task_execution

# Import the individual task scripts
from scripts.daily_tasks.scheduled_airtable_sync_optimized import sync_airtable_data
from scripts.daily_tasks.check_updated_urls import check_updated_urls
from scripts.database.sync_sessions_from_bigquery import sync_sessions  # ENABLED
from scripts.database.sync_content_sessions_from_bigquery import sync_content_sessions  # ENABLED (content_pages, all paths)
from scripts.check_and_sync_check_b_sessions import check_and_sync_check_b_sessions  # ENABLED
from scripts.daily_tasks.check_low_sessions_db import check_and_update_low_sessions_db  # DB-only
from app.tools.process_uncatalogued import process_uncatalogued
from app.services.daily_tasks_control import ensure_daily_tasks_control_row
from app.services.daily_tasks_killswitch import (
    DailyTasksKilled,
    daily_tasks_kill_context,
    install_daily_tasks_kill_listener,
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler()],
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config (edit here; no env vars required for scheduled runs)
# ---------------------------------------------------------------------------
# SEM LLM uncatalogue worker (Task 6)
CATALOGUER_CONCURRENCY = 10

# Task 7: content DB pipeline (content_pages) from spreadsheet; see content_catalogue_batch.py
CONTENT_CATALOGUE_DEFAULTS = {
    "run_by_default": True,
    "max_urls": 500,  # None = no cap after filters; or set e.g. 200 for a per-run limit
    "concurrency": 10,
    "only_uncatalogued": True,  # only rows not yet content_pages.catalogued=1
    # If True: write data/content_queue_uncatalogued.csv (Visit-only) from Finserve, then process that
    # file (same as manual export). Env CONTENT_CATALOGUE_GENERATE_QUEUE=1 also turns this on.
    "use_generated_queue": True,
    # "reextract" is not defaulted here: use --content-catalogue-reextract (skip_if_exists off)
}
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Daily tasks orchestrator (SEM + optional content batch)")
    p.add_argument(
        "--content-catalogue-batch",
        action="store_true",
        help="After SEM cataloguing, run content catalogue from Excel/CSV (content DB only).",
    )
    p.add_argument(
        "--no-content-catalogue",
        action="store_true",
        help="Never run task 7 (content batch); SEM tasks only.",
    )
    p.add_argument(
        "--content-catalogue-file",
        type=str,
        default=None,
        help="Path to .xlsx / .csv. Default: data/Working Finserve… (see content_catalogue_batch).",
    )
    p.add_argument(
        "--content-catalogue-max",
        type=int,
        default=None,
        metavar="N",
        help="At most N URLs (after filters). Default: from CONTENT_CATALOGUE_DEFAULTS['max_urls'].",
    )
    p.add_argument(
        "--content-catalogue-concurrency",
        type=int,
        default=None,
        help="Concurrent content workers. Default: CONTENT_CATALOGUE_DEFAULTS['concurrency'].",
    )
    p.add_argument(
        "--content-catalogue-only-uncatalogued",
        action="store_true",
        help="Only URLs not yet content_pages.catalogued=1. Default: on; see --content-catalogue-all.",
    )
    p.add_argument(
        "--content-catalogue-all",
        action="store_true",
        help="Process every row in the file (overrides only-uncatalogued).",
    )
    p.add_argument(
        "--content-catalogue-reextract",
        action="store_true",
        help="If set, do not skip URLs already catalogued in content DB (still respects file/max filters).",
    )
    p.add_argument(
        "--content-catalogue-generate-queue",
        action="store_true",
        help=(
            "Build data/content_queue_uncatalogued.csv (Visit column only) from the Finserve source, "
            "with URLs not yet content_catalogued, then run task 7 on that file. "
            "Overrides --content-catalogue-only-uncatalogued for the run (list is pre-filtered). "
            "Ignored if --content-catalogue-all."
        ),
    )
    args = p.parse_args()

    d = CONTENT_CATALOGUE_DEFAULTS
    if args.no_content_catalogue:
        args.content_catalogue_batch = False
    else:
        args.content_catalogue_batch = bool(
            args.content_catalogue_batch or d["run_by_default"]
        )

    if args.content_catalogue_max is None:
        args.content_catalogue_max = d["max_urls"]

    if args.content_catalogue_concurrency is None:
        args.content_catalogue_concurrency = int(d["concurrency"])

    if args.content_catalogue_all:
        args.content_catalogue_only_uncatalogued = False
    elif args.content_catalogue_only_uncatalogued:
        args.content_catalogue_only_uncatalogued = True
    else:
        args.content_catalogue_only_uncatalogued = bool(d["only_uncatalogued"])
    if os.environ.get("CONTENT_CATALOGUE_GENERATE_QUEUE", "").strip().lower() in (
        "1",
        "true",
        "yes",
    ):
        args.content_catalogue_generate_queue = True
    if d.get("use_generated_queue") and not args.content_catalogue_all:
        args.content_catalogue_generate_queue = True
    # --content-catalogue-reextract: default False; skip already-catalogued rows unless set
    return args


async def main(args: Optional[argparse.Namespace] = None) -> Dict[str, Any]:
    """Main entry point for daily tasks orchestration."""
    if args is None:
        args = parse_args()

    print("=" * 80)
    print("🚀 STARTING DAILY TASKS")
    print("=" * 80)

    runtime_env = (
        os.getenv("ENVIRONMENT")
        or os.getenv("environment")
        or os.getenv("ENV")
        or ""
    ).strip().lower()
    run_bq_session_tasks = runtime_env in ("prod", "production")
    logger.info(
        "Daily tasks environment=%r | run_bq_session_tasks=%s",
        runtime_env or "(unset)",
        run_bq_session_tasks,
    )

    ensure_daily_tasks_control_row()
    all_stats: Dict[str, Any] = {}

    def _abort_return() -> Dict[str, Any]:
        return {
            "success": True,
            "timestamp": datetime.utcnow().isoformat(),
            "stats": all_stats,
            "aborted": True,
        }

    def _on_kill_print() -> None:
        print(
            "⛔ Daily tasks stop (MySQL: daily_tasks_control id=1, stop_requested=1) — "
            "in-flight work rolled back; run ending."
        )

    install_daily_tasks_kill_listener()
    try:
        with daily_tasks_kill_context(all_stats):
            with log_task_execution("daily_tasks_orchestrator") as task_log:
                # TASK 1: Sync Airtable
                print("\n" + "=" * 80)
                print("📊 TASK 1/4: AIRTABLE SYNC")
                print("=" * 80)
                try:
                    airtable_stats = sync_airtable_data()
                    print(f"✅ Airtable sync completed: {airtable_stats}")
                    all_stats["airtable"] = airtable_stats
                    task_log.update_stats({"airtable": airtable_stats})
                except DailyTasksKilled:
                    raise
                except Exception as e:
                    logger.error("❌ Airtable sync failed: %s", e, exc_info=True)
                    all_stats["airtable"] = {"error": str(e)}

                # TASK 2: Check for updated URLs (Crawler + Partner Hubs, deduped)
                print("\n" + "=" * 80)
                print("🔄 TASK 2/4: CRAWLER + PARTNER HUBS UPDATE CHECK")
                print("=" * 80)
                try:
                    crawler_stats = check_updated_urls(days=1)
                    print(f"✅ Update check completed: {crawler_stats}")
                    all_stats["crawler"] = crawler_stats
                    task_log.update_stats(
                        {"crawler": crawler_stats, "updates_check": crawler_stats}
                    )
                except DailyTasksKilled:
                    raise
                except Exception as e:
                    logger.error("❌ Crawler + Partner Hubs update check failed: %s", e, exc_info=True)
                    all_stats["crawler"] = {"error": str(e)}

                if run_bq_session_tasks:
                    # TASK 3: Sync sessions from BigQuery
                    print("\n" + "=" * 80)
                    print("📊 TASK 3/6: SESSIONS SYNC FROM BIGQUERY")
                    print("=" * 80)
                    try:
                        sessions_stats = sync_sessions(use_cache=False)
                        print(f"✅ Sessions sync completed: {sessions_stats}")
                        all_stats["sessions_sync"] = sessions_stats
                        task_log.update_stats({"sessions_sync": sessions_stats})
                    except DailyTasksKilled:
                        raise
                    except Exception as e:
                        logger.error("❌ Sessions sync failed: %s", e, exc_info=True)
                        all_stats["sessions_sync"] = {"error": str(e)}

                    # TASK 4: Sync check=b URLs sessions from base URLs
                    print("\n" + "=" * 80)
                    print("🔄 TASK 4/6: CHECK=B SESSIONS SYNC")
                    print("=" * 80)
                    try:
                        check_b_stats = check_and_sync_check_b_sessions(use_cache=True, dry_run=False)
                        print(f"✅ check=b sync completed: {check_b_stats}")
                        all_stats["check_b_sync"] = check_b_stats
                        task_log.update_stats({"check_b_sync": check_b_stats})
                    except DailyTasksKilled:
                        raise
                    except Exception as e:
                        logger.error("❌ check=b sync failed: %s", e, exc_info=True)
                        all_stats["check_b_sync"] = {"error": str(e)}

                    # TASK 5: Low sessions / NA (DB)
                    print("\n" + "=" * 80)
                    print("📊 TASK 5/6: LOW SESSIONS CHECK (DB)")
                    print("=" * 80)
                    try:
                        low_sessions_stats = check_and_update_low_sessions_db(threshold=60)
                        print(f"✅ Low sessions check completed: {low_sessions_stats}")
                        all_stats["low_sessions"] = low_sessions_stats
                        task_log.update_stats({"low_sessions": low_sessions_stats})
                    except DailyTasksKilled:
                        raise
                    except Exception as e:
                        logger.error("❌ Low sessions check failed: %s", e, exc_info=True)
                        all_stats["low_sessions"] = {"error": str(e)}

                    # TASK 5b: Content pages sessions sync (all paths, content_pages)
                    # Runs after the SEM session tasks so its all-paths BigQuery
                    # result doesn't overwrite the listicle-only disk cache they share.
                    print("\n" + "=" * 80)
                    print("📊 TASK 5b/6: CONTENT SESSIONS SYNC (content_pages, all paths)")
                    print("=" * 80)
                    try:
                        content_sessions_stats = sync_content_sessions(use_cache=False)
                        print(f"✅ Content sessions sync completed: {content_sessions_stats}")
                        all_stats["content_sessions_sync"] = content_sessions_stats
                        task_log.update_stats({"content_sessions_sync": content_sessions_stats})
                    except DailyTasksKilled:
                        raise
                    except Exception as e:
                        logger.error("❌ Content sessions sync failed: %s", e, exc_info=True)
                        all_stats["content_sessions_sync"] = {"error": str(e)}
                else:
                    skip_reason = f"skipped_outside_prod (ENV/environment={runtime_env or 'unset'})"
                    print("\n" + "=" * 80)
                    print("⏭️ TASK 3/4/5: BQ SESSION TASKS SKIPPED")
                    print("=" * 80)
                    print(f"Reason: {skip_reason}")
                    all_stats["sessions_sync"] = {"skipped": True, "reason": skip_reason}
                    all_stats["check_b_sync"] = {"skipped": True, "reason": skip_reason}
                    all_stats["low_sessions"] = {"skipped": True, "reason": skip_reason}
                    all_stats["content_sessions_sync"] = {"skipped": True, "reason": skip_reason}
                    task_log.update_stats(
                        {
                            "sessions_sync": all_stats["sessions_sync"],
                            "check_b_sync": all_stats["check_b_sync"],
                            "low_sessions": all_stats["low_sessions"],
                            "content_sessions_sync": all_stats["content_sessions_sync"],
                        }
                    )

                # TASK 6: Catalogue uncatalogued URLs (SEM)
                print("\n" + "=" * 80)
                print("🤖 TASK 6/6: LLM CATALOGUING (SEM)")
                print("=" * 80)
                try:
                    concurrency = int(CATALOGUER_CONCURRENCY)
                    print(f"Using SEM cataloguer concurrency: {concurrency}")
                    cataloguer_stats = await process_uncatalogued(
                        count=None,
                        concurrency=concurrency,
                        enable_logging=True,
                    )
                    print(f"✅ Cataloguing completed: {cataloguer_stats}")
                    all_stats["cataloguer"] = cataloguer_stats
                    task_log.update_stats({"cataloguer": cataloguer_stats})
                except DailyTasksKilled:
                    raise
                except Exception as e:
                    logger.error("❌ Cataloguing failed: %s", e, exc_info=True)
                    all_stats["cataloguer"] = {"error": str(e)}

                if all_stats.get("stopped_by") == "daily_tasks_control":
                    _on_kill_print()
                    return {
                        "success": True,
                        "timestamp": datetime.utcnow().isoformat(),
                        "stats": all_stats,
                        "aborted": True,
                    }

                # TASK 7 (optional): Content catalogue from spreadsheet
                if args.content_catalogue_batch:
                    from scripts.daily_tasks.content_catalogue_batch import (
                        build_uncatalogued_queue_from_source,
                        default_content_catalogue_input_path,
                        default_content_queue_csv_path,
                        run_content_catalogue_from_file,
                        write_content_uncatalogued_queue_csv,
                    )

                    finserve_source = args.content_catalogue_file or default_content_catalogue_input_path()
                    use_generated_queue = bool(
                        args.content_catalogue_generate_queue
                    ) and not args.content_catalogue_all

                    print("\n" + "=" * 80)
                    print("📚 TASK 7: CONTENT CATALOGUE BATCH (content_pages)")
                    print("=" * 80)
                    print(
                        f"  Finserve / source: {finserve_source or '(not configured)'}",
                    )
                    if use_generated_queue:
                        print(
                            "  Mode: generate Visit-only queue (uncatalogued) → "
                            f"{default_content_queue_csv_path().name} → batch",
                        )
                    print(f"  Max URLs: {args.content_catalogue_max}")
                    print(f"  Concurrency: {args.content_catalogue_concurrency}")
                    print(
                        f"  Only uncatalogued (content DB): {False if use_generated_queue else args.content_catalogue_only_uncatalogued} "
                        f"{'(N/A: queue CSV is pre-filtered)' if use_generated_queue else ''}",
                    )
                    print(f"  Skip if exists: {not args.content_catalogue_reextract}")
                    if not finserve_source or not Path(finserve_source).is_file():
                        reason = "content catalogue input file missing (set CONTENT_CATALOGUE_FILE or add data/Working Finserve… under scripts/daily_tasks/)"
                        logger.warning("⏭️ Task 7 skipped: %s (path=%r)", reason, finserve_source)
                        all_stats["content_catalogue_batch"] = {
                            "skipped": True,
                            "reason": "input_file_missing",
                            "path": finserve_source,
                        }
                        task_log.update_stats({"content_catalogue_batch": all_stats["content_catalogue_batch"]})
                    else:
                        try:
                            if use_generated_queue:
                                q_urls = build_uncatalogued_queue_from_source(finserve_source)
                                q_path = write_content_uncatalogued_queue_csv(q_urls)
                                batch_path = str(q_path)
                                only_u = False
                                all_stats["content_catalogue_queue"] = {
                                    "source_file": finserve_source,
                                    "queue_file": batch_path,
                                    "uncatalogued_in_queue": len(q_urls),
                                }
                                print(
                                    f"  Queue built: {len(q_urls)} URL(s) not content-catalogued → {batch_path}",
                                )
                            else:
                                batch_path = finserve_source
                                only_u = args.content_catalogue_only_uncatalogued
                            content_stats = await run_content_catalogue_from_file(
                                batch_path,
                                max_urls=args.content_catalogue_max,
                                concurrency=args.content_catalogue_concurrency,
                                only_uncatalogued=only_u,
                                skip_if_exists=not args.content_catalogue_reextract,
                                verbose=True,
                            )
                            if use_generated_queue and all_stats.get("content_catalogue_queue"):
                                content_stats = {**content_stats, "queue": all_stats["content_catalogue_queue"]}
                            print(
                                f"✅ Content catalogue batch: {content_stats.get('ok')} ok, "
                                f"{content_stats.get('failed')} failed"
                            )
                            all_stats["content_catalogue_batch"] = content_stats
                            task_log.update_stats({"content_catalogue_batch": content_stats})
                        except DailyTasksKilled:
                            raise
                        except Exception as e:
                            logger.error("❌ Content catalogue batch failed: %s", e, exc_info=True)
                            all_stats["content_catalogue_batch"] = {"error": str(e)}

                if all_stats.get("stopped_by") == "daily_tasks_control":
                    _on_kill_print()
                    return {
                        "success": True,
                        "timestamp": datetime.utcnow().isoformat(),
                        "stats": all_stats,
                        "aborted": True,
                    }

                # Final summary
                print("\n" + "=" * 80)
                if all_stats.get("stopped_by") == "daily_tasks_control":
                    print("⛔ DAILY TASKS STOPPED (kill switch)")
                else:
                    print("✅ DAILY TASKS COMPLETED")
                print("=" * 80)
                print(f"📊 Airtable: {all_stats.get('airtable', {})}")
                print(f"🔄 Crawler + Partner Hubs: {all_stats.get('crawler', {})}")
                print(f"📉 Low Sessions: {all_stats.get('low_sessions', {})}")
                print(f"🤖 Cataloguer (SEM): {all_stats.get('cataloguer', {})}")
                if "content_catalogue_batch" in all_stats:
                    print(f"📚 Content batch: {all_stats.get('content_catalogue_batch', {})}")
                print("=" * 80)

                return {
                    "success": True,
                    "timestamp": datetime.utcnow().isoformat(),
                    "stats": all_stats,
                    "aborted": bool(
                        all_stats.get("stopped_by") == "daily_tasks_control"
                    ),
                }
    except DailyTasksKilled:
        _on_kill_print()
        if all_stats.get("stopped_by") != "daily_tasks_control":
            all_stats["stopped_by"] = "daily_tasks_control"
        return _abort_return()


if __name__ == "__main__":
    _cli = parse_args()
    _result = asyncio.run(main(_cli))

    if not _result.get("success"):
        sys.exit(1)
    sys.exit(0)
