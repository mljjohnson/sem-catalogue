"""Mark content pages updated in the last N days as ``catalogued=0`` for C1.

Uses the same crawler + Partner Hubs window as A3 / ``crawler_stale_vs_content_catalogue``:
a URL needs recatalogue when it is in ``content_pages``, was updated in the window,
and is not already fresh (``catalogued=1`` with a complete run on/after lastModified).

Excluded pages are skipped. Optional enqueue of ``source=crawler`` pending runs
(same as A3) so C1 prioritises them as refreshes.
"""
from __future__ import annotations

import logging
from typing import Any

from app.models.db import get_session
from app.services.exclusions import excluded_urls

logger = logging.getLogger(__name__)


def run_mark_updated_uncatalogued(
    *,
    days: int = 14,
    apply: bool = False,
    enqueue_crawler: bool = False,
    sample_limit: int = 30,
) -> dict[str, Any]:
    """Dry-run or apply: set ``catalogued=0`` for stale updated content pages."""
    days = max(1, min(int(days), 60))
    sample_limit = max(0, min(int(sample_limit), 200))

    # Reuse the catch-up script helpers (same window as daily A3).
    from scripts.crawler_stale_vs_content_catalogue import (  # noqa: WPS433
        enqueue_crawler_runs,
        fetch_updated_norms,
        load_content_state,
        mark_uncatalogued,
    )

    logger.info("[mark_updated_uncatalogued] fetching updates days=%s", days)
    updated = fetch_updated_norms(days)
    content = load_content_state(set(updated.keys()))

    with get_session() as session:
        blocked = excluded_urls(session)

    needs: list[dict[str, Any]] = []
    fresh = 0
    skipped_excluded = 0
    for n, c in updated.items():
        row = content.get(n)
        if not row:
            continue
        url = row["url"]
        if url in blocked:
            skipped_excluded += 1
            continue
        mod = c["last_modified"]
        last_run = row["last_complete_run_at"]
        catalogued = int(row["catalogued"] or 0)
        is_fresh = (
            catalogued == 1
            and last_run is not None
            and mod is not None
            and last_run >= mod
        )
        if is_fresh:
            fresh += 1
            continue
        reasons: list[str] = []
        if catalogued != 1:
            reasons.append(f"catalogued={catalogued}")
        if last_run is None:
            reasons.append("no complete content_beta_run")
        elif mod and last_run < mod:
            reasons.append(f"last_run {last_run} < crawler_mod {mod}")
        needs.append(
            {
                "url": url,
                "crawler_last_modified": mod.isoformat() if mod else None,
                "last_complete_run_at": last_run.isoformat() if last_run else None,
                "catalogued": catalogued,
                "sources": sorted(c.get("sources") or []),
                "reason": "; ".join(reasons) or "stale",
            }
        )

    needs.sort(
        key=lambda r: (r.get("crawler_last_modified") or "", r["url"]),
        reverse=True,
    )
    urls = [r["url"] for r in needs]
    already_zero = sum(1 for r in needs if r["catalogued"] == 0)
    would_flip = sum(1 for r in needs if r["catalogued"] != 0)

    result: dict[str, Any] = {
        "apply": bool(apply),
        "days": days,
        "enqueue_crawler": bool(enqueue_crawler),
        "updated_unique_seen": len(updated),
        "in_content_pages": len(content),
        "fresh_skipped": fresh,
        "skipped_excluded": skipped_excluded,
        "need_recatalogue": len(needs),
        "already_catalogued_0": already_zero,
        "would_set_catalogued_0": would_flip,
        "sample": needs[:sample_limit],
        "note": (
            "Crawler+PH updates in the last N days ∩ content_pages, not fresh "
            "(complete run on/after lastModified with catalogued=1). "
            "Excluded skipped. apply=true sets catalogued=0 for C1; "
            "enqueue_crawler=true also inserts pending source=crawler runs."
        ),
    }

    logger.info(
        "[mark_updated_uncatalogued] days=%s apply=%s updated_unique=%s "
        "in_content=%s fresh=%s excluded=%s need=%s would_flip=%s already_0=%s",
        days,
        apply,
        result["updated_unique_seen"],
        result["in_content_pages"],
        result["fresh_skipped"],
        result["skipped_excluded"],
        result["need_recatalogue"],
        result["would_set_catalogued_0"],
        result["already_catalogued_0"],
    )

    if not apply:
        result["updated"] = 0
        result["enqueued"] = 0
        result["message"] = "Dry-run only. Pass apply=true to set catalogued=0."
        return result

    # Only flip non-zero flags; zeros already in C1 backlog.
    to_mark = [r["url"] for r in needs if r["catalogued"] != 0]
    marked = mark_uncatalogued(to_mark)
    enq = {"enqueued": 0, "skipped_already_pending": 0}
    if enqueue_crawler:
        enq = enqueue_crawler_runs(urls)

    result["updated"] = marked
    result["enqueued"] = enq.get("enqueued", 0)
    result["skipped_already_pending"] = enq.get("skipped_already_pending", 0)
    result["message"] = (
        f"Set catalogued=0 on {marked} page(s); "
        f"enqueued {result['enqueued']} crawler pending run(s)."
    )
    logger.info(
        "[mark_updated_uncatalogued] DONE updated=%s enqueued=%s skipped_pending=%s",
        marked,
        result["enqueued"],
        result.get("skipped_already_pending", 0),
    )
    return result
