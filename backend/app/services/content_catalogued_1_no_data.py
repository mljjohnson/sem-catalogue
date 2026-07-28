"""List ``content_pages`` with ``catalogued=1`` but no usable det catalogue cards.

Used by:
  * ``GET  /content-api/admin/catalogued-1-no-data``
  * ``POST /content-api/admin/recatalogue-catalogued-1-no-data``

A page matches when ``catalogued=1`` and either:
  * never tried with ``engine=deterministic``, or
  * latest finished deterministic run is ``no_data`` / ``cards_returned=0``.

By default excluded pages (rules / dead status / manual) are omitted — those
were marked done on purpose and should not be re-queued.

Implementation is set-based (two bulk queries + Python filter) — the previous
correlated JSON EXISTS SQL timed out on prod MySQL (~27k pages × beta_runs).
"""
from __future__ import annotations

from typing import Any

import sqlalchemy as sa
from sqlalchemy import select

from app.models.db import get_session
from app.models.tables import ContentPage
from app.services.exclusions import excluded_clause, load_rules

_ENGINE = "deterministic"
_ACTIVE = ("pending", "running", "queued", "cancelled")


def _status_path(dialect: str, *, alias: str = "") -> str:
    col = f"{alias}.debug" if alias else "debug"
    if dialect == "mysql":
        return f"JSON_UNQUOTE(JSON_EXTRACT({col}, '$.status'))"
    return f"json_extract({col}, '$.status')"


def run_catalogued_1_no_data(
    *,
    sample_limit: int = 50,
    include_urls: bool = False,
    max_urls: int = 5000,
    skip_excluded: bool = True,
) -> dict[str, Any]:
    """Return counts + samples for catalogued=1 pages without det cards."""
    sample_limit = max(0, min(int(sample_limit), 500))
    max_urls = max(1, min(int(max_urls), 20000))

    with get_session() as session:
        dialect = session.bind.dialect.name
        st = _status_path(dialect, alias="")
        outer_st = _status_path(dialect, alias="r")
        active_list = ", ".join(f"'{s}'" for s in _ACTIVE)

        pages = list(
            session.execute(
                select(
                    ContentPage.id,
                    ContentPage.url,
                    ContentPage.page_id,
                    ContentPage.page_type,
                    ContentPage.vertical,
                    ContentPage.primary_category,
                    ContentPage.status_code,
                    ContentPage.catalogued,
                ).where(ContentPage.catalogued == 1)
            ).all()
        )

        # One scan: latest finished deterministic run per URL.
        finished_sql = f"""
            SELECT r.url AS url,
                   {outer_st} AS status,
                   r.cards_returned AS cards_returned
            FROM content_beta_runs r
            INNER JOIN (
                SELECT url, MAX(id) AS max_id
                FROM content_beta_runs
                WHERE engine = :engine
                  AND {st} NOT IN ({active_list})
                GROUP BY url
            ) x ON r.id = x.max_id
            WHERE r.engine = :engine
        """
        finished: dict[str, dict[str, Any]] = {
            row["url"]: {
                "status": (row["status"] or "").strip() if row["status"] else "",
                "cards_returned": int(row["cards_returned"] or 0),
            }
            for row in session.execute(
                sa.text(finished_sql), {"engine": _ENGINE}
            ).mappings().all()
            if row["url"]
        }

        # Any det run at all (including active-only) — for reason label.
        any_det = {
            u
            for u in session.execute(
                sa.text(
                    """
                    SELECT DISTINCT url FROM content_beta_runs
                    WHERE engine = :engine AND url IS NOT NULL AND url != ''
                    """
                ),
                {"engine": _ENGINE},
            ).scalars().all()
            if u
        }

        excl_ids: set[int] = set()
        if skip_excluded:
            rules = load_rules(session)
            excl_ids = {
                int(i)
                for i in session.execute(
                    select(ContentPage.id).where(excluded_clause(session, rules))
                ).scalars().all()
            }

        rows: list[dict[str, Any]] = []
        skipped_excluded = 0
        for p in pages:
            if skip_excluded and int(p.id) in excl_ids:
                skipped_excluded += 1
                continue
            url = p.url
            fin = finished.get(url) if url else None
            if fin is None:
                # No finished det run. Skip active-only rows (same as old SQL).
                if url in any_det:
                    continue
                reason = "no_det_run"
            else:
                status = fin["status"]
                cards = fin["cards_returned"]
                if status != "no_data" and cards > 0:
                    continue
                if status == "no_data" or not status:
                    reason = "latest_no_data" if status == "no_data" else "latest_zero_cards"
                else:
                    reason = f"latest_{status}_zero_cards"

            rows.append(
                {
                    "id": p.id,
                    "url": url,
                    "page_id": p.page_id,
                    "page_type": p.page_type,
                    "vertical": p.vertical,
                    "primary_category": p.primary_category,
                    "status_code": p.status_code,
                    "catalogued": int(p.catalogued or 0),
                    "reason": reason,
                }
            )

        rows.sort(key=lambda r: r["url"] or "")

        by_reason: dict[str, int] = {}
        for r in rows:
            key = str(r.get("reason") or "unknown")
            by_reason[key] = by_reason.get(key, 0) + 1

        urls = [r["url"] for r in rows if r.get("url")]
        out: dict[str, Any] = {
            "count": len(rows),
            "skipped_excluded": skipped_excluded,
            "by_reason": by_reason,
            "sample": rows[:sample_limit],
            "skip_excluded": bool(skip_excluded),
            "definitions": {
                "match": (
                    "content_pages.catalogued=1 and (no deterministic run, or "
                    "latest finished det run is no_data / cards_returned=0)."
                ),
                "skip_excluded": (
                    "When true (default), omit pages matching exclusion rules, "
                    "auto dead/redirect status, or manual excluded flag."
                ),
            },
            "note": (
                "Set-based query (avoids MySQL timeout). "
                "POST /admin/recatalogue-catalogued-1-no-data to re-queue."
            ),
        }
        if include_urls:
            capped = urls[:max_urls]
            out["urls"] = capped
            out["urls_truncated"] = len(urls) > len(capped)
            out["urls_returned"] = len(capped)
        return out


def list_catalogued_1_no_data_urls(
    *,
    skip_excluded: bool = True,
    max_urls: int | None = None,
) -> list[str]:
    """URL-only helper for the recatalogue admin action."""
    result = run_catalogued_1_no_data(
        sample_limit=0,
        include_urls=True,
        max_urls=max_urls or 20000,
        skip_excluded=skip_excluded,
    )
    return list(result.get("urls") or [])
