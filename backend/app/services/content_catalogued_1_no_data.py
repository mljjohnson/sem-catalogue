"""List ``content_pages`` with ``catalogued=1`` but no usable det catalogue cards.

Used by:
  * ``GET  /content-api/admin/catalogued-1-no-data``
  * ``POST /content-api/admin/recatalogue-catalogued-1-no-data``

A page matches when ``catalogued=1`` and either:
  * never tried with ``engine=deterministic``, or
  * latest finished deterministic run is ``no_data`` / ``cards_returned=0``.

By default excluded pages (rules / dead status / manual) are omitted — those
were marked done on purpose and should not be re-queued.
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


def _list_sql(dialect: str) -> str:
    st = _status_path(dialect, alias="r")
    st_r2 = _status_path(dialect, alias="r2")
    inner_st = _status_path(dialect, alias="")
    active_list = ", ".join(f"'{s}'" for s in _ACTIVE)
    # MySQL has CONCAT; SQLite uses || — keep CONCAT for prod MySQL.
    reason_expr = (
        f"CONCAT('latest_', ("
        f"SELECT {st_r2} FROM content_beta_runs r2 "
        f"INNER JOIN ("
        f"  SELECT url, MAX(id) AS max_id FROM content_beta_runs "
        f"  WHERE engine = :engine AND {inner_st} NOT IN ({active_list}) "
        f"  GROUP BY url"
        f") fin2 ON r2.id = fin2.max_id "
        f"WHERE r2.url = p.url AND r2.engine = :engine LIMIT 1))"
        if dialect == "mysql"
        else (
            f"('latest_' || ("
            f"SELECT {st_r2} FROM content_beta_runs r2 "
            f"INNER JOIN ("
            f"  SELECT url, MAX(id) AS max_id FROM content_beta_runs "
            f"  WHERE engine = :engine AND {inner_st} NOT IN ({active_list}) "
            f"  GROUP BY url"
            f") fin2 ON r2.id = fin2.max_id "
            f"WHERE r2.url = p.url AND r2.engine = :engine LIMIT 1))"
        )
    )
    return f"""
        SELECT p.id, p.url, p.page_id, p.page_type, p.vertical, p.primary_category,
               p.status_code, p.catalogued,
               CASE
                 WHEN NOT EXISTS (
                   SELECT 1 FROM content_beta_runs r
                   WHERE r.url = p.url AND r.engine = :engine
                 ) THEN 'no_det_run'
                 ELSE {reason_expr}
               END AS reason
        FROM content_pages p
        WHERE p.catalogued = 1
          AND (
            NOT EXISTS (
              SELECT 1 FROM content_beta_runs r
              WHERE r.url = p.url AND r.engine = :engine
            )
            OR EXISTS (
              SELECT 1 FROM content_beta_runs r
              INNER JOIN (
                SELECT url, MAX(id) AS max_id
                FROM content_beta_runs
                WHERE engine = :engine AND {inner_st} NOT IN ({active_list})
                GROUP BY url
              ) fin ON r.id = fin.max_id
              WHERE r.url = p.url AND r.engine = :engine
                AND ({st} = 'no_data' OR r.cards_returned = 0)
            )
          )
        ORDER BY p.url
    """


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
        rows = [
            dict(r)
            for r in session.execute(
                sa.text(_list_sql(dialect)), {"engine": _ENGINE}
            ).mappings().all()
        ]

        skipped_excluded = 0
        if skip_excluded:
            rules = load_rules(session)
            excl_ids = {
                int(i)
                for i in session.execute(
                    select(ContentPage.id).where(excluded_clause(session, rules))
                ).scalars().all()
            }
            kept: list[dict[str, Any]] = []
            for r in rows:
                if int(r["id"]) in excl_ids:
                    skipped_excluded += 1
                    continue
                kept.append(r)
            rows = kept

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
                "These are the Content Catalogue gap vs staging-style lists: "
                "flag says done, but no components. "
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
