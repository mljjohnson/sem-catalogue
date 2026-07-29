"""Retire duplicate SEM inventory identities that share one URL.

``pages_sem_inventory`` is versioned by ``page_id`` (many rows, one identity).
The SEM list shows the latest catalogued row **per page_id**. When the same
URL was inserted under several ``unified_…`` / hash page_ids (direct-add /
Ads sync / trailing-slash mismatches), the UI shows the same page N times.

This one-shot groups live rows by canonical URL, keeps one ``page_id`` per
URL, and sets ``status_code=410`` on every row belonging to the other
page_ids — same dead-status skips as retire-check-b / non-/l/ direct-adds.

Keeper preference (first match wins):
  1. Any page_id with a non-null ``airtable_id`` on its latest live row
  2. Else page_id whose latest live row URL contains ``/l/``
  3. Else page_id with the highest latest-row ``id``

Used by ``POST /content-api/admin/retire-sem-url-duplicates``.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

from sqlalchemy import bindparam, text

from app.models.db import get_session
from app.services.exclusions import (
    AUTO_EXCLUDED_STATUS_CODES,
    RETIRED_CHECK_B_STATUS,
    dead_status_sql_tuple,
)
from app.services.url_normalize import normalize_url


def _keeper_page_id(candidates: list[dict[str, Any]]) -> str:
    """Pick which page_id to keep for a duplicate URL group."""
    def score(c: dict[str, Any]) -> tuple:
        has_at = 1 if c.get("airtable_id") else 0
        has_l = 1 if "/l/" in (c.get("url") or "").lower() else 0
        catalogued = 1 if int(c.get("catalogued") or 0) == 1 else 0
        return (has_at, has_l, catalogued, int(c.get("id") or 0))

    return max(candidates, key=score)["page_id"]


def run_retire_sem_url_duplicates(
    *,
    apply: bool = False,
    sample_limit: int = 20,
    direct_add_only: bool = False,
) -> dict[str, Any]:
    """Dry-run or set status 410 on extra page_ids that share a URL."""
    sample_limit = max(0, min(int(sample_limit), 100))
    dead = dead_status_sql_tuple()
    dead_csv = ",".join(str(c) for c in dead)
    target = int(RETIRED_CHECK_B_STATUS)

    scope_sql = "AND airtable_id IS NULL" if direct_add_only else ""

    with get_session() as session:
        # Latest live row per page_id (same idea as query_pages).
        latest_rows = session.execute(
            text(
                f"""
                SELECT t.id, t.page_id, t.url, t.canonical_url, t.status_code,
                       t.catalogued, t.airtable_id, t.page_status
                FROM pages_sem_inventory t
                INNER JOIN (
                    SELECT page_id, MAX(id) AS max_id
                    FROM pages_sem_inventory
                    WHERE (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                      {scope_sql}
                    GROUP BY page_id
                ) x ON t.id = x.max_id
                """
            )
        ).mappings().all()

        by_norm: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in latest_rows:
            raw = (r["url"] or r["canonical_url"] or "").strip()
            if not raw:
                continue
            nrm = normalize_url(raw) or raw.rstrip("/").lower()
            by_norm[nrm].append(dict(r))

        dup_groups: list[dict[str, Any]] = []
        retire_page_ids: list[str] = []
        for nrm, cands in by_norm.items():
            page_ids = {c["page_id"] for c in cands if c.get("page_id")}
            if len(page_ids) < 2:
                continue
            keep = _keeper_page_id(cands)
            losers = sorted(pid for pid in page_ids if pid != keep)
            retire_page_ids.extend(losers)
            dup_groups.append({
                "url_normalized": nrm,
                "keep_page_id": keep,
                "retire_page_ids": losers,
                "duplicate_count": len(page_ids),
                "sample_url": cands[0].get("url"),
            })

        retire_page_ids = list(dict.fromkeys(retire_page_ids))
        would_retire_rows = 0
        if retire_page_ids:
            for i in range(0, len(retire_page_ids), 400):
                batch = retire_page_ids[i : i + 400]
                would_retire_rows += int(
                    session.execute(
                        text(
                            f"""
                            SELECT COUNT(*) FROM pages_sem_inventory
                            WHERE page_id IN :pids
                              AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                            """
                        ).bindparams(bindparam("pids", expanding=True)),
                        {"pids": batch},
                    ).scalar()
                    or 0
                )

        preview = {
            "apply": bool(apply),
            "direct_add_only": bool(direct_add_only),
            "retired_status_code": target,
            "auto_excluded_status_codes": sorted(AUTO_EXCLUDED_STATUS_CODES),
            "counts": {
                "duplicate_url_groups": len(dup_groups),
                "page_ids_would_retire": len(retire_page_ids),
                "rows_would_retire": would_retire_rows,
                "live_page_ids_scanned": len(latest_rows),
            },
            "sample": dup_groups[:sample_limit],
            "note": (
                "Keeps one page_id per canonical URL; sets status_code=410 on "
                "all live rows of the other page_ids. Prefer Airtable-linked, "
                "then /l/, then highest id. SEM list/export hide 410."
            ),
        }

        if not apply:
            return {
                **preview,
                "page_ids_retired": 0,
                "rows_retired": 0,
                "message": (
                    "Dry-run only. Pass apply=true to retire duplicate page_ids."
                ),
            }

        rows_retired = 0
        if retire_page_ids:
            for i in range(0, len(retire_page_ids), 400):
                batch = retire_page_ids[i : i + 400]
                r = session.execute(
                    text(
                        f"""
                        UPDATE pages_sem_inventory
                        SET status_code = :st
                        WHERE page_id IN :pids
                          AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                        """
                    ).bindparams(bindparam("pids", expanding=True)),
                    {"st": target, "pids": batch},
                )
                rows_retired += int(r.rowcount or 0)
            session.commit()

    return {
        **preview,
        "page_ids_retired": len(retire_page_ids),
        "rows_retired": rows_retired,
        "message": (
            f"Retired {len(retire_page_ids)} duplicate page_id(s) "
            f"({rows_retired} row(s)) to status_code={target} across "
            f"{len(dup_groups)} URL group(s)."
        ),
    }
