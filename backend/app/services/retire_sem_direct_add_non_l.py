"""Retire SEM direct-add rows that are not listicle (``/l/``) URLs as dead (410).

SEM direct-adds are ``pages_sem_inventory`` rows with ``airtable_id IS NULL``
(UI: inventory scope ``manual`` / Direct add). Only ``/l/`` landing pages
belong there; non-listicle URLs that landed via Ads sync / bulk add should
not stay live in SEM.

Setting ``status_code=410`` (same as retired ``?check=b``) drops them from:

  * SEM dashboard + CSV export (``query_pages`` skips dead status)
  * A3 crawler / Partner Hub recatalogue fan-out
  * B1 ``process_uncatalogued`` (only status 0/200)
  * BQ session sync / low-sessions (already Airtable-only; dead is belt+braces)

Content Catalogue is untouched — non-``/l/`` pages may still belong there.

Used by ``POST /content-api/admin/retire-sem-direct-add-non-l``.
"""
from __future__ import annotations

from typing import Any

from sqlalchemy import text

from app.models.db import get_session
from app.services.exclusions import (
    AUTO_EXCLUDED_STATUS_CODES,
    RETIRED_CHECK_B_STATUS,
    dead_status_sql_tuple,
)


def run_retire_sem_direct_add_non_l(
    *, apply: bool = False, sample_limit: int = 20,
) -> dict[str, Any]:
    """Dry-run or set ``status_code=410`` on non-``/l/`` SEM direct-add rows."""
    sample_limit = max(0, min(int(sample_limit), 100))
    dead = dead_status_sql_tuple()
    dead_csv = ",".join(str(c) for c in dead)
    target = int(RETIRED_CHECK_B_STATUS)

    with get_session() as session:
        # Direct-add = no Airtable link. Keep any row whose url OR canonical
        # contains /l/ (case-insensitive); retire the rest that aren't already dead.
        rows = session.execute(
            text(
                f"""
                SELECT id, url, canonical_url, status_code, catalogued
                FROM pages_sem_inventory
                WHERE airtable_id IS NULL
                  AND LOWER(COALESCE(url, '')) NOT LIKE '%/l/%'
                  AND LOWER(COALESCE(canonical_url, '')) NOT LIKE '%/l/%'
                  AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                """
            )
        ).mappings().all()

        # How many /l/ direct-adds remain live (for ops confidence).
        keep_count = int(
            session.execute(
                text(
                    f"""
                    SELECT COUNT(*) FROM pages_sem_inventory
                    WHERE airtable_id IS NULL
                      AND (
                        LOWER(COALESCE(url, '')) LIKE '%/l/%'
                        OR LOWER(COALESCE(canonical_url, '')) LIKE '%/l/%'
                      )
                      AND (status_code IS NULL OR status_code NOT IN ({dead_csv}))
                    """
                )
            ).scalar()
            or 0
        )

        preview = {
            "apply": bool(apply),
            "retired_status_code": target,
            "auto_excluded_status_codes": sorted(AUTO_EXCLUDED_STATUS_CODES),
            "counts": {
                "sem_direct_add_non_l_would_retire": len(rows),
                "sem_direct_add_with_l_kept_live": keep_count,
            },
            "sample": [
                {
                    "id": r["id"],
                    "url": r["url"],
                    "canonical_url": r["canonical_url"],
                    "status_code": r["status_code"],
                    "catalogued": r["catalogued"],
                }
                for r in rows[:sample_limit]
            ],
            "note": (
                "SEM-only: airtable_id IS NULL and URL/canonical has no /l/. "
                "Sets status_code=410. Content pages untouched. New /l/ "
                "direct-adds and Airtable-linked SEM rows are unchanged."
            ),
        }

        if not apply:
            return {
                **preview,
                "sem_retired": 0,
                "message": (
                    "Dry-run only. Pass apply=true to set status_code=410 on "
                    "non-/l/ SEM direct-add rows."
                ),
            }

        retired = 0
        if rows:
            ids = [int(r["id"]) for r in rows]
            for i in range(0, len(ids), 400):
                batch = ids[i : i + 400]
                id_list = ",".join(str(x) for x in batch)
                r = session.execute(
                    text(
                        f"UPDATE pages_sem_inventory SET status_code = :st "
                        f"WHERE id IN ({id_list})"
                    ),
                    {"st": target},
                )
                retired += int(r.rowcount or 0)

        session.commit()

    return {
        **preview,
        "sem_retired": retired,
        "message": (
            f"Retired {retired} non-/l/ SEM direct-add row(s) to "
            f"status_code={target}."
        ),
    }
