"""Reconcile Airtable-owned metadata onto existing pages_sem_inventory rows.

A1 (``scheduled_airtable_sync_optimized.sync_airtable_data``) only *inserts*
new URLs — it never revisits a row once it exists. So ``vertical`` /
``primary_category`` are frozen at whatever Airtable said the day the URL was
first seen, and a rename in Airtable silently splits the DB in two (this is how
``Finserv`` and ``Financial Services`` ended up side by side in the vertical
filter, 646 rows apart).

This module walks every row with an ``airtable_id`` and writes back the current
Airtable values. Matching is by ``airtable_id``, not URL, so it also covers the
append-only version rows for a URL — these fields are current metadata, not a
historical observation of the page, so all versions should agree.

Two things it deliberately cannot do:

- Records outside the configured Airtable **view** aren't fetched, so rows whose
  record has left the view keep their old values. Use a one-off statement for
  those (see ``scripts/database/normalise_sem_vertical.py``).
- Blank Airtable values never clear a populated DB column.
"""
from __future__ import annotations

from typing import Any, Iterable, Optional

import sqlalchemy as sa
from loguru import logger

from app.models.db import get_session

# Everything the manual admin endpoint may write.
ALL_FIELDS: tuple[str, ...] = (
    "channel",
    "team",
    "brand",
    "department",
    "vertical",
    "primary_category",
    "page_status",
)

# What the daily step writes. ``brand`` is excluded because it is curated
# downstream, and ``page_status`` because the low-sessions check owns
# Active/Paused — running both daily would have them overwrite each other.
DAILY_FIELDS: tuple[str, ...] = (
    "channel",
    "team",
    "department",
    "vertical",
    "primary_category",
)

# Department comes back as a linked record id; show the human name instead.
DEPARTMENT_ID_TO_NAME = {
    "recNKvTfYOsDyN8s8": "Native",
    "recTVSs3oAYQNgaI6": "SEM",
    "recMINfuQEUmvAAuG": "Social",
}

_BATCH = 500


def normalise_sem_vertical(
    *,
    source: str = "Finserv",
    target: str = "Financial Services",
    apply: bool = False,
) -> dict[str, Any]:
    """Rename one SEM inventory vertical across every version row.

    This deliberately updates ``pages_sem_inventory`` only. Content Catalogue
    uses a different Airtable base where ``Finserv`` is the correct vocabulary,
    so ``content_pages`` must not be included.
    """
    source = (source or "").strip()
    target = (target or "").strip()
    if not source or not target:
        raise ValueError("source and target vertical values are required")
    if source == target:
        raise ValueError("source and target vertical values must differ")

    with get_session() as session:
        before = session.execute(
            sa.text(
                """
                SELECT COUNT(*) AS rows_total,
                       COUNT(DISTINCT url) AS urls,
                       SUM(CASE WHEN airtable_id IS NOT NULL THEN 1 ELSE 0 END)
                           AS airtable_linked_rows
                  FROM pages_sem_inventory
                 WHERE vertical = :source
                """
            ),
            {"source": source},
        ).mappings().first()

        rows_total = int((before or {}).get("rows_total") or 0)
        result: dict[str, Any] = {
            "apply": bool(apply),
            "table": "pages_sem_inventory",
            "source": source,
            "target": target,
            "rows_matching": rows_total,
            "distinct_urls": int((before or {}).get("urls") or 0),
            "airtable_linked_rows": int(
                (before or {}).get("airtable_linked_rows") or 0
            ),
            "rows_updated": 0,
        }
        if not apply:
            result["remaining_source_rows"] = rows_total
            result["note"] = "Dry run. Re-send with apply=true to update SEM rows."
            return result

        update = session.execute(
            sa.text(
                """
                UPDATE pages_sem_inventory
                   SET vertical = :target
                 WHERE vertical = :source
                """
            ),
            {"source": source, "target": target},
        )
        session.commit()
        result["rows_updated"] = int(update.rowcount or 0)
        result["remaining_source_rows"] = int(
            session.execute(
                sa.text(
                    "SELECT COUNT(*) FROM pages_sem_inventory "
                    "WHERE vertical = :source"
                ),
                {"source": source},
            ).scalar()
            or 0
        )
        result["note"] = (
            "Updated SEM inventory only; content_pages was intentionally untouched."
        )
        return result


def run_airtable_metadata_sync(
    *,
    fix: bool = False,
    fields: Optional[Iterable[str]] = None,
    log: Any = None,
) -> dict[str, Any]:
    """Compare Airtable against pages_sem_inventory and optionally write back.

    ``fix=False`` reports what would change without touching the DB.
    """
    from app.services.airtable import airtable_service

    if airtable_service is None:
        raise RuntimeError("Airtable service is not configured (missing AIRTABLE_PAT).")

    fields_we_write = tuple(fields) if fields is not None else ALL_FIELDS
    unknown = [f for f in fields_we_write if f not in ALL_FIELDS]
    if unknown:
        raise ValueError(f"Unknown field(s) for metadata sync: {', '.join(unknown)}")

    _log = log or (lambda m: logger.info("[airtable_metadata_sync] {}", m))
    _log(f"start fix={fix} fields={','.join(fields_we_write)}")

    records = airtable_service.fetch_all_records()
    _log(f"fetched {len(records)} Airtable records")

    airtable_by_id: dict[str, dict[str, Any]] = {}
    skipped_no_id = 0
    for rec in records:
        at_id = rec.get("airtable_record_id")
        if not at_id:
            skipped_no_id += 1
            continue
        dept = rec.get("department")
        if isinstance(dept, str) and dept.startswith("rec"):
            rec["department"] = DEPARTMENT_ID_TO_NAME.get(dept, dept)
        airtable_by_id[at_id] = {f: rec.get(f) for f in fields_we_write}

    col_sql = ", ".join(fields_we_write)
    rows_changed_per_field = {f: 0 for f in fields_we_write}
    # (from -> to) tallies per field, so a dry run shows the shape of the drift
    # rather than just a count.
    transitions: dict[str, dict[str, int]] = {f: {} for f in fields_we_write}
    rows_with_changes = 0
    updates_applied = 0

    with get_session() as session:
        db_rows = session.execute(
            sa.text(
                f"SELECT id, airtable_id, {col_sql} "
                "FROM pages_sem_inventory WHERE airtable_id IS NOT NULL"
            )
        ).fetchall()
        _log(f"scanned {len(db_rows)} DB rows with airtable_id")

        buffer: dict[tuple, list[int]] = {}

        def flush_buffer() -> None:
            nonlocal updates_applied
            if not buffer:
                return
            for change_tuple, ids in buffer.items():
                if not ids:
                    continue
                changes = dict(change_tuple)
                set_clause = ", ".join(f"{f} = :{f}" for f in changes)
                in_placeholders = ", ".join(f":id_{i}" for i in range(len(ids)))
                params = {**changes, **{f"id_{i}": v for i, v in enumerate(ids)}}
                res = session.execute(
                    sa.text(
                        f"UPDATE pages_sem_inventory SET {set_clause} "
                        f"WHERE id IN ({in_placeholders})"
                    ),
                    params,
                )
                updates_applied += res.rowcount or 0
            session.commit()
            buffer.clear()

        for row in db_rows:
            row_id, at_id = row[0], row[1]
            meta = airtable_by_id.get(at_id)
            if not meta:
                continue

            changes: dict[str, Any] = {}
            for idx, f in enumerate(fields_we_write, start=2):  # offset matches SELECT
                new_v = meta.get(f)
                old_v = row[idx]
                if new_v is not None and (old_v or "") != (new_v or ""):
                    changes[f] = new_v

            if not changes:
                continue

            rows_with_changes += 1
            for f, new_v in changes.items():
                rows_changed_per_field[f] += 1
                key = f"{row[fields_we_write.index(f) + 2] or ''} -> {new_v}"
                transitions[f][key] = transitions[f].get(key, 0) + 1

            if fix:
                buffer.setdefault(tuple(sorted(changes.items())), []).append(row_id)
                if sum(len(v) for v in buffer.values()) >= _BATCH:
                    flush_buffer()

        if fix:
            flush_buffer()

    result = {
        "status": "applied" if fix else "dry_run",
        "fields": list(fields_we_write),
        "airtable_records": len(records),
        "skipped_no_airtable_id": skipped_no_id,
        "db_rows_scanned": len(db_rows),
        "rows_with_changes": rows_with_changes,
        "rows_actually_updated": updates_applied,
        "rows_changed_per_field": rows_changed_per_field,
        # Cap each field's transition list so a daily log line stays readable.
        "transitions": {
            f: dict(sorted(t.items(), key=lambda kv: -kv[1])[:20])
            for f, t in transitions.items()
            if t
        },
    }
    _log(f"done: {result}")
    return result
