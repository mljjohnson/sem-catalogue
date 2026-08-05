"""Queue a batch of Airtable SEM URLs for re-cataloguing by the daily B1 job.

A batch is marked by INSERTing one new `pages_sem_inventory` version row per URL
with `catalogued=0, status_code=0`, which is what `process_uncatalogued()`
selects on:

    WHERE catalogued = 0 AND status_code IN (0, 200)

Append-only versioning matches the daily crawler task (`check_updated_urls.py`),
so the previous snapshot of each page is preserved rather than overwritten.

Re-cataloguing is what repairs the `hidden` flag: `process.py` calls
`enrich_extract_data(html, data)` after extraction, stamping `hidden` onto every
listing from the live HTML. Patching the flag in place was tried first and
abandoned — a 200-URL pilot found most stored extracts had drifted so far from
the live page (reissued item_ids, whole product sets replaced) that there was
nothing meaningful to patch.

Why this exists rather than the mark-urls-for-recatalogue endpoint: that endpoint
drops any URL without `/l/` in the path (the `/m/` and `/journey/sp/` pages), and
it copies the previous `status_code` forward, so a page whose last status was 404
or 301 is inserted already invisible to B1.

Skipped automatically:
  * URLs that already have a pending (`catalogued=0`) row — no duplicate work
  * URLs whose newest inventory row carries a dead/redirect status_code
  * URLs never seen in the inventory (the Airtable sync, A1, owns inserting those)
  * Anything passed in `exclude_urls`

Batches are drained by the next daily run, which has NO url cap — it processes
the whole pending queue at concurrency 10. So batch size is set here, by how many
rows get inserted. Mark 1,000, let the daily run finish, then mark the next.

Re-running is safe: URLs from the previous batch are still `catalogued=0` until
the daily job finishes them, and once it does their extract is dated today, which
sorts them last under the default staleness ordering.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Iterable, Optional

from sqlalchemy import text

from app.models.db import get_session
from app.services.url_normalize import normalize_url as normalize_sem_url
from app.utils.canonical import normalize_url as canonical_key

# B1 only selects status_code IN (0, 200); anything else is a dead/redirect row.
LIVE_STATUS = (0, 200)
MAX_LIMIT = 5000
_INSERT_CHUNK = 200

SKIP_REASONS = (
    "already_pending",
    "excluded",
    "dead_per_db",
    "not_in_inventory",
)


def url_key(url: str) -> str:
    """Comparison key so Airtable, inventory and scan URLs match on the same shape."""
    try:
        return canonical_key(url)
    except Exception:  # noqa: BLE001
        return (url or "").strip()


def collect_airtable_urls(domain: Optional[str] = None) -> list[str]:
    """Landing pages + CMS variant URLs from Airtable, deduped, order preserved."""
    from app.services.airtable import airtable_service  # noqa: PLC0415

    if airtable_service is None:
        raise RuntimeError("AIRTABLE_PAT not configured — cannot read the URL list.")

    seen: set[str] = set()
    urls: list[str] = []
    for rec in airtable_service.fetch_all_records():
        candidates = [rec.get("landing_page")]
        if rec.get("new_cms_variant"):
            candidates.append(rec.get("new_cms_url"))
        for raw in candidates:
            url = (raw or "").strip()
            if not url:
                continue
            if domain and domain.lower() not in url.lower():
                continue
            k = url_key(url)
            if k in seen:
                continue
            seen.add(k)
            urls.append(url)
    return urls


def load_inventory_state() -> tuple[set[str], set[str], dict[str, dict[str, Any]]]:
    """(pending_keys, dead_in_db_keys, latest_row_by_key).

    `latest_row_by_key` is the newest inventory row per URL, used both to detect
    dead status and to copy metadata onto the new version row.
    """
    pending: set[str] = set()
    latest: dict[str, dict[str, Any]] = {}

    with get_session() as session:
        for row in session.execute(
            text("SELECT DISTINCT url FROM pages_sem_inventory WHERE catalogued = 0")
        ):
            pending.add(url_key(row[0] or ""))

        # One row per url (the newest), rather than the whole version history.
        rows = session.execute(
            text(
                """
                SELECT id, page_id, url, canonical_url, url_normalized, status_code,
                       vertical, primary_category, brand, channel, team, department,
                       page_status, airtable_id
                FROM (
                    SELECT *, ROW_NUMBER() OVER (
                               PARTITION BY url ORDER BY id DESC
                           ) AS rn
                    FROM pages_sem_inventory
                ) t
                WHERE rn = 1
                """
            )
        ).mappings()
        for row in rows:
            k = url_key(row["url"] or "")
            if not k:
                continue
            # Distinct raw URLs can share a normalized key; keep the newest row.
            current = latest.get(k)
            if current is None or row["id"] > current["id"]:
                latest[k] = dict(row)

    dead_in_db = {
        k for k, r in latest.items() if (r.get("status_code") or 0) not in LIVE_STATUS
    }
    return pending, dead_in_db, latest


def load_extract_dates() -> dict[str, str]:
    """Newest extract date per URL key, for staleness ordering."""
    out: dict[str, str] = {}
    with get_session() as session:
        for row in session.execute(
            text("SELECT url, MAX(created_at) AS newest FROM page_ai_extracts GROUP BY url")
        ).mappings():
            k = url_key(row["url"] or "")
            if k and (k not in out or (row["newest"] or "") > out[k]):
                out[k] = row["newest"] or ""
    return out


def load_hidden_page_ids() -> set[str]:
    """Page IDs whose latest SEM extract contains a non-active listing.

    The dashboard's ``hidden_listings=yes`` filter uses this same definition:
    at least one object in ``data.listings`` has ``hidden=true``. Only the
    newest extract per page_id is considered so a historical hidden product
    does not keep a currently all-active page in the queue.
    """
    with get_session() as session:
        dialect = session.bind.dialect.name
        if dialect == "sqlite":
            hidden_predicate = (
                "CAST(e.data AS TEXT) LIKE '%\"hidden\": true%' "
                "OR CAST(e.data AS TEXT) LIKE '%\"hidden\":true%'"
            )
        else:
            hidden_predicate = (
                "COALESCE(JSON_CONTAINS("
                "JSON_EXTRACT(e.data, '$.listings'), '{\"hidden\": true}'"
                "), 0) = 1"
            )
        rows = session.execute(
            text(
                f"""
                SELECT DISTINCT e.page_id
                FROM page_ai_extracts e
                JOIN (
                    SELECT page_id, MAX(id) AS max_id
                    FROM page_ai_extracts
                    GROUP BY page_id
                ) latest
                  ON latest.page_id = e.page_id
                 AND latest.max_id = e.id
                WHERE e.page_id IS NOT NULL
                  AND {hidden_predicate}
                """
            )
        )
        return {str(row[0]) for row in rows if row[0]}


def load_missing_product_status_page_ids() -> set[str]:
    """Page IDs whose latest extract has listings but no ``hidden`` field."""
    with get_session() as session:
        dialect = session.bind.dialect.name
        if dialect == "sqlite":
            predicate = (
                "(CAST(e.data AS TEXT) LIKE '%\"listings\": [{%' "
                "OR CAST(e.data AS TEXT) LIKE '%\"listings\":[{%') "
                "AND CAST(e.data AS TEXT) NOT LIKE '%\"hidden\"%'"
            )
        else:
            predicate = (
                "COALESCE(JSON_LENGTH(JSON_EXTRACT(e.data, '$.listings')), 0) > 0 "
                "AND COALESCE(JSON_CONTAINS_PATH("
                "e.data, 'one', '$.listings[0].hidden'"
                "), 0) = 0"
            )
        rows = session.execute(
            text(
                f"""
                SELECT DISTINCT e.page_id
                FROM page_ai_extracts e
                JOIN (
                    SELECT page_id, MAX(id) AS max_id
                    FROM page_ai_extracts
                    GROUP BY page_id
                ) latest
                  ON latest.page_id = e.page_id
                 AND latest.max_id = e.id
                WHERE e.page_id IS NOT NULL
                  AND {predicate}
                """
            )
        )
        return {str(row[0]) for row in rows if row[0]}


def load_latest_airtable_live_rows() -> list[dict[str, Any]]:
    """Latest catalogued Airtable row per page_id, HTTP 200 — mirrors the UI.

    ``query_pages`` lists ONE row per ``page_id`` (newest ``catalogued=1`` row,
    scoped to Airtable inside the subquery). Grouping by URL instead collapses
    duplicate identities that share a path, so a URL with several ``page_id``s
    contributes one candidate and the rest look absent from the inventory.
    """
    with get_session() as session:
        rows = session.execute(
            text(
                """
                SELECT t.id, t.page_id, t.url, t.canonical_url, t.status_code,
                       t.vertical, t.primary_category, t.brand, t.channel,
                       t.team, t.department, t.page_status, t.airtable_id
                FROM pages_sem_inventory t
                INNER JOIN (
                    SELECT page_id, MAX(id) AS max_id
                    FROM pages_sem_inventory
                    WHERE catalogued = 1 AND airtable_id IS NOT NULL
                    GROUP BY page_id
                ) x ON t.id = x.max_id
                WHERE t.status_code = 200
                """
            )
        ).mappings()
        return [dict(row) for row in rows]


def _insert_rows(rows: list[dict[str, Any]]) -> int:
    today = date.today()
    inserted = 0
    with get_session() as session:
        for i in range(0, len(rows), _INSERT_CHUNK):
            chunk = rows[i : i + _INSERT_CHUNK]
            for row in chunk:
                store_url = row["url"]
                store_canonical = row["canonical_url"] or store_url
                store_nrm = normalize_sem_url(store_url) or store_url
                session.execute(
                    text(
                        """
                        INSERT INTO pages_sem_inventory
                          (page_id, url, canonical_url, url_normalized, status_code,
                           catalogued, brand_list, product_list, first_seen, last_seen,
                           vertical, primary_category, brand, channel, team,
                           department, page_status, airtable_id)
                        VALUES
                          (:page_id, :url, :canonical_url, :url_normalized, 0,
                           0, '[]', '[]', :today, :today,
                           :vertical, :primary_category, :brand, :channel, :team,
                           :department, :page_status, :airtable_id)
                        """
                    ),
                    {
                        "page_id": row["page_id"],
                        "url": store_url,
                        "canonical_url": store_canonical,
                        "url_normalized": store_nrm,
                        "today": today,
                        "vertical": row.get("vertical"),
                        "primary_category": row.get("primary_category"),
                        "brand": row.get("brand"),
                        "channel": row.get("channel"),
                        "team": row.get("team"),
                        "department": row.get("department"),
                        "page_status": row.get("page_status"),
                        "airtable_id": row.get("airtable_id"),
                    },
                )
            session.commit()
            inserted += len(chunk)
    return inserted


def _insert_batch(batch: list[str], latest: dict[str, dict[str, Any]]) -> int:
    """URL-keyed entry point kept for the Airtable / hidden-listing selectors."""
    rows: list[dict[str, Any]] = []
    for url in batch:
        row = dict(latest[url_key(url)])
        row["url"] = row.get("url") or url
        rows.append(row)
    return _insert_rows(rows)


def mark_hidden_recatalogue_batch(
    *,
    limit: int = 5000,
    apply: bool = False,
    include_urls: bool = True,
) -> dict[str, Any]:
    """Queue SEM pages whose latest extract has ``listings[].hidden=true``.

    This is intentionally a one-shot selector, not a persistent rule. Once B1
    finishes, calling it again will select pages that still have hidden
    products and queue them again.
    """
    limit = max(0, min(int(limit), MAX_LIMIT))
    hidden_page_ids = load_hidden_page_ids()
    pending, dead_in_db, latest = load_inventory_state()

    skipped = {
        "already_pending": 0,
        "dead_per_db": 0,
        "not_in_inventory": 0,
    }
    candidates: list[tuple[str, int]] = []
    inventory_page_ids: set[str] = set()

    for key, row in latest.items():
        page_id = str(row.get("page_id") or "")
        if page_id:
            inventory_page_ids.add(page_id)
        if page_id not in hidden_page_ids:
            continue
        if key in pending:
            skipped["already_pending"] += 1
        elif key in dead_in_db:
            skipped["dead_per_db"] += 1
        else:
            candidates.append((row["url"], int(row["id"])))

    # Keep deterministic newest-inventory order; the limit only matters if the
    # population exceeds the API's 5,000-row safety cap.
    candidates.sort(key=lambda item: item[1], reverse=True)
    batch = [url for url, _row_id in candidates[:limit]]
    skipped["not_in_inventory"] = len(hidden_page_ids - inventory_page_ids)

    result: dict[str, Any] = {
        "apply": apply,
        "definition": "latest page_ai_extracts.data.listings contains hidden=true",
        "hidden_pages": len(hidden_page_ids),
        "eligible": len(candidates),
        "limit": limit,
        "batch_size": len(batch),
        "remaining_after_batch": max(0, len(candidates) - len(batch)),
        "skipped": skipped,
        "marked": 0,
    }
    if include_urls:
        result["urls"] = batch

    if not apply:
        result["note"] = (
            "Dry run. Re-send with apply=true to insert catalogued=0 rows. "
            "The next daily run drains them in phase B1."
        )
        return result

    result["marked"] = _insert_batch(batch, latest) if batch else 0
    result["note"] = (
        "Queued with catalogued=0, status_code=0. The next daily run (phase B1) "
        "will re-catalogue this hidden-listing population."
    )
    return result


def mark_missing_product_status_recatalogue_batch(
    *,
    limit: int = 5000,
    apply: bool = False,
    include_urls: bool = True,
) -> dict[str, Any]:
    """Queue Airtable, HTTP-200 SEM pages whose latest extract lacks ``hidden``.

    This matches the dashboard filters Source=Airtable, HTTP=200 and Product
    status=Missing. Page status is intentionally unrestricted (dashboard All).
    """
    limit = max(0, min(int(limit), MAX_LIMIT))
    missing_page_ids = load_missing_product_status_page_ids()
    pending, _dead_in_db, _latest = load_inventory_state()
    live_rows = load_latest_airtable_live_rows()

    skipped = {
        "already_pending": 0,
        "not_missing_status": 0,
        "duplicate_page_ids": 0,
    }
    candidates: list[dict[str, Any]] = []
    seen_urls: set[str] = set()

    for row in sorted(live_rows, key=lambda r: int(r["id"]), reverse=True):
        if str(row.get("page_id") or "") not in missing_page_ids:
            skipped["not_missing_status"] += 1
            continue
        key = url_key(row["url"] or "")
        if key in pending:
            skipped["already_pending"] += 1
        elif key in seen_urls:
            # Duplicate identities share a path; recatalogue the URL once.
            skipped["duplicate_page_ids"] += 1
        else:
            seen_urls.add(key)
            candidates.append(row)

    batch = candidates[:limit]

    result: dict[str, Any] = {
        "apply": apply,
        "definition": (
            "latest extract has listings but no listings[0].hidden; latest "
            "catalogued inventory row per page_id is Airtable-linked and HTTP 200"
        ),
        "missing_pages": len(missing_page_ids),
        "airtable_live_page_ids": len(live_rows),
        "eligible": len(candidates),
        "limit": limit,
        "batch_size": len(batch),
        "remaining_after_batch": max(0, len(candidates) - len(batch)),
        "skipped": skipped,
        "marked": 0,
    }
    if include_urls:
        result["urls"] = [row["url"] for row in batch]

    if not apply:
        result["note"] = (
            "Dry run. Re-send with apply=true to insert catalogued=0 rows, then "
            "POST /admin/catalogue-pending to run them in the backend."
        )
        return result

    result["marked"] = _insert_rows(batch) if batch else 0
    result["note"] = (
        "Queued with catalogued=0, status_code=0. POST /admin/catalogue-pending "
        "to re-catalogue this Product status=Missing population now."
    )
    return result


def mark_recatalogue_batch(
    *,
    limit: int = 1000,
    apply: bool = False,
    domain: Optional[str] = None,
    order: str = "stale",
    exclude_urls: Optional[Iterable[str]] = None,
    preview: int = 10,
) -> dict[str, Any]:
    """Select (and optionally queue) the next batch of URLs to re-catalogue.

    order: "stale" = oldest extract first (default), "airtable" = Airtable order.
    Blocking DB/Airtable work — call from a thread in async contexts.
    """
    limit = max(0, min(int(limit), MAX_LIMIT))
    if order not in ("stale", "airtable"):
        raise ValueError(f"order must be 'stale' or 'airtable', got {order!r}")

    excluded_keys = {url_key(u) for u in (exclude_urls or []) if (u or "").strip()}

    urls = collect_airtable_urls(domain)
    pending, dead_in_db, latest = load_inventory_state()
    extract_dates = load_extract_dates() if order == "stale" else {}

    skipped = dict.fromkeys(SKIP_REASONS, 0)
    candidates: list[tuple[str, str]] = []  # (url, newest extract date)

    for url in urls:
        k = url_key(url)
        if k in pending:
            skipped["already_pending"] += 1
        elif k in excluded_keys:
            skipped["excluded"] += 1
        elif k in dead_in_db:
            skipped["dead_per_db"] += 1
        elif k not in latest:
            skipped["not_in_inventory"] += 1
        else:
            candidates.append((url, extract_dates.get(k, "")))

    if order == "stale":
        candidates.sort(key=lambda c: c[1])

    selected = candidates[:limit]
    batch = [u for u, _ in selected]

    result: dict[str, Any] = {
        "apply": apply,
        "order": order,
        "domain": domain,
        "limit": limit,
        "airtable_urls": len(urls),
        "eligible": len(candidates),
        "batch_size": len(batch),
        "remaining_after_batch": max(0, len(candidates) - len(batch)),
        "skipped": skipped,
        "preview": [
            {"url": u, "last_extract": (stamp or "")[:10] or None}
            for u, stamp in selected[: max(0, preview)]
        ],
        "urls": batch,
    }

    if not apply:
        result["marked"] = 0
        result["note"] = "Dry run. Re-send with apply=true to queue this batch."
        return result

    result["marked"] = _insert_batch(batch, latest) if batch else 0
    result["note"] = (
        "Queued with catalogued=0, status_code=0. The next daily run (phase B1) "
        "drains the whole pending queue at concurrency 10."
    )
    return result
