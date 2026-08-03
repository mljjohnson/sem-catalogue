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


def _insert_batch(batch: list[str], latest: dict[str, dict[str, Any]]) -> int:
    today = date.today()
    inserted = 0
    with get_session() as session:
        for i in range(0, len(batch), _INSERT_CHUNK):
            chunk = batch[i : i + _INSERT_CHUNK]
            for url in chunk:
                row = latest[url_key(url)]
                store_url = row["url"] or url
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
