"""
Backfill airtable_id, vertical, primary_category for catalogued pages that are missing them.

Used by:
- API POST /admin/fix-all-missing-airtable-ids (calls run_fix_missing_airtable_ids)
- CLI: scripts/database/fix_all_missing_airtable_ids.py

Supports two data sources:
- Airtable API (default) - loads into memory
- Uploaded Excel/CSV - read from file, avoids API call and reduces memory
"""
import io
import logging
import os

import pandas as pd
import sqlalchemy as sa

from app.models.db import get_session
from app.services.airtable import airtable_service
from app.utils.canonical import normalize_url as canonical_normalize_url

log = logging.getLogger(__name__)


def sync_airtable_for_url(url: str) -> dict:
    """
    Look up a URL in Airtable and update the database with Airtable metadata.

    Checks both landing_page and new_cms_url (ignores new_cms_variant flag for on-demand).
    Uses canonical.normalize_url for consistency with process_url.

    Returns:
        {"found": bool, "airtable_id": str|None, "page_status": str|None, "updated": int}
    """
    if not airtable_service:
        return {"found": False, "airtable_id": None, "updated": 0}

    normalized = canonical_normalize_url(url)
    if not normalized:
        return {"found": False, "airtable_id": None, "updated": 0}

    try:
        airtable_records = airtable_service.fetch_all_records()
    except Exception as e:
        log.warning("Airtable fetch failed for sync_airtable_for_url: %s", e)
        return {"found": False, "airtable_id": None, "updated": 0}

    matching_record = None
    for record in airtable_records:
        # Check landing_page
        at_url = record.get("landing_page", "")
        if at_url and canonical_normalize_url(at_url) == normalized:
            matching_record = record
            break
        # Check new_cms_url (ignore new_cms_variant flag for on-demand - match either)
        cms_url = record.get("new_cms_url")
        if cms_url and canonical_normalize_url(cms_url) == normalized:
            matching_record = {**record, "page_status": record.get("page_status") or "Active"}
            break

    if not matching_record:
        return {"found": False, "airtable_id": None, "updated": 0}

    airtable_id = matching_record.get("airtable_record_id")
    page_status = matching_record.get("page_status")
    vertical = matching_record.get("vertical")
    primary_category = matching_record.get("primary_category")
    channel = matching_record.get("channel")
    team = matching_record.get("team")
    brand = matching_record.get("brand")

    url_clean = normalized.rstrip("/")
    url_with_slash = url_clean + "/"

    with get_session() as session:
        result = session.execute(
            sa.text("""
                UPDATE pages_sem_inventory
                SET airtable_id = :airtable_id,
                    page_status = :page_status,
                    vertical = :vertical,
                    primary_category = :category,
                    channel = :channel,
                    team = :team,
                    brand = :brand
                WHERE url = :url OR url = :url_with_slash
            """),
            {
                "airtable_id": airtable_id,
                "page_status": page_status,
                "vertical": vertical,
                "category": primary_category,
                "channel": channel,
                "team": team,
                "brand": brand,
                "url": url_clean,
                "url_with_slash": url_with_slash,
            },
        )
        session.commit()
        updated = result.rowcount or 0

    return {"found": True, "airtable_id": airtable_id, "page_status": page_status, "updated": updated}

# Column name alternatives for Airtable export (Excel/CSV from Airtable)
URL_COLS = ("DE: Landing Page", "Landing Page", "landing_page", "url", "URL")
RECORD_ID_COLS = ("Record ID", "record_id", "airtable_record_id", "id", "ID")
VERTICAL_COLS = ("DE: Vertical", "Vertical", "vertical")
CATEGORY_COLS = ("DE: Category", "primary_category", "Primary Category", "Category", "category")


def _find_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
    """Return first column name that exists (case-insensitive)."""
    cols_lower = {c.lower(): c for c in df.columns}
    for cand in candidates:
        if cand.lower() in cols_lower:
            return cols_lower[cand.lower()]
    return None


def parse_airtable_from_file(content: bytes, filename: str) -> list[dict]:
    """
    Parse Excel (.xlsx, .xls) or CSV exported from Airtable into our record format.

    Uses flexible column matching for common Airtable export column names.
    Returns list of dicts with: landing_page, airtable_record_id, vertical, primary_category.
    """
    name_lower = filename.lower() if filename else ""
    if name_lower.endswith(".csv"):
        df = pd.read_csv(io.BytesIO(content))
    elif name_lower.endswith((".xlsx", ".xls")):
        df = pd.read_excel(io.BytesIO(content))
    else:
        raise ValueError("File must be .csv, .xlsx, or .xls")

    url_col = _find_col(df, URL_COLS)
    if not url_col:
        raise ValueError(f"Could not find URL column. Expected one of: {URL_COLS}")

    record_id_col = _find_col(df, RECORD_ID_COLS)
    if not record_id_col:
        raise ValueError(f"Could not find Record ID column. Expected one of: {RECORD_ID_COLS}")

    vertical_col = _find_col(df, VERTICAL_COLS)
    category_col = _find_col(df, CATEGORY_COLS)

    records = []
    excluded_domains = ("usatoday.com", "cnn.com")
    for _, row in df.iterrows():
        url = row.get(url_col)
        if pd.isna(url) or not str(url).strip():
            continue
        url = str(url).strip()
        if any(d in url.lower() for d in excluded_domains):
            continue
        rec_id = row.get(record_id_col)
        if pd.isna(rec_id):
            continue
        def _val(col):
            if not col or col not in row.index:
                return None
            x = row[col]
            return None if pd.isna(x) else str(x).strip()

        records.append({
            "landing_page": url,
            "airtable_record_id": str(rec_id).strip(),
            "vertical": _val(vertical_col),
            "primary_category": _val(category_col),
        })
    return records


def _normalize_url(url: str) -> str:
    """Normalize URL for comparison (matches script/API logic)."""
    if not url:
        return ""
    url = url.lower().strip()
    url = url.replace("https://", "http://")
    url = url.rstrip("/")
    if url.startswith("http://forbes.com"):
        url = url.replace("http://forbes.com", "http://www.forbes.com")
    return url


def run_fix_missing_airtable_ids(
    dry_run: bool = True,
    batch_size: int | None = None,
    airtable_records: list[dict] | None = None,
) -> dict:
    """
    Fix catalogued pages that are missing airtable_id, in one batch.

    - Only updates existing rows (no inserts).
    - Updates: airtable_id, vertical, primary_category.
    - Processes at most `batch_size` rows per run (default from env FIX_AIRTABLE_BATCH_SIZE or 200).
    - airtable_records: if provided, use this instead of fetching from Airtable API (e.g. from uploaded Excel).

    Returns a dict with: fixed, not_in_airtable, remaining, batch_size, batch_processed, total_missing_before.
    """
    if batch_size is None:
        batch_size = int(os.getenv("FIX_AIRTABLE_BATCH_SIZE", "200"))

    with get_session() as session:
        total_missing = (
            session.execute(
                sa.text(
                    """
                    SELECT COUNT(*)
                    FROM pages_sem_inventory
                    WHERE catalogued = 1
                      AND airtable_id IS NULL
                    """
                )
            ).scalar()
            or 0
        )

        db_records = session.execute(
            sa.text(
                """
                SELECT url, page_id
                FROM pages_sem_inventory
                WHERE catalogued = 1
                  AND airtable_id IS NULL
                ORDER BY last_seen DESC
                LIMIT :limit
                """
            ),
            {"limit": batch_size},
        ).fetchall()

    if not db_records:
        return {
            "fixed": 0,
            "not_in_airtable": 0,
            "remaining": int(total_missing),
            "batch_size": int(batch_size),
            "batch_processed": 0,
            "total_missing_before": int(total_missing),
            "dry_run": dry_run,
        }

    if airtable_records is not None:
        log.info("Using %d records from uploaded file", len(airtable_records))
    else:
        log.info("Fetching Airtable records for fix_missing_airtable_ids...")
        airtable_records = airtable_service.fetch_all_records()
        log.info("Airtable fetch done")
    airtable_by_url: dict[str, dict] = {}
    for record in airtable_records:
        url = record.get("landing_page")
        if url:
            normalized = _normalize_url(url)
            airtable_by_url[normalized] = {
                "original_url": url,
                "airtable_id": record.get("airtable_record_id"),
                "vertical": record.get("vertical"),
                "category": record.get("primary_category"),
            }

    fixed = 0
    not_in_airtable = 0

    with get_session() as session:
        for url, page_id in db_records:
            normalized = _normalize_url(url)
            if normalized in airtable_by_url:
                at_data = airtable_by_url[normalized]
                if not dry_run:
                    url_clean = url.rstrip("/")
                    result = session.execute(
                        sa.text(
                            """
                            UPDATE pages_sem_inventory
                            SET airtable_id      = :airtable_id,
                                vertical         = :vertical,
                                primary_category = :category
                            WHERE url = :url OR url = :url_with_slash
                            """
                        ),
                        {
                            "airtable_id": at_data["airtable_id"],
                            "vertical": at_data["vertical"],
                            "category": at_data["category"],
                            "url": url_clean,
                            "url_with_slash": url_clean + "/",
                        },
                    )
                    if result.rowcount > 0:
                        fixed += result.rowcount
                        if fixed % 100 == 0:
                            session.commit()
                else:
                    fixed += 1
            else:
                not_in_airtable += 1
        if not dry_run:
            session.commit()

    remaining_after = max(int(total_missing) - len(db_records), 0)
    return {
        "fixed": int(fixed),
        "not_in_airtable": int(not_in_airtable),
        "remaining": int(remaining_after),
        "batch_size": int(batch_size),
        "batch_processed": len(db_records),
        "total_missing_before": int(total_missing),
        "dry_run": dry_run,
    }
