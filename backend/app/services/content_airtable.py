"""
Airtable integration for the Content Catalogue.

Parallel to app.services.airtable but reads the SEO/Content table (configured
as AIRTABLE_SEO_TABLE_ID). Provides:
  - field-name diagnostic (so we can confirm column names before sync)
  - bulk fetch with `cell_format="string"` so linked-record fields return
    human-readable names instead of `rec...` IDs
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from loguru import logger
from pyairtable import Table

from app.core.config import settings


class ContentAirtableService:
    """Service for the Content Catalogue Airtable table."""

    def __init__(self):
        if not settings.airtable_pat:
            raise ValueError("AIRTABLE_PAT environment variable is required")
        if not settings.airtable_seo_table_id:
            raise ValueError("AIRTABLE_SEO_TABLE_ID environment variable is required")
        base_id = settings.airtable_seo_base_id or settings.airtable_base_id
        if not base_id:
            raise ValueError("AIRTABLE_SEO_BASE_ID (or AIRTABLE_BASE_ID) is required")

        self.table = Table(
            settings.airtable_pat,
            base_id,
            settings.airtable_seo_table_id,
        )

        # Field mapping for the SEO/Content Catalogue table. Brand, status, and
        # department aren't tracked on content pages — only URL + vertical +
        # category + channel + team. First non-empty candidate wins.
        self.field_candidates: Dict[str, List[str]] = {
            "landing_page":     ["URL"],
            "vertical":         ["DE: Page Vertical Name"],
            "primary_category": ["DE: Page Category Name"],
            "channel":          ["Channel (from Team)"],
            "team":             ["Team"],
            "page_type":        ["DE: Page Type"],
        }

    def sample_field_names(self, max_records: int = 5) -> Dict[str, Any]:
        """Return the set of field names actually present in the table."""
        rows = self.table.all(max_records=max_records)
        all_keys: set[str] = set()
        samples: List[Dict[str, Any]] = []
        for r in rows:
            fields = r.get("fields", {})
            all_keys.update(fields.keys())
            samples.append({"id": r.get("id"), "field_keys": sorted(fields.keys())})
        return {
            "all_field_names_seen": sorted(all_keys),
            "samples": samples,
        }

    def fetch_all_records(self, resolve_linked_names: bool = True) -> List[Dict[str, Any]]:
        """Fetch every record and map to our internal field names."""
        try:
            logger.info("Fetching content-catalogue records from Airtable")
            kwargs: Dict[str, Any] = {}
            if resolve_linked_names:
                kwargs.update({
                    "cell_format": "string",
                    "time_zone": "Etc/UTC",
                    "user_locale": "en-us",
                })
            records = self.table.all(**kwargs)
            logger.info(f"Retrieved {len(records)} records from content Airtable")
            return [self._transform_record(r) for r in records]
        except Exception as e:
            logger.error(f"Error fetching content Airtable records: {e}")
            raise

    def _transform_record(self, record: Dict[str, Any]) -> Dict[str, Any]:
        fields = record.get("fields", {})
        out: Dict[str, Any] = {"airtable_record_id": record.get("id")}
        for target, candidates in self.field_candidates.items():
            value = None
            for key in candidates:
                if key in fields and fields[key] not in (None, ""):
                    value = fields[key]
                    break
            if value is None:
                continue
            if isinstance(value, list) and len(value) == 1:
                value = value[0]
            if isinstance(value, str):
                value = value.strip()
            out[target] = value
        return out


# Global instance (None if config is missing — caller should handle)
content_airtable_service: Optional[ContentAirtableService]
try:
    _has_base = bool(settings.airtable_seo_base_id or settings.airtable_base_id)
    content_airtable_service = (
        ContentAirtableService()
        if settings.airtable_pat and settings.airtable_seo_table_id and _has_base
        else None
    )
except Exception as _e:
    logger.warning(f"ContentAirtableService init skipped: {_e}")
    content_airtable_service = None
