from datetime import date
from pathlib import Path
from typing import List

import json
import sqlalchemy as sa
from fastapi import APIRouter, HTTPException

from app.models.db import get_session
from app.models.tables import PageSEMInventory
from app.utils.canonical import normalize_url


router = APIRouter(prefix="/utils")


@router.post("/recataloguer-ondemand-list")
def recataloguer_ondemand_list() -> dict:
    """
    On-demand recatalogue for a predefined list of URLs.

    This endpoint:
      - Reads a static JSON file containing URLs to recatalogue
        (e.g. backend/data/static/recatalogue_ondemand_urls.json)
      - For each URL, finds the latest SEM record (normalized URL match)
      - Inserts a NEW uncatalogued row (catalogued=0, status_code=0),
        copying all relevant fields (page_id, category, vertical, Airtable fields, etc.)
      - Does NOT skip any URLs (even if already catalogued or pending today)

    Daily tasks will then pick up these new uncatalogued rows and recatalogue
    them as part of the normal LLM cataloguing pipeline.
    """
    # Location of the static URL list. Expected JSON shape: { "urls": ["https://...", ...] }
    static_path = Path(__file__).resolve().parents[2] / "data" / "static" / "recatalogue_ondemand_urls.json"

    if not static_path.exists():
        raise HTTPException(
            status_code=500,
            detail=f"Static URL list not found at {static_path}. Please create a JSON file with shape: {{ 'urls': ['https://...', ...] }}",
        )

    try:
        payload = json.loads(static_path.read_text(encoding="utf-8"))
        urls: List[str] = payload.get("urls") or []
        urls = [u.strip() for u in urls if isinstance(u, str) and u.strip()]
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read URL list: {e}")

    if not urls:
        return {"status": "no_urls", "message": "URL list is empty", "marked": 0}

    today = date.today()

    marked_count = 0
    marked_normal = 0
    marked_cms = 0
    not_in_db = 0

    with get_session() as session:
        for original_url in urls:
            norm = normalize_url(original_url)

            try:
                # Get the latest record for this normalized URL
                latest = session.execute(
                    sa.text(
                        """
                        SELECT page_id, url, canonical_url, primary_category, vertical,
                               template_type, airtable_id, channel, team, brand, page_status
                        FROM pages_sem_inventory
                        WHERE url = :norm_url
                        ORDER BY last_seen DESC
                        LIMIT 1
                        """
                    ),
                    {"norm_url": norm},
                ).fetchone()

                if not latest:
                    not_in_db += 1
                    continue

                (
                    page_id,
                    db_url,
                    canonical_url,
                    primary_category,
                    vertical,
                    template_type,
                    airtable_id,
                    channel,
                    team,
                    brand,
                    page_status,
                ) = latest

                # Insert a new uncatalogued record for this URL.
                # url_normalized mirrors `url` (both are produced by
                # app.utils.canonical.normalize_url) so the brand-coverage
                # report can JOIN page_publish_status without missing new rows.
                session.execute(
                    sa.text(
                        """
                        INSERT INTO pages_sem_inventory
                        (page_id, url, url_normalized, canonical_url, status_code, primary_category, vertical,
                         template_type, has_coupons, has_promotions, brand_list, brand_positions,
                         product_list, product_positions, first_seen, last_seen, sessions,
                         airtable_id, channel, team, brand, catalogued, page_status)
                        VALUES
                        (:page_id, :url, :url_normalized, :canonical_url, 0, :primary_category, :vertical,
                         :template_type, 0, 0, '[]', NULL,
                         '[]', NULL, :today, :today, NULL,
                         :airtable_id, :channel, :team, :brand, 0, :page_status)
                        """
                    ),
                    {
                        "page_id": page_id,
                        "url": norm,
                        "url_normalized": norm,
                        "canonical_url": canonical_url or norm,
                        "primary_category": primary_category,
                        "vertical": vertical,
                        "template_type": template_type,
                        "airtable_id": airtable_id,
                        "channel": channel,
                        "team": team,
                        "brand": brand,
                        "page_status": page_status,
                        "today": today,
                    },
                )

                marked_count += 1
                if "?check=b" in norm:
                    marked_cms += 1
                else:
                    marked_normal += 1

            except Exception as e:
                # Log and continue; don't abort whole batch
                import logging

                logger = logging.getLogger(__name__)
                logger.error(f"Failed to mark URL for recatalogue ({original_url} -> {norm}): {e}")

        session.commit()

    return {
        "status": "ok",
        "input_urls": len(urls),
        "marked": marked_count,
        "marked_normal": marked_normal,
        "marked_cms_variant": marked_cms,
        "not_found_in_db": not_in_db,
        "static_path": str(static_path),
        "description": (
            "On-demand recatalogue: new uncatalogued SEM rows inserted for URLs in the static list. "
            "Daily tasks will recatalogue these URLs on the next run."
        ),
    }


