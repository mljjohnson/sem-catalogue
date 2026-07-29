#!/usr/bin/env python3
"""
Add a URL to the database for cataloguing
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.models.db import get_session
from app.services.url_normalize import normalize_url
import sqlalchemy as sa
from loguru import logger

def add_url(url: str):
    """
    Add a URL to the database (or show its status if it already exists)
    """
    logger.info(f"Checking URL: {url}")

    nrm = normalize_url(url) or url.strip().rstrip("/")

    with get_session() as session:
        # Match any string form of the same canonical URL so we don't mint a
        # second page_id (SEM list shows one row per page_id → UI duplicates).
        existing = session.execute(sa.text("""
            SELECT page_id, catalogued, status_code, page_status, airtable_id, last_seen
            FROM pages_sem_inventory
            WHERE url = :url OR canonical_url = :url
               OR url = :nrm OR canonical_url = :nrm
               OR url_normalized = :nrm
            ORDER BY id DESC
            LIMIT 1
        """), {"url": url.strip(), "nrm": nrm}).fetchone()

        if existing:
            page_id, catalogued, status_code, page_status, airtable_id, last_seen = existing
            print("\n" + "="*80)
            print("URL ALREADY EXISTS IN DATABASE")
            print("="*80 + "\n")
            print(f"URL: {url}")
            print(f"Page ID: {page_id}")
            print(f"Catalogued: {'YES' if catalogued else 'NO'}")
            print(f"Status Code: {status_code}")
            print(f"Page Status: {page_status or 'NULL'}")
            print(f"Airtable ID: {airtable_id or 'NULL'}")
            print(f"Last Seen: {last_seen}")

            if catalogued:
                print("\nThis page is already catalogued!")
            else:
                print("\nThis page is in the queue to be catalogued")

            return {"exists": True, "catalogued": bool(catalogued)}

        print("\n" + "="*80)
        print("ADDING NEW URL TO DATABASE")
        print("="*80 + "\n")

        max_id_result = session.execute(sa.text(
            "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
        )).scalar()
        next_id = (max_id_result or 0) + 1
        page_id = f"unified_{next_id:06d}"

        vertical = None
        category = None
        if '/health/' in url.lower():
            vertical = 'Health'
        elif '/advisor/' in url.lower():
            vertical = 'Money'

        session.execute(sa.text("""
            INSERT INTO pages_sem_inventory
            (page_id, url, canonical_url, url_normalized, status_code, catalogued,
             vertical, primary_category)
            VALUES (:page_id, :url, :canonical_url, :url_normalized, 0, 0,
                    :vertical, :category)
        """), {
            "page_id": page_id,
            "url": nrm,
            "canonical_url": nrm,
            "url_normalized": nrm,
            "vertical": vertical,
            "category": category
        })

        session.commit()

        print(f"Added URL to database")
        print(f"   Page ID: {page_id}")
        print(f"   URL: {nrm}")
        print(f"   Vertical: {vertical or 'Not set'}")
        print(f"   Status: Uncatalogued (will be processed on next cataloguer run)")
        print(f"\nRun this to process it:")
        print(f"   python -m app.tools.process_uncatalogued --count 1 --concurrency 1")

        return {"exists": False, "added": True, "page_id": page_id}

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python add_url.py <url>")
        sys.exit(1)
    
    url = sys.argv[1]
    add_url(url)






