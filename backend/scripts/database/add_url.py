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
import sqlalchemy as sa
from loguru import logger

def normalize_url(url: str) -> str:
    """Normalize URL for comparison."""
    if not url:
        return ""
    url = url.lower().strip()
    url = url.replace('https://', 'http://')
    url = url.rstrip('/')
    if url.startswith('http://forbes.com'):
        url = url.replace('http://forbes.com', 'http://www.forbes.com')
    return url

def add_url(url: str):
    """
    Add a URL to the database (or show its status if it already exists)
    """
    logger.info(f"Checking URL: {url}")
    
    normalized = normalize_url(url)
    
    with get_session() as session:
        # Check if URL already exists
        existing = session.execute(sa.text("""
            SELECT page_id, catalogued, status_code, page_status, airtable_id, last_seen
            FROM pages_sem_inventory
            WHERE url = :url
            ORDER BY last_seen DESC
            LIMIT 1
        """), {"url": url.rstrip('/')}).fetchone()
        
        if existing:
            page_id, catalogued, status_code, page_status, airtable_id, last_seen = existing
            print("\n" + "="*80)
            print("✅ URL ALREADY EXISTS IN DATABASE")
            print("="*80 + "\n")
            print(f"URL: {url}")
            print(f"Page ID: {page_id}")
            print(f"Catalogued: {'✅ YES' if catalogued else '❌ NO'}")
            print(f"Status Code: {status_code}")
            print(f"Page Status: {page_status or 'NULL'}")
            print(f"Airtable ID: {airtable_id or 'NULL'}")
            print(f"Last Seen: {last_seen}")
            
            if catalogued:
                print("\n✨ This page is already catalogued!")
            else:
                print("\n⏳ This page is in the queue to be catalogued")
            
            return {"exists": True, "catalogued": bool(catalogued)}
        
        # URL doesn't exist, add it
        print("\n" + "="*80)
        print("➕ ADDING NEW URL TO DATABASE")
        print("="*80 + "\n")
        
        # Generate page_id
        # Use unified_ if possible, otherwise generate hash-based
        max_id_result = session.execute(sa.text(
            "SELECT MAX(CAST(SUBSTRING(page_id, 9) AS UNSIGNED)) FROM pages_sem_inventory WHERE page_id LIKE 'unified_%'"
        )).scalar()
        next_id = (max_id_result or 0) + 1
        page_id = f"unified_{next_id:06d}"
        
        # Determine vertical and category from URL
        vertical = None
        category = None
        if '/health/' in url.lower():
            vertical = 'Health'
        elif '/advisor/' in url.lower():
            vertical = 'Money'
        
        # Insert the URL
        session.execute(sa.text("""
            INSERT INTO pages_sem_inventory 
            (page_id, url, canonical_url, status_code, catalogued, vertical, primary_category)
            VALUES (:page_id, :url, :canonical_url, 0, 0, :vertical, :category)
        """), {
            "page_id": page_id,
            "url": url.rstrip('/'),
            "canonical_url": url.rstrip('/'),
            "vertical": vertical,
            "category": category
        })
        
        session.commit()
        
        print(f"✅ Added URL to database")
        print(f"   Page ID: {page_id}")
        print(f"   URL: {url}")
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






