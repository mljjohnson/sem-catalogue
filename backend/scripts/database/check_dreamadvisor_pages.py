#!/usr/bin/env python3
"""
Check what dreamadvisor pages exist in Airtable
"""
import sys
import os
from pathlib import Path

# Add backend to path
backend_dir = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(backend_dir))

from app.services.airtable import airtable_service
from loguru import logger

def check_dreamadvisor_pages():
    """
    Check for dreamadvisor pages in Airtable
    """
    logger.info("Fetching all pages from Airtable...")
    
    try:
        # Get all pages from Airtable
        all_pages = airtable_service.fetch_all_records()
        logger.info(f"✅ Found {len(all_pages)} total pages in Airtable")
        
        # Filter for dreamadvisor
        dreamadvisor_pages = []
        for page in all_pages:
            url = page.get('landing_page', '')
            if 'dreamadvisor' in url.lower():
                dreamadvisor_pages.append({
                    'airtable_id': page.get('airtable_record_id'),
                    'url': url,
                    'page_status': page.get('page_status'),
                    'vertical': page.get('vertical'),
                    'primary_category': page.get('primary_category'),
                })
        
        # Display results
        print("\n" + "="*80)
        print(f"DREAMADVISOR PAGES IN AIRTABLE: {len(dreamadvisor_pages)}")
        print("="*80 + "\n")
        
        if dreamadvisor_pages:
            for i, page in enumerate(dreamadvisor_pages, 1):
                print(f"{i}. {page['url']}")
                print(f"   Status: {page['page_status']}")
                print(f"   Vertical: {page['vertical']}")
                print(f"   Category: {page['primary_category']}")
                print(f"   Airtable ID: {page['airtable_id']}")
                print()
        else:
            print("No dreamadvisor pages found in Airtable")
        
        return dreamadvisor_pages
        
    except Exception as e:
        logger.error(f"Error checking dreamadvisor pages: {e}")
        raise

if __name__ == "__main__":
    check_dreamadvisor_pages()

