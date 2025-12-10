#!/usr/bin/env python3
"""
Export all URLs from Airtable to CSV
"""
import csv
import sys
import os
from datetime import datetime

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.airtable import AirtableService


def export_urls():
    """Export all Airtable URLs to CSV"""
    print("🔄 Fetching records from Airtable...")
    
    # Initialize service
    service = AirtableService()
    
    # Fetch all records
    records = service.fetch_all_records()
    
    if not records:
        print("❌ No records found")
        return
    
    # Create output filename with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_file = f"airtable_urls_export_{timestamp}.csv"
    
    print(f"📝 Writing {len(records)} records to {output_file}...")
    
    # Write to CSV
    with open(output_file, 'w', newline='', encoding='utf-8') as f:
        fieldnames = [
            'landing_page',
            'primary_category',
            'vertical',
            'channel',
            'team',
            'brand',
            'page_status',
            'airtable_record_id'
        ]
        
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction='ignore')
        writer.writeheader()
        
        for record in records:
            # Only write records with landing_page
            if record.get('landing_page'):
                writer.writerow(record)
    
    print(f"✅ Export complete: {output_file}")
    print(f"📊 Total URLs: {len(records)}")
    
    # Print summary stats
    categories = {}
    verticals = {}
    statuses = {}
    
    for record in records:
        cat = record.get('primary_category', 'Unknown')
        vert = record.get('vertical', 'Unknown')
        status = record.get('page_status', 'Unknown')
        
        categories[cat] = categories.get(cat, 0) + 1
        verticals[vert] = verticals.get(vert, 0) + 1
        statuses[status] = statuses.get(status, 0) + 1
    
    print("\n📈 Summary:")
    print(f"   Categories: {len(categories)}")
    print(f"   Verticals: {len(verticals)}")
    print(f"   Statuses: {statuses}")


if __name__ == "__main__":
    export_urls()



