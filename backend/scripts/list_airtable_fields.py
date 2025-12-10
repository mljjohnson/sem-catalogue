#!/usr/bin/env python3
"""
List all field names from the Airtable table
"""
import sys
import os

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from pyairtable import Table
from app.core.config import settings


def list_fields():
    """List all field names from Airtable table"""
    print("🔄 Connecting to Airtable...")
    
    # Connect to table
    table = Table(settings.airtable_pat, settings.airtable_base_id, settings.airtable_table_id)
    
    print("📊 Fetching sample records to extract field names...")
    
    # Fetch just a few records to get field names
    records = table.all(max_records=10, view=settings.airtable_view_id)
    
    if not records:
        print("❌ No records found")
        return
    
    # Collect all unique field names across records
    all_fields = set()
    for record in records:
        fields = record.get('fields', {})
        all_fields.update(fields.keys())
    
    # Sort for readability
    sorted_fields = sorted(all_fields)
    
    print(f"\n✅ Found {len(sorted_fields)} fields in Airtable:\n")
    print("=" * 80)
    
    for i, field_name in enumerate(sorted_fields, 1):
        # Show sample value from first record that has this field
        sample_value = None
        for record in records:
            if field_name in record.get('fields', {}):
                sample_value = record['fields'][field_name]
                break
        
        # Truncate long values
        if sample_value:
            sample_str = str(sample_value)
            if len(sample_str) > 60:
                sample_str = sample_str[:60] + "..."
            print(f"{i:3d}. {field_name:40s} (e.g., {sample_str})")
        else:
            print(f"{i:3d}. {field_name}")
    
    print("=" * 80)
    
    # Show our current field mappings for comparison
    print("\n📋 Current field mappings in our code:")
    print("=" * 80)
    from app.services.airtable import AirtableService
    service = AirtableService()
    for airtable_field, our_field in service.field_mappings.items():
        status = "✓" if airtable_field in all_fields else "✗ MISSING"
        print(f"   {status} {airtable_field:40s} -> {our_field}")
    print("=" * 80)


if __name__ == "__main__":
    list_fields()



