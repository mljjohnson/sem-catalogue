"""
Check new_cms_variant flag for specific URLs in Airtable
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.services.airtable import airtable_service

def main():
    test_urls = [
        "https://www.forbes.com/advisor/l/best-vpn-services/",
        "https://www.forbes.com/advisor/l/best-vpn-services",
        "https://www.forbes.com/advisor/l/best-vpn-services?check=b"
    ]
    
    print("=" * 80)
    print("CHECKING new_cms_variant FLAG IN AIRTABLE")
    print("=" * 80)
    
    print("\nFetching Airtable records...")
    records = airtable_service.fetch_all_records()
    print(f"✓ Fetched {len(records)} records\n")
    
    print("-" * 80)
    
    for test_url in test_urls:
        print(f"\nSearching for: {test_url}")
        
        # Try to find exact match
        found = False
        for record in records:
            landing_page = record.get("landing_page")
            new_cms_url = record.get("new_cms_url")
            
            # Check if URL matches landing_page or new_cms_url
            if landing_page and (landing_page == test_url or landing_page.rstrip('/') == test_url.rstrip('/')):
                found = True
                print(f"  ✓ Found as Landing Page")
                print(f"    Airtable ID: {record.get('airtable_record_id')}")
                print(f"    new_cms_variant: {record.get('new_cms_variant', False)}")
                print(f"    new_cms_url: {new_cms_url or 'NULL'}")
                print(f"    page_status: {record.get('page_status')}")
                break
            
            if new_cms_url and (new_cms_url == test_url or new_cms_url.rstrip('/') == test_url.rstrip('/')):
                found = True
                print(f"  ✓ Found as New CMS URL")
                print(f"    Airtable ID: {record.get('airtable_record_id')}")
                print(f"    landing_page: {landing_page}")
                print(f"    new_cms_variant: {record.get('new_cms_variant', False)}")
                print(f"    page_status: {record.get('page_status')}")
                break
        
        if not found:
            print(f"  ❌ Not found in Airtable")
    
    print("\n" + "=" * 80)
    print("SUMMARY OF LOGIC")
    print("=" * 80)
    print("""
Regular URL should have:
  - landing_page: https://www.forbes.com/advisor/l/best-vpn-services
  - new_cms_variant: false
  - new_cms_url: (may have check=b URL if variant exists)

check=b URL should have:
  - It's listed in new_cms_url field of the regular URL's record
  - The record's new_cms_variant should be true if active
  
Expected behavior:
  1. No check=b variant → new_cms_variant=false → only regular appears
  2. Active check=b variant → new_cms_variant=true → both appear  
  3. Retired check=b variant → new_cms_variant=false → only regular appears
    """)

if __name__ == "__main__":
    main()

