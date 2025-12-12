"""
Check if ANY URLs with query parameters exist in BigQuery
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.services.bigquery_page_views import BigQueryPageViews

def main():
    print("=" * 80)
    print("Checking for ANY URLs with query parameters (containing '?') in BigQuery")
    print("=" * 80)
    
    bq_service = BigQueryPageViews()
    
    # Just check advisor property
    print(f"\nChecking ADVISOR property for URLs with query parameters...")
    
    query = """
    SELECT 
        visit_page,
        COUNT(DISTINCT session_id) as sessions
    FROM `fm-gold-layer.fm_advisor_reporting.00_reports_fm_adv_page_views`
    WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
        AND visit_page LIKE '%?%'
    GROUP BY visit_page
    ORDER BY sessions DESC
    LIMIT 50
    """
    
    print("Running query...")
    df = bq_service.client.query(query).to_dataframe()
    
    print("\n" + "=" * 80)
    
    if df.empty:
        print("✅ NO URLs with query parameters found in advisor property")
        print("\n   This means BigQuery is storing URLs WITHOUT query parameters")
        print("   All ?check=b, ?utm_source=, etc. are stripped before storage")
    else:
        print(f"✅ Found {len(df)} URLs with query parameters:")
        print("-" * 80)
        for _, row in df.head(20).iterrows():
            print(f"\n  {row['visit_page']}")
            print(f"    Sessions: {row['sessions']:,}")
        
        if len(df) > 20:
            print(f"\n  ... and {len(df) - 20} more URLs with query parameters")
        
        # Check specifically for check=b
        check_b_urls = df[df['visit_page'].str.contains('check=b', case=False, na=False)]
        print("\n" + "=" * 80)
        if not check_b_urls.empty:
            print(f"⚠️  Found {len(check_b_urls)} URLs with 'check=b' specifically:")
            for _, row in check_b_urls.iterrows():
                print(f"\n  {row['visit_page']}")
                print(f"    Sessions: {row['sessions']:,}")
        else:
            print("✓ No 'check=b' URLs found (but other query params exist)")
    
    print("\n" + "=" * 80)

if __name__ == "__main__":
    main()
