"""
Script to check if URL migration is complete by comparing session data.
Checks both the canonical URL and the URL with query parameters.
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from app.services.bigquery_page_views import BigQueryPageViews

def main():
    print("=" * 80)
    print("URL MIGRATION CHECK - RAW DATA INSPECTION")
    print("=" * 80)
    
    # Initialize BigQuery service
    bq_service = BigQueryPageViews()
    
    # First, let's see a sample of raw visit_page values
    print("\n1. Checking sample of raw visit_page values for best-vpn-services...")
    sample_query = """
    SELECT DISTINCT
        visit_page
    FROM `fm-gold-layer.fm_advisor_reporting.00_reports_fm_adv_page_views`
    WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
        AND visit_page LIKE '%best-vpn-services%'
    LIMIT 20
    """
    
    sample_df = bq_service.client.query(sample_query).to_dataframe()
    
    if sample_df.empty:
        print("❌ No data found for best-vpn-services in last 30 days")
        return
    
    print(f"\nFound {len(sample_df)} distinct URL variations:")
    print("-" * 80)
    for url in sample_df['visit_page'].values:
        print(f"  {url}")
    
    # Now aggregate by URL to get session counts
    print("\n" + "=" * 80)
    print("2. Aggregating session counts by URL...")
    print("=" * 80)
    
    query = """
    SELECT 
        visit_page,
        COUNT(DISTINCT session_id) as total_sessions
    FROM `fm-gold-layer.fm_advisor_reporting.00_reports_fm_adv_page_views`
    WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
        AND visit_page LIKE '%best-vpn-services%'
    GROUP BY visit_page
    ORDER BY total_sessions DESC
    """
    
    raw_df = bq_service.client.query(query).to_dataframe()
    
    print(f"\n✓ Found {len(raw_df)} URL variation(s) with session data\n")
    
    # Separate URLs with and without check=b
    check_b_urls = raw_df[raw_df['visit_page'].str.contains('check=b', case=False, na=False)]
    clean_urls = raw_df[~raw_df['visit_page'].str.contains('check=b', case=False, na=False)]
    
    print("-" * 80)
    if not clean_urls.empty:
        print("✓ CLEAN URLs (without check=b):")
        print("-" * 80)
        for _, row in clean_urls.iterrows():
            print(f"  {row['visit_page']}")
            print(f"  Sessions: {row['total_sessions']:,}\n")
        
        total_clean = clean_urls['total_sessions'].sum()
        print(f"Total clean URL sessions: {total_clean:,}\n")
    else:
        print("❌ No clean URLs found\n")
    
    print("-" * 80)
    
    if not check_b_urls.empty:
        print("🔴 URLs WITH 'check=b' parameter:")
        print("-" * 80)
        for _, row in check_b_urls.iterrows():
            print(f"  {row['visit_page']}")
            print(f"  Sessions: {row['total_sessions']:,}\n")
        
        total_check_b = check_b_urls['total_sessions'].sum()
        print(f"Total 'check=b' sessions: {total_check_b:,}\n")
    else:
        print("✓ No URLs with 'check=b' parameter found in BigQuery\n")
    
    print("=" * 80)
    
    # Summary
    total_all = raw_df['total_sessions'].sum()
    
    if not check_b_urls.empty:
        total_check_b = check_b_urls['total_sessions'].sum()
        total_clean = clean_urls['total_sessions'].sum() if not clean_urls.empty else 0
        pct_check_b = (total_check_b / total_all * 100) if total_all > 0 else 0
        
        print("\n⚠️  MIGRATION NOT COMPLETE")
        print(f"   Clean URL: {total_clean:,} sessions ({100-pct_check_b:.1f}%)")
        print(f"   check=b URL: {total_check_b:,} sessions ({pct_check_b:.1f}%)")
        print(f"   Total: {total_all:,} sessions")
    else:
        print("\n💡 NOTE: BigQuery data shows no check=b URLs")
        print(f"   All {total_all:,} sessions are for the canonical URL")
        print("\n   If your database shows check=b URLs with sessions,")
        print("   those sessions were likely assigned during data processing")
        print("   (our code strips query params when aggregating from BigQuery)")

if __name__ == "__main__":
    main()
