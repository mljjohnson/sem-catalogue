#!/usr/bin/env python3
"""
Fuzzy search for a slug pattern across ALL BigQuery properties
"""
import sys
import os

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews


def fuzzy_find_slug(pattern: str = "saatva-mattresses-review"):
    """Search all properties for any path containing this pattern"""
    
    # Remove leading slash and /l/ if present
    pattern = pattern.strip('/').replace('/l/', '').replace('l/', '')
    
    print(f"🔍 Fuzzy searching for pattern: *{pattern}*")
    print("=" * 100)
    
    bq_service = BigQueryPageViews()
    
    properties = [
        ('advisor', 'fm_advisor_reporting.00_reports_fm_adv_page_views', 'https://www.forbes.com'),
        ('home', 'fm_home_reporting.00_reports_fm_hom_page_views', 'https://www.forbes.com'),
        ('health', 'fm_health_reporting.00_reports_fm_hea_page_views', 'https://www.forbes.com'),
        ('betting', 'fm_betting_reporting.00_reports_fm_bet_page_views', 'https://www.forbes.com'),
        ('dollargeek', 'fm_dollargeek_tracking.fm_dol_ga_page_views', 'https://www.dollargeek.com'),
        ('expertise', 'fm_expertise_tracking.fm_exp_ga_page_views', 'https://www.expertise.com'),
    ]
    
    found_in = []
    
    for prop_name, table_name, domain in properties:
        print(f"\n🔎 Checking {prop_name.upper()}... ", end='', flush=True)
        
        query = f"""
        SELECT 
            '{prop_name}' as property,
            '{domain}' as domain,
            visit_page,
            COUNT(DISTINCT session_id) AS sessions,
            MIN(partition_date) AS first_seen,
            MAX(partition_date) AS last_seen
        FROM `fm-gold-layer.{table_name}`
        WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%{pattern}%'
        GROUP BY visit_page
        ORDER BY sessions DESC
        LIMIT 10
        """
        
        try:
            df = bq_service.run_query(query)
            
            if not df.empty:
                print(f"✅ FOUND ({len(df)} matches)")
                found_in.append((prop_name, domain, table_name, df))
            else:
                print("❌")
        except Exception as e:
            print(f"⚠️ Error: {str(e)[:50]}")
    
    print("\n" + "=" * 100)
    
    if not found_in:
        print("❌ PATTERN NOT FOUND IN ANY PROPERTY")
        print("\nTry:")
        print("  1. Different search term")
        print("  2. Extend time window beyond 30 days")
        print("  3. Check Airtable for the URL")
        return
    
    print(f"✅ FOUND IN {len(found_in)} PROPERTY/PROPERTIES")
    print("=" * 100)
    
    for prop_name, domain, table_name, df in found_in:
        print(f"\n🔸 {prop_name.upper()} (showing top {len(df)} by sessions)")
        print("─" * 100)
        
        for idx, row in df.iterrows():
            visit_page = row['visit_page']
            sessions = row['sessions']
            first_seen = row['first_seen']
            last_seen = row['last_seen']
            
            full_url = f"{domain}{visit_page.rstrip('/')}"
            
            print(f"\n  Visit Page:   {visit_page}")
            print(f"  Full URL:     {full_url}")
            print(f"  Sessions:     {sessions:,}")
            print(f"  Date Range:   {first_seen} to {last_seen}")
        
        # Get ALL columns for first match
        print(f"\n  📊 ALL AVAILABLE COLUMNS (sample from first match):")
        print("  " + "─" * 96)
        
        sample_query = f"""
        SELECT *
        FROM `fm-gold-layer.{table_name}`
        WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
          AND visit_page = '{df.iloc[0]['visit_page']}'
        LIMIT 1
        """
        
        try:
            sample_df = bq_service.run_query(sample_query)
            if not sample_df.empty:
                for col in sorted(sample_df.columns):
                    val = sample_df[col].iloc[0]
                    val_str = str(val)[:70] if val is not None else "None"
                    print(f"    {col:30s} = {val_str}")
        except Exception as e:
            print(f"    ⚠️ Could not fetch sample: {e}")
    
    print("\n" + "=" * 100)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("pattern", nargs="?", default="saatva-mattresses-review",
                       help="Pattern to search for (e.g., 'saatva' or 'saatva-mattresses-review')")
    args = parser.parse_args()
    
    fuzzy_find_slug(args.pattern)

