#!/usr/bin/env python3
"""
Search for a slug across ALL BigQuery properties to find where it exists
"""
import sys
import os

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews


def find_slug_everywhere(slug: str = "/l/saatva-mattresses-review"):
    """Search all properties for this slug"""
    
    if not slug.startswith('/'):
        slug = '/' + slug
    
    print(f"🔍 Searching for slug: {slug}")
    print("=" * 100)
    
    bq_service = BigQueryPageViews()
    
    # Check each property individually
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
          AND (
            visit_page = '{slug}'
            OR visit_page = '{slug}/'
            OR visit_page LIKE '{slug}?%'
            OR visit_page LIKE '{slug}/?%'
          )
        GROUP BY visit_page
        """
        
        try:
            df = bq_service.run_query(query)
            
            if not df.empty:
                print(f"✅ FOUND ({len(df)} rows)")
                found_in.append((prop_name, domain, df))
            else:
                print("❌")
        except Exception as e:
            print(f"⚠️ Error: {e}")
    
    print("\n" + "=" * 100)
    
    if not found_in:
        print("❌ SLUG NOT FOUND IN ANY PROPERTY")
        print("\nPossible reasons:")
        print("  1. Slug hasn't received traffic in last 30 days")
        print("  2. Slug format is different (try with/without /health/, /advisor/ prefix)")
        print("  3. Slug only exists in Airtable, not in BigQuery")
        return
    
    print(f"✅ FOUND IN {len(found_in)} PROPERTY/PROPERTIES")
    print("=" * 100)
    
    for prop_name, domain, df in found_in:
        print(f"\n🔸 {prop_name.upper()}")
        print("─" * 100)
        
        for idx, row in df.iterrows():
            visit_page = row['visit_page']
            sessions = row['sessions']
            first_seen = row['first_seen']
            last_seen = row['last_seen']
            
            full_url = f"{domain}{visit_page.rstrip('/')}"
            
            print(f"  Visit Page:   {visit_page}")
            print(f"  Full URL:     {full_url}")
            print(f"  Sessions:     {sessions:,}")
            print(f"  First Seen:   {first_seen}")
            print(f"  Last Seen:    {last_seen}")
            print()
        
        # Get sample raw data for first match
        print("  📊 Sample data columns:")
        sample_query = f"""
        SELECT *
        FROM `fm-gold-layer.{properties[[p[0] for p in properties].index(prop_name)][1]}`
        WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
          AND visit_page = '{df.iloc[0]['visit_page']}'
        LIMIT 1
        """
        
        try:
            sample_df = bq_service.run_query(sample_query)
            if not sample_df.empty:
                for col in sample_df.columns:
                    val = sample_df[col].iloc[0]
                    if val is not None and str(val).strip():
                        print(f"    - {col}: {val}")
        except Exception as e:
            print(f"    ⚠️ Could not fetch sample: {e}")
    
    print("=" * 100)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("slug", nargs="?", default="/l/saatva-mattresses-review")
    args = parser.parse_args()
    
    find_slug_everywhere(args.slug)

