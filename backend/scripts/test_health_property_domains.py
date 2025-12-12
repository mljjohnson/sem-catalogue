#!/usr/bin/env python3
"""
Test script to check which domains are present in the BigQuery Health property data.
This should show both forbes.com/health and dreamadvisor.com URLs.
"""
import sys
import os
from collections import Counter

# Add the backend directory to the Python path
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews
from google.cloud import bigquery
import pandas as pd


def test_health_property_domains():
    """
    Check what domains/URLs are in the health property BigQuery table.
    Specifically checking for forbes.com/health and dreamadvisor.com
    """
    print("=" * 80)
    print("🔍 TESTING HEALTH PROPERTY DOMAINS IN BIGQUERY")
    print("=" * 80)
    
    try:
        # Initialize BigQuery service
        bq_service = BigQueryPageViews()
        print("✅ Connected to BigQuery")
        
        # Query to check the raw data from health property
        # Check if there's a hostname column or if URLs are full paths
        inspection_query = """
        SELECT
          visit_page,
          COUNT(DISTINCT session_id) AS sessions
        FROM
          `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
        WHERE
          partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
          AND visit_page LIKE '%/l/%'
        GROUP BY
          visit_page
        ORDER BY sessions DESC
        LIMIT 100
        """
        
        print("\n📊 Querying health property data (top 100 by sessions)...")
        print(f"Query: {inspection_query}\n")
        
        df = bq_service.run_query(inspection_query)
        
        if df.empty:
            print("❌ No data returned from query")
            return
        
        print(f"✅ Retrieved {len(df)} records\n")
        
        # Analyze the visit_page patterns
        forbes_health_count = 0
        dreamadvisor_count = 0
        other_count = 0
        
        forbes_health_urls = []
        dreamadvisor_urls = []
        other_urls = []
        
        for idx, row in df.iterrows():
            visit_page = row['visit_page']
            sessions = row['sessions']
            
            # Check if it's a full URL or just a path
            if 'dreamadvisor.com' in visit_page.lower():
                dreamadvisor_count += 1
                dreamadvisor_urls.append((visit_page, sessions))
            elif 'forbes.com/health' in visit_page.lower() or (visit_page.startswith('/health') and 'dreamadvisor' not in visit_page.lower()):
                forbes_health_count += 1
                forbes_health_urls.append((visit_page, sessions))
            else:
                other_count += 1
                other_urls.append((visit_page, sessions))
        
        # Print summary
        print("=" * 80)
        print("📈 DOMAIN BREAKDOWN:")
        print("=" * 80)
        print(f"Forbes.com/health URLs:  {forbes_health_count:4d} ({forbes_health_count/len(df)*100:.1f}%)")
        print(f"DreamAdvisor.com URLs:   {dreamadvisor_count:4d} ({dreamadvisor_count/len(df)*100:.1f}%)")
        print(f"Other/Unknown URLs:      {other_count:4d} ({other_count/len(df)*100:.1f}%)")
        print(f"Total:                   {len(df):4d}")
        print()
        
        # Show sample Forbes Health URLs
        if forbes_health_urls:
            print("=" * 80)
            print("🔵 SAMPLE FORBES.COM/HEALTH URLs (top 5 by sessions):")
            print("=" * 80)
            for url, sessions in sorted(forbes_health_urls, key=lambda x: x[1], reverse=True)[:5]:
                print(f"  {sessions:6,} sessions | {url}")
            print()
        
        # Show sample DreamAdvisor URLs
        if dreamadvisor_urls:
            print("=" * 80)
            print("🟢 SAMPLE DREAMADVISOR.COM URLs (top 5 by sessions):")
            print("=" * 80)
            for url, sessions in sorted(dreamadvisor_urls, key=lambda x: x[1], reverse=True)[:5]:
                print(f"  {sessions:6,} sessions | {url}")
            print()
        else:
            print("=" * 80)
            print("⚠️  WARNING: NO DREAMADVISOR.COM URLs FOUND!")
            print("=" * 80)
            print("This suggests the health property might not include dreamadvisor.com data,")
            print("or the URLs are stored differently (e.g., as paths without domain).")
            print()
        
        # Show sample other URLs if any
        if other_urls:
            print("=" * 80)
            print("⚪ SAMPLE OTHER/UNKNOWN URLs (first 10):")
            print("=" * 80)
            for url, sessions in other_urls[:10]:
                print(f"  {sessions:6,} sessions | {url}")
            print()
        
        # Check if visit_page contains full URLs or just paths
        sample_url = df.iloc[0]['visit_page']
        if sample_url.startswith('http://') or sample_url.startswith('https://'):
            print("✅ visit_page contains FULL URLs (includes domain)")
        elif sample_url.startswith('/'):
            print("⚠️  visit_page contains PATHS ONLY (no domain)")
            print("    This means we need additional logic to determine if it's forbes.com or dreamadvisor.com")
        else:
            print(f"❓ visit_page format unclear. Sample: {sample_url}")
        
        print("\n" + "=" * 80)
        print("💡 RECOMMENDATION:")
        print("=" * 80)
        
        if dreamadvisor_count == 0 and not any(sample_url.startswith('http') for sample_url in df['visit_page'].head()):
            print("The health property appears to store PATHS ONLY, not full URLs.")
            print("We need to check the BigQuery schema for a hostname/domain column,")
            print("or determine another way to distinguish forbes.com/health from dreamadvisor.com URLs.")
            print("\nTry running this query to inspect the table schema:")
            print("  SELECT * FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`")
            print("  WHERE partition_date = CURRENT_DATE() LIMIT 5")
        elif dreamadvisor_count > 0:
            print("✅ Both forbes.com/health and dreamadvisor.com URLs are present!")
            print("The current code should handle both domains correctly.")
        
        print("=" * 80)
        
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()


def check_table_schema():
    """
    Check the schema of the health property table to see what columns are available
    """
    print("=" * 80)
    print("🔍 CHECKING HEALTH PROPERTY TABLE SCHEMA")
    print("=" * 80)
    
    try:
        bq_service = BigQueryPageViews()
        
        # Query to get sample row with all columns
        schema_query = """
        SELECT *
        FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
        WHERE partition_date = CURRENT_DATE()
        LIMIT 1
        """
        
        print(f"Query: {schema_query}\n")
        
        df = bq_service.run_query(schema_query)
        
        if df.empty:
            print("⚠️  No data for today, trying yesterday...")
            schema_query = """
            SELECT *
            FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
            WHERE partition_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
            LIMIT 1
            """
            df = bq_service.run_query(schema_query)
        
        if not df.empty:
            print("✅ Table columns:")
            for col in df.columns:
                sample_value = df[col].iloc[0]
                print(f"  - {col}: {type(sample_value).__name__} = {str(sample_value)[:80]}")
            print()
            
            # Check for hostname/domain columns
            potential_domain_cols = [col for col in df.columns if any(term in col.lower() for term in ['host', 'domain', 'site', 'property'])]
            if potential_domain_cols:
                print(f"🎯 Potential domain/hostname columns: {', '.join(potential_domain_cols)}")
            else:
                print("⚠️  No obvious hostname/domain column found")
        else:
            print("❌ Could not retrieve schema (no recent data)")
        
        print("=" * 80)
        
    except Exception as e:
        print(f"❌ Error: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Test Health property domains in BigQuery")
    parser.add_argument("--schema", action="store_true", help="Check table schema instead of testing domains")
    args = parser.parse_args()
    
    if args.schema:
        check_table_schema()
    else:
        test_health_property_domains()

