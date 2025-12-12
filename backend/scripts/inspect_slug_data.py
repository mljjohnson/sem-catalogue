#!/usr/bin/env python3
"""
Simple script to pull ALL data for a specific slug from BigQuery health property
"""
import sys
import os

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews


def inspect_slug(slug: str = "/l/saatva-mattresses-review"):
    """Pull all raw data for this slug from health property"""
    
    if not slug.startswith('/'):
        slug = '/' + slug
    
    print(f"🔍 Inspecting slug: {slug}")
    print("=" * 100)
    
    bq_service = BigQueryPageViews()
    
    # Query to get ALL columns and rows for this slug
    query = f"""
    SELECT *
    FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
    WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
      AND (
        visit_page = '{slug}'
        OR visit_page = '{slug}/'
        OR visit_page LIKE '{slug}?%'
        OR visit_page LIKE '{slug}/?%'
      )
    ORDER BY partition_date DESC
    LIMIT 50
    """
    
    print("Query:")
    print(query)
    print()
    
    df = bq_service.run_query(query)
    
    if df.empty:
        print("❌ No data found for this slug in health property")
        return
    
    print(f"✅ Found {len(df)} rows")
    print()
    print("=" * 100)
    print("COLUMNS AVAILABLE:")
    print("=" * 100)
    for col in df.columns:
        print(f"  - {col}")
    print()
    
    print("=" * 100)
    print("SAMPLE DATA (first 10 rows):")
    print("=" * 100)
    
    # Display all columns for first 10 rows
    pd_options = [
        'display.max_columns', None,
        'display.max_rows', None,
        'display.width', None,
        'display.max_colwidth', 100
    ]
    
    import pandas as pd
    with pd.option_context(*pd_options):
        print(df.head(10).to_string())
    
    print()
    print("=" * 100)
    print("AGGREGATED STATS:")
    print("=" * 100)
    
    # Show unique values for key columns
    for col in ['visit_page', 'session_id', 'partition_date']:
        if col in df.columns:
            if col == 'session_id':
                print(f"{col}: {df[col].nunique()} unique sessions")
            elif col == 'partition_date':
                print(f"{col}: {df[col].min()} to {df[col].max()}")
            else:
                unique = df[col].unique()
                if len(unique) <= 5:
                    print(f"{col}: {unique}")
                else:
                    print(f"{col}: {len(unique)} unique values")
    
    print("=" * 100)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("slug", nargs="?", default="/l/saatva-mattresses-review")
    args = parser.parse_args()
    
    inspect_slug(args.slug)

