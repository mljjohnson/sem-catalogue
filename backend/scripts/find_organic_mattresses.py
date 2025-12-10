#!/usr/bin/env python3
import sys
import os
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews

bq = BigQueryPageViews()

slug = "/l/organic-mattresses"

properties = [
    ('advisor', 'fm_advisor_reporting.00_reports_fm_adv_page_views'),
    ('home', 'fm_home_reporting.00_reports_fm_hom_page_views'),
    ('health', 'fm_health_reporting.00_reports_fm_hea_page_views'),
    ('betting', 'fm_betting_reporting.00_reports_fm_bet_page_views'),
    ('dollargeek', 'fm_dollargeek_tracking.fm_dol_ga_page_views'),
    ('expertise', 'fm_expertise_tracking.fm_exp_ga_page_views'),
]

print(f"Searching for: {slug}")
print("=" * 100)

for prop_name, table_name in properties:
    query = f"""
    SELECT 
        visit_page,
        COUNT(DISTINCT session_id) AS sessions,
        MIN(partition_date) AS first_seen,
        MAX(partition_date) AS last_seen
    FROM `fm-gold-layer.{table_name}`
    WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
      AND visit_page LIKE '%organic-mattresses%'
    GROUP BY visit_page
    ORDER BY sessions DESC
    """
    
    print(f"\n🔎 {prop_name.upper()}:")
    df = bq.run_query(query)
    
    if df.empty:
        print("  ❌ Not found")
    else:
        print(f"  ✅ Found {len(df)} matches:")
        for _, row in df.iterrows():
            print(f"    {row['sessions']:6,} sessions | {row['first_seen']} to {row['last_seen']} | {row['visit_page']}")

print("\n" + "=" * 100)

