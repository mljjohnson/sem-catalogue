#!/usr/bin/env python3
"""Just show me ANY row from health property"""
import sys
import os

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews

bq = BigQueryPageViews()

# Get ANY row with /l/ in it
query = """
SELECT *
FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
  AND visit_page LIKE '%/l/%'
LIMIT 10
"""

print("Getting ANY 10 rows from health property with /l/ in path...")
print()

df = bq.run_query(query)

if df.empty:
    print("❌ NO DATA AT ALL in last 7 days with /l/")
else:
    print(f"✅ Found {len(df)} rows\n")
    print("=" * 100)
    print("SAMPLE visit_page VALUES:")
    print("=" * 100)
    for vp in df['visit_page'].head(10):
        print(f"  {vp}")
    
    print("\n" + "=" * 100)
    print("ALL COLUMNS (from first row):")
    print("=" * 100)
    for col in sorted(df.columns):
        val = df[col].iloc[0]
        print(f"  {col:30s} = {val}")

