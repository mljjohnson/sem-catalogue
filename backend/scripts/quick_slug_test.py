#!/usr/bin/env python3
"""Quick test for a slug pattern"""
import sys
import os

backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews

slug = "/l/best-mattresses"

print(f"🔍 Testing: {slug}")
print("=" * 100)

bq = BigQueryPageViews()

# Test health property with exact match
query = f"""
SELECT *
FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
  AND visit_page LIKE '%best-mattresses%'
LIMIT 5
"""

print("Query:", query)
print()

df = bq.run_query(query)

if df.empty:
    print("❌ No results")
else:
    print(f"✅ Found {len(df)} rows\n")
    print("COLUMNS:")
    for col in sorted(df.columns):
        print(f"  - {col}")
    
    print("\nFIRST ROW DATA:")
    for col in sorted(df.columns):
        val = df[col].iloc[0]
        print(f"  {col}: {val}")

