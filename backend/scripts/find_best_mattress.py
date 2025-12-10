#!/usr/bin/env python3
import sys
import os
backend_dir = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.abspath(backend_dir))

from app.services.bigquery_page_views import BigQueryPageViews

bq = BigQueryPageViews()

query = """
SELECT 
    visit_page,
    COUNT(DISTINCT session_id) AS sessions,
    MIN(partition_date) AS first_seen,
    MAX(partition_date) AS last_seen
FROM `fm-gold-layer.fm_health_reporting.00_reports_fm_hea_page_views`
WHERE partition_date > DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
  AND visit_page LIKE '%best-mattress%'
GROUP BY visit_page
ORDER BY sessions DESC
LIMIT 20
"""

print("Searching for 'best-mattress' in health property...")
df = bq.run_query(query)

if df.empty:
    print("❌ NOT FOUND")
else:
    print(f"✅ Found {len(df)} matches\n")
    for _, row in df.iterrows():
        print(f"{row['sessions']:6,} sessions | {row['visit_page']}")

