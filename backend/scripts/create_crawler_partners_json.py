#!/usr/bin/env python3
"""
Create JSON files for export_crawler_and_partners_to_excel.py from pasted API responses.

1. Copy your Crawler API response for March 10 and paste it below as CRAWLER_MAR10_JSON
2. Same for March 11 (CRAWLER_MAR11_JSON) and March 12 (CRAWLER_MAR12_JSON)
3. Copy your Partner Hubs API response and paste as PARTNERS_JSON
4. Run: python scripts/create_crawler_partners_json.py

Files will be written to backend/data/
"""
import json
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
data_dir = backend_dir / "data"
data_dir.mkdir(parents=True, exist_ok=True)

# Paste your API responses here (as JSON strings):
CRAWLER_MAR10_JSON = None  # e.g. '{"data":{"postsConnection":{"nodes":[...]}}}'
CRAWLER_MAR11_JSON = None
CRAWLER_MAR12_JSON = None
PARTNERS_JSON = None


def main():
    files_created = 0
    if CRAWLER_MAR10_JSON:
        with open(data_dir / "crawler_mar10.json", "w", encoding="utf-8") as f:
            json.dump(json.loads(CRAWLER_MAR10_JSON), f, indent=2)
        print(f"  Created {data_dir / 'crawler_mar10.json'}")
        files_created += 1
    if CRAWLER_MAR11_JSON:
        with open(data_dir / "crawler_mar11.json", "w", encoding="utf-8") as f:
            json.dump(json.loads(CRAWLER_MAR11_JSON), f, indent=2)
        print(f"  Created {data_dir / 'crawler_mar11.json'}")
        files_created += 1
    if CRAWLER_MAR12_JSON:
        with open(data_dir / "crawler_mar12.json", "w", encoding="utf-8") as f:
            json.dump(json.loads(CRAWLER_MAR12_JSON), f, indent=2)
        print(f"  Created {data_dir / 'crawler_mar12.json'}")
        files_created += 1
    if PARTNERS_JSON:
        with open(data_dir / "partners_hub.json", "w", encoding="utf-8") as f:
            json.dump(json.loads(PARTNERS_JSON), f, indent=2)
        print(f"  Created {data_dir / 'partners_hub.json'}")
        files_created += 1

    if files_created == 0:
        print("No data pasted. Edit this script and paste your API responses into")
        print("CRAWLER_MAR10_JSON, CRAWLER_MAR11_JSON, CRAWLER_MAR12_JSON, PARTNERS_JSON")
    else:
        print(f"\nCreated {files_created} file(s). Run:")
        print("  python scripts/export_crawler_and_partners_to_excel.py --crawler-dir ./data --partners ./data/partners_hub.json")


if __name__ == "__main__":
    main()
