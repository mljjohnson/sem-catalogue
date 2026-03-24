#!/usr/bin/env python3
"""
Create JSON files for export_crawler_and_partners_to_excel.py from pasted API responses.

1. Copy your Crawler API response for March 12 and paste it below as CRAWLER_MAR12_JSON
2. Same for March 13–17 (CRAWLER_MAR13_JSON through CRAWLER_MAR17_JSON)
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
CRAWLER_MAR12_JSON = None  # e.g. '{"data":{"postsConnection":{"nodes":[...]}}}'
CRAWLER_MAR13_JSON = None
CRAWLER_MAR14_JSON = None
CRAWLER_MAR15_JSON = None
CRAWLER_MAR16_JSON = None
CRAWLER_MAR17_JSON = None
PARTNERS_JSON = None


def main():
    files_created = 0
    for mar, var in [
        (12, "CRAWLER_MAR12_JSON"), (13, "CRAWLER_MAR13_JSON"), (14, "CRAWLER_MAR14_JSON"),
        (15, "CRAWLER_MAR15_JSON"), (16, "CRAWLER_MAR16_JSON"), (17, "CRAWLER_MAR17_JSON"),
    ]:
        j = globals().get(var)
        if j:
            with open(data_dir / f"crawler_mar{mar}.json", "w", encoding="utf-8") as f:
                json.dump(json.loads(j), f, indent=2)
            print(f"  Created {data_dir / f'crawler_mar{mar}.json'}")
            files_created += 1
    if PARTNERS_JSON:
        with open(data_dir / "partners_hub.json", "w", encoding="utf-8") as f:
            json.dump(json.loads(PARTNERS_JSON), f, indent=2)
        print(f"  Created {data_dir / 'partners_hub.json'}")
        files_created += 1

    if files_created == 0:
        print("No data pasted. Edit this script and paste your API responses into")
        print("CRAWLER_MAR12_JSON through CRAWLER_MAR17_JSON, PARTNERS_JSON")
    else:
        print(f"\nCreated {files_created} file(s). Run:")
        print("  python scripts/export_crawler_and_partners_to_excel.py --crawler-dir ./data --partners ./data/partners_hub.json")


if __name__ == "__main__":
    main()
