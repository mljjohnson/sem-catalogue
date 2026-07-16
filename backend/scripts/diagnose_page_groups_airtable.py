#!/usr/bin/env python3
"""Diagnose Page Groups Airtable access / schema."""
from __future__ import annotations

import json
import sys
from pathlib import Path

backend = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(backend))

from dotenv import load_dotenv

load_dotenv(backend / ".env")

import requests
from app.core.config import settings

pat = settings.airtable_pat
base = settings.airtable_base_id
pg = settings.airtable_pg_table_id
sem = settings.airtable_table_id

print("BASE", base)
print("SEM_TABLE", sem)
print("PG_TABLE", pg)
print("PAT_prefix", (pat or "")[:12])

headers = {"Authorization": f"Bearer {pat}"}

# 1) Meta: list tables
r = requests.get(
    f"https://api.airtable.com/v0/meta/bases/{base}/tables",
    headers=headers,
    timeout=60,
)
print("\nMETA /tables status:", r.status_code)
if r.status_code != 200:
    print(r.text[:800])
    # Still try records endpoints
else:
    tables = r.json().get("tables", [])
    print(f"tables in base: {len(tables)}")
    for t in tables:
        tid = t.get("id")
        name = t.get("name")
        mark = ""
        if tid == pg:
            mark = "  << AIRTABLE_PG_TABLE_ID"
        if tid == sem:
            mark = "  << AIRTABLE_TABLE_ID (SEM)"
        print(f"  {tid}  {name}{mark}")

    # Print schema for PG env id if present, else any *group* table
    targets = [t for t in tables if t.get("id") == pg]
    if not targets:
        targets = [
            t
            for t in tables
            if "group" in (t.get("name") or "").lower()
        ]
    for t in targets:
        print(f"\n=== SCHEMA: {t.get('name')} ({t.get('id')}) ===")
        for f in t.get("fields", []):
            print(
                f"  - {f.get('name')!r}  type={f.get('type')}  id={f.get('id')}"
            )
        views = t.get("views") or []
        if views:
            print("  views:")
            for v in views:
                print(f"    - {v.get('name')!r} id={v.get('id')} type={v.get('type')}")

# 2) Direct record fetch comparisons
print("\n=== RECORD FETCH ===")
for label, tid in (("SEM", sem), ("PG_ENV", pg)):
    if not tid:
        continue
    url = f"https://api.airtable.com/v0/{base}/{tid}?maxRecords=1"
    rr = requests.get(url, headers=headers, timeout=30)
    print(f"{label} {tid}: HTTP {rr.status_code}")
    if rr.status_code == 200:
        recs = rr.json().get("records") or []
        if recs:
            fields = recs[0].get("fields") or {}
            print(f"  sample field names: {sorted(fields.keys())}")
        else:
            print("  empty table (0 records in sample)")
    else:
        print(f"  body: {rr.text[:300]}")

# 3) If meta worked and PG id missing, try fetch on name-matched tables
if r.status_code == 200:
    for t in r.json().get("tables", []):
        if "group" in (t.get("name") or "").lower() and t.get("id") != pg:
            tid = t["id"]
            url = f"https://api.airtable.com/v0/{base}/{tid}?maxRecords=1"
            rr = requests.get(url, headers=headers, timeout=30)
            print(f"CANDIDATE {t.get('name')} {tid}: HTTP {rr.status_code}")
            if rr.status_code == 200:
                recs = rr.json().get("records") or []
                if recs:
                    print(f"  fields: {sorted((recs[0].get('fields') or {}).keys())}")
