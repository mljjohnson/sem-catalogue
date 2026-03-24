#!/usr/bin/env python3
"""
Test S3 archive bucket reachability and optional HTML key resolution.

Checks (in order):
  1. S3_ARCHIVE_BUCKET is set
  2. Boto3 client + STS caller identity (credentials)
  3. head_bucket on the configured bucket
  4. list_objects_v2 (sample keys under optional prefix)
  5. Optional: resolve one or more URLs via possible_s3_keys_for_url + HeadObject

Usage (from backend/):
  python scripts/test_s3_bucket_availability.py
  python scripts/test_s3_bucket_availability.py --prefix www.forbes.com/advisor/l/
  python scripts/test_s3_bucket_availability.py --url "https://www.forbes.com/advisor/l/foo?check=b"
  python scripts/test_s3_bucket_availability.py --json

Exit codes: 0 = all checks passed, 1 = failure (missing config, access denied, etc.)
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from app.core.config import settings
from app.utils.s3_utils import _create_s3_client, fetch_html_from_s3, possible_s3_keys_for_url


def _ok(name: str, detail: dict, results: list) -> bool:
    row = {"check": name, **detail}
    results.append(row)
    return detail.get("ok", False)


def run_checks(
    prefix: str | None,
    max_keys: int,
    urls: list[str],
    json_out: bool,
) -> int:
    results: list[dict] = []
    failed = False

    bucket = settings.s3_archive_bucket
    if not bucket:
        _ok(
            "config",
            {"ok": False, "error": "S3_ARCHIVE_BUCKET not set"},
            results,
        )
        failed = True
    else:
        _ok("config", {"ok": True, "bucket": bucket, "region": settings.aws_region}, results)

    # Client + STS
    try:
        s3 = _create_s3_client()
        region = s3.meta.region_name
        sts = boto3.client("sts", region_name=region)
        ident = sts.get_caller_identity()
        _ok(
            "credentials",
            {
                "ok": True,
                "account": ident.get("Account"),
                "arn": ident.get("Arn"),
            },
            results,
        )
    except (BotoCoreError, ClientError, Exception) as e:
        _ok("credentials", {"ok": False, "error": str(e)}, results)
        failed = True
        if json_out:
            print(json.dumps({"results": results, "passed": False}, indent=2))
        else:
            print("[FAIL] credentials:", e)
        return 1

    if failed:
        if json_out:
            print(json.dumps({"results": results, "passed": False}, indent=2))
        return 1

    # head_bucket
    try:
        s3.head_bucket(Bucket=bucket)
        _ok("head_bucket", {"ok": True}, results)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        _ok("head_bucket", {"ok": False, "error": str(e), "code": code}, results)
        failed = True

    # list_objects_v2
    list_detail: dict = {"ok": False}
    try:
        kwargs = {"Bucket": bucket, "MaxKeys": max_keys}
        if prefix:
            kwargs["Prefix"] = prefix
        resp = s3.list_objects_v2(**kwargs)
        keys = [o["Key"] for o in resp.get("Contents", [])]
        list_detail = {
            "ok": True,
            "prefix": prefix or "(none)",
            "returned": len(keys),
            "truncated": resp.get("IsTruncated", False),
            "sample_keys": keys[:10],
        }
        _ok("list_objects_v2", list_detail, results)
    except ClientError as e:
        list_detail = {"ok": False, "error": str(e)}
        _ok("list_objects_v2", list_detail, results)
        failed = True

    # Per-key HEAD for URL candidates
    url_checks: list[dict] = []
    for url in urls:
        entry: dict = {"url": url, "found": False, "key": None, "size": None}
        for key in possible_s3_keys_for_url(url):
            try:
                h = s3.head_object(Bucket=bucket, Key=key)
                entry["found"] = True
                entry["key"] = key
                entry["size"] = h.get("ContentLength")
                break
            except ClientError as ce:
                code = ce.response.get("Error", {}).get("Code", "")
                if code in ("404", "NoSuchKey", "NotFound"):
                    continue
                entry["error"] = str(ce)
                break
        url_checks.append(entry)

    if urls:
        any_found = any(u["found"] for u in url_checks)
        _ok(
            "url_head_objects",
            {"ok": any_found, "urls": url_checks},
            results,
        )
        if not any_found:
            failed = True

    # Optional full fetch (first URL only) — confirms get_object + decode
    if urls and not json_out:
        u = urls[0]
        html, s3_lm = fetch_html_from_s3(u)
        _ok(
            "fetch_html_from_s3_sample",
            {
                "ok": html is not None,
                "url": u,
                "html_bytes": len(html) if html else 0,
                "s3_last_modified": s3_lm.isoformat() if s3_lm else None,
            },
            results,
        )
        if html is None:
            failed = True

    if json_out:
        print(json.dumps({"results": results, "passed": not failed}, indent=2))
        return 0 if not failed else 1

    # Human-readable summary
    print("\nS3 bucket availability")
    print("=" * 60)
    for r in results:
        name = r.get("check", "?")
        ok = r.get("ok")
        mark = "[OK]" if ok else "[FAIL]"
        print(f"{mark} {name}")
        for k, v in r.items():
            if k in ("check", "ok"):
                continue
            if k == "sample_keys" and isinstance(v, list):
                print(f"     {k}:")
                for sk in v:
                    print(f"       - {sk}")
            elif k == "urls" and isinstance(v, list):
                for uc in v:
                    st = "found" if uc.get("found") else "missing"
                    print(f"     {uc.get('url')} -> {st}" + (f" ({uc.get('key')})" if uc.get("key") else ""))
            else:
                print(f"     {k}: {v}")
    print("=" * 60)
    print("PASS" if not failed else "FAIL")
    return 0 if not failed else 1


def main() -> int:
    p = argparse.ArgumentParser(description="Test S3 archive bucket availability")
    p.add_argument(
        "--prefix",
        default=None,
        help="Prefix for list_objects_v2 (e.g. www.forbes.com/advisor/l/)",
    )
    p.add_argument(
        "--max-keys",
        type=int,
        default=10,
        help="Max keys to list (default 10)",
    )
    p.add_argument(
        "--url",
        action="append",
        dest="urls",
        default=[],
        help="Page URL to test key resolution + HeadObject (repeatable)",
    )
    p.add_argument(
        "--json",
        action="store_true",
        help="Print JSON only (for automation)",
    )
    args = p.parse_args()
    return run_checks(
        prefix=args.prefix,
        max_keys=max(1, min(args.max_keys, 1000)),
        urls=args.urls or [],
        json_out=args.json,
    )


if __name__ == "__main__":
    raise SystemExit(main())
