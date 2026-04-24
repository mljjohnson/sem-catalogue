#!/usr/bin/env python3
"""
Direct HTTP fetch (no ScrapingBee) with a custom User-Agent — e.g. Forbes marketplace bot.

Mirrors a simple:
  session = requests.Session()
  session.headers.update({"User-Agent": "ForbesInternalMarketplaceBotUA"})

Uses httpx (sync) with verify TLS by default.

Usage (from ``backend/``):

  python scripts/testing/test_direct_fetch_user_agent.py
  python scripts/testing/test_direct_fetch_user_agent.py --url "https://www.forbes.com/advisor/mortgages/current-maryland-rates/"
  python scripts/testing/test_direct_fetch_user_agent.py --user-agent "ForbesInternalMarketplaceBotUA/1.0" --max-chars 1200
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import httpx

# Bootstrap not required (no app imports), but keep consistent path for running from repo
backend_dir = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend_dir))

DEFAULT_UA = "ForbesInternalMarketplaceBotUA"
DEFAULT_URL = "https://www.forbes.com/advisor/mortgages/current-maryland-rates/"


def main() -> None:
    p = argparse.ArgumentParser(description="Direct GET with custom User-Agent (no proxy)")
    p.add_argument("--url", type=str, default=DEFAULT_URL, help="Page to fetch")
    p.add_argument(
        "--user-agent",
        type=str,
        default=DEFAULT_UA,
        help=f"User-Agent string (default: {DEFAULT_UA!r})",
    )
    p.add_argument("--timeout", type=float, default=60.0, help="Request timeout in seconds")
    p.add_argument("--max-chars", type=int, default=800, help="Characters of body to print")
    p.add_argument(
        "--follow-redirects",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Follow HTTP redirects (default: true)",
    )
    args = p.parse_args()

    headers = {
        "User-Agent": args.user_agent,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

    print(f"GET {args.url!r}")
    print(f"User-Agent: {args.user_agent!r}\n")

    try:
        with httpx.Client(
            timeout=args.timeout,
            follow_redirects=args.follow_redirects,
            headers=headers,
        ) as client:
            r = client.get(args.url)
    except httpx.HTTPError as e:
        print(f"Request failed: {e}")
        raise SystemExit(1) from e

    print(f"Status: {r.status_code}")
    print(f"Final URL: {r.url!s}")
    print(f"Content-Type: {r.headers.get('content-type', '—')!r}")
    print(f"Body length: {len(r.text or '')} chars\n")
    text = r.text or ""
    print("--- Body (preview) ---")
    if len(text) > args.max_chars:
        print(text[: args.max_chars] + "\n… [truncated]")
    else:
        print(text if text else "(empty)")

    if r.status_code >= 400:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
