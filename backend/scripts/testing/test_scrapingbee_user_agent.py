#!/usr/bin/env python3
"""
Minimal ScrapingBee smoke test with a custom User-Agent forwarded to the target site.

ScrapingBee: set ``forward_headers=true`` and send ``Spb-User-Agent: <value>`` on the
request to ``app.scrapingbee.com`` (see https://www.scrapingbee.com/documentation/ — Header Forwarding).

Default UA: ``ForbesInternalMarketplaceBotUA`` (adjust if your infra publishes a full Mozilla-style string).

Usage (from ``backend/``):

  python scripts/testing/test_scrapingbee_user_agent.py
  python scripts/testing/test_scrapingbee_user_agent.py --url "https://www.forbes.com/advisor/mortgages/current-maryland-rates/"
  python scripts/testing/test_scrapingbee_user_agent.py --echo-headers
  python scripts/testing/test_scrapingbee_user_agent.py --user-agent "ForbesInternalMarketplaceBotUA/1.0"
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import httpx

backend_dir = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(backend_dir))

from app.core.config import settings

SCRAPINGBEE_ENDPOINT = "https://app.scrapingbee.com/api/v1/"

# Default bot name; replace with full UA string if Forbes provides one.
DEFAULT_FORBES_UA = "ForbesInternalMarketplaceBotUA"

HTTPBIN_HEADERS = "https://httpbin.org/headers"


def fetch_via_scrapingbee(
    target_url: str,
    *,
    user_agent: str,
    render_js: bool,
    timeout_s: float = 60.0,
    premium_proxy: bool = False,
) -> tuple[int, str, dict[str, str]]:
    if not settings.scrapingbee_api_key:
        raise SystemExit("SCRAPINGBEE_API_KEY is not set (env or .env)")

    params: dict[str, str] = {
        "api_key": settings.scrapingbee_api_key,
        "url": target_url,
        "render_js": "true" if render_js else "false",
        "block_resources": "true",
        "wait": "2000" if render_js else "1000",
        "timeout": str(int(timeout_s * 1000)),
        "transparent_status_code": "true",
        "forward_headers": "true",
    }
    if premium_proxy:
        params["premium_proxy"] = "true"

    # Per ScrapingBee: headers on the request to their API, prefixed with Spb-, are forwarded to the target URL
    request_headers = {"Spb-User-Agent": user_agent}

    t = httpx.Timeout(connect=30.0, read=timeout_s, write=30.0, pool=None)
    with httpx.Client(timeout=t) as client:
        r = client.get(SCRAPINGBEE_ENDPOINT, params=params, headers=request_headers)

    origin = r.headers.get("X-Scrapingbee-Status") or r.headers.get("X-Scrapingbee-Status-Code")
    return r.status_code, r.text, {"Spb-Resolved-Url": r.headers.get("Spb-Resolved-Url", ""), "origin": str(origin)}


def main() -> None:
    p = argparse.ArgumentParser(description="Test ScrapingBee with custom User-Agent forwarding")
    p.add_argument(
        "--url",
        type=str,
        default="https://www.forbes.com/advisor/mortgages/current-maryland-rates/",
        help="Target page URL to fetch through ScrapingBee",
    )
    p.add_argument(
        "--user-agent",
        type=str,
        default=DEFAULT_FORBES_UA,
        help=f"User-Agent forwarded to the target (default: {DEFAULT_FORBES_UA})",
    )
    p.add_argument(
        "--echo-headers",
        action="store_true",
        help=f"Use {HTTPBIN_HEADERS} to print headers seen by the origin (verifies UA forwarding).",
    )
    p.add_argument("--no-js", action="store_true", help="Set render_js=false (faster; use with httpbin or static pages)")
    p.add_argument(
        "--premium-proxy",
        action="store_true",
        help="Add premium_proxy=true (same as production retry path on 403/5xx)",
    )
    p.add_argument("--max-chars", type=int, default=800, help="How many characters of body to print for non-JSON")
    args = p.parse_args()

    target = HTTPBIN_HEADERS if args.echo_headers else args.url
    use_js = not args.no_js and not args.echo_headers
    body = (
        f"Target: {target}\n"
        f"User-Agent (forwarded): {args.user_agent!r}\n"
        f"render_js: {use_js} | premium_proxy: {args.premium_proxy}\n"
    )
    print(body)

    try:
        status, text, meta = fetch_via_scrapingbee(
            target,
            user_agent=args.user_agent,
            render_js=use_js,
            premium_proxy=args.premium_proxy,
        )
    except httpx.HTTPError as e:
        print(f"HTTP error: {e}")
        raise SystemExit(1) from e

    print(f"HTTP status: {status}")
    print(f"Meta: {meta}")

    if args.echo_headers:
        try:
            data = json.loads(text)
            # httpbin: { "headers": { "User-Agent": "..." } }
            headers_block = data.get("headers", {})
            print("\n--- Headers as seen by origin (httpbin) ---")
            print(json.dumps(headers_block, indent=2))
            ua = headers_block.get("User-Agent") or headers_block.get("user-agent")
            if ua:
                if args.user_agent in ua or ua == args.user_agent:
                    print("\n[OK] User-Agent matches the value we sent (or contains it).")
                else:
                    print(f"\n[WARN] User-Agent in response: {ua!r}")
        except json.JSONDecodeError:
            print(text[: args.max_chars])
    else:
        print(f"\n--- Body (first {args.max_chars} chars) ---\n")
        print((text or "")[: args.max_chars])
        if len(text or "") > args.max_chars:
            print("… [truncated]")


if __name__ == "__main__":
    main()
