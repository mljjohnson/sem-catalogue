#!/usr/bin/env python3
"""Download archived HTML from S3 for ANY URL — no page-list / DB lookup needed.

Unlike download_html_from_s3.py (which is Airtable/DB-driven and bulk), this is a
one-shot CLI: give it a URL (or several) and it pulls whatever the scraper last
archived for that exact URL straight out of S3 and writes it to disk.

Usage (from backend/, with the venv python so .env + AWS creds load):

    ../.venv/bin/python scripts/fetch_s3_html.py "https://www.forbes.com/advisor/..."

    # several URLs at once
    ../.venv/bin/python scripts/fetch_s3_html.py URL1 URL2 URL3

    # read URLs from a file (one per line) and/or stdin
    ../.venv/bin/python scripts/fetch_s3_html.py --file urls.txt
    cat urls.txt | ../.venv/bin/python scripts/fetch_s3_html.py -

    # choose where files land (default: ./s3_html_downloads)
    ../.venv/bin/python scripts/fetch_s3_html.py --out-dir /tmp/html URL

    # dump a single URL's HTML to stdout instead of a file (pipe-friendly)
    ../.venv/bin/python scripts/fetch_s3_html.py --stdout URL > page.html

Exit code is 0 if every requested URL was downloaded, 1 otherwise (miss/error).

Note: this reads the same backend/.env credentials the dev server uses, so the
local AWS creds must be live (VPN + refreshed STS creds) — same requirement as
the in-app "View HTML" panel. A miss ("no snapshot for this URL") is reported
distinctly from an access error ("S3 unreachable / creds expired").
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from urllib.parse import urlparse

# Make `app...` importable when run from anywhere.
backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

from app.utils.s3_utils import (  # noqa: E402
    ARCHIVE_ERROR,
    ARCHIVE_HIT,
    ARCHIVE_MISS,
    fetch_html_from_s3_ex,
    possible_s3_keys_for_url,
)


def safe_filename(url: str) -> str:
    """Readable, filesystem-safe .html filename derived from the URL."""
    parsed = urlparse(url)
    domain = (parsed.netloc or "page").replace(".", "_")
    path = (parsed.path or "").strip("/").replace("/", "_") or "root"
    name = f"{domain}_{path}"
    if parsed.query:
        name += "_" + parsed.query.replace("=", "_").replace("&", "_").replace(":", "_")
    # Keep it under typical filesystem limits.
    if len(name) > 200:
        name = name[:200]
    return name + ".html"


def collect_urls(args: argparse.Namespace) -> list[str]:
    urls: list[str] = list(args.urls or [])
    if args.file:
        urls += [ln.strip() for ln in Path(args.file).read_text().splitlines() if ln.strip()]
    # A bare "-" positional (or no positionals + piped input) means read stdin.
    if "-" in urls:
        urls = [u for u in urls if u != "-"]
        urls += [ln.strip() for ln in sys.stdin.read().splitlines() if ln.strip()]
    elif not urls and not sys.stdin.isatty():
        urls += [ln.strip() for ln in sys.stdin.read().splitlines() if ln.strip()]
    # Dedupe, preserve order.
    seen: set[str] = set()
    out: list[str] = []
    for u in urls:
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Download archived HTML from S3 for any URL (no DB lookup).",
    )
    ap.add_argument("urls", nargs="*", help="One or more URLs (use '-' to read from stdin).")
    ap.add_argument("--file", help="Path to a file with one URL per line.")
    ap.add_argument(
        "--out-dir",
        default="s3_html_downloads",
        help="Directory to write .html files into (default: ./s3_html_downloads).",
    )
    ap.add_argument(
        "--stdout",
        action="store_true",
        help="Print the HTML to stdout instead of writing a file (single URL).",
    )
    args = ap.parse_args()

    urls = collect_urls(args)
    if not urls:
        ap.error("no URLs given (pass them as arguments, --file, or via stdin)")

    if args.stdout and len(urls) != 1:
        ap.error("--stdout works with exactly one URL")

    out_dir: Path | None = None
    if not args.stdout:
        out_dir = Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

    ok = 0
    for url in urls:
        html, last_modified, status, detail = fetch_html_from_s3_ex(url)

        if status == ARCHIVE_HIT and html:
            if args.stdout:
                sys.stdout.write(html)
                ok += 1
                continue
            assert out_dir is not None
            dest = out_dir / safe_filename(url)
            dest.write_text(html, encoding="utf-8")
            lm = last_modified.isoformat() if last_modified else "?"
            key = next(iter(possible_s3_keys_for_url(url)), "?")
            print(
                f"[HIT]   {url}\n"
                f"        -> {dest}  ({len(html):,} bytes, archived {lm}, key {key})",
                file=sys.stderr,
            )
            ok += 1
        elif status == ARCHIVE_MISS:
            print(f"[MISS]  {url}  — no snapshot archived in S3 for this URL", file=sys.stderr)
        else:  # ARCHIVE_ERROR
            print(
                f"[ERROR] {url}  — S3 inaccessible ({detail or 'unknown'}); "
                f"check VPN / refresh AWS creds",
                file=sys.stderr,
            )

    total = len(urls)
    if not args.stdout:
        print(f"\nDone: {ok}/{total} downloaded.", file=sys.stderr)
    return 0 if ok == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
