import asyncio
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

backend_dir = Path(__file__).resolve().parents[1]
if str(backend_dir) not in sys.path:
    sys.path.insert(0, str(backend_dir))

from app.crawler.scrape import fetch_html


URLS = [
    "https://www.forbes.com/advisor/travel-insurance/best-travel-insurance",
    "https://www.forbes.com/advisor/travel-insurance/cheap-travel-insurance",
    "https://www.forbes.com/advisor/banking/best-online-banks",
    "https://www.forbes.com/advisor/banking/best-budgeting-apps",
    "https://www.forbes.com/advisor/credit-cards/best/discover",
    "https://www.forbes.com/advisor/banking/cds/best-cd-rates",
    "https://www.forbes.com/advisor/credit-cards/best-0-apr-credit-cards",
    "https://www.forbes.com/advisor/credit-cards/best/business",
    "https://www.forbes.com/advisor/personal-loans/best-personal-loans",
]


def slugify_url(url: str) -> str:
    parsed = urlparse(url)
    raw = f"{parsed.netloc}{parsed.path}".strip("/")
    return re.sub(r"[^a-zA-Z0-9._-]+", "_", raw)[:180]


async def fetch_with_retries(url: str, max_attempts: int = 6) -> dict:
    last_error = ""
    for attempt in range(1, max_attempts + 1):
        t0 = time.perf_counter()
        status, html, resolved = await fetch_html(url, render_js=True)
        elapsed = round(time.perf_counter() - t0, 3)

        if status != 599 and status < 400 and len(html or "") > 1000:
            return {
                "ok": True,
                "status": int(status),
                "html": html or "",
                "resolved_url": resolved,
                "elapsed_seconds": elapsed,
                "attempt": attempt,
            }

        # Try non-JS fallback in same attempt
        t1 = time.perf_counter()
        status2, html2, resolved2 = await fetch_html(url, render_js=False)
        elapsed2 = round(time.perf_counter() - t1, 3)
        if status2 != 599 and status2 < 400 and len(html2 or "") > 1000:
            return {
                "ok": True,
                "status": int(status2),
                "html": html2 or "",
                "resolved_url": resolved2,
                "elapsed_seconds": elapsed + elapsed2,
                "attempt": attempt,
            }

        last_error = f"attempt={attempt} js_status={status} non_js_status={status2} js_len={len(html or '')} non_js_len={len(html2 or '')}"
        await asyncio.sleep(min(10, 2 + attempt))

    return {"ok": False, "error": last_error}


async def main() -> None:
    started_at = datetime.now(timezone.utc).isoformat()
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_dir = Path("data") / "benchmarks" / f"content_html_{ts}"
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"[download] started_at={started_at}")
    print(f"[download] output_dir={out_dir.as_posix()}")
    print(f"[download] urls={len(URLS)}")

    manifest = {
        "started_at": started_at,
        "output_dir": out_dir.as_posix(),
        "urls": [],
    }

    for idx, url in enumerate(URLS, start=1):
        print(f"[download] {idx}/{len(URLS)} {url}")
        result = await fetch_with_retries(url, max_attempts=6)
        entry = {"url": url, **result}
        if result.get("ok"):
            html = result["html"]
            filename = f"{idx:02d}_{slugify_url(url)}.html"
            file_path = out_dir / filename
            file_path.write_text(html, encoding="utf-8")
            entry["file"] = file_path.as_posix()
            entry["html_bytes"] = len(html.encode("utf-8", errors="ignore"))
            entry.pop("html", None)
            print(
                f"[download] ok status={entry['status']} bytes={entry['html_bytes']} "
                f"attempt={entry['attempt']} file={filename}"
            )
        else:
            print(f"[download] failed {url} err={result.get('error')}")
        manifest["urls"].append(entry)

    manifest["ended_at"] = datetime.now(timezone.utc).isoformat()
    manifest["success_count"] = sum(1 for u in manifest["urls"] if u.get("ok"))
    manifest["failure_count"] = len(manifest["urls"]) - manifest["success_count"]

    manifest_path = out_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"[download] manifest={manifest_path.as_posix()}")
    print(f"[download] success={manifest['success_count']} failure={manifest['failure_count']}")


if __name__ == "__main__":
    asyncio.run(main())

