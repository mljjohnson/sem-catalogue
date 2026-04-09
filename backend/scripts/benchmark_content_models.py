import asyncio
import json
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

backend_dir = Path(__file__).resolve().parents[1]
if str(backend_dir) not in sys.path:
    sys.path.insert(0, str(backend_dir))

from app.ai.extract_content import extract_content_with_openai
from app.core.config import settings
from app.crawler.scrape import fetch_html, fetch_screenshot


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

MODELS = [
    "gpt-4.1",
    "gpt-5.4-mini",
    "gpt-5-nano",
    "gpt-4.1-nano",
]


def _safe_bool(v: Any) -> bool:
    return bool(v)


def summarize_output(data: dict[str, Any]) -> dict[str, Any]:
    cards = data.get("cards") or []
    card_types = Counter((c.get("card_type") or "unknown") for c in cards)
    missing_nofollow_external = 0
    item_id_count = 0
    cta_count = 0
    promo_count = 0
    for c in cards:
        if c.get("item_id"):
            item_id_count += 1
        if _safe_bool(c.get("has_cta")):
            cta_count += 1
        if _safe_bool(c.get("has_promotion")):
            promo_count += 1

        for link_key in ("image_link", "button_link", "name_link"):
            link = c.get(link_key) or {}
            if (link.get("link_type") == "external") and (not _safe_bool(link.get("nofollow"))):
                missing_nofollow_external += 1

    return {
        "cards": len(cards),
        "has_promotions_page": _safe_bool(data.get("has_promotions")),
        "card_types": dict(card_types),
        "item_id_count": item_id_count,
        "cta_count": cta_count,
        "promo_count": promo_count,
        "external_missing_nofollow": missing_nofollow_external,
    }


async def fetch_once(url: str, max_attempts: int = 1) -> dict[str, Any]:
    fetch_start = time.perf_counter()
    html_status = 599
    html = ""
    resolved_url = url

    for attempt in range(1, max_attempts + 1):
        html_status, html, resolved_url = await fetch_html(url, render_js=True)
        if html_status == 599:
            if attempt < max_attempts:
                await asyncio.sleep(min(6, attempt * 2))
                continue
            raise RuntimeError(f"Network error fetching {url} (status 599) after {max_attempts} attempts")

        if html_status >= 400 or len(html or "") < 1000:
            html_status2, html2, resolved_url2 = await fetch_html(url, render_js=False)
            if html_status2 != 599 and html_status2 < 400 and len(html2 or "") > len(html or ""):
                html_status, html, resolved_url = html_status2, html2, resolved_url2
        if html_status == 599:
            if attempt < max_attempts:
                await asyncio.sleep(min(6, attempt * 2))
                continue
            raise RuntimeError(f"Network error fetching {url} after retry (status 599)")
        break

    screenshot_start = time.perf_counter()
    screenshot = b""
    if int(html_status or 0) < 400:
        try:
            screenshot = await fetch_screenshot(url, render_js=True)
        except Exception:
            screenshot = b""

    return {
        "url": url,
        "resolved_url": resolved_url,
        "status": int(html_status or 0),
        "html": html or "",
        "html_bytes": len(html or ""),
        "screenshot_bytes": len(screenshot or b""),
        "screenshot": screenshot,
        "fetch_seconds": round(time.perf_counter() - fetch_start, 3),
        "screenshot_seconds": round(time.perf_counter() - screenshot_start, 3),
    }


async def run_model_on_url(model: str, sample: dict[str, Any]) -> dict[str, Any]:
    settings.openai_model = model
    t0 = time.perf_counter()
    out = await extract_content_with_openai(
        sample["url"],
        sample["html"],
        sample["screenshot"] if sample["screenshot_bytes"] > 0 else None,
    )
    elapsed = round(time.perf_counter() - t0, 3)
    summary = summarize_output(out if isinstance(out, dict) else {})
    return {
        "model": model,
        "url": sample["url"],
        "extract_seconds": elapsed,
        "summary": summary,
        "output": out,
    }


def model_rollup(model_results: list[dict[str, Any]]) -> dict[str, Any]:
    extract_times = [r["extract_seconds"] for r in model_results if "extract_seconds" in r]
    total_cards = sum((r.get("summary") or {}).get("cards", 0) for r in model_results)
    total_item_ids = sum((r.get("summary") or {}).get("item_id_count", 0) for r in model_results)
    total_missing_nofollow = sum((r.get("summary") or {}).get("external_missing_nofollow", 0) for r in model_results)
    total_promos = sum((r.get("summary") or {}).get("promo_count", 0) for r in model_results)
    page_promos = sum(1 for r in model_results if (r.get("summary") or {}).get("has_promotions_page"))

    return {
        "avg_extract_seconds": round(sum(extract_times) / len(extract_times), 3) if extract_times else None,
        "min_extract_seconds": min(extract_times) if extract_times else None,
        "max_extract_seconds": max(extract_times) if extract_times else None,
        "total_cards": total_cards,
        "total_item_ids": total_item_ids,
        "total_missing_nofollow": total_missing_nofollow,
        "total_promotions": total_promos,
        "pages_with_promotions": page_promos,
    }


async def main() -> None:
    started_at = datetime.now(timezone.utc).isoformat()
    print(f"[benchmark] started_at={started_at}")
    print(f"[benchmark] models={MODELS}")
    print(f"[benchmark] urls={len(URLS)}")

    fetched: list[dict[str, Any]] = []
    for i, url in enumerate(URLS, start=1):
        print(f"[fetch] {i}/{len(URLS)} {url}")
        try:
            sample = await fetch_once(url, max_attempts=1)
            fetched.append(sample)
            print(
                f"[fetch] done status={sample['status']} html={sample['html_bytes']} "
                f"screenshot={sample['screenshot_bytes']} fetch_s={sample['fetch_seconds']}"
            )
        except Exception as e:
            failed = {
                "url": url,
                "error": str(e),
                "resolved_url": None,
                "status": 599,
                "html": "",
                "html_bytes": 0,
                "screenshot_bytes": 0,
                "screenshot": b"",
                "fetch_seconds": None,
                "screenshot_seconds": None,
            }
            fetched.append(failed)
            print(f"[fetch] failed url={url} err={e}")

    per_model_results: dict[str, list[dict[str, Any]]] = {m: [] for m in MODELS}
    for model in MODELS:
        print(f"[model] running {model}")
        for i, sample in enumerate(fetched, start=1):
            print(f"[extract] {model} {i}/{len(fetched)} {sample['url']}")
            if sample.get("error"):
                per_model_results[model].append(
                    {
                        "model": model,
                        "url": sample["url"],
                        "error": f"Skipped: fetch failed ({sample['error']})",
                    }
                )
                print(f"[extract] skipped {model} {sample['url']} due to fetch error")
                continue
            try:
                result = await run_model_on_url(model, sample)
                per_model_results[model].append(result)
                print(
                    f"[extract] done {model} {round(result['extract_seconds'],3)}s "
                    f"cards={result['summary']['cards']} item_ids={result['summary']['item_id_count']} "
                    f"nofollow_warn={result['summary']['external_missing_nofollow']}"
                )
            except Exception as e:
                per_model_results[model].append(
                    {
                        "model": model,
                        "url": sample["url"],
                        "error": str(e),
                    }
                )
                print(f"[extract] error {model} {sample['url']} err={e}")

    rollups = {m: model_rollup([r for r in res if "summary" in r]) for m, res in per_model_results.items()}

    ended_at = datetime.now(timezone.utc).isoformat()
    payload = {
        "started_at": started_at,
        "ended_at": ended_at,
        "urls": URLS,
        "models": MODELS,
        "fetched_inputs": [
            {
                "url": s["url"],
                "resolved_url": s["resolved_url"],
                "status": s["status"],
                "html_bytes": s["html_bytes"],
                "screenshot_bytes": s["screenshot_bytes"],
                "fetch_seconds": s["fetch_seconds"],
                "screenshot_seconds": s["screenshot_seconds"],
            }
            for s in fetched
        ],
        "results_by_model": per_model_results,
        "model_rollups": rollups,
    }

    out_dir = Path("data") / "benchmarks"
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_file = out_dir / f"content_model_benchmark_{ts}.json"
    out_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"[benchmark] output={out_file.as_posix()}")
    print("[benchmark] rollups:")
    print(json.dumps(rollups, indent=2))


if __name__ == "__main__":
    asyncio.run(main())

