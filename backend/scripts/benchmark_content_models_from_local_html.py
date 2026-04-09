import argparse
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

from app.ai.extract import clean_html
from app.ai.extract_content import (
    _build_hints,
    build_content_prompt,
    build_content_schema,
    extract_content_with_openai,
)
from app.core.config import settings


MODELS = [
    "gpt-4.1",
    "gpt-4.1-mini",
    "gpt-5.4-mini",
    "gpt-5.4-nano",
    "gpt-5-nano",
    "gpt-4.1-nano",
]
CONCURRENT_URLS = 10
SYSTEM_MSG = "You are a meticulous extraction engine that outputs strict JSON conforming to the provided schema."
HINTS_TITLE = "Hints (FPO containers, badges, ratings, external links):\n"
SCHEMA_TEXT = json.dumps(build_content_schema())


def estimate_tokens(text_len: int) -> int:
    # Fast heuristic for rough token sizing.
    return int(text_len / 4)


def build_input_profile(url: str, html: str) -> dict[str, Any]:
    prompt = build_content_prompt(url)
    cleaned_html = clean_html(html)
    hints = _build_hints(html)
    input_chars = (
        len(SYSTEM_MSG)
        + len("Schema (JSON Schema):\n")
        + len(SCHEMA_TEXT)
        + len(prompt)
        + len(cleaned_html)
        + len(HINTS_TITLE)
        + len(hints)
    )
    return {
        "raw_html_chars": len(html),
        "clean_html_chars": len(cleaned_html),
        "hints_chars": len(hints),
        "schema_chars": len(SCHEMA_TEXT),
        "prompt_chars": len(prompt),
        "system_chars": len(SYSTEM_MSG),
        "input_chars_estimate": input_chars,
        "input_tokens_estimate": estimate_tokens(input_chars),
        "image_bytes": 0,  # local benchmark currently uses HTML-only mode
    }


def extract_usage_fields(meta: dict[str, Any] | None) -> dict[str, Any]:
    usage = (meta or {}).get("usage") or {}
    input_details = usage.get("input_tokens_details") or {}
    output_details = usage.get("output_tokens_details") or {}
    return {
        "input_tokens": usage.get("input_tokens"),
        "output_tokens": usage.get("output_tokens"),
        "total_tokens": usage.get("total_tokens"),
        "cached_input_tokens": input_details.get("cached_tokens"),
        "reasoning_tokens": output_details.get("reasoning_tokens"),
    }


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
        if bool(c.get("has_cta")):
            cta_count += 1
        if bool(c.get("has_promotion")):
            promo_count += 1
        for link_key in ("image_link", "button_link", "name_link"):
            link = c.get(link_key) or {}
            if (link.get("link_type") == "external") and (not bool(link.get("nofollow"))):
                missing_nofollow_external += 1
    return {
        "cards": len(cards),
        "has_promotions_page": bool(data.get("has_promotions")),
        "card_types": dict(card_types),
        "item_id_count": item_id_count,
        "cta_count": cta_count,
        "promo_count": promo_count,
        "external_missing_nofollow": missing_nofollow_external,
    }


def model_rollup(model_results: list[dict[str, Any]]) -> dict[str, Any]:
    extract_times = [r["extract_seconds"] for r in model_results if "extract_seconds" in r]
    total_cards = sum((r.get("summary") or {}).get("cards", 0) for r in model_results)
    total_item_ids = sum((r.get("summary") or {}).get("item_id_count", 0) for r in model_results)
    total_missing_nofollow = sum((r.get("summary") or {}).get("external_missing_nofollow", 0) for r in model_results)
    total_promotions = sum((r.get("summary") or {}).get("promo_count", 0) for r in model_results)
    page_promos = sum(1 for r in model_results if (r.get("summary") or {}).get("has_promotions_page"))

    return {
        "avg_extract_seconds": round(sum(extract_times) / len(extract_times), 3) if extract_times else None,
        "min_extract_seconds": min(extract_times) if extract_times else None,
        "max_extract_seconds": max(extract_times) if extract_times else None,
        "total_cards": total_cards,
        "total_item_ids": total_item_ids,
        "total_missing_nofollow": total_missing_nofollow,
        "total_promotions": total_promotions,
        "pages_with_promotions": page_promos,
        "processed_pages": len(extract_times),
    }


async def main(manifest_path: Path, only_url: str | None = None, timeout_seconds: int | None = None) -> None:
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    raw_samples = [u for u in manifest.get("urls", []) if u.get("ok") and u.get("file")]
    if only_url:
        raw_samples = [u for u in raw_samples if (u.get("url") or "").rstrip("/") == only_url.rstrip("/")]
    if not raw_samples:
        if only_url:
            raise RuntimeError(f"No successful downloaded HTML files found in manifest for URL: {only_url}")
        raise RuntimeError("No successful downloaded HTML files found in manifest.")

    samples = []
    for sample in raw_samples:
        html_file = Path(sample["file"])
        html = html_file.read_text(encoding="utf-8", errors="ignore")
        samples.append(
            {
                **sample,
                "html_file": html_file.as_posix(),
                "html": html,
                "input_profile": build_input_profile(sample["url"], html),
            }
        )

    started_at = datetime.now(timezone.utc).isoformat()
    print(f"[benchmark] started_at={started_at}")
    print(f"[benchmark] manifest={manifest_path.as_posix()}")
    print(f"[benchmark] html_samples={len(samples)}")
    print(f"[benchmark] models={MODELS}")
    print(f"[benchmark] concurrent_urls={CONCURRENT_URLS}")
    print(f"[benchmark] timeout_seconds={timeout_seconds if timeout_seconds is not None else 'none'}")

    per_model_results: dict[str, list[dict[str, Any]]] = {m: [] for m in MODELS}
    for model in MODELS:
        print(f"[model] running {model}")
        settings.openai_model = model
        semaphore = asyncio.Semaphore(CONCURRENT_URLS)

        async def run_one(i: int, sample: dict[str, Any]) -> dict[str, Any]:
            url = sample["url"]
            html = sample["html"]
            print(f"[extract] {model} {i}/{len(samples)} {url}")
            t0 = time.perf_counter()

            async with semaphore:
                try:
                    coro = extract_content_with_openai(
                        url,
                        html,
                        screenshot_bytes=None,
                        include_meta=True,
                    )
                    if timeout_seconds is not None:
                        out, meta = await asyncio.wait_for(coro, timeout=timeout_seconds)
                    else:
                        out, meta = await coro
                    elapsed = round(time.perf_counter() - t0, 3)
                    summary = summarize_output(out if isinstance(out, dict) else {})
                    usage_fields = extract_usage_fields(meta)
                    print(
                        f"[extract] done {model} {elapsed}s cards={summary['cards']} "
                        f"item_ids={summary['item_id_count']} missing_nofollow={summary['external_missing_nofollow']}"
                    )
                    return {
                        "_idx": i,
                        "model": model,
                        "url": url,
                        "html_file": sample["html_file"],
                        "extract_seconds": elapsed,
                        "summary": summary,
                        "input_profile": sample["input_profile"],
                        "usage": usage_fields,
                        "response_meta": {
                            "id": (meta or {}).get("id"),
                            "model": (meta or {}).get("model"),
                        },
                        "output": out,
                    }
                except Exception as e:
                    print(f"[extract] error {model} {url} err={e}")
                    return {
                        "_idx": i,
                        "model": model,
                        "url": url,
                        "html_file": sample["html_file"],
                        "input_profile": sample["input_profile"],
                        "error": str(e),
                    }

        tasks = [run_one(i, sample) for i, sample in enumerate(samples, start=1)]
        model_results = await asyncio.gather(*tasks)
        model_results.sort(key=lambda r: r.get("_idx", 0))
        for item in model_results:
            item.pop("_idx", None)
        per_model_results[model] = model_results

    rollups = {m: model_rollup([r for r in rs if "summary" in r]) for m, rs in per_model_results.items()}
    ended_at = datetime.now(timezone.utc).isoformat()
    out_payload = {
        "started_at": started_at,
        "ended_at": ended_at,
        "source_manifest": manifest_path.as_posix(),
        "models": MODELS,
        "sample_count": len(samples),
        "input_profiles": {s["url"]: s["input_profile"] for s in samples},
        "results_by_model": per_model_results,
        "model_rollups": rollups,
    }

    out_dir = manifest_path.parent
    out_file = out_dir / f"model_benchmark_from_local_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    out_file.write_text(json.dumps(out_payload, indent=2), encoding="utf-8")
    print(f"[benchmark] output={out_file.as_posix()}")
    print(json.dumps(rollups, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest", help="Path to download manifest json")
    parser.add_argument(
        "--url",
        dest="only_url",
        default=None,
        help="Run benchmark for only this URL from the manifest",
    )
    parser.add_argument(
        "--timeout-seconds",
        dest="timeout_seconds",
        type=int,
        default=None,
        help="Per-extraction timeout in seconds (e.g., 180)",
    )
    args = parser.parse_args()
    asyncio.run(main(Path(args.manifest), only_url=args.only_url, timeout_seconds=args.timeout_seconds))

