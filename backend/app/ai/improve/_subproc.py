"""Subprocess worker: run extract_beta over a set of pages and emit JSON.

Run as a module so it re-imports the (possibly just-edited) extractor fresh:

    python -m app.ai.improve._subproc   < request.json   > result.json

Request (stdin JSON):
    {
      "items": [{"url": "...", "page_type": "...", "vertical": "..."}, ...],
      "model": null,
      "concurrency": 4
    }

Response (stdout JSON):
    {"results": {"<url>": {"ok": true, "cards": [...], "debug": {...}}|{"ok": false, "error": "..."}}}

HTML is read from the S3 archive only — the corpus is fully archived, so the
loop stays offline, free and deterministic w.r.t. fetching (the LLM call still
carries its usual noise, which the scorer is built to tolerate).
"""
from __future__ import annotations

import asyncio
import json
import sys
from typing import Any, Dict, List


async def _run_one(item: Dict[str, Any], model: str | None) -> Dict[str, Any]:
    from app.ai.extract_beta import extract_beta  # noqa: PLC0415
    from app.utils.s3_utils import fetch_html_from_s3  # noqa: PLC0415

    url = item["url"]
    try:
        html, _ts = fetch_html_from_s3(url)
        if not html:
            return {"ok": False, "error": "no archived HTML in S3"}
        result = await extract_beta(
            url, html,
            model_override=model,
            page_type=item.get("page_type"),
            vertical=item.get("vertical"),
        )
        return {
            "ok": True,
            "cards": result.get("cards", []) or [],
            "debug": result.get("debug", {}) or {},
        }
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}


async def _main() -> None:
    req = json.loads(sys.stdin.read() or "{}")
    items: List[Dict[str, Any]] = req.get("items", []) or []
    model = req.get("model")
    concurrency = int(req.get("concurrency", 4) or 4)

    sem = asyncio.Semaphore(max(1, concurrency))

    async def _guarded(it: Dict[str, Any]) -> tuple[str, Dict[str, Any]]:
        async with sem:
            return it["url"], await _run_one(it, model)

    pairs = await asyncio.gather(*[_guarded(it) for it in items])
    sys.stdout.write(json.dumps({"results": dict(pairs)}))


if __name__ == "__main__":
    asyncio.run(_main())
