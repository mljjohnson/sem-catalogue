import asyncio
import json
import sys
from pathlib import Path

from openai import AsyncOpenAI

backend_dir = Path(__file__).resolve().parents[1]
if str(backend_dir) not in sys.path:
    sys.path.insert(0, str(backend_dir))

from app.ai.extract import clean_html
from app.ai.extract_content import _build_hints, build_content_prompt, build_content_schema
from app.core.config import settings


URL = "https://www.forbes.com/advisor/credit-cards/best/business"
HTML_FILE = Path(
    "data/benchmarks/content_html_20260408_172212/08_www.forbes.com_advisor_credit-cards_best_business.html"
)
MODEL = "gpt-5.4-mini"


async def try_request(max_out: int | None) -> None:
    client = AsyncOpenAI(api_key=settings.openai_api_key)
    html = HTML_FILE.read_text(encoding="utf-8", errors="ignore")
    schema = build_content_schema()
    system_msg = "You are a meticulous extraction engine that outputs strict JSON conforming to the provided schema."
    content_parts = [
        {"type": "input_text", "text": "Schema (JSON Schema):\n" + json.dumps(schema)},
        {"type": "input_text", "text": build_content_prompt(URL)},
        {"type": "input_text", "text": clean_html(html)},
        {"type": "input_text", "text": "Hints (FPO containers, badges, ratings, external links):\n" + _build_hints(html)},
    ]

    kwargs = {}
    if max_out is not None:
        kwargs["max_output_tokens"] = max_out

    label = f"max_output_tokens={max_out}" if max_out is not None else "max_output_tokens=DEFAULT"
    try:
        resp = await client.responses.create(
            model=MODEL,
            input=[
                {"role": "system", "content": [{"type": "input_text", "text": system_msg}]},
                {"role": "user", "content": content_parts},
            ],
            text={
                "format": {
                    "type": "json_schema",
                    "name": "ace_content_extract_debug",
                    "schema": schema,
                }
            },
            **kwargs,
        )
        usage = getattr(resp, "usage", None)
        usage_dump = usage.model_dump() if hasattr(usage, "model_dump") else usage
        print(f"[OK] {label}")
        print(f"      usage={usage_dump}")
    except Exception as e:
        print(f"[ERR] {label}")
        print(f"      {e}")


async def main() -> None:
    await try_request(None)
    await try_request(128000)
    await try_request(32000)
    await try_request(16000)
    await try_request(8000)
    await try_request(4000)


if __name__ == "__main__":
    asyncio.run(main())

