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
MAX_OUTPUT_TOKENS = 4000


async def try_with_fraction(client: AsyncOpenAI, cleaned_html: str, frac: float) -> tuple[bool, str]:
    html_part = cleaned_html[: int(len(cleaned_html) * frac)]
    schema = build_content_schema()
    prompt = build_content_prompt(URL)
    hints = _build_hints(HTML_FILE.read_text(encoding="utf-8", errors="ignore"))
    content_parts = [
        {"type": "input_text", "text": "Schema (JSON Schema):\n" + json.dumps(schema)},
        {"type": "input_text", "text": prompt},
        {"type": "input_text", "text": html_part},
        {"type": "input_text", "text": "Hints (FPO containers, badges, ratings, external links):\n" + hints},
    ]
    chars = len(json.dumps(schema)) + len(prompt) + len(html_part) + len(hints)
    est_tokens = int(chars / 4)
    label = f"frac={frac:.3f} html_chars={len(html_part)} est_tokens~{est_tokens}"
    try:
        resp = await client.responses.create(
            model=MODEL,
            max_output_tokens=MAX_OUTPUT_TOKENS,
            input=[
                {
                    "role": "system",
                    "content": [{"type": "input_text", "text": "You are a meticulous extraction engine that outputs strict JSON conforming to the provided schema."}],
                },
                {"role": "user", "content": content_parts},
            ],
            text={"format": {"type": "json_schema", "name": "ace_content_extract_thresh", "schema": schema}},
        )
        usage = getattr(resp, "usage", None)
        usage_dump = usage.model_dump() if hasattr(usage, "model_dump") else usage
        return True, f"{label} OK usage={usage_dump}"
    except Exception as e:
        return False, f"{label} ERR {e}"


async def main() -> None:
    raw_html = HTML_FILE.read_text(encoding="utf-8", errors="ignore")
    cleaned_html = clean_html(raw_html)
    client = AsyncOpenAI(api_key=settings.openai_api_key)

    # Coarse-to-fine fractions around threshold.
    fractions = [1.0, 0.95, 0.9, 0.88, 0.86, 0.84, 0.82, 0.8]
    for f in fractions:
        ok, msg = await try_with_fraction(client, cleaned_html, f)
        print(msg)


if __name__ == "__main__":
    asyncio.run(main())

