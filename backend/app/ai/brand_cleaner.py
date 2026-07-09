"""Reusable brand-normalisation LLM helper.

Single source of truth for the "clean the noisy brand==product string into its
primary brand" prompt + call. Used by:

  * scripts/clean_brands_llm.py         — one-off CSV batch (the original 20k run)
  * scripts/database/refresh_brands.py  — daily catalogue step that cleans only
                                          NEW strings and upserts brand_overrides.

Keep SYSTEM_PROMPT stable: it is the cached prefix. Bump PROMPT_CACHE_KEY's suffix
if you ever change it so stale OpenAI cache entries are not reused.
"""
from __future__ import annotations

import asyncio
import json
import sys

# Sentinel the model returns when a string is not a product/brand at all.
NOT_A_BRAND = "[Not Product or Brand]"

SYSTEM_PROMPT = (
    "You are a precise brand-normalisation engine for a financial/consumer-product "
    "catalogue. You receive a numbered list of noisy strings (each was scraped as "
    "BOTH the brand and the product name of a card/product), and for EACH one you "
    "return the single clean PRIMARY brand name.\n\n"
    "RULES:\n"
    "1. IDENTICAL IS FINE. If the string is already just a brand (even when brand "
    "and product are literally the same, e.g. 'Sallie Mae'), return that brand name "
    "unchanged. Never flag or complain about the duplication -- just return it.\n"
    "2. STOCK TICKERS. If a stock-ticker code is appended (usually in parentheses, "
    "e.g. 'Taiwan Semiconductor (TSM)', 'Apple (AAPL)'), drop the ticker and return "
    "just the brand: 'Taiwan Semiconductor', 'Apple'.\n"
    "3. SPECIAL CHARACTERS. Remove stray marketing/footnote/trademark marks: "
    "asterisks (*), carets (^), plus/dagger/double-dagger, and the symbols "
    "(R) TM SM as well as their unicode forms. Return clean plain text with normal "
    "spacing. e.g. 'Destiny Mastercard(R)' -> 'Mastercard' is WRONG (that is a "
    "product); see rule 4 -- but 'Chase*' -> 'Chase'.\n"
    "4. PRIMARY BRAND ONLY. If the string is a product title or contains multiple "
    "brands, return ONLY the primary issuing brand -- the entity whose product it "
    "is -- not the network, co-brand partner, or product line.\n"
    "5. PRESERVE the brand's own legitimate spelling, spacing, accents and casing "
    "(e.g. 'Audeo', 'BMO'). Do NOT translate, expand abbreviations, or invent a "
    "brand that is not present.\n"
    f"6. NOT A BRAND. If the string is not a product or brand at all -- e.g. a "
    f"marketing tagline, a call-to-action, a generic phrase, a heading, a rating, "
    f"or other boilerplate with no identifiable brand -- return exactly "
    f"'{NOT_A_BRAND}' (verbatim, including the brackets). Do not guess a brand out "
    f"of generic words. Only use this when there is genuinely no brand present.\n\n"
    "EXAMPLES (input -> brand):\n"
    "  'Sallie Mae' -> 'Sallie Mae'\n"
    "  'Taiwan Semiconductor (TSM)' -> 'Taiwan Semiconductor'\n"
    "  'American Express Qantas Corporate Card' -> 'American Express'\n"
    "  'Chase Sapphire Preferred Card' -> 'Chase'\n"
    "  'Capital One Venture X Rewards Credit Card' -> 'Capital One'\n"
    "  'Destiny Mastercard(R)' -> 'Destiny'\n"
    "  'First Progress Prestige Secured Mastercard*' -> 'First Progress'\n"
    "  'Wells Fargo Active Cash(R) Card' -> 'Wells Fargo'\n"
    "  'Citi Double Cash Card' -> 'Citi'\n"
    "  'The Platinum Card from American Express' -> 'American Express'\n"
    "  'Bank of America Travel Rewards' -> 'Bank of America'\n"
    "  'Sony CRE-E10' -> 'Sony'\n"
    "  'Oticon Intent' -> 'Oticon'\n"
    f"  'Evaluate Credit Cards Side By Side' -> '{NOT_A_BRAND}'\n"
    f"  'Real Sound. Real Connection. With Beyond Pro' -> '{NOT_A_BRAND}'\n"
    f"  'Best Overall' -> '{NOT_A_BRAND}'\n"
    f"  'Learn More' -> '{NOT_A_BRAND}'\n\n"
    "Return STRICT JSON matching the schema: an array 'results' of objects "
    "{\"i\": <index>, \"brand\": <clean brand>}. Include EVERY index you were given, "
    "exactly once, in any order."
)

# Bump the suffix whenever SYSTEM_PROMPT changes (invalidates stale cache prefix).
PROMPT_CACHE_KEY = "brand-clean-v2"

RESULT_SCHEMA = {
    "type": "object",
    "properties": {
        "results": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "i": {"type": "integer"},
                    "brand": {"type": "string"},
                },
                "required": ["i", "brand"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["results"],
    "additionalProperties": False,
}


def normalize_key(s: str) -> str:
    """Lookup key for brand_overrides: lowercase + stripped noisy string."""
    return (s or "").strip().lower()


def _chunked(seq: list, n: int):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


async def _process_chunk(client, model: str, chunk: list[str], retries: int = 4) -> dict[int, str]:
    numbered = "\n".join(f"{i}. {s}" for i, s in enumerate(chunk))
    user_msg = "Return the clean primary brand for each numbered string:\n" + numbered
    backoff = 2.0
    for attempt in range(retries):
        try:
            resp = await client.responses.create(
                model=model,
                input=[
                    {"role": "system", "content": [{"type": "input_text", "text": SYSTEM_PROMPT}]},
                    {"role": "user", "content": [{"type": "input_text", "text": user_msg}]},
                ],
                text={"format": {"type": "json_schema", "name": "brand_clean", "schema": RESULT_SCHEMA}},
                prompt_cache_key=PROMPT_CACHE_KEY,
            )
            text = getattr(resp, "output_text", None) or (
                resp.output[0].content[0].text if getattr(resp, "output", None) else "{}"
            )
            data = json.loads(text)
            out: dict[int, str] = {}
            for item in data.get("results", []):
                i = item.get("i")
                if isinstance(i, int) and 0 <= i < len(chunk):
                    out[i] = (item.get("brand") or "").strip()
            return out
        except Exception as e:  # noqa: BLE001
            if attempt == retries - 1:
                print(f"  brand-clean chunk failed after {retries} attempts: {e}", file=sys.stderr)
                return {}
            await asyncio.sleep(backoff)
            backoff *= 2
    return {}


async def clean_brand_strings(
    strings: list[str],
    *,
    model: str | None = None,
    chunk_size: int = 40,
    concurrency: int = 6,
) -> dict[str, str]:
    """Clean a list of noisy brand strings via the LLM.

    Returns {original_string -> clean_brand}. A value equal to NOT_A_BRAND means
    the model judged it not a product/brand. A blank value means that chunk
    failed (caller should skip / retry). Strings are deduped internally; the
    result is keyed by the exact input strings passed in.
    """
    from openai import AsyncOpenAI
    from app.core.config import settings

    if not settings.openai_api_key:
        raise RuntimeError("OPENAI_API_KEY not configured")
    model = model or settings.openai_model

    uniq = list(dict.fromkeys(s for s in strings if (s or "").strip()))
    if not uniq:
        return {}

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=120.0)
    sem = asyncio.Semaphore(concurrency)
    chunks = list(_chunked(uniq, chunk_size))
    results: dict[str, str] = {}

    async def run(chunk: list[str]):
        async with sem:
            mapping = await _process_chunk(client, model, chunk)
        for i, val in enumerate(chunk):
            if i in mapping:
                results[val] = mapping[i]

    await asyncio.gather(*(run(c) for c in chunks))
    return results
