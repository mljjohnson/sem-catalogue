#!/usr/bin/env python3
"""Clean brand names for the brand==product rows via an LLM.

Input CSV (default: ../brand_equals_product_cards_beta-no-dupes.csv) has columns
brand_name, product_name that are identical. For each unique value we ask the
LLM for the *clean primary brand name*, applying these rules:

  1. Brand and product legitimately identical (e.g. "Sallie Mae") -> just return
     the brand name; that's fine, don't flag it.
  2. Stock-ticker suffix on both, e.g. "Taiwan Semiconductor (TSM)" -> return the
     brand WITHOUT the ticker: "Taiwan Semiconductor".
  3. Stray special characters / trademark & footnote marks (*, ^, †, ®, ™, ℠)
     -> return the brand without them.
  4. Multiple brands in the string, e.g. "American Express Qantas Corporate Card"
     -> return the PRIMARY brand only: "American Express".

Uses the same OpenAI client / model the app uses (Responses API, structured
JSON output). Reuses settings.openai_model (default gpt-4.1); override with
--model.

RESUMABLE: results are appended to the output CSV as each chunk completes. Re-run
the same command after a crash / rate-limit and it skips inputs already written.

Run from backend/ with the venv python:

    ../.venv/bin/python scripts/clean_brands_llm.py
    ../.venv/bin/python scripts/clean_brands_llm.py --limit 200          # smoke test
    ../.venv/bin/python scripts/clean_brands_llm.py --chunk-size 40 --concurrency 6
    ../.venv/bin/python scripts/clean_brands_llm.py --model gpt-4.1-mini
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import sys
from pathlib import Path

backend_dir = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(backend_dir))

DEFAULT_INPUT = backend_dir.parent / "brand_equals_product_cards_beta-no-dupes.csv"
DEFAULT_OUTPUT = backend_dir.parent / "brand_cleaned.csv"

# Sentinel returned when the string is not a product/brand at all (tagline, CTA,
# heading, generic phrase). Easy to filter out of the final CSV.
NOT_A_BRAND = "[Not Product or Brand]"

# NOTE ON CACHING: this system prompt is the STABLE prefix sent on every call.
# It is deliberately long (few-shot examples) so it clears OpenAI's ~1024-token
# automatic prompt-cache threshold; combined with a fixed prompt_cache_key on the
# request, every chunk re-uses the cached prefix and only pays for the small
# variable user message. Keep it stable -- editing it invalidates the cache.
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

# Stable key so OpenAI routes every request to the same cached prefix. Bump the
# suffix whenever SYSTEM_PROMPT changes so stale cache entries are not reused.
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


def load_inputs(path: Path, limit: int | None) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        col = "brand_name" if "brand_name" in (reader.fieldnames or []) else (reader.fieldnames or [None])[0]
        for row in reader:
            val = (row.get(col) or "").strip()
            if val and val not in seen:
                seen.add(val)
                out.append(val)
                if limit and len(out) >= limit:
                    break
    return out


def load_done(path: Path) -> set[str]:
    if not path.exists():
        return set()
    done: set[str] = set()
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            v = row.get("input")
            if v is not None:
                done.add(v)
    return done


def chunked(seq: list, n: int):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


async def process_chunk(client, model: str, chunk: list[str], retries: int = 4) -> dict[int, str]:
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
                print(f"  chunk failed after {retries} attempts: {e}", file=sys.stderr)
                return {}
            await asyncio.sleep(backoff)
            backoff *= 2
    return {}


async def main_async(args) -> None:
    from openai import AsyncOpenAI
    from app.core.config import settings

    if not settings.openai_api_key:
        sys.exit("OPENAI_API_KEY not configured (check backend/.env)")
    model = args.model or settings.openai_model

    inputs = load_inputs(Path(args.input), args.limit)
    done = load_done(Path(args.out))
    todo = [s for s in inputs if s not in done]
    print(f"inputs: {len(inputs)} unique | already done: {len(done)} | to process: {len(todo)}")
    print(f"model: {model} | chunk-size: {args.chunk_size} | concurrency: {args.concurrency}")
    if not todo:
        print("nothing to do.")
        return

    client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=120.0)
    sem = asyncio.Semaphore(args.concurrency)
    write_lock = asyncio.Lock()
    chunks = list(chunked(todo, args.chunk_size))
    write_header = not Path(args.out).exists()
    processed = 0

    fout = open(args.out, "a", newline="", encoding="utf-8-sig")
    writer = csv.writer(fout)
    if write_header:
        writer.writerow(["input", "brand"])
        fout.flush()

    async def run(idx: int, chunk: list[str]):
        nonlocal processed
        async with sem:
            mapping = await process_chunk(client, model, chunk)
        async with write_lock:
            for i, val in enumerate(chunk):
                writer.writerow([val, mapping.get(i, "")])  # blank brand = chunk failed for that row
            fout.flush()
            processed += 1
            if processed % 10 == 0 or processed == len(chunks):
                print(f"  {processed}/{len(chunks)} chunks done ({processed * args.chunk_size} rows approx)")

    try:
        await asyncio.gather(*(run(i, c) for i, c in enumerate(chunks)))
    finally:
        fout.close()
    print(f"done -> {args.out}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--input", default=str(DEFAULT_INPUT))
    p.add_argument("--out", default=str(DEFAULT_OUTPUT))
    p.add_argument("--chunk-size", type=int, default=40)
    p.add_argument("--concurrency", type=int, default=6)
    p.add_argument("--model", default=None, help="override settings.openai_model")
    p.add_argument("--limit", type=int, default=None, help="only process first N unique inputs (smoke test)")
    args = p.parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
