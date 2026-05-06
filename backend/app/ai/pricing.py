"""
OpenAI model pricing table for Evals cost estimates.

Edit `PRICING` and bump `PRICING_AS_OF` whenever rates change. Prices are USD
per 1 million tokens. The Evals dashboard surfaces both the table and the
"as of" date so consumers know these are estimates, not authoritative.
"""

from __future__ import annotations

# Format: ISO date (YYYY-MM-DD). Bump every time PRICING below is edited so
# the Evals UI can show how stale these numbers are.
PRICING_AS_OF = "2026-05-06"

# USD per 1,000,000 tokens. `cached_input` is OpenAI's discounted rate for
# tokens that hit the prompt cache (~50% off input on current gpt-4.1 family).
PRICING: dict[str, dict[str, float]] = {
    "gpt-4.1":      {"input": 2.00, "cached_input": 0.50,  "output": 8.00},
    "gpt-4.1-mini": {"input": 0.40, "cached_input": 0.10,  "output": 1.60},
    "gpt-4.1-nano": {"input": 0.10, "cached_input": 0.025, "output": 0.40},
    "gpt-4o":       {"input": 2.50, "cached_input": 1.25,  "output": 10.00},
    "gpt-4o-mini":  {"input": 0.15, "cached_input": 0.075, "output": 0.60},
}


def estimate_cost_usd(
    model: str | None,
    input_tok: int | None,
    cached_input_tok: int | None,
    output_tok: int | None,
) -> float:
    """Estimate USD cost for a single LLM call.

    Returns 0.0 when the model isn't in the table (so unknown models don't
    silently contribute spurious dollar amounts).
    """
    if not model:
        return 0.0
    rates = PRICING.get(model)
    if not rates:
        return 0.0
    inp = int(input_tok or 0)
    cached = int(cached_input_tok or 0)
    out = int(output_tok or 0)
    fresh_input = max(inp - cached, 0)
    return (
        fresh_input * rates["input"] / 1_000_000
        + cached * rates["cached_input"] / 1_000_000
        + out * rates["output"] / 1_000_000
    )
