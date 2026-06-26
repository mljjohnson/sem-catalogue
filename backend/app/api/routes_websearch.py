"""HTTP surface for the EXPERIMENTAL web-search extraction.

Backs the standalone `/content-websearch` test page. One synchronous endpoint
that hands a URL + target schema to an OpenAI model with the built-in
`web_search` tool and returns the catalogued components. Nothing is persisted —
this is a sandbox for evaluating whether a browsing LLM can catalogue a page
without S3 or ScrapingBee.

The model browses the live page, so it can take 20-60s. We run it inline (no
background job) because the test page just awaits one URL at a time.
"""
from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException
from loguru import logger
from pydantic import BaseModel

from app.ai.extract_websearch import run_websearch_extraction

router = APIRouter(prefix="/content-websearch-api")


class WebSearchExtractRequest(BaseModel):
    url: str
    model: Optional[str] = None


@router.post("/extract")
async def post_websearch_extract(req: WebSearchExtractRequest) -> dict[str, Any]:
    """Run the experimental web_search extraction for one URL."""
    url = (req.url or "").strip()
    if not url:
        raise HTTPException(status_code=400, detail="url is required")
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="url must start with http:// or https://")

    try:
        result = await run_websearch_extraction(url, model_override=(req.model or None))
    except RuntimeError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception(f"[websearch] extraction failed | url={url}")
        raise HTTPException(status_code=500, detail=str(e))
    return result
