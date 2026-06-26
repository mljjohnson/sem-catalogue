"""HTTP surface for the EXPERIMENTAL screenshot-first extraction.

Backs the standalone `/content-vision` test page. One synchronous endpoint that
runs the two-pass pipeline (vision inventory -> HTML extraction) for a single
URL and returns the catalogued cards. Nothing is persisted — this is a sandbox
for evaluating whether leading with a screenshot fixes widget classification
(the FPO mis-categorisation problem in particular).

The run makes two OpenAI calls and a screenshot fetch, so it can take 30-60s.
We run it inline (no background job) because the test page just awaits one URL
at a time.
"""
from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, HTTPException
from loguru import logger
from pydantic import BaseModel

from app.ai.extract_vision import run_vision_extraction

router = APIRouter(prefix="/content-vision-api")


class VisionExtractRequest(BaseModel):
    url: str
    model: Optional[str] = None
    force_live: bool = False


@router.post("/extract")
async def post_vision_extract(req: VisionExtractRequest) -> dict[str, Any]:
    """Run the experimental screenshot-first two-pass extraction for one URL."""
    url = (req.url or "").strip()
    if not url:
        raise HTTPException(status_code=400, detail="url is required")
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="url must start with http:// or https://")

    try:
        result = await run_vision_extraction(
            url,
            model_override=(req.model or None),
            force_live=req.force_live,
        )
    except RuntimeError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:  # noqa: BLE001
        logger.exception(f"[vision] extraction failed | url={url}")
        raise HTTPException(status_code=500, detail=str(e))
    return result
