"""Durable per-section memory for the self-improvement fixer agent.

Each heal campaign spins up a FRESH FixAgent session (cheap, concurrency-safe,
survives restarts — unlike a long-lived conversation whose context window would
eventually overflow). To stop the agent re-learning a section's quirks every
time, we give each section a small markdown "notes" file it reads at the START of
a campaign and rewrites (curated) at the END.

A "section" is one (region, page_type, vertical) path — the same granularity the
section-heal UI and PATH_ADDENDA operate at. The accumulated *fix* already lives
durably in the extractor code + PATH_ADDENDA; this file carries the *rationale*:
recurring DOM patterns, what worked, and — crucially — approaches that DID NOT
work, so they aren't tried again.

Only the supervisor writes these files (the agent's tool surface stays locked to
Read/Grep/Glob/Edit, and `app/ai/improve` is protected from Edit). Writes go to
the LIVE tree and are serialised by a lock so two campaigns on the same section
can't clobber each other.
"""
from __future__ import annotations

import asyncio
import re
import time
from pathlib import Path
from typing import Optional

from loguru import logger

# Memory files live beside the engine (this package). Protected from agent edits.
_MEM_DIR = Path(__file__).resolve().parent / "memory"

# Cap how much memory we inject into a prompt so cost stays bounded as the file
# grows; we keep the WHOLE file on disk but only prime the agent with the tail.
_INJECT_CHAR_BUDGET = 8000

# Below this, a returned "update" is treated as degenerate (agent gave up / empty)
# and we keep the existing memory rather than destroy it.
_MIN_VALID_CHARS = 40

# Markers the agent wraps its updated memory in, so we can extract it cleanly.
MEMORY_OPEN = "<MEMORY>"
MEMORY_CLOSE = "</MEMORY>"

_WRITE_LOCK = asyncio.Lock()


def _slug(part: Optional[str]) -> str:
    s = (part or "").strip().lower()
    if not s or s == "*":
        return "any"
    s = re.sub(r"[^a-z0-9]+", "-", s).strip("-")
    return s or "any"


def path_for(region: Optional[str], page_type: Optional[str], vertical: Optional[str]) -> Path:
    name = f"{_slug(region)}__{_slug(page_type)}__{_slug(vertical)}.md"
    return _MEM_DIR / name


def read(region: Optional[str], page_type: Optional[str], vertical: Optional[str]) -> str:
    """Full memory text for a section, or '' if none yet."""
    p = path_for(region, page_type, vertical)
    try:
        return p.read_text(encoding="utf-8") if p.exists() else ""
    except Exception as e:  # noqa: BLE001
        logger.warning(f"[improve] could not read section memory {p}: {e}")
        return ""


def read_for_prompt(region: Optional[str], page_type: Optional[str], vertical: Optional[str]) -> str:
    """Memory text capped to the most-recent ~_INJECT_CHAR_BUDGET chars."""
    txt = read(region, page_type, vertical)
    if len(txt) <= _INJECT_CHAR_BUDGET:
        return txt
    # Keep the tail (most recent material) and flag the truncation.
    return "...(older notes trimmed)...\n" + txt[-_INJECT_CHAR_BUDGET:]


def extract_memory_block(assistant_text: str) -> Optional[str]:
    """Pull the <MEMORY>...</MEMORY> body out of the agent's reply, if present."""
    if not assistant_text:
        return None
    i = assistant_text.find(MEMORY_OPEN)
    j = assistant_text.rfind(MEMORY_CLOSE)
    if i == -1 or j == -1 or j <= i:
        return None
    return assistant_text[i + len(MEMORY_OPEN): j].strip()


async def write(
    region: Optional[str],
    page_type: Optional[str],
    vertical: Optional[str],
    body: str,
) -> bool:
    """Persist the agent's curated memory for a section (full rewrite).

    Guards against degenerate output: an empty/too-short body is ignored so a bad
    final turn can't wipe out accumulated knowledge. Returns True if written.
    """
    body = (body or "").strip()
    if len(body) < _MIN_VALID_CHARS:
        logger.info("[improve] section memory update too short; keeping existing memory")
        return False
    p = path_for(region, page_type, vertical)
    header = (
        f"# Section memory — region={region or '*'} / page_type={page_type or '*'} "
        f"/ vertical={vertical or '*'}\n"
        f"# Maintained by the auto-heal fixer agent. Last updated "
        f"{time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}.\n\n"
    )
    async with _WRITE_LOCK:
        try:
            _MEM_DIR.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(".md.tmp")
            tmp.write_text(header + body + "\n", encoding="utf-8")
            tmp.replace(p)
            logger.info(f"[improve] updated section memory: {p.name}")
            return True
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[improve] could not write section memory {p}: {e}")
            return False
