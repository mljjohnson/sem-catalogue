"""Tables for the editorial brand/product MENTIONS pipeline.

Deliberately separate from tables.py: the mentions feature is a discrete
vertical slice (backend/app/mentions/ + routes_mentions.py) that must not
disturb the existing catalogue pipelines. Shares the same Base/engine.

Created lazily by routes_mentions.ensure_mention_tables() on first use —
NOT wired into main.py's startup create-tables path.
"""
from __future__ import annotations

from sqlalchemy import Column, DateTime, Integer, JSON, LargeBinary, String, Text

from app.models.tables import Base


class MentionRun(Base):
    """One extraction run of a single URL through the mentions pipeline."""

    __tablename__ = "mention_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    url = Column(Text, nullable=False)
    status = Column(String(32), nullable=False, default="pending")  # pending/complete/failed
    source = Column(String(32), nullable=True)  # "s3" | "scrapingbee" (fetch origin)
    created_at = Column(DateTime, nullable=True)
    duration_ms = Column(Integer, nullable=True)
    # The flattened editorial segments the matchers ran against. Offsets in the
    # mentions table are only meaningful against THIS text, so we persist it —
    # also makes runs re-derivable without re-fetching (same trick as the S3
    # HTML archive).
    segments = Column(JSON, nullable=True)
    debug = Column(JSON, nullable=True)


class MentionRunSnapshot(Base):
    """The exact page HTML a run fetched, kept so the highlight/audit view can
    render it WITHOUT a second, request-time S3 read.

    Why this exists: the highlight endpoint used to re-read the S3 archive on
    every view. That needs the SERVING task's IAM role to have S3 access, and
    when it didn't (the staging backend task role lacked cross-account read on
    prod-fa-crawler) every highlight 502'd — even though the run itself had
    succeeded, because the run falls back to ScrapingBee on the same S3 denial
    and the highlight view had no fallback. Persisting the fetched bytes here
    makes the audit view show EXACTLY what was catalogued and removes the
    request-time S3 dependency entirely (also stops re-burning ScrapingBee
    credits on re-fetch).

    Storage: gzipped (~10x) UTF-8 HTML in a MEDIUMBLOB (LargeBinary length maps
    to MEDIUMBLOB on MySQL, up to ~16MB). One row per run (run_id is the PK).
    Best-effort: a missing row just means the highlight view falls back to the
    S3 archive, exactly as before.
    """

    __tablename__ = "mention_run_snapshots"

    run_id = Column(Integer, primary_key=True, autoincrement=False)
    html_gz = Column(LargeBinary(length=16_777_215), nullable=True)  # MEDIUMBLOB
    byte_len = Column(Integer, nullable=True)  # uncompressed length, for sanity
    resolved_url = Column(Text, nullable=True)  # post-redirect URL the bytes are for
    created_at = Column(DateTime, nullable=True)


class Mention(Base):
    """One brand/product mention found in editorial content."""

    __tablename__ = "mentions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(Integer, nullable=False, index=True)

    kind = Column(String(16), nullable=False)  # "brand" | "product"
    brand_name = Column(String(255), nullable=True)
    product_name = Column(String(255), nullable=True)
    item_id = Column(String(64), nullable=True, index=True)
    brand_id = Column(String(64), nullable=True)

    # Anchoring — offsets are into segments[seg_idx]["text"] on the run row.
    surface_text = Column(String(512), nullable=True)
    seg_idx = Column(Integer, nullable=True)
    char_start = Column(Integer, nullable=True)
    char_end = Column(Integer, nullable=True)
    snippet = Column(Text, nullable=True)

    # Where in the page it lives.
    block_type = Column(String(32), nullable=True)  # paragraph/list/table/faq/card/...
    container_type = Column(String(32), nullable=True)  # body/card/faq/methodology/table
    container_title = Column(String(255), nullable=True)  # e.g. the card's product title
    heading_context = Column(String(512), nullable=True)  # nearest preceding heading

    # Link payload (when the mention is/wraps an anchor).
    link_url = Column(Text, nullable=True)
    link_type = Column(String(16), nullable=True)  # internal | external
    link_text = Column(String(512), nullable=True)

    match_method = Column(String(16), nullable=False)  # lexicon | link | llm
    confidence = Column(String(16), nullable=True)  # high | medium | low
    # Phase 2: "raw" | "shortcode" once WordPress shortcode attribution lands.
    source_type = Column(String(16), nullable=True)


class MentionBlockedPhrase(Base):
    """Longer proper nouns a shorter brand surface must never match inside.

    Learned from JOB B rejections: when the audit rejects 'United' because the
    text reads 'United States', the expanded phrase is persisted here and
    every matcher (lexicon scan, LLM anchoring, highlight marking, occurrence
    counting) skips that collision deterministically on all future runs.
    Seeds live in lexicon.SEED_BLOCKED_PHRASES; this table is the growing part.
    """

    __tablename__ = "mention_blocked_phrases"

    id = Column(Integer, primary_key=True, autoincrement=True)
    phrase = Column(String(255), nullable=False, unique=True)  # normalised
    surface = Column(String(255), nullable=True)  # the surface it protects against
    first_seen_url = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=True)


class MentionBrand(Base):
    """Off-catalogue brands learned from LLM finds (self-growing dictionary).

    Every extraction persists brands the lexicon didn't know (hotels,
    airlines, lounge networks…); load_lexicon folds them in so subsequent
    runs match them deterministically instead of depending on LLM recall.
    JOB B still audits lexicon-only mentions per page, so a learned brand
    that doesn't fit a given context gets vetoed there.
    """

    __tablename__ = "mention_brands"

    id = Column(Integer, primary_key=True, autoincrement=True)
    brand_name = Column(String(255), nullable=False, unique=True)
    first_seen_url = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=True)
