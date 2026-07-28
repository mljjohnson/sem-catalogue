"""Deterministic alias matching (pass A) against the known catalogue.

Builds an alias table from the `products` table (product_name → product
mentions, brand_name → brand mentions) plus distinct page_brands names, then
scans editorial segments with a longest-match-wins token walker.

Why this exists even though an LLM pass runs too: whatever the LLM finds must
be linked back to catalogue IDs anyway — that resolution IS lexicon matching.
Running it on the document first gives exact offsets + IDs, shrinks the LLM's
job to "find what's missing", and is deterministic run-to-run (drift-diffing).
"""
from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import distinct

logger = logging.getLogger(__name__)

# Brands whose names are ordinary English words — a lowercase occurrence of
# "chase" or "discover" in prose is usually NOT the brand. For these we
# require the surface form to be capitalised and mark confidence medium.
AMBIGUOUS_WORDS = {
    "chase", "discover", "ally", "progressive", "mint", "current", "chime",
    "upgrade", "affirm", "brightside", "root", "clearcover", "guardian",
    "oscar", "spot", "lemonade", "prudent", "square", "stash", "acorns",
    "credible", "even", "figure", "reach", "upstart", "earnest", "best",
    "simple", "varo", "dave", "empower", "brigit", "point", "gabi",
    "found", "unbiased", "fetch", "embrace", "wag", "pumpkin",
    "nationwide", "match", "medium", "travelers", "public", "next",
    "priority", "marcus",
}

# The publisher itself — "Forbes Advisor recommends…" is not a brand mention
# we want to catalogue. Filtered at alias-build time AND against LLM output.
PUBLISHER_BRANDS = {"forbes", "forbes advisor", "forbes media", "forbes advisor uk"}

# Utility/infrastructure brands nobody is doing competitive analysis on —
# technically brands, but cataloguing "your FICO® Score" is pure noise.
# Normalised (marks stripped, lowercase). Extend as they come up.
IGNORED_BRANDS = {"fico", "myfico"}

# Phrase-level blocking: "United" inside "United States" is a country, not
# the airline. NOT a hand-maintained list — blocked phrases are LEARNED from
# JOB B rejections (learn_blocked_phrases, called by extract_mentions when the
# audit rejects a surface that sits inside a longer proper noun) and persisted
# in mention_blocked_phrases. The seeds below only bootstrap the obvious ones.
# Enforced wherever a surface is matched: lexicon scan, LLM anchoring,
# highlight marking and occurrence counting.
#
# SURFACE-SCOPED: each phrase maps to the set of surfaces it suppresses.
# 'united explorer' learned from rejecting brand 'Explorer' must not ALSO
# suppress 'United' — United Explorer is United's own card. '*' = any surface
# (legacy rows with no recorded surface).
SEED_BLOCKED_PHRASES: Dict[str, set] = {
    "united states": {"united"},
    "united kingdom": {"united"},
    "united nations": {"united"},
    "united arab emirates": {"united"},
    "united healthcare": {"united"},
}

_CAP_TOKEN = r"[A-Z][A-Za-z0-9'’&.\-]*"
_RIGHT_CAP_RE = re.compile(rf"\s+({_CAP_TOKEN})")
_LEFT_CAP_RE = re.compile(rf"({_CAP_TOKEN})\s+$")

_EDGE_PUNCT = ".,;:!?\"'’“”()[]-"


def _norm_phrase(s: str) -> str:
    """_norm_alias + edge-punctuation strip. Blocked phrases are compared
    against expansion candidates, so BOTH sides must normalise identically —
    'Diamond Preferred.' at a sentence end is the phrase 'diamond preferred',
    not a distinct entry (the _CAP_TOKEN class includes '.' for abbreviations
    like 'U.S.', which lets sentence punctuation leak into raw spans)."""
    return _norm_alias(s).strip(_EDGE_PUNCT)


def expansion_candidates(text: str, start: int, end: int, max_tokens: int = 3) -> List[str]:
    """Normalised phrases formed by extending text[start:end] across ADJACENT
    capitalised tokens — the ways this surface could be part of a longer
    proper noun ('United' → 'United States', 'Match' → 'Cashback Match').
    Punctuation breaks expansion, so 'loved Chase. Sapphire…' expands to
    nothing."""
    rights: List[int] = []
    pos = end
    for _ in range(max_tokens):
        m = _RIGHT_CAP_RE.match(text, pos)
        if not m:
            break
        pos = m.end()
        rights.append(pos)
    lefts: List[int] = []
    pos = start
    for _ in range(max_tokens):
        m = _LEFT_CAP_RE.search(text[:pos])
        if not m:
            break
        pos = m.start(1)
        lefts.append(pos)
    out: List[str] = []
    for ls in [start, *lefts]:
        for rs in [end, *rights]:
            if ls == start and rs == end:
                continue
            out.append(_norm_phrase(text[ls:rs]))
    return out


def blocked_phrase_at(text: str, start: int, end: int, blocked) -> bool:
    """True if the surface at text[start:end] sits inside a blocked longer
    proper noun (e.g. 'United' within 'United States'). A full match OF the
    longer phrase itself (a real 'United Healthcare' alias) is never blocked —
    only the shorter surface trapped inside it.

    `blocked` is a dict {phrase → set of suppressed surfaces} ('*' = any).
    Surface scoping keeps the blast radius per-collision: 'united explorer'
    (learned from rejecting brand 'Explorer') suppresses 'Explorer' inside
    'United Explorer' but leaves 'United' matchable. A plain set is accepted
    for backwards compatibility and blocks any surface."""
    if not blocked:
        return False
    cands = expansion_candidates(text, start, end)
    if not cands:
        return False
    if isinstance(blocked, dict):
        surf = _norm_phrase(text[start:end])
        return any(
            p in blocked and ("*" in blocked[p] or surf in blocked[p]) for p in cands
        )
    return any(p in blocked for p in cands)


# Alias strings too generic to ever be a useful mention on their own.
_ALIAS_STOPLIST = {
    "insurance", "credit", "card", "credit card", "loan", "loans", "bank",
    "mortgage", "pet insurance", "life insurance", "car insurance",
    "checking", "savings", "n/a", "none", "other", "misc",
    # Generic single words that show up as product_name in dirty catalogue rows
    # (e.g. a "policy" product under Datalign Advisory matched 30× on one page).
    "policy", "plan", "account", "app", "quote", "rates", "advisor",
    "premium", "premier", "travel",
}

_MARKS_RE = re.compile(r"[®™*^†‡]|\(r\)|\(tm\)", re.IGNORECASE)
_TOKEN_RE = re.compile(r"[a-z0-9][a-z0-9&.'’\-]*", re.IGNORECASE)

# Char class of trademark/footnote marks that get printed inside rendered page
# text but carry no lexical meaning ("Bank of America® Travel Rewards…"). The
# lexicon scan already sees through them (it tokenises and ignores marks); the
# LLM-anchoring and highlight paths must too, or a ® sitting between "America"
# and "Travel" makes a literal find/regex miss the whole product and only the
# bare brand survives. Keep in sync with _MARKS_RE.
_MARK_CLASS = r"®™*^†‡"


def _norm_alias(s: str) -> str:
    s = _MARKS_RE.sub("", s or "")
    return re.sub(r"\s+", " ", s).strip().lower()


def mark_tolerant_body(surface: str) -> Optional[str]:
    """Inner regex (no anchors/groups) matching `surface` while tolerating
    embedded trademark marks and flexible whitespace between tokens. Marks are
    dropped from the surface first, so the words match across a printed
    "America® Travel" gap; a trailing-mark allowance lets the match span the ®.
    Returns None when the surface has no matchable tokens."""
    words = _MARKS_RE.sub(" ", surface or "").split()
    if not words:
        return None
    sep = rf"[\s{_MARK_CLASS}]+"
    return sep.join(re.escape(w) for w in words) + rf"[{_MARK_CLASS}]*"


def mark_tolerant_pattern(surface: str, *, boundary: bool = True, flags: int = 0):
    """Compiled mark/whitespace-tolerant matcher for `surface` (see
    mark_tolerant_body). `boundary` guards against matching inside a larger
    alphanumeric run. None if the surface has no matchable tokens."""
    body = mark_tolerant_body(surface)
    if body is None:
        return None
    if boundary:
        body = rf"(?<![A-Za-z0-9]){body}(?![A-Za-z0-9])"
    return re.compile(body, flags)


@dataclass
class AliasEntry:
    alias: str  # normalised
    kind: str  # "brand" | "product"
    brand_name: Optional[str]
    product_name: Optional[str] = None
    item_id: Optional[str] = None
    brand_id: Optional[str] = None
    tokens: Tuple[str, ...] = field(default_factory=tuple)
    # original catalogue casing, tokenised — used to reject lowercase prose
    # ("the standard", "future") masquerading as proper-noun brand names
    orig_tokens: Tuple[str, ...] = field(default_factory=tuple)


class Lexicon:
    def __init__(self, entries: List[AliasEntry]):
        # Refreshed on every load_lexicon() call (separately cached + learned).
        # {phrase → set of suppressed surfaces} — see blocked_phrase_at.
        self.blocked_phrases: Dict[str, set] = {
            p: set(s) for p, s in SEED_BLOCKED_PHRASES.items()
        }
        # first token → entries starting with it, longest first
        self.index: Dict[str, List[AliasEntry]] = {}
        for e in entries:
            e.tokens = tuple(_TOKEN_RE.findall(e.alias))
            if not e.tokens:
                continue
            self.index.setdefault(e.tokens[0], []).append(e)
        for bucket in self.index.values():
            bucket.sort(key=lambda e: len(e.tokens), reverse=True)
        self.n_entries = len(entries)

    def find_mentions(self, text: str) -> List[Dict[str, Any]]:
        """Longest-match-wins scan. Offsets are into `text` as given."""
        found: List[Dict[str, Any]] = []
        tokens = [(m.group(0).lower(), m.start(), m.end()) for m in _TOKEN_RE.finditer(text)]
        i = 0
        while i < len(tokens):
            tok, tstart, _ = tokens[i]
            bucket = self.index.get(tok)
            matched = False
            if bucket:
                for entry in bucket:
                    n = len(entry.tokens)
                    if i + n > len(tokens):
                        continue
                    if tuple(t[0] for t in tokens[i : i + n]) != entry.tokens:
                        continue
                    start, end = tstart, tokens[i + n - 1][2]
                    surface = text[start:end]
                    if blocked_phrase_at(text, start, end, self.blocked_phrases):
                        continue  # "United States" is not the airline
                    ambiguous = n == 1 and entry.tokens[0] in AMBIGUOUS_WORDS
                    if ambiguous and not surface[:1].isupper():
                        continue  # lowercase "chase" etc. — not the brand
                    # Case guard: where the catalogue writes the name with
                    # capitals (proper noun), an all-lowercase surface token is
                    # plain English ("future plans", "the standard way"), not
                    # the brand. ALL-CAPS surfaces (headlines) still pass.
                    if any(
                        k < len(entry.orig_tokens)
                        and any(c.isupper() for c in entry.orig_tokens[k])
                        and text[tokens[i + k][1] : tokens[i + k][2]].islower()
                        for k in range(n)
                    ):
                        continue
                    found.append(
                        {
                            "kind": entry.kind,
                            "brand_name": entry.brand_name,
                            "product_name": entry.product_name,
                            "item_id": entry.item_id,
                            "brand_id": entry.brand_id,
                            "surface_text": surface,
                            "char_start": start,
                            "char_end": end,
                            "match_method": "lexicon",
                            "confidence": "medium" if ambiguous else "high",
                        }
                    )
                    i += n
                    matched = True
                    break
            if not matched:
                i += 1
        return found

    def has_alias(self, name: str) -> bool:
        norm = _norm_alias(name)
        toks = tuple(_TOKEN_RE.findall(norm))
        if not toks:
            return False
        return any(e.alias == norm for e in self.index.get(toks[0], []))


# ── loading + cache ──────────────────────────────────────────────────────────

_cache: Optional[Tuple[float, Lexicon]] = None
_blocked_cache: Optional[Tuple[float, Dict[str, set]]] = None
_CACHE_TTL_S = 600


def load_blocked_phrases(session) -> Dict[str, set]:
    """Seed phrases ∪ everything JOB B rejections have taught us (cached).

    Returns {phrase → set of suppressed surfaces}; rows without a recorded
    surface block any surface ('*')."""
    global _blocked_cache
    now = time.time()
    if _blocked_cache and now - _blocked_cache[0] < _CACHE_TTL_S:
        return _blocked_cache[1]
    phrases: Dict[str, set] = {p: set(s) for p, s in SEED_BLOCKED_PHRASES.items()}
    try:
        from app.models.mentions import MentionBlockedPhrase  # noqa: PLC0415

        for row in session.query(MentionBlockedPhrase).all():
            p = _norm_phrase(row.phrase)
            if p:
                phrases.setdefault(p, set()).add(_norm_phrase(row.surface or "") or "*")
    except Exception as e:  # noqa: BLE001  (table may not exist yet)
        logger.warning(f"[mentions] blocked-phrase load skipped: {e}")
    _blocked_cache = (now, phrases)
    return phrases


def learn_blocked_phrases(session, items: List[Tuple[str, str]], source_url: str) -> List[str]:
    """Persist (expanded phrase, rejected surface) pairs from JOB B rejections.

    'United' rejected inside 'United States' teaches the phrase
    'united states'; from then on every matcher skips that collision
    deterministically — the LLM's verdict outlives the single run."""
    from datetime import datetime  # noqa: PLC0415

    from app.models.mentions import MentionBlockedPhrase  # noqa: PLC0415

    global _blocked_cache
    existing = set(load_blocked_phrases(session))
    learned: List[str] = []
    for phrase, surface in items:
        p = _norm_phrase(phrase)
        if not p or p in existing or len(p.split()) < 2 or len(p) > 255:
            continue
        session.add(
            MentionBlockedPhrase(
                phrase=p,
                surface=_norm_phrase(surface),
                first_seen_url=source_url,
                created_at=datetime.utcnow(),
            )
        )
        existing.add(p)
        learned.append(p)
    if learned:
        _blocked_cache = None
        logger.info(f"[mentions] learned {len(learned)} blocked phrase(s): {learned}")
    return learned


def load_lexicon(session) -> Lexicon:
    """Build (or reuse ≤10-min-old) lexicon from products + page_brands."""
    global _cache
    now = time.time()
    if _cache and now - _cache[0] < _CACHE_TTL_S:
        lex = _cache[1]
        lex.blocked_phrases = load_blocked_phrases(session)
        return lex

    from app.models.tables import PageBrand, Product  # noqa: PLC0415

    entries: List[AliasEntry] = []
    seen: set[Tuple[str, str]] = set()  # (alias, kind)

    def _display_brand(name: Optional[str]) -> Optional[str]:
        """Catalogue rows sometimes encode ownership in the brand name
        ('Discover via Capital One') — report the actual brand ('Discover')."""
        if not name:
            return name
        return re.sub(r"\s+via\s+.+$", "", name, flags=re.IGNORECASE).strip() or name

    def _add(alias_raw: Optional[str], **kw) -> None:
        alias_orig = _MARKS_RE.sub("", alias_raw or "")
        alias = _norm_alias(alias_raw or "")
        if len(alias) < 3 or alias in _ALIAS_STOPLIST or alias.isdigit():
            return
        norm_brand = _norm_alias(kw.get("brand_name") or "")
        if alias in PUBLISHER_BRANDS or norm_brand in PUBLISHER_BRANDS:
            return  # never catalogue the publisher
        if alias in IGNORED_BRANDS or norm_brand in IGNORED_BRANDS:
            return  # utility brands nobody analyses
        key = (alias, kw["kind"])
        if key in seen:
            return
        seen.add(key)
        entries.append(
            AliasEntry(alias=alias, orig_tokens=tuple(_TOKEN_RE.findall(alias_orig)), **kw)
        )

    for p in session.query(Product).all():
        brand = _display_brand(p.brand_name)
        _add(p.product_name, kind="product", brand_name=brand,
             product_name=p.product_name, item_id=p.item_id, brand_id=p.brand_id)
        _add(brand, kind="brand", brand_name=brand, brand_id=p.brand_id)

    for (bname,) in session.query(distinct(PageBrand.brand_name)).all():
        _add(_display_brand(bname), kind="brand", brand_name=_display_brand(bname))

    # Learned brands: off-catalogue names the LLM pass has found on ANY page
    # (hotels, airlines, lounge networks…). Once learned they match
    # deterministically — no more run-to-run LLM recall variance. JOB B still
    # audits every lexicon-only mention per page, so a bad learn gets vetoed
    # where it doesn't fit.
    try:
        from app.models.mentions import MentionBrand  # noqa: PLC0415

        for b in session.query(MentionBrand).all():
            _add(b.brand_name, kind="brand", brand_name=b.brand_name)
    except Exception as e:  # noqa: BLE001  (table may not exist yet)
        logger.warning(f"[mentions] learned-brand load skipped: {e}")

    lex = Lexicon(entries)
    lex.blocked_phrases = load_blocked_phrases(session)
    logger.info(f"[mentions] Lexicon built: {lex.n_entries} aliases ({len(lex.index)} first-token buckets)")
    _cache = (now, lex)
    return lex


def learn_brands(session, brand_names: List[str], source_url: str, lex: Lexicon) -> List[str]:
    """Persist LLM-found brands the lexicon doesn't know yet.

    The dictionary grows continually: every extraction teaches the next one.
    Product mentions are NOT suppressed by this — extract_mentions replaces a
    lexicon brand hit with any strictly-containing LLM product surface, and
    JOB A is instructed to report the more specific product even when the
    brand is already in the found list.
    """
    from datetime import datetime  # noqa: PLC0415

    from app.models.mentions import MentionBrand  # noqa: PLC0415

    global _cache
    learned: List[str] = []
    existing = {_norm_alias(b.brand_name) for b in session.query(MentionBrand).all()}
    for name in brand_names:
        name = (name or "").strip()
        norm = _norm_alias(name)
        if (
            len(norm) < 3
            or norm in existing
            or norm in _ALIAS_STOPLIST
            or norm in PUBLISHER_BRANDS
            or norm in IGNORED_BRANDS
            or norm.isdigit()
            or not any(c.isupper() for c in name)
            or lex.has_alias(name)
        ):
            continue
        session.add(MentionBrand(brand_name=name, first_seen_url=source_url, created_at=datetime.utcnow()))
        existing.add(norm)
        learned.append(name)
    if learned:
        _cache = None  # next run rebuilds with the new brands
        logger.info(f"[mentions] learned {len(learned)} new brand(s): {learned}")
    return learned
