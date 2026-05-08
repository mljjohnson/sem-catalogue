import hashlib
import re
from urllib.parse import urlparse, urlunparse, parse_qs

def normalize_url(url: str) -> str:
    """
    Normalize URL for comparison and processing.
    Preserves ?check=b query parameter (for CMS variants) but strips all other query parameters.
    This is critical for CMS variant URLs to maintain their identity throughout the pipeline.

    Path: Forbes-style **trailing slash** on non-root paths (e.g. .../best/fair-credit/). The host
    omits a trailing slash for the bare site root; `path` is ``/`` in that case. URLs with or
    without a final slash in the path normalize to the same **slash-terminated** string so
    ``https://a.com/x`` and ``https://a.com/x/`` are identical. Changing this convention changes
    ``page_id`` (SHA-256 of the normalized string); old rows that used no trailing slash have a
    different hash than new normalizations of the "same" page.

    Host aliases: bild.de / www.bild.de (and .com) map to www.* so sync and inventory agree.
    """
    if not url:
        return ""
    
    parsed = urlparse(url)
    # Lowercase scheme and netloc
    scheme = parsed.scheme.lower() or "https"
    netloc = parsed.netloc.lower()
    # Single canonical host so Airtable vs DB rows don't diverge on bare vs www
    if netloc in ("bild.de", "www.bild.de"):
        netloc = "www.bild.de"
    elif netloc in ("bild.com", "www.bild.com"):
        netloc = "www.bild.com"
    path = re.sub(r"//+", "/", parsed.path)
    if not path:
        path = "/"
    # Trailing slash on every path except the lone root path "/"
    if path != "/" and not path.endswith("/"):
        path = path + "/"
    
    # Preserve ?check=b query parameter (for CMS variants) but strip all others
    query_params = parse_qs(parsed.query)
    has_check_b = 'check' in query_params and query_params['check'] == ['b']
    
    if has_check_b:
        new_query = 'check=b'
    else:
        new_query = ''
    
    return urlunparse((scheme, netloc, path, "", new_query, ""))


def url_has_check_b(url: str) -> bool:
    """True if URL has query check=b / check=B (CMS variant). Archives often omit these paths."""
    if not url:
        return False
    parsed = urlparse(url)
    query_params = parse_qs(parsed.query)
    vals = query_params.get("check") or []
    return any(str(v).lower() == "b" for v in vals)


def page_id_from_canonical(canonical_url: str) -> str:
    normalized = normalize_url(canonical_url)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()




