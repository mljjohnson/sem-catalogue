import hashlib
import re
from urllib.parse import urlparse, urlunparse, parse_qsl

def normalize_url(url: str) -> str:
    parsed = urlparse(url)
    # Lowercase scheme and netloc
    scheme = parsed.scheme.lower() or "https"
    netloc = parsed.netloc.lower()
    path = re.sub(r"//+", "/", parsed.path)
    # Remove trailing slash except root
    if path.endswith("/") and len(path) > 1:
        path = path[:-1]
    # Strip ALL query parameters - we don't care about any of them
    return urlunparse((scheme, netloc, path, "", "", ""))


def page_id_from_canonical(canonical_url: str) -> str:
    normalized = normalize_url(canonical_url)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()




