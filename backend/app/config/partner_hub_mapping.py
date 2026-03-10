"""
Partner Hub URL to production URL mapping.

Maps partner hub Vercel URLs (e.g. partners-hub-expertise-sem.vercel.app) to production domains.
When a page URL from a partner hub is returned, we convert it to the canonical production URL.
"""

from urllib.parse import urlparse, urlunparse

# Partner hub base URL -> production base URL (scheme + netloc, no trailing slash)
# Path from partner hub is appended to production base
PARTNER_HUB_TO_PRODUCTION: dict[str, str] = {
    "partners-hub-bild-sem.vercel.app": "https://www.bild.com",
    "partners-hub-carshield-sem.vercel.app": "https://www.carshield.com",
    "partners-hub-casino-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-dream-advisor-sem.vercel.app": "https://www.dreamadvisor.com",
    "partners-hub-expertise-sem.vercel.app": "https://www.expertise.com",
    # Forbes Advisor: hub path is /advisor/l/... or /advisor/ca/l/... or /advisor/uk/l/...
    "partners-hub-forbes-advisor-ca-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-forbes-advisor-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-forbes-advisor-uk-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-forbes-health-com-sem.vercel.app": "https://www.forbeshealth.com",
    # Forbes Health: hub path is /health/l/...
    "partners-hub-forbes-health-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-forbes-vetted-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-mnet-forbes-advisor-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-mnet-forbes-health-sem.vercel.app": "https://www.forbes.com",
    "partners-hub-quinn-sem.vercel.app": "https://www.quinn.com",
    "partners-hub-rba.vercel.app": "https://www.renewalbyandersen.com",
    "partners-hub-select-sem.vercel.app": "https://www.select.com",
}


def convert_partner_hub_url_to_production(url: str) -> str:
    """
    Convert a partner hub URL to the production URL.

    Example:
        https://partners-hub-expertise-sem.vercel.app/l/best-start-business-loans
        -> https://www.expertise.com/l/best-start-business-loans

    Args:
        url: Full URL from partner hub (e.g. https://partners-hub-expertise-sem.vercel.app/l/...)

    Returns:
        Production URL, or original URL if no mapping exists.
    """
    if not url or not isinstance(url, str):
        return url or ""

    parsed = urlparse(url.strip())
    host = (parsed.netloc or "").lower()

    production_base = PARTNER_HUB_TO_PRODUCTION.get(host)
    if not production_base:
        return url

    # Keep path, query, fragment from original
    path = parsed.path or "/"
    if not path.startswith("/"):
        path = "/" + path
    query = parsed.query
    fragment = parsed.fragment

    # Build production URL: production_base + path + query + fragment
    production_base = production_base.rstrip("/")
    new_path = path if path != "/" else ""
    new_url = f"{production_base}{new_path}"
    if query:
        new_url += f"?{query}"
    if fragment:
        new_url += f"#{fragment}"

    return new_url
