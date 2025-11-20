"""
Utility functions for normalizing affiliate links to handle dynamic values.

This module handles the normalization of affiliate links to enable searching
when users paste real affiliate links (with dynamic values) against database
links (with placeholders like PARTNER_TID_VALUE).

Known placeholders:
- PARTNER_TID_VALUE
- PAGE_URL_VALUE
- PARTNER_ADID_VALUE
- PARTNER_CREATIVE_VALUE
- PARTNER_ADPLACEMENT_VALUE
"""

from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
import re
from typing import Optional


# Known placeholders that appear in database affiliate links
KNOWN_PLACEHOLDERS = [
    "PARTNER_TID_VALUE",
    "PAGE_URL_VALUE",
    "PARTNER_ADID_VALUE",
    "PARTNER_CREATIVE_VALUE",
    "PARTNER_ADPLACEMENT_VALUE",
]


def normalize_affiliate_link_for_search(url: str) -> str:
    """
    Normalize an affiliate link for searching by replacing dynamic values with wildcards.
    
    This function handles user input (real affiliate links with dynamic values).
    It identifies likely dynamic parameter values and replaces them with wildcards.
    
    Args:
        url: The affiliate link URL (may contain dynamic values)
        
    Returns:
        Normalized URL with dynamic values replaced by wildcards
    """
    if not url:
        return url
    
    try:
        parsed = urlparse(url)
        params = parse_qs(parsed.query, keep_blank_values=True)
        
        # Normalize each parameter value
        normalized_params = {}
        for key, values in params.items():
            if values:
                value = values[0]  # parse_qs returns lists, take first value
                
                # Check if this value looks like a dynamic token
                # Dynamic tokens are typically:
                # - Long alphanumeric strings (20+ chars)
                # - Contain underscores and alphanumeric
                # - Match pattern of known dynamic values
                if _is_likely_dynamic_value(value):
                    normalized_params[key] = "*"  # Replace with wildcard
                else:
                    normalized_params[key] = value
            else:
                normalized_params[key] = ""
        
        # Rebuild URL with normalized parameters
        # IMPORTANT: Don't sort parameters - keep original order to match database links
        # Database links may have parameters in different orders
        # Use urlencode but then replace %2A (encoded *) back to * for wildcards
        new_query = urlencode(normalized_params, doseq=False)
        # Replace encoded wildcards back to * (we'll convert to % for SQL LIKE later)
        new_query = new_query.replace('%2A', '*').replace('%2a', '*')
        
        return urlunparse((
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            new_query,
            parsed.fragment
        ))
    except Exception:
        # If parsing fails, return original URL
        return url


def normalize_db_affiliate_link(url: str) -> str:
    """
    Normalize a database affiliate link by replacing placeholders with wildcards.
    
    This function handles database links that contain placeholders like
    PARTNER_TID_VALUE, PAGE_URL_VALUE, etc.
    
    Args:
        url: The affiliate link URL from database (may contain placeholders)
        
    Returns:
        Normalized URL with placeholders replaced by wildcards
    """
    if not url:
        return url
    
    try:
        # Replace all known placeholders with wildcards
        normalized_url = url
        for placeholder in KNOWN_PLACEHOLDERS:
            # Replace placeholder (case-insensitive)
            normalized_url = re.sub(
                re.escape(placeholder),
                "*",
                normalized_url,
                flags=re.IGNORECASE
            )
        
        # Also normalize the URL structure (parse and rebuild to ensure consistency)
        parsed = urlparse(normalized_url)
        params = parse_qs(parsed.query, keep_blank_values=True)
        
        # Don't sort - keep original parameter order to match database links
        # Use urlencode but then replace %2A (encoded *) back to * for wildcards
        new_query = urlencode(params, doseq=False)
        # Replace encoded wildcards back to * (we'll convert to % for SQL LIKE later)
        new_query = new_query.replace('%2A', '*').replace('%2a', '*')
        
        return urlunparse((
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            parsed.params,
            new_query,
            parsed.fragment
        ))
    except Exception:
        # If parsing fails, return original URL
        return url


def _is_likely_dynamic_value(value: str) -> bool:
    """
    Determine if a parameter value is likely a dynamic token.
    
    Dynamic tokens typically:
    - Are long alphanumeric strings (20+ characters)
    - Contain alphanumeric characters and underscores
    - Don't look like standard values (dates, numbers, short codes)
    
    Args:
        value: The parameter value to check
        
    Returns:
        True if the value looks like a dynamic token
    """
    if not value:
        return False
    
    # If it's one of the known placeholders, it's definitely dynamic
    if value.upper() in [p.upper() for p in KNOWN_PLACEHOLDERS]:
        return True
    
    # Check length - dynamic tokens are usually 15+ characters
    if len(value) < 15:
        return False
    
    # Check if it's mostly alphanumeric with underscores/hyphens
    # Dynamic tokens are typically: alphanumeric, underscores, hyphens
    if not re.match(r'^[A-Za-z0-9_-]+$', value):
        return False
    
    # Check if it looks like a token (not a URL, not a date, not a simple number)
    # Exclude things that look like URLs
    if '://' in value or '.' in value and '/' in value:
        return False
    
    # Exclude things that look like dates
    if re.match(r'^\d{4}-\d{2}-\d{2}', value):
        return False
    
    # If it's a long alphanumeric string, it's likely dynamic
    return True


def create_search_pattern(normalized_url: str) -> str:
    """
    Create a SQL LIKE pattern from a normalized affiliate URL.
    
    This converts the wildcards (*) to SQL LIKE wildcards (%).
    The pattern is made flexible to handle parameter order differences.
    
    Args:
        normalized_url: Normalized URL with * wildcards
        
    Returns:
        SQL LIKE pattern with % wildcards (for use in SQL LIKE queries)
    """
    # First, handle URL-encoded wildcards if any
    pattern = normalized_url.replace('%2A', '*').replace('%2a', '*')
    
    # Parse the URL to separate base from query parameters
    parsed = urlparse(pattern)
    base_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
    
    # For SQL LIKE, we need to:
    # 1. Replace * with % (SQL LIKE wildcard) 
    # 2. Escape literal % characters (from URL encoding like %20, %2F, etc.)
    # 3. Make parameter matching flexible to handle order differences
    
    # Strategy: 
    # - Replace * with a temporary unique marker
    # - Escape literal % characters (URL-encoded characters)
    # - Replace marker with % for SQL LIKE wildcard
    # - Use % between parameters to allow flexible ordering
    
    # Use a unique marker that won't appear in URLs
    WILDCARD_MARKER = '___WILDCARD_PLACEHOLDER___'
    pattern = pattern.replace('*', WILDCARD_MARKER)
    
    # Escape literal % characters (but not our marker)
    # % in URLs is for encoding (like %20 for space), we need to escape these
    pattern = pattern.replace('%', '\\%')
    
    # Replace marker with SQL LIKE wildcard
    pattern = pattern.replace(WILDCARD_MARKER, '%')
    
    # Make the pattern more flexible for parameter order
    # Replace & with % to allow parameters to appear in any order
    # But keep the base URL and parameter structure intact
    if '?' in pattern:
        base_part, query_part = pattern.split('?', 1)
        # In the query part, replace & with % to allow parameter reordering
        # This allows matching URLs where parameters appear in different orders
        # But we need to be careful: & should become % (wildcard) but we want to match & in the actual URL
        # So we replace & with % which will match & in SQL LIKE
        flexible_query = query_part.replace('&', '%')
        return f"{base_part}?{flexible_query}"
    
    return pattern

