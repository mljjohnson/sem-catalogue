"""
Utility functions for extracting user information from HTTP requests.
Based on the briefgen-app implementation.
"""
import os
import json
import base64
from typing import Optional, Dict, Any
from fastapi import Request, Header
import logging

logger = logging.getLogger(__name__)

try:
    import jwt
    JWT_AVAILABLE = True
except ImportError:
    JWT_AVAILABLE = False
    logger.warning("PyJWT not installed. JWT token decoding will be disabled.")


async def extract_user_info(
    request: Request,
    authorization: str | None = Header(None),
) -> Dict[str, Any]:
    """
    Extract user information from various authentication sources.
    Returns a dict with 'email' and 'name' keys.
    Based on briefgen-app implementation.
    """
    env = os.getenv("ENV", "")
    
    if env == "development":
        return {
            "email": "dev@example.com",
            "name": "Development User",
            "authorized": True
        }

    # 1) Try decoding OIDC JWT first
    token_payload: dict = {}
    email = None
    name = None

    raw_oidc = request.headers.get("x-amzn-oidc-data")
    id_token = request.cookies.get("id_token")
    if not id_token and authorization and authorization.startswith("Bearer "):
        id_token = authorization.split(" ", 1)[1]

    try:
        if raw_oidc:
            segs = raw_oidc.split(".")
            padded = segs[1] + "=" * (-len(segs[1]) % 4)
            token_payload = json.loads(base64.urlsafe_b64decode(padded).decode())
        elif id_token and JWT_AVAILABLE:
            token_payload = jwt.decode(id_token, options={"verify_signature": False})
    except Exception as e:
        logger.warning(f"JWT decoding failed: {e}")
        token_payload = {}

    # Extract email from token
    email = (
        token_payload.get("email")
        or token_payload.get("preferred_username")
        or token_payload.get("upn")
    )

    # Extract name from token
    name = (
        token_payload.get("name")
        or token_payload.get("given_name")
        or token_payload.get("display_name")
        or token_payload.get("full_name")
    )

    # 2) Fallback to OIDC headers if no email from token
    if not email:
        for h in (
            "x-ms-client-principal-name",
            "x-user-email",
            "cf-access-authenticated-user-email",
            "preferred_username",
            "upn",
            "email",
        ):
            if v := request.headers.get(h):
                logger.debug(f"Header fallback: {h} = {v!r}")
                email = v
                break

    # 3) Final fallback to identity ID
    if not email:
        identity = request.headers.get("x-amzn-oidc-identity")
        logger.debug(f"OIDC identity fallback: {identity!r}")
        email = identity

    logger.debug(f"Extracted user email: {email!r}")
    logger.debug(f"Extracted user name: {name!r}")

    # For now, allow all users (you can add your authorization logic here)
    allowed = True  # Replace with your authorization logic
    
    if not allowed:
        return {
            "email": email,
            "name": name,
            "authorized": False,
            "detail": "Access forbidden"
        }

    return {
        "email": email,
        "name": name,
        "authorized": True,
        "token_info": token_payload
    }

