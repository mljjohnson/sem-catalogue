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
from sqlalchemy import select, func

logger = logging.getLogger(__name__)

from app.core.config import settings
from app.models.db import get_session
from app.models.tables import AdminUser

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
        dev_email = (os.getenv("DEV_USER_EMAIL") or "dev@example.com").strip().lower()
        return {
            "email": dev_email,
            "name": "Development User",
            "authorized": True,
            # Local/dev: enable all admin menus/routes for faster testing.
            "is_admin": True,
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

    # Service/admin token can bypass email lookup for headless tools.
    x_admin_token = request.headers.get("x-admin-token")
    if (
        settings.admin_api_token
        and x_admin_token
        and x_admin_token == settings.admin_api_token
    ):
        return {
            "email": email,
            "name": name,
            "authorized": True,
            "is_admin": True,
            "token_info": token_payload,
        }

    normalized_email = (email or "").strip().lower()
    is_admin = False
    if normalized_email:
        try:
            with get_session() as session:
                is_admin = bool(
                    session.execute(
                        select(AdminUser.id)
                        .where(func.lower(AdminUser.email) == normalized_email)
                        .where(AdminUser.is_active == True)  # noqa: E712
                        .limit(1)
                    ).scalar()
                )
        except Exception as e:
            logger.warning("Admin lookup failed for %r: %s", normalized_email, e)
            is_admin = False

    is_authenticated = bool((email or "").strip())
    if not is_authenticated:
        return {
            "email": email,
            "name": name,
            "authorized": False,
            "is_admin": False,
            "detail": "No authenticated user found"
        }

    return {
        "email": email,
        "name": name,
        "authorized": True,
        "is_admin": bool(is_admin),
        "token_info": token_payload
    }

