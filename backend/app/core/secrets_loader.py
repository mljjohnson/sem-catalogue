"""
Fetch app secrets from AWS Secrets Manager (local/dev).

Playbook: innovate/playbook/patterns/SECRETS_MANAGER_ADOPTING_EXISTING_TOOL.md

Local: set SEM_CATALOGUE_SECRET_ID (or INNOVATE_SECRET_ID / TOOL_SECRET_ID) plus
AWS_*_STAGING portal keys in backend/.env — values are fetched once at startup
and injected into os.environ before Settings() loads.

ECS: task-def already injects secrets as env; we skip the SM API call when
ECS metadata is present and a sentinel app secret is already in the environment.
"""
from __future__ import annotations

import json
import logging
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

# Prefer tool-specific id; fall back to innovate toolkit names.
_SECRET_ID_ENV_KEYS = (
    "SEM_CATALOGUE_SECRET_ID",
    "INNOVATE_SECRET_ID",
    "TOOL_SECRET_ID",
)

# If any of these are already set on ECS, assume task-def injected secrets.
_ECS_SENTINEL_KEYS = ("OPENAI_API_KEY", "MYSQL_HOST", "AIRTABLE_PAT")


def _is_ecs() -> bool:
    return bool(os.getenv("ECS_CONTAINER_METADATA_URI") or os.getenv("AWS_EXECUTION_ENV"))


def _ecs_secrets_injected() -> bool:
    return _is_ecs() and any(os.getenv(k) for k in _ECS_SENTINEL_KEYS)


def secret_id_from_env() -> str | None:
    for key in _SECRET_ID_ENV_KEYS:
        val = os.getenv(key)
        if val and str(val).strip():
            return str(val).strip()
    return None


def _load_dotenv_wiring() -> None:
    """Load backend/.env for wiring keys only (does not override existing env)."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    here = Path(__file__).resolve()
    candidates = [
        here.parents[2] / ".env",  # backend/.env
        here.parents[3] / ".env",  # repo root .env
        Path(".env"),
    ]
    for path in candidates:
        if path.is_file():
            load_dotenv(path, override=False)
            break


def secrets_client():
    """boto3 Secrets Manager client — local uses AWS_*_STAGING portal keys."""
    import boto3

    local = not _is_ecs()
    region = os.getenv(
        "AWS_DEFAULT_REGION_STAGING" if local else "AWS_DEFAULT_REGION",
        "eu-west-2",
    )
    if local:
        access_key = os.getenv("AWS_ACCESS_KEY_ID_STAGING")
        secret_key = os.getenv("AWS_SECRET_ACCESS_KEY_STAGING")
        if access_key and secret_key:
            kwargs: dict[str, Any] = {
                "region_name": region,
                "aws_access_key_id": access_key,
                "aws_secret_access_key": secret_key,
            }
            token = os.getenv("AWS_SESSION_TOKEN_STAGING")
            if token:
                kwargs["aws_session_token"] = token
            return boto3.client("secretsmanager", **kwargs)
        profile = os.getenv("AWS_PROFILE_STAGING") or os.getenv("AWS_PROFILE")
        if profile:
            return boto3.Session(profile_name=profile).client(
                "secretsmanager", region_name=region
            )
    return boto3.Session().client("secretsmanager", region_name=region)


@lru_cache(maxsize=8)
def fetch_secret_json(secret_id: str) -> dict[str, Any]:
    from botocore.exceptions import ClientError

    client = secrets_client()
    try:
        resp = client.get_secret_value(SecretId=secret_id)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code == "AccessDeniedException":
            msg = e.response.get("Error", {}).get("Message", "")
            raise PermissionError(f"Access denied for secret {secret_id}: {msg}") from e
        if code in ("ExpiredToken", "ExpiredTokenException", "InvalidClientTokenId"):
            raise RuntimeError(
                "AWS credentials expired. Refresh AWS_*_STAGING in backend/.env "
                "(or re-run aws sso login)."
            ) from e
        raise
    data = json.loads(resp["SecretString"])
    if not isinstance(data, dict):
        raise TypeError(
            f"Secret {secret_id} must be a JSON object, got {type(data).__name__}"
        )
    return data


def inject_secrets_into_environ(
    config: dict[str, Any], *, overwrite: bool = True
) -> int:
    """Copy SM JSON keys into os.environ. Returns count of keys written."""
    n = 0
    for key, value in config.items():
        if value is None:
            continue
        str_value = value if isinstance(value, str) else json.dumps(value)
        if not overwrite and key in os.environ and str(os.environ[key]).strip():
            continue
        os.environ[key] = str_value
        n += 1
    return n


def bootstrap_secrets() -> dict[str, Any]:
    """
    Load secrets for this process.

    Returns:
        {source, loaded, secret_id, keys_injected, error}
        source: "ecs" | "secrets_manager" | "env_file" | "none"
    """
    _load_dotenv_wiring()

    meta: dict[str, Any] = {
        "source": "none",
        "loaded": False,
        "secret_id": None,
        "keys_injected": 0,
        "error": None,
    }

    if _ecs_secrets_injected():
        meta["source"] = "ecs"
        meta["loaded"] = True
        log.info("[secrets] ECS task-def injection detected — skipping Secrets Manager API")
        return meta

    secret_id = secret_id_from_env()
    if not secret_id:
        meta["source"] = "env_file"
        log.info(
            "[secrets] No SEM_CATALOGUE_SECRET_ID / INNOVATE_SECRET_ID — using .env only"
        )
        return meta

    meta["secret_id"] = secret_id
    try:
        raw = fetch_secret_json(secret_id)
        # SM wins over leftover secret values in .env (wiring AWS_*_STAGING stays local)
        n = inject_secrets_into_environ(raw, overwrite=True)
        meta["source"] = "secrets_manager"
        meta["loaded"] = True
        meta["keys_injected"] = n
        log.info(
            "[secrets] Loaded %s keys from Secrets Manager id=%s",
            n,
            secret_id,
        )
    except Exception as e:  # noqa: BLE001
        meta["error"] = f"{type(e).__name__}: {e}"
        meta["source"] = "env_file"
        log.warning(
            "[secrets] Failed to load %s (%s) — falling back to .env",
            secret_id,
            meta["error"],
        )
    return meta
