"""Build a GoogleAdsClient from Secrets Manager / env keys (or yaml fallback).

Preferred path for ECS / Secrets Manager — inject these keys (names match
the google-ads.yaml fields, SCREAMING_SNAKE):

  DEVELOPER_TOKEN
  CLIENT_ID
  CLIENT_SECRET
  REFRESH_TOKEN
  LOGIN_CUSTOMER_ID
  USE_PROTO_PLUS

Also accepts the official SDK env names (``GOOGLE_ADS_DEVELOPER_TOKEN``, …).

Falls back to ``backend/google-ads.yaml`` when env keys are incomplete
(local file-based workflow).
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Optional

from google.ads.googleads.client import GoogleAdsClient

log = logging.getLogger(__name__)

YAML_PATH = Path(__file__).resolve().parents[2] / "google-ads.yaml"

# SM / taskdef key → google-ads config dict key (snake_case for load_from_dict)
_SM_TO_DICT = {
    "DEVELOPER_TOKEN": "developer_token",
    "CLIENT_ID": "client_id",
    "CLIENT_SECRET": "client_secret",
    "REFRESH_TOKEN": "refresh_token",
    "LOGIN_CUSTOMER_ID": "login_customer_id",
    "USE_PROTO_PLUS": "use_proto_plus",
}

# Official Google Ads SDK env names → same dict keys
_SDK_ENV_TO_DICT = {
    "GOOGLE_ADS_DEVELOPER_TOKEN": "developer_token",
    "GOOGLE_ADS_CLIENT_ID": "client_id",
    "GOOGLE_ADS_CLIENT_SECRET": "client_secret",
    "GOOGLE_ADS_REFRESH_TOKEN": "refresh_token",
    "GOOGLE_ADS_LOGIN_CUSTOMER_ID": "login_customer_id",
    "GOOGLE_ADS_USE_PROTO_PLUS": "use_proto_plus",
}

_REQUIRED = ("developer_token", "client_id", "client_secret", "refresh_token")


def _coerce_proto_plus(raw: Optional[str]) -> bool:
    if raw is None or str(raw).strip() == "":
        return True
    return str(raw).strip().lower() in ("1", "true", "yes", "y", "on")


def build_google_ads_config_dict() -> dict[str, Any]:
    """Collect Ads credentials from env into a load_from_dict-ready config.

    Resolution order per field: SM-style key first, then GOOGLE_ADS_* SDK name.
    """
    cfg: dict[str, Any] = {}

    for sm_key, dict_key in _SM_TO_DICT.items():
        val = os.getenv(sm_key)
        if val is not None and str(val).strip() != "":
            cfg[dict_key] = str(val).strip()

    for env_key, dict_key in _SDK_ENV_TO_DICT.items():
        if dict_key in cfg:
            continue
        val = os.getenv(env_key)
        if val is not None and str(val).strip() != "":
            cfg[dict_key] = str(val).strip()

    if "use_proto_plus" in cfg:
        cfg["use_proto_plus"] = _coerce_proto_plus(str(cfg["use_proto_plus"]))
    else:
        cfg["use_proto_plus"] = True

    # login_customer_id is optional for some setups; strip dashes if present
    if "login_customer_id" in cfg and cfg["login_customer_id"]:
        cfg["login_customer_id"] = str(cfg["login_customer_id"]).replace("-", "")

    return cfg


def env_ads_config_complete(cfg: Optional[dict[str, Any]] = None) -> bool:
    """True when required OAuth + developer token fields are present."""
    data = cfg if cfg is not None else build_google_ads_config_dict()
    return all(data.get(k) for k in _REQUIRED)


def get_google_ads_client() -> GoogleAdsClient:
    """Return an authenticated GoogleAdsClient.

    1. Env / Secrets Manager keys → ``load_from_dict``
    2. Else ``backend/google-ads.yaml`` → ``load_from_storage``
    """
    cfg = build_google_ads_config_dict()
    if env_ads_config_complete(cfg):
        log.info(
            "Google Ads client from env/SM keys "
            "(login_customer_id=%s)",
            cfg.get("login_customer_id") or "(none)",
        )
        return GoogleAdsClient.load_from_dict(cfg)

    if YAML_PATH.is_file():
        log.info("Google Ads client from yaml file %s", YAML_PATH)
        return GoogleAdsClient.load_from_storage(str(YAML_PATH))

    raise RuntimeError(
        "Google Ads credentials not configured. Set DEVELOPER_TOKEN, CLIENT_ID, "
        "CLIENT_SECRET, REFRESH_TOKEN (and optionally LOGIN_CUSTOMER_ID, USE_PROTO_PLUS) "
        f"in the environment / Secrets Manager, or provide {YAML_PATH}."
    )
