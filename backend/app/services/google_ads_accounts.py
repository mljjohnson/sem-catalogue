"""
Helpers for working with the Google Ads MCC tree captured in
backend/accounts_map.json.

We persist the tree to JSON (rather than re-querying customer_client on every
run) because it changes rarely. Refresh with scripts/refresh_google_ads_accounts.py
if/when needed.

Leaf accounts (is_manager=False) are the ones we query for landing page
performance — managers can't be the customer_id of a search call.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, List, Optional


def accounts_map_path() -> Path:
    return Path(__file__).resolve().parents[2] / "accounts_map.json"


def accounts_live_path() -> Path:
    return Path(__file__).resolve().parents[2] / "accounts_live.json"


@dataclass(frozen=True)
class AdsAccount:
    customer_id: str
    name: str
    currency: Optional[str]
    timezone: Optional[str]
    parent_id: Optional[str]
    parent_path: List[str]  # names of ancestor MCCs from root → immediate parent
    has_campaigns: bool
    campaign_count: int
    status: str


def _walk(node: dict, ancestors: List[str]) -> Iterator[AdsAccount]:
    name = node.get("name") or ""
    is_manager = bool(node.get("is_manager"))
    children = node.get("children") or []

    if not is_manager:
        yield AdsAccount(
            customer_id=str(node.get("customer_id")),
            name=name,
            currency=node.get("currency"),
            timezone=node.get("timezone"),
            parent_id=str(node["parent_id"]) if node.get("parent_id") else None,
            parent_path=list(ancestors),
            has_campaigns=bool(node.get("has_campaigns")),
            campaign_count=int(node.get("campaign_count") or 0),
            status=node.get("status") or "",
        )

    if children:
        next_ancestors = ancestors + [name] if name else ancestors
        for child in children:
            yield from _walk(child, next_ancestors)


def load_leaf_accounts(
    *,
    only_with_campaigns: bool = False,
    only_enabled: bool = True,
    path: Optional[Path] = None,
) -> List[AdsAccount]:
    """Return all leaf (non-manager) accounts.

    Source preference:
      1. accounts_live.json (refreshed from the API by scripts/refresh_ads_accounts.py)
      2. accounts_map.json  (historical snapshot — may include deactivated CIDs)

    Args:
        only_with_campaigns: only honoured for the map-file format (live file
            doesn't track campaign counts; all live accounts are returned).
        only_enabled: filter to status='ENABLED' (map-file only — live file
            already pre-filters to ENABLED).
    """
    if path is not None:
        return _load_from_map(path, only_with_campaigns, only_enabled)

    live = accounts_live_path()
    if live.exists():
        return _load_from_live(live)
    return _load_from_map(accounts_map_path(), only_with_campaigns, only_enabled)


def _load_from_live(path: Path) -> List[AdsAccount]:
    data = json.loads(path.read_text())
    out: List[AdsAccount] = []
    for a in data.get("leaf_accounts", []):
        out.append(AdsAccount(
            customer_id=str(a["customer_id"]),
            name=a.get("name") or "",
            currency=a.get("currency"),
            timezone=a.get("timezone"),
            parent_id=None,
            parent_path=[],
            has_campaigns=True,  # we don't filter on this for live; the daily run handles empty
            campaign_count=0,
            status="ENABLED",
        ))
    return out


def _load_from_map(path: Path, only_with_campaigns: bool, only_enabled: bool) -> List[AdsAccount]:
    data = json.loads(path.read_text())
    accounts: List[AdsAccount] = []
    for node in data.get("accounts", []):
        for acc in _walk(node, ancestors=[]):
            if only_enabled and acc.status != "ENABLED":
                continue
            if only_with_campaigns and not acc.has_campaigns:
                continue
            accounts.append(acc)
    return accounts


def master_mcc_id(path: Optional[Path] = None) -> str:
    p = path or accounts_map_path()
    data = json.loads(p.read_text())
    return str(data["master_mcc"])
