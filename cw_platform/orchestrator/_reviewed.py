# cw_platform/orchestrator/_reviewed.py
# CrossWatch - Skip reporting sync items the user already reviewed.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable, Mapping
from contextvars import ContextVar
from typing import Any

from cw_platform.history_events import history_event_key
from cw_platform.provider_instances import normalize_instance_id
from cw_platform.review_store import ReviewedIssueStore

issue_run_id: ContextVar[str] = ContextVar("issue_run_id", default="")


def item_signature(feature: Any, provider: Any, instance: Any, key: Any) -> str:
    identity = ["item", str(feature or "").lower(), str(provider or "").upper(), normalize_instance_id(instance).lower(), str(key or "")]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def endpoint_instance(provider: Any, instance: Any = None) -> str:
    if instance not in (None, ""):
        return normalize_instance_id(instance)
    name = str(provider or "").upper()
    for side in ("SRC", "DST"):
        if name and str(os.environ.get(f"CW_PAIR_{side}") or "").upper() == name:
            return normalize_instance_id(os.environ.get(f"CW_PAIR_{side}_INSTANCE"))
    return normalize_instance_id(None)


def issue_title(item: Mapping[str, Any] | None, key: str) -> str:
    item = item if isinstance(item, Mapping) else {}
    title = item.get("series_title") or item.get("show_title") or item.get("title") or item.get("name") or key
    season, episode = item.get("season"), item.get("episode")
    if season not in (None, "") and episode not in (None, ""):
        return f"{title} S{season}E{episode}"
    return str(title)


def review_aliases(feature: Any, item: Any, key: Any) -> set[str]:
    aliases = {str(key)} if key else set()
    if str(feature or "").lower() == "history" and isinstance(item, Mapping):
        event_key = history_event_key(item, key)
        if event_key:
            aliases.add(event_key)
    return aliases


def reviewed_keys(feature: Any, provider: Any, instance: Any, keys: Iterable[str], *, store: ReviewedIssueStore | None = None) -> set[str]:
    instance = endpoint_instance(provider, instance)
    signatures = {item_signature(feature, provider, instance, key): str(key) for key in keys if key}
    if not signatures:
        return set()
    try:
        found = (store or ReviewedIssueStore()).reviewed_among(signatures)
    except Exception:
        return set()
    return {signatures[value] for value in found}


def account(feature: Any, provider: Any, instance: Any, items: Mapping[str, Any], reason: str, *,
            uncounted: Iterable[str] = (), dry_run: bool = False, store: ReviewedIssueStore | None = None) -> int:
    if not items:
        return 0
    instance = endpoint_instance(provider, instance)
    store = store or ReviewedIssueStore()
    run_id = "" if dry_run else issue_run_id.get()
    try:
        if run_id:
            store.record_issues(run_id, "", [{"signature": item_signature(feature, provider, instance, key), "reason": reason,
                                              "title": issue_title(item, str(key))} for key, item in items.items() if key])
        skip = set(uncounted)
        return len(reviewed_keys(feature, provider, instance, [key for key in items if key not in skip], store=store))
    except Exception:
        return 0
