# services/ignored_access.py
# CrossWatch - Who may see, add and undo ignored items
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any, Literal

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

from cw_platform.access_policy import request_user, user_can_access_instance, user_can_access_pair
from cw_platform.config_base import CONFIG_BASE, load_config
from cw_platform.history_events import history_epoch_from_key
from cw_platform.ignored_items import ANY_PROVIDER, IgnoredItems, ITEM, LISTS, SHOW, WATCH
from cw_platform.local_db import ignored_items as storage
from services import ignored_items as svc

Feature = Literal["history", "watchlist", "ratings", "progress", "collection"]


class IgnoredTitle(BaseModel):
    model_config = ConfigDict(extra="forbid")
    provider: str = Field(min_length=1, max_length=128)
    instance: str = Field(default="default", max_length=128)
    pair_id: str = Field(default="", max_length=256)
    feature: Feature
    item: dict[str, Any]
    key: str = Field(default="", max_length=1024)
    key_provider: str = Field(default="", max_length=128)
    key_instance: str = Field(default="default", max_length=128)


class IgnoreRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[IgnoredTitle] = Field(min_length=1, max_length=1000)
    what: Literal["here", "item", "show"] = "here"
    origin: Literal["editor", "analyzer"] = "editor"


class UndoRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ids: list[int] = Field(default_factory=list, max_length=1_000_000)
    batch: str = Field(default="", max_length=32)


def require_write(request: Request | None) -> Mapping[str, Any] | None:
    user = request_user(request)
    if user and not user.get("is_admin") and not (user.get("permissions") or {}).get("write"):
        raise HTTPException(403, "Write permission required")
    return user


def visible_rules(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> Callable[[Mapping[str, Any]], bool]:
    admin = not user or bool(user.get("is_admin"))
    pairs = {str(pair.get("id")) for pair in cfg.get("pairs") or [] if user_can_access_pair(cfg, user, pair)}

    def visible(rule: Mapping[str, Any]) -> bool:
        if admin:
            return True
        if rule["feature"] == LISTS:
            return False
        return (not rule["pair_id"] or rule["pair_id"] in pairs) and user_can_access_instance(cfg, user, rule["provider"], rule["instance"])

    return visible


def require_rules(cfg: Mapping[str, Any], request: Request | None, *, ids: Iterable[int] = (), batch: str = "") -> list[dict[str, Any]]:
    visible = visible_rules(cfg, require_write(request))
    found = storage.find(CONFIG_BASE(), ids=ids, batch=batch)
    if not all(visible(rule) for rule in found):
        raise HTTPException(403, "You can't change these ignored items")
    return found


def saved_ignores(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, visible: Callable[[str, str], bool], *, pairs: Mapping[str, Mapping[str, Any]],
                  profile: str = "", provider: str = "", instance: str = "", pair_id: str = "", feature: str = "", text: str = "",
                  offset: int = 0, limit: int = -1) -> tuple[int, list[dict[str, Any]], list[svc.Account]]:
    from cw_platform.ignored_items import rule_item
    from services.saved_mappings import mapping_details

    lists = (not user or bool(user.get("is_admin"))) and not profile
    known = [(name, account) for name, account in storage.accounts(CONFIG_BASE()) if (lists if name == ANY_PROVIDER else visible(name, account))]
    chosen = [(name, account) for name, account in known
              if (not provider or name.casefold() == provider.casefold()) and (not instance or account == instance)]
    total, rules = storage.search(CONFIG_BASE(), accounts=chosen, pairs=pairs, pair_id=None if not pair_id else "" if pair_id == "shared" else pair_id,
                                  feature=feature, text=text, offset=offset, limit=limit)
    rows = []
    for rule in rules:
        pair = pairs.get(rule["pair_id"]) or {}
        label = str(pair.get("name") or pair.get("label") or f"{pair.get('source')} → {pair.get('target')}") if rule["pair_id"] else ""
        rows.append({"ignored_id": rule["id"], "entry_type": "block", "provider": rule["provider"], "instance": rule["instance"], "feature": rule["feature"],
                     "pair_id": rule["pair_id"], "scope": "pair" if rule["pair_id"] else "shared", "scope_label": label, "key": rule["item_key"],
                     "kind": rule["kind"], "events": rule["events"], "corrected": mapping_details(rule_item(rule)), "watched_at": rule["watched_at"],
                     "saved_at": rule["created_at"], "origin": rule["origin"]})
    return total, rows, [place for place in known if place[0] != ANY_PROVIDER]


def ignored_keys(cfg: Mapping[str, Any], items: Mapping[str, Any], feature: str, provider: str, instance: str, pair_id: str = "") -> dict[str, Any]:
    end = svc.account(provider, instance)
    pair = next((pair for pair in cfg.get("pairs") or [] if pair_id and str(pair.get("id")) == pair_id), None)
    rules = {rule["id"]: rule for rule in storage.rows(CONFIG_BASE(), pair_id=pair_id, accounts=[end, *(svc.pair_accounts(pair) if pair else ())], feature=feature)}
    if not rules:
        return {}
    found = IgnoredItems(rules.values())
    names = ("id", "kind", "pair_id", "provider", "instance", "feature")
    return {key: {name: rules[rule][name] for name in names} for key, item in items.items() if (rule := found.rule_for(item)) is not None}


def rule_kind(item: Mapping[str, Any], feature: str, what: str, operation: str = "add") -> str:
    if what == "show" and item.get("type") != "movie":
        return SHOW
    single = item.get("type") in ("movie", "episode") and operation in ("add", "update", "remove") and not item.get("_cw_status_mapping")
    return WATCH if what == "here" and feature == "history" and single else ITEM


def _saved_item(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, row: IgnoredTitle, saved: dict[tuple[str, ...], Mapping[str, Any]]) -> dict[str, Any]:
    if not row.key:
        return row.item
    provider, instance = svc.account(row.key_provider or row.provider, row.key_instance if row.key_provider else row.instance)
    where = (provider, instance, row.feature)
    if where not in saved:
        from api.editorAPI import _load_state_items
        if not user_can_access_instance(cfg, user, provider, instance):
            raise HTTPException(403, "This account is not available to this user")
        saved[where] = _load_state_items(row.feature, provider, instance)
    found = saved[where].get(row.key)
    if isinstance(found, Mapping):
        return dict(found)
    watched = history_epoch_from_key(row.key) if row.feature == "history" and not row.item.get("watched_at") else None
    return {**row.item, "watched_at": watched} if watched else row.item


def ignore_titles(payload: IgnoreRequest, request: Request) -> dict[str, Any]:
    from services.editor_mapping import require_mapping_pair

    cfg, user = load_config(), require_write(request)
    checked: set[tuple[str, ...]] = set()
    saved: dict[tuple[str, ...], Mapping[str, Any]] = {}
    entries = []
    for row in payload.items:
        provider, instance = svc.account(row.provider, row.instance)
        scope = (provider, instance, row.pair_id, row.feature)
        if scope not in checked:
            if not user_can_access_instance(cfg, user, provider, instance):
                raise HTTPException(403, "This account is not available to this user")
            require_mapping_pair(cfg, request, row.pair_id, provider, instance, row.feature)
            checked.add(scope)
        item = _saved_item(cfg, user, row, saved)
        entries.append((item, {"kind": rule_kind(item, row.feature, payload.what), "provider": provider, "instance": instance,
                                   "pair_id": row.pair_id, "feature": row.feature if payload.what == "here" else "", "origin": payload.origin}))
    found = svc.ignore(CONFIG_BASE(), entries)
    if not found["ignored"]:
        raise HTTPException(400, "These items have nothing to recognise them by")
    return {"ok": True, **found}


def undo_titles(payload: UndoRequest, request: Request) -> dict[str, Any]:
    cfg = load_config()
    rules = require_rules(cfg, request, ids=payload.ids, batch=payload.batch)
    svc.undo(CONFIG_BASE(), cfg, ids=[rule["id"] for rule in rules])
    return {"ok": True, "undone": len(rules)}
