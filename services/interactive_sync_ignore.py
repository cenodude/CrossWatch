# services/interactive_sync_ignore.py
# CrossWatch - Ignoring items from an Interactive sync review and undoing it
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from typing import Any

from cw_platform.config_base import CONFIG_BASE
from cw_platform.ignored_items import ANY_PROVIDER, LISTS, IgnoredItems, can_ignore
from cw_platform.local_db import ignored_items as storage
from cw_platform.playlist_exclusions import ListMatcher, entry_key, entry_rule, normalize_entry, rule_entry
from services import interactive_sync as svc
from services.interactive_sync_store import HIDDEN_RESULTS
from services.ignored_access import rule_kind
from services.ignored_items import Account, account, ignore, pair_accounts, remove_block, undo

Entry = tuple[Mapping[str, Any], dict[str, Any]]
HIDDEN = frozenset({"skipped", *HIDDEN_RESULTS})


def _account(row: Mapping[str, Any], end: Account) -> Account:
    own = [account(row[name], row[place]) for name, place in (("source", "source_instance"), ("provider", "instance")) if row.get(place)]
    return end if end in own else next((found for found in own if found[0] == end[0]), end)


def entries(session: Any, rows: Iterable[Mapping[str, Any]], what: str, where: str) -> Iterator[Entry]:
    source, target = pair_accounts(session.pair)
    for row in rows:
        kind = rule_kind(row["item"], row["feature"], what, row.get("operation") or "add")
        if row["feature"] == LISTS or not can_ignore(row["item"], kind):
            continue
        provider, instance = source if where == "pair" else _account(row, source if where == "source" else target)
        yield row["item"], {"kind": kind, "provider": provider, "instance": instance, "pair_id": session.pair_id if where == "pair" else "",
                            "feature": row["feature"] if what == "here" else "", "origin": "interactive_sync"}


def describe(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rules = {rule["id"]: rule for rule in storage.find(CONFIG_BASE(), ids=[row["ignored_id"] for row in items if row.get("ignored_id")])}
    for row in items:
        rule = rules.get(row.get("ignored_id"))
        if rule:
            row["ignored_by"] = {name: rule[name] for name in ("kind", "pair_id", "provider", "instance", "feature")}
        elif row["result"] not in HIDDEN:
            row["can_ignore"] = bool(normalize_entry(_whole(row["item"]))) if row["feature"] == LISTS else can_ignore(row["item"])
    return items


def _whole(item: Mapping[str, Any]) -> Mapping[str, Any]:
    return {"type": "show", "ids": item.get("show_ids"), "title": item.get("series_title")} if item.get("type") in ("season", "episode") else item


def list_rules(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    found = {}
    for row in rows:
        entry = normalize_entry(_whole(row["item"])) if row["feature"] == LISTS else None
        if entry:
            found.setdefault(entry_key(entry), entry_rule(entry, origin="interactive_sync"))
    return list(found.values())


def _matcher(rules: list[dict[str, Any]]) -> Any:
    lists = ListMatcher(rule_entry(rule) for rule in rules if rule["provider"] == ANY_PROVIDER)
    features: dict[str, IgnoredItems] = {}

    def rule_for(feature: str, item: Any) -> Any:
        if feature == LISTS:
            return lists.rule_for(item)
        if feature not in features:
            features[feature] = IgnoredItems(rule for rule in rules if rule["feature"] in ("", feature))
        return features[feature].rule_for(item)

    return rule_for


def _keep_version(session: Any, cfg: Mapping[str, Any], before: str) -> None:
    if before == session.mapping_version:
        session.mapping_version = svc.mapping_version(cfg)


def ignore_rows(session: Any, cfg: dict[str, Any], rows: list[dict[str, Any]], what: str, where: str) -> dict[str, Any]:
    base, cfg = CONFIG_BASE(), session.config(cfg)
    before = svc.mapping_version(cfg)
    found = ignore(base, entries(session, rows, what, where), extra=list_rules(rows))
    if not found["ignored"]:
        return {**found, "rows": 0, "replan": False}
    replan = any(row["item"].get("_cw_episode_group") for row in rows)
    added = storage.find(base, batch=found["batch"]) if found["batch"] else []
    changed = session.store.ignore(_matcher(added)) if added else 0
    _keep_version(session, cfg, before)
    session.selection_version += 1
    return {**found, "rows": changed, "replan": replan or not added}


def undo_rows(session: Any, cfg: dict[str, Any], *, ids: Iterable[int] = (), batch: str = "", rows: Iterable[str] = ()) -> dict[str, Any]:
    base, cfg = CONFIG_BASE(), session.config(cfg)
    before = svc.mapping_version(cfg)
    rules = storage.find(base, ids=ids, batch=batch)
    blocks = 0
    for key in rows:
        row = session.store.rows.get(key)
        if row and row.get("ignored_block"):
            blocks += remove_block(base, cfg, row["item"], feature=row["feature"], pair_id=session.pair_id,
                                   accounts=[account(row["source"], row["source_instance"]), account(row["provider"], row["instance"])])
    unused = bool(rules) and not blocks and not any(rule["used"] for rule in rules)
    restored = unused and session.store.restore({rule["id"] for rule in rules})
    if rules:
        undo(base, cfg, ids=[rule["id"] for rule in rules], start_fresh=not restored)
    if restored:
        accounts = pair_accounts(session.pair)
        session.store.ignore(_matcher([rule for rule in storage.rows(base, pair_id=session.pair_id, accounts=[*accounts, account(ANY_PROVIDER)])]))
        _keep_version(session, cfg, before)
        session.selection_version += 1
    return {"undone": len(rules) + blocks, "replan": not restored and bool(rules or blocks)}
