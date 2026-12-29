# services/ignored_items.py
# CrossWatch - Ignoring items, undoing it and listing what is ignored
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import secrets
from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any

from cw_platform.ignored_items import FEATURES, ITEM, LISTS, WATCH, make_rule
from cw_platform.local_db import ignored_items as storage
from cw_platform.provider_instances import normalize_instance_id

Account = tuple[str, str]


def account(provider: Any, instance: Any = None) -> Account:
    return str(provider or "").strip().upper(), normalize_instance_id(instance)


def pair_accounts(pair: Mapping[str, Any]) -> tuple[Account, Account]:
    return (account(pair.get("source"), pair.get("source_instance")), account(pair.get("target"), pair.get("target_instance")))


def _lists(cfg: Mapping[str, Any]) -> list[str]:
    from cw_platform.playlists_runner import list_mapping_profiles

    return [f"{LISTS}:{profile['id']}" for profile in list_mapping_profiles(cfg) if profile.get("id")]


def _pair_scopes(cfg: Mapping[str, Any]) -> list[tuple[str, tuple[Account, Account], dict[str, str]]]:
    from cw_platform.pair_scope import pair_feature_scope
    from services.pair_state import _scope_pairs

    found: dict[str, tuple[str, tuple[Account, Account], dict[str, str]]] = {}
    for index, pair in _scope_pairs(cfg):
        scopes = {feature: pair_feature_scope(cfg, pair, feature, index) for feature in FEATURES}
        found.setdefault(scopes[FEATURES[0]], (str(pair.get("id") or pair.get("pair_id") or index), pair_accounts(pair), scopes))
    return list(found.values())


def _released(cfg: Mapping[str, Any], rules: Iterable[Mapping[str, Any]]) -> Iterator[tuple[str, str, Mapping[str, Any]]]:
    pairs = _pair_scopes(cfg)
    lists = _lists(cfg)
    for rule in rules:
        if rule["feature"] == LISTS:
            yield from ((scope, LISTS, rule) for scope in lists)
            continue
        for pair_id, ends, scopes in pairs:
            if rule["pair_id"] != pair_id if rule["pair_id"] else (rule["provider"], rule["instance"]) not in ends:
                continue
            for feature, scope in scopes.items():
                if rule["feature"] in ("", feature):
                    yield scope, feature, rule


def forget_removed_pairs(base: str | Path, cfg: Mapping[str, Any]) -> int:
    pairs = _pair_scopes(cfg)
    return storage.forget(base, pairs=[pair_id for pair_id, _, _ in pairs],
                          scopes=[*_lists(cfg), *(scope for _, _, scopes in pairs for scope in scopes.values())])


def ignore(base: str | Path, entries: Iterable[tuple[Mapping[str, Any], Mapping[str, Any]]], *, extra: Iterable[dict[str, Any]] = ()) -> dict[str, Any]:
    batch = secrets.token_hex(8)
    rules: dict[str, dict[str, Any]] = {rule["identity"]: rule for rule in extra}
    skipped = 0
    for item, options in entries:
        rule = make_rule(item, **options)
        if rule is None:
            skipped += 1
        else:
            rules.setdefault(rule["identity"], rule)
    added = storage.add(base, rules.values(), batch) if rules else 0
    return {"batch": batch if added else "", "ignored": len(rules), "added": added, "skipped": skipped}


def undo(base: str | Path, cfg: Mapping[str, Any], *, ids: Iterable[int] = (), batch: str = "", start_fresh: bool = True) -> list[dict[str, Any]]:
    rules = storage.find(base, ids=ids, batch=batch)
    if rules:
        storage.remove(base, (rule["id"] for rule in rules), _released(cfg, rules) if start_fresh else ())
    return rules


def ignored_flags(base: str | Path, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, place: Account) -> list[bool]:
    from cw_platform.history_events import history_event_key
    from cw_platform.ignored_items import IgnoredItems
    from cw_platform.local_db.manual_policy import load_policy
    from cw_platform.orchestrator._anime_kinds import match_type
    from cw_platform.orchestrator._pairs_utils import filter_manual_block
    from services.saved_mappings import saved_blocks

    pairs = [str(pair.get("id") or "") for pair in cfg.get("pairs") or [] if pair.get("enabled") is not False and place in pair_accounts(pair)]
    rules = [*storage.rows(base, accounts=[place], feature=feature), *(rule for pair_id in pairs if pair_id for rule in storage.rows(base, pair_id=pair_id, feature=feature))]
    found = IgnoredItems(rules, kind_of=match_type)
    blocks = {str(row["key"]).lower() for row in saved_blocks(load_policy(base)) if row["feature"] == feature
              and account(row["provider"], row["instance"]) == place and (not row["pair_id"] or row["pair_id"] in pairs)}

    def blocked(item: Mapping[str, Any]) -> bool:
        return not filter_manual_block([dict(item)], blocks) or feature == "history" and history_event_key(item).lower() in blocks

    return [found.rule_for(item) is not None or bool(blocks) and blocked(item) for item in items]


def remove_block(base: str | Path, cfg: Mapping[str, Any], item: Mapping[str, Any], *, feature: str, pair_id: str, accounts: Iterable[Account]) -> int:
    from cw_platform.history_events import history_event_key
    from cw_platform.local_db.manual_policy import update_policy
    from cw_platform.mapping_policy import feature_node
    from cw_platform.orchestrator._pairs_utils import filter_manual_block
    from services.saved_mappings import correction_block_keys, deliberate_record

    viewing = str(item.get("_cw_event_key") or history_event_key(item)).lower() if feature == "history" else ""
    ends = list(dict.fromkeys(accounts))

    def hit(key: str) -> bool:
        return key.lower() == viewing or not filter_manual_block([dict(item)], {key.lower()})

    def apply(policy: dict[str, Any]) -> int:
        removed = 0
        scoped = (policy.get("pairs") or {}).get(pair_id)
        for root in (policy, *([scoped] if isinstance(scoped, dict) else ())):
            for provider, instance in ends:
                node = feature_node(root, provider, instance, feature)
                automatic = correction_block_keys(node)
                for key in [key for key in node.get("blocks") or [] if hit(key)]:
                    record = deliberate_record(node, key)
                    if key.lower() not in automatic:
                        node["blocks"].remove(key)
                    elif not record or not record.pop("blocked", False):
                        continue
                    removed += 1
        return removed

    _, removed = update_policy(base, apply)
    if removed:
        rule = make_rule(item, WATCH if viewing else ITEM, provider=ends[0][0], instance=ends[0][1], pair_id=pair_id, feature=feature)
        if rule:
            storage.remove(base, (), _released(cfg, [rule]))
    return removed
