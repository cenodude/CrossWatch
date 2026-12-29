# cw_platform/orchestrator/_ignored_titles.py
# CrossWatch - Leaves items the user ignores untouched during a sync and starts fresh after an undo
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from ..history_events import history_sync_key
from ..id_map import _se_fragment, canonical_key
from ..ignored_items import REASON, IgnoredItems, show_ids_of
from ..local_db import ignored_items as storage
from ._anime_kinds import match_type
from ._pair_skips import Endpoint, Skip, previous_skips
from ._tombstones import media_tombstone_tokens

Entry = tuple[str, Any, Any]
_BATCH = 100


def _key(item: Any) -> str:
    try:
        return str(history_sync_key(item, event_mode=True) or canonical_key(item) or "")
    except Exception:
        return ""


def _tomb_tokens(key: str, item: Mapping[str, Any]) -> set[str]:
    tokens = {key} | media_tombstone_tokens(item, key) | media_tombstone_tokens(item)
    fragment = _se_fragment(item) if match_type(item) in ("season", "episode") else None
    if fragment:
        tokens |= {f"{name}:{str(value).strip().lower()}{fragment}" for name, value in show_ids_of(item).items()}
    return tokens - {""}


class IgnoredRun:
    def __init__(self, ctx: Any, feature: str, ends: Sequence[Endpoint]) -> None:
        self.ctx = ctx
        self.feature = feature
        self.base = getattr(ctx.state_store, "base_path", None)
        self.pair_id = str(getattr(ctx.state_store, "mapping_pair_id", "") or "")
        self.scope = str(getattr(ctx.state_store, "pair_scope", None) or "")
        self.entries: dict[Endpoint, list[Entry]] = {end: [] for end in ends}
        self.blocked: dict[Endpoint, list[Entry]] = {end: [] for end in ends}
        self.seen: set[tuple[Endpoint, str, str]] = set()
        self.last = 0
        self.tokens: set[str] = set()
        rules: Iterable[Mapping[str, Any]] = ()
        released: Iterable[Mapping[str, Any]] = ()
        if self.base is not None:
            rules = storage.rows(self.base, pair_id=self.pair_id, accounts=[(name, str(inst or "default")) for name, inst in ends], feature=feature)
            released, self.last = storage.releases(self.base, self.scope, feature)
        self.rules = IgnoredItems(rules, kind_of=match_type)
        self.released = IgnoredItems(released, kind_of=match_type)
        review = getattr(ctx, "interactive", None)
        if review is not None:
            review.ignored[feature] = self.rules

    def take(self, end: Endpoint, operation: str | Callable[[Any], str], items: list[Any]) -> list[Any]:
        if not items or not self.rules:
            return items
        kept, hits = self.rules.split(items)
        for item, rule in hits:
            name = operation(item) if callable(operation) else operation
            mark = (end, name, _key(item))
            if mark not in self.seen:
                self.seen.add(mark)
                self.entries[end].append((name, item, rule))
        return kept

    def show_blocked(self, end: Endpoint, operation: str, before: list[Any], after: list[Any], own: Callable[[list[Any]], list[Any]]) -> None:
        if getattr(self.ctx, "interactive", None) is None:
            return
        kept = {id(item) for item in after}
        hits = [item for item in before if id(item) not in kept]
        if hits:
            others = {id(item) for item in own(hits)}
            self.blocked[end] += [(operation, item, {"ignored_block": True}) for item in hits if id(item) not in others]

    def without(self, items: list[Any]) -> list[Any]:
        return self.rules.split(items)[0] if items and self.rules else items

    def unreleased(self, items: list[Any]) -> list[Any]:
        return self.released.split(items)[0] if items and self.released else items

    def start_fresh(self, prev: Mapping[str, Any], current: Mapping[str, Any], effective: dict[str, Any]) -> dict[str, Any]:
        if not self.released:
            return dict(prev)
        kept: dict[str, Any] = {}
        for key, item in prev.items():
            if self.released.rule_for(item) is None:
                kept[key] = item
                continue
            self.tokens |= _tomb_tokens(str(key), item)
            if key not in (current or {}):
                effective.pop(key, None)
        for key, item in effective.items():
            if self.released.rule_for(item) is not None:
                self.tokens |= _tomb_tokens(str(key), item)
        return kept

    @property
    def count(self) -> int:
        return sum(map(len, self.entries.values()))

    def review(self, end: Endpoint, **args: Any) -> None:
        self.ctx.interactive.ignored_items(self.feature, *end, [*self.entries[end], *self.blocked[end]], **args)

    def marks(self, end: Endpoint) -> dict[str, Skip]:
        return {key: ("", REASON) for _, item, _ in self.entries[end] if (key := _key(item))}

    def written(self, clear: Callable[..., Any], instances: Mapping[Endpoint, Any], *, cancelled: bool) -> None:
        if self.rules and self.base is not None:
            storage.mark_used(self.base, self.pair_id, [(name, str(inst or "default")) for name, inst in self.entries], self.feature)
        if self.count and not cancelled:
            self.report()
            self.clear_unresolved(clear, instances)

    def report(self) -> None:
        for (provider, instance), entries in self.entries.items():
            if not entries:
                continue
            known = previous_skips(self.ctx.state_store, self.feature, (provider, instance))
            fresh = [(operation, dict(item)) for operation, item, _ in entries if known.get(_key(item), ("", ""))[1] != REASON]
            label = provider if instance in ("", "default", None) else f"{provider}@{instance}"
            self.ctx.emit_info(f"[i] {self.feature.capitalize()} to {label}: {len(entries)} ignored {'item' if len(entries) == 1 else 'items'} left unchanged")
            self.ctx.emit("debug", msg="ignored.skipped", feature=self.feature, dst=provider, skipped=len(entries), new=len(fresh))
            for operation in dict.fromkeys(name for name, _ in fresh):
                items = [item for name, item in fresh if name == operation]
                for start in range(0, len(items), _BATCH):
                    batch = items[start:start + _BATCH]
                    self.ctx.emit("ignored:skipped", feature=self.feature, provider=provider, destination_instance=instance,
                                  op=operation, reason=REASON, count=len(batch), items=batch)

    def clear_unresolved(self, clear: Callable[..., Any], instances: Mapping[Endpoint, Any]) -> None:
        for end, entries in self.entries.items():
            keys = {key for _, item, _ in entries for key in (_key(item), str(canonical_key(item) or "")) if key}
            if not keys:
                continue
            try:
                clear(end[0], self.feature, sorted(keys), instance=instances.get(end))
            except Exception as exc:
                self.ctx.emit("debug", msg="ignored.unresolved_clear_failed", feature=self.feature, dst=end[0], error=str(exc)[:200])

    def settle(self, pair_key: str = "") -> None:
        if not self.last or self.base is None:
            return
        if self.tokens and pair_key:
            stored = self.ctx.state_store.load_tomb() or {}
            marks = {f"{self.feature}:{pair_key}|{token}" for token in self.tokens}
            keys = stored.get("keys") or {}
            if marks & set(keys):
                stored["keys"] = {mark: at for mark, at in keys.items() if mark not in marks}
                self.ctx.state_store.save_tomb(stored)
        storage.settle_releases(self.base, self.scope, self.feature, self.last)
