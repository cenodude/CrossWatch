# cw_platform/ignored_items.py
# CrossWatch - Items the user ignores: what a rule covers and which items it matches
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from .history_events import history_epoch_from_item, provider_event_id
from .id_map import KIND_SCOPED_ID_KEYS, _norm_type, _se_fragment, canonical_key, coalesce_ids, episode_own_ids, ids_from, movie_part

RESULT, REASON = "ignored", "user_ignored"
WATCH, ITEM, SHOW = "watch", "item", "show"
FEATURES = ("history", "ratings", "watchlist", "progress", "collection")
LISTS = "playlists"
ANY_PROVIDER = "*"
WATCH_TOLERANCE_SECONDS = 60
_LOCAL_IDS = frozenset({"plex", "jellyfin", "emby", "mdblist"})
_EPISODE_IDS = frozenset({"tmdb", "imdb", "tvdb", "trakt"})
_REDATE_FIELD = "_cw_redate_from"

KindOf = Callable[[Mapping[str, Any]], str]


def _kind(item: Mapping[str, Any]) -> str:
    return _norm_type(item.get("type"))


def _text(value: Any) -> str:
    return " ".join(str(value or "").split()).casefold()


def _number(value: Any) -> int | None:
    try:
        return None if value in (None, "") else int(value)
    except (TypeError, ValueError):
        return None


def _map(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def show_ids_of(item: Mapping[str, Any]) -> dict[str, str]:
    if _kind(item) in ("show", "anime"):
        return ids_from(item)
    if _kind(item) not in ("season", "episode"):
        return {}
    return coalesce_ids(_map(item.get("show_ids"))) or ids_from(item)


def _id_tokens(ids: Mapping[str, Any], marks: Iterable[str], *, local: bool) -> set[str]:
    out: set[str] = set()
    for name, value in ids.items():
        text = str(value or "").strip().lower()
        if not text or (name in _LOCAL_IDS) is not local:
            continue
        scoped = local or name in KIND_SCOPED_ID_KEYS
        out.update(f"{name}:{text}#{mark}" for mark in (marks if scoped else ("any",)))
    return out


def _marks(kind: str) -> tuple[str, ...]:
    return ("show", "anime") if kind == "anime" else (kind,)


def _show_tokens(item: Mapping[str, Any], *, weak: bool = True) -> tuple[set[str], set[str], set[str]]:
    ids = show_ids_of(item)
    kind = _kind(item)
    strong = _id_tokens(ids, _marks(kind) if kind in ("show", "anime") else ("show",), local=False)
    if not weak:
        return strong, set(), set()
    title = _text(item.get("title") if kind in ("show", "anime") else item.get("series_title") or item.get("show_title"))
    return (strong, _id_tokens(ids, ("show",), local=True), {f"title:{title}#show"} if title else set())


def _item_tokens(item: Mapping[str, Any], kind: str, *, weak: bool = True) -> tuple[set[str], set[str], set[str]]:
    if kind in ("season", "episode"):
        fragment = _se_fragment(item)
        strong, _, named = _show_tokens(item, weak=weak)
        strong = {f"{token}{fragment}" for token in strong} if fragment else set()
        named = {f"{token}{fragment}" for token in named} if fragment else set()
        own = episode_own_ids(ids_from(item), _map(item.get("show_ids"))) if item.get("show_ids") else {}
        if kind == "episode":
            strong |= _id_tokens({name: value for name, value in own.items() if name in _EPISODE_IDS}, ("episode",), local=False)
        return strong, _id_tokens(own, (kind,), local=True) if weak else set(), named
    ids = ids_from(item)
    strong = _id_tokens(ids, _marks(kind), local=False)
    if not weak:
        return strong, set(), set()
    local = _id_tokens(ids, _marks(kind), local=True)
    title = _text(item.get("title"))
    return strong, local, {f"title:{title}#{'show' if kind == 'anime' else kind}"} if title else set()


def _epoch(item: Mapping[str, Any]) -> int | None:
    return history_epoch_from_item({name: item[name] for name in ("type", "watched", "watched_at", "last_watched_at", "_cw_watched_state") if name in item})


def can_ignore(item: Mapping[str, Any], kind: str = ITEM) -> bool:
    groups = _show_tokens(item) if kind == SHOW else _item_tokens(item, _kind(item))
    return any(groups)


def make_rule(item: Mapping[str, Any], kind: str, *, provider: str, instance: str = "default", pair_id: str = "",
              feature: str = "", origin: str = "") -> dict[str, Any] | None:
    if kind not in (WATCH, ITEM, SHOW) or not can_ignore(item, kind):
        return None
    media = _kind(item)
    show = show_ids_of(item)
    if kind == SHOW:
        if media not in ("show", "anime", "season", "episode"):
            return None
        title = str((item.get("title") if media in ("show", "anime") else item.get("series_title") or item.get("show_title")) or "")
        year = _number(item.get("year")) if media in ("show", "anime") else None
        row: dict[str, Any] = {"type": "anime" if media == "anime" else "show", "title": title, "year": year, "ids": show}
    else:
        row = {"type": media, "title": item.get("title"), "year": _number(item.get("year")), "ids": ids_from(item)}
        if media in ("season", "episode"):
            row.update(series_title=item.get("series_title") or item.get("show_title"), show_ids=coalesce_ids(_map(item.get("show_ids"))),
                       season=_number(item.get("season")), episode=_number(item.get("episode")))
        if movie_part(item):
            row["part"] = movie_part(item)
    rule = {
        "pair_id": str(pair_id or ""), "provider": str(provider or "").strip().upper(), "instance": str(instance or "default"),
        "feature": str(feature or ""), "kind": kind, "item_key": canonical_key(row), "media_type": row["type"],
        "title": row.get("title") or "", "series_title": row.get("series_title") or "", "year": row.get("year"),
        "season": row.get("season"), "episode": row.get("episode"), "part": row.get("part"),
        "ids": dict(row["ids"]), "show_ids": dict(row.get("show_ids") or {}), "events": [], "watched_at": None, "origin": origin,
    }
    if kind == WATCH:
        rule["watched_at"] = _epoch(item)
        event = provider_event_id(item)
        rule["events"] = [event] if event else []
    return {**rule, "identity": identity(rule)}


def identity(rule: Mapping[str, Any]) -> str:
    key = str(rule.get("item_key") or "")
    parts = [str(rule.get(name) or "") for name in ("pair_id", "provider", "instance", "feature", "kind")]
    parts.append(key if "|title:" not in key else json.dumps([key, rule.get("series_title"), rule.get("season"), rule.get("episode"), rule.get("ids")], sort_keys=True))
    if rule.get("kind") == WATCH:
        parts.append(str(rule.get("watched_at") if rule.get("watched_at") is not None else "undated"))
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()


def rule_item(rule: Mapping[str, Any]) -> dict[str, Any]:
    item = {"type": rule.get("media_type"), "title": rule.get("title"), "year": rule.get("year"), "ids": dict(rule.get("ids") or {})}
    for name in ("series_title", "season", "episode", "part", "show_ids"):
        if rule.get(name) not in (None, "", {}):
            item[name] = rule[name]
    return item


class IgnoredItems:
    def __init__(self, rules: Iterable[Mapping[str, Any]], *, kind_of: KindOf | None = None) -> None:
        self.kind_of = kind_of or _kind
        self._tokens: dict[str, dict[str, list[tuple[Any, ...]]]] = {SHOW: {}, ITEM: {}}
        self._weak = {SHOW: False, ITEM: False}
        self.count = 0
        for rule in rules:
            self._add(rule)

    def __bool__(self) -> bool:
        return self.count > 0

    def _add(self, rule: Mapping[str, Any]) -> None:
        item = rule_item(rule)
        kind = str(rule.get("kind") or ITEM)
        strong, local, named = _show_tokens(item) if kind == SHOW else _item_tokens(item, _kind(item))
        tokens = strong or (local | named)
        if not tokens:
            return
        own = episode_own_ids(rule.get("ids") or {}, rule.get("show_ids") or {}) if item["type"] == "episode" and rule.get("show_ids") else {}
        own = {name: str(value).strip().lower() for name, value in own.items() if name in _EPISODE_IDS}
        part = rule.get("part")
        entry = (rule.get("id"), kind == WATCH, rule.get("watched_at"), frozenset(rule.get("events") or ()), own,
                 _number(rule.get("year")) if not strong else None, part, not strong)
        scope = SHOW if kind == SHOW else ITEM
        table = self._tokens[scope]
        self._weak[scope] = self._weak[scope] or not strong
        for token in tokens:
            table.setdefault(token, []).append(entry)
        self.count += 1

    @staticmethod
    def _applies(entry: tuple[Any, ...], token: str, item: Mapping[str, Any], kind: str, own: Mapping[str, Any]) -> bool:
        _, watch, epoch, events, rule_own, year, part, weak = entry
        if weak and token.startswith("title:") and kind != "episode" and year != _number(item.get("year")):
            return False
        if part is not None and part != movie_part(item):
            return False
        if rule_own and any(own.get(name) and str(own[name]).strip().lower() != value for name, value in rule_own.items()):
            return False
        if not watch:
            return True
        for row in (item, item.get(_REDATE_FIELD)):
            if not isinstance(row, Mapping):
                continue
            event = provider_event_id(row)
            if event and event in events:
                return True
            seen = _epoch(row)
            if seen is None and epoch is None or seen is not None and epoch is not None and abs(seen - epoch) <= WATCH_TOLERANCE_SECONDS:
                return True
        return False

    def rule_for(self, item: Any) -> Any:
        if not self.count or not isinstance(item, Mapping):
            return None
        kind = self.kind_of(item)
        if self._tokens[SHOW] and kind in ("show", "anime", "season", "episode"):
            for group in _show_tokens(item, weak=self._weak[SHOW]):
                for token in group:
                    for entry in self._tokens[SHOW].get(token, ()):
                        if token.startswith("title:") and kind in ("show", "anime") and entry[5] is not None and entry[5] != _number(item.get("year")):
                            continue
                        return entry[0]
        if self._tokens[ITEM]:
            own: Mapping[str, Any] | None = None
            for group in _item_tokens(item, kind, weak=self._weak[ITEM]):
                for token in group:
                    for entry in self._tokens[ITEM].get(token, ()):
                        if own is None:
                            own = episode_own_ids(ids_from(item), _map(item.get("show_ids"))) if kind == "episode" and item.get("show_ids") else {}
                        if self._applies(entry, token, item, kind, own):
                            return entry[0]
        return None

    def split(self, items: Iterable[Any]) -> tuple[list[Any], list[tuple[Any, Any]]]:
        kept: list[Any] = []
        ignored: list[tuple[Any, Any]] = []
        for item in items:
            rule = self.rule_for(item)
            if rule is None:
                kept.append(item)
            else:
                ignored.append((item, rule))
        return kept, ignored
