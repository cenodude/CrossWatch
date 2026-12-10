# cw_platform/show_titles.py
# CrossWatch - fills missing show titles on episode and season items
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any


_SHOW_CHILD_TYPES = frozenset({"episode", "season"})
_SHOW_TITLE_FIELDS = ("series_title", "show_title", "series", "show")
_SHOW_ID_KEYS = ("tmdb", "tvdb", "imdb", "trakt", "simkl")
_EPISODE_CODE = re.compile(r"^S\d{1,3}(E\d{1,4})?$", re.IGNORECASE)
_SHOW_META: Any = None


def _show_title_of(item: Mapping[str, Any]) -> str:
    for field in _SHOW_TITLE_FIELDS:
        value = item.get(field)
        if isinstance(value, str) and value.strip() and not _EPISODE_CODE.match(value.strip()):
            return value.strip()
    if str(item.get("type") or "").lower() == "show":
        value = item.get("title")
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _show_tokens(item: Mapping[str, Any]) -> list[str]:
    field = "ids" if str(item.get("type") or "").lower() == "show" else "show_ids"
    ids = item.get(field)
    if not isinstance(ids, Mapping):
        return []
    return [f"{key}:{str(ids[key]).strip().lower()}" for key in _SHOW_ID_KEYS if ids.get(key) not in (None, "")]


def _lookup_show_title(show_ids: Mapping[str, Any]) -> str:
    global _SHOW_META
    ids = {key: show_ids[key] for key in ("tmdb", "imdb", "tvdb", "trakt") if show_ids.get(key) not in (None, "")}
    if not ids:
        return ""
    try:
        if _SHOW_META is None:
            from cw_platform.config_base import load_config, save_config
            from cw_platform.metadata import MetadataManager

            _SHOW_META = MetadataManager(load_config, save_config)
        res = _SHOW_META.resolve(entity="show", ids=ids, need={"title": True}, strategy="first_success") or {}
    except Exception:
        return ""
    title = str(res.get("title") or res.get("name") or "").strip()
    return "" if _EPISODE_CODE.match(title) else title


def fill_missing_show_titles(items: list[Any], stored: Iterable[Any] = ()) -> list[Any]:
    missing = [
        index for index, obj in enumerate(items)
        if isinstance(obj, Mapping) and str(obj.get("type") or "").lower() in _SHOW_CHILD_TYPES and not _show_title_of(obj)
    ]
    if not missing:
        return items
    known: dict[str, str] = {}
    for obj in (*stored, *items):
        if not isinstance(obj, Mapping):
            continue
        title = _show_title_of(obj)
        if title:
            for token in _show_tokens(obj):
                known.setdefault(token, title)
    tried: set[tuple[str, ...]] = set()
    out = list(items)
    for index in missing:
        obj = items[index]
        tokens = _show_tokens(obj)
        title = next((known[token] for token in tokens if token in known), "")
        if not title and tokens and tuple(tokens) not in tried:
            tried.add(tuple(tokens))
            title = _lookup_show_title(obj["show_ids"])
            for token in tokens if title else ():
                known[token] = title
        if title:
            out[index] = {**obj, "series_title": title}
    return out
