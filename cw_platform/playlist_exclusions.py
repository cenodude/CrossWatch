# cw_platform/playlist_exclusions.py
# CrossWatch - Titles kept out of every playlist sync and published list
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from .id_map import _norm_type

MAX_ENTRIES = 5000
_MAX_ID_DIGITS = 12
_KINDS = {"movie", "show"}
_TMDB_URL = re.compile(r"themoviedb\.org/(movie|tv)/([0-9]+)", re.IGNORECASE)
_TYPED = re.compile(r"^(movie|movies|show|shows|tv|series)[:/]([0-9]+)$", re.IGNORECASE)
_IMDB = re.compile(r"(?<![a-z0-9])(tt[0-9]{5,12})(?![0-9])", re.IGNORECASE)
_TMDB_PREFIX = re.compile(r"^tmdb[:/]([0-9]+)$", re.IGNORECASE)


def _kind(value: Any) -> str:
    t = _norm_type(value)
    return "show" if t in ("show", "anime") else t


def _digits(value: Any) -> str:
    s = str(value if value is not None else "").strip().lstrip("0")
    if not s or len(s) > _MAX_ID_DIGITS or not (s.isascii() and s.isdigit()):
        return ""
    return s


def _imdb(value: Any) -> str:
    m = _IMDB.search(str(value or ""))
    return m.group(1).lower() if m else ""


def entry_key(entry: Mapping[str, Any]) -> str:
    imdb = _imdb(entry.get("imdb"))
    if imdb:
        return f"imdb:{imdb}"
    tmdb = _digits(entry.get("tmdb"))
    kind = _kind(entry.get("type"))
    return f"tmdb:{tmdb}#{kind}" if tmdb and kind in _KINDS else ""


def normalize_entry(raw: Mapping[str, Any]) -> dict[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    raw_ids = raw.get("ids")
    ids: Mapping[str, Any] = raw_ids if isinstance(raw_ids, Mapping) else {}
    kind = _kind(raw.get("type"))
    tmdb = _digits(raw.get("tmdb") or ids.get("tmdb"))
    imdb = _imdb(raw.get("imdb") or ids.get("imdb"))
    out: dict[str, Any] = {}
    if tmdb and kind in _KINDS:
        out["type"] = kind
        out["tmdb"] = tmdb
    if imdb:
        out["imdb"] = imdb
        if kind in _KINDS:
            out["type"] = kind
    if not out:
        return None
    title = str(raw.get("title") or "").strip()[:200]
    if title:
        out["title"] = title
    year = _digits(raw.get("year"))
    if year and len(year) == 4:
        out["year"] = int(year)
    added = raw.get("added_at")
    if isinstance(added, int) and added > 0:
        out["added_at"] = added
    return out


def parse_token(token: str, default_type: str = "movie") -> dict[str, Any] | None:
    text = str(token or "").strip()
    if not text:
        return None
    m = _TMDB_URL.search(text)
    if m:
        tmdb = _digits(m.group(2))
        return {"type": "movie" if m.group(1).lower() == "movie" else "show", "tmdb": tmdb} if tmdb else None
    imdb = _imdb(text)
    if imdb:
        return {"imdb": imdb}
    m = _TYPED.match(text)
    if m:
        tmdb = _digits(m.group(2))
        return {"type": _kind(m.group(1)), "tmdb": tmdb} if tmdb else None
    m = _TMDB_PREFIX.match(text)
    tmdb = _digits(m.group(1) if m else text)
    kind = _kind(default_type)
    return {"type": kind, "tmdb": tmdb} if tmdb and kind in _KINDS else None


def parse_text(text: str, default_type: str = "movie") -> tuple[list[dict[str, Any]], list[str]]:
    entries: list[dict[str, Any]] = []
    invalid: list[str] = []
    for token in re.split(r"[\s,;]+", str(text or "")):
        if not token:
            continue
        entry = parse_token(token, default_type)
        if entry:
            entries.append(entry)
        else:
            invalid.append(token[:80])
    return entries, invalid


def list_entries(cfg: Mapping[str, Any]) -> list[dict[str, Any]]:
    root = cfg.get("playlists") if isinstance(cfg, Mapping) else None
    raw = root.get("exclusions") if isinstance(root, Mapping) else None
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in raw if isinstance(raw, list) else []:
        entry = normalize_entry(item) if isinstance(item, Mapping) else None
        key = entry_key(entry) if entry else ""
        if not entry or not key or key in seen:
            continue
        seen.add(key)
        out.append(entry)
    return out


def entry_tokens(entries: Iterable[Mapping[str, Any]]) -> set[str]:
    tokens: set[str] = set()
    for entry in entries:
        tmdb = _digits(entry.get("tmdb"))
        kind = _kind(entry.get("type"))
        if tmdb and kind in _KINDS:
            tokens.add(f"tmdb:{tmdb}#{kind}")
        imdb = _imdb(entry.get("imdb"))
        if imdb:
            tokens.add(f"imdb:{imdb}")
    return tokens


def item_tokens(item: Mapping[str, Any]) -> set[str]:
    if not isinstance(item, Mapping):
        return set()
    kind = _kind(item.get("type"))
    if kind in ("season", "episode"):
        ids = item.get("show_ids")
        kind = "show"
    else:
        ids = item.get("ids")
    if not isinstance(ids, Mapping) or kind not in _KINDS:
        return set()
    out: set[str] = set()
    tmdb = _digits(ids.get("tmdb"))
    if tmdb:
        out.add(f"tmdb:{tmdb}#{kind}")
    imdb = _imdb(ids.get("imdb"))
    if imdb:
        out.add(f"imdb:{imdb}")
    return out


def matcher(cfg: Mapping[str, Any]) -> Callable[[Mapping[str, Any]], bool] | None:
    tokens = entry_tokens(list_entries(cfg))
    if not tokens:
        return None
    return lambda item: not tokens.isdisjoint(item_tokens(item))
