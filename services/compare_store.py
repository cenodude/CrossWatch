# /services/compare_store.py
# CrossWatch - Personal settings and left out titles for the Hub Compare tab
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import json
import os
import re
import tempfile
import threading
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from cw_platform.config_base import CONFIG_BASE
from services.hub_compare import KINDS, SORTS, SOURCES, TOLERANCE, endpoint_ref, parse_ref, title_tokens

VIEWS = ("list", "grid", "slider")
SHOWS = ("different", "same", "all")
LEFT_OUT_MAX = 2000
_ACCOUNTS_MAX = 24
_OWNER_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
_TYPES = ("movie", "show", "season", "episode", "anime")
_LOCK = threading.RLock()


class CompareError(ValueError):
    pass


def _path(owner: str) -> Path:
    if not _OWNER_RE.fullmatch(str(owner or "")):
        raise CompareError("Invalid owner")
    return CONFIG_BASE() / ".cw_state" / "compare" / f"{owner}.json"


def _refs(values: Any, limit: int) -> list[str]:
    found = [parse_ref(value) for value in values if isinstance(value, str) and len(value) <= 160] if isinstance(values, list) else []
    return list(dict.fromkeys(endpoint_ref(ref) for ref in found if ref))[:limit]


def _whole(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 100000 else None


def clean_title(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    kind = str(raw.get("type") or "").strip().lower()
    title = " ".join(str(raw.get("title") or "").split())[:200]
    ids = {str(name): str(value)[:64] for name, value in (raw.get("ids") or {}).items()
           if value not in (None, "") and not isinstance(value, (Mapping, list))} if isinstance(raw.get("ids"), Mapping) else {}
    entry: dict[str, Any] = {"type": kind if kind in _TYPES else "show", "title": title}
    for field in ("year", "season", "episode"):
        number = _whole(raw.get(field))
        if number is not None:
            entry[field] = number
    if ids:
        entry["ids"] = ids
    tokens = title_tokens(entry["type"], ids, title, entry.get("year"), entry.get("season"), entry.get("episode"))
    if not tokens:
        return None
    entry["key"] = tokens[0]
    return entry


def clean(raw: Any) -> dict[str, Any]:
    src = raw if isinstance(raw, Mapping) else {}
    kinds = src.get("kinds") if isinstance(src.get("kinds"), Mapping) else {}
    left_out: dict[str, dict[str, Any]] = {}
    listed = src.get("left_out")
    for value in listed if isinstance(listed, list) else ():
        entry = clean_title(value)
        if entry:
            left_out[entry["key"]] = entry
    return {
        "accounts": _refs(src.get("accounts"), _ACCOUNTS_MAX),
        "sides": _refs(src.get("sides"), 2),
        "source": src.get("source") if src.get("source") in SOURCES else "history",
        "view": src.get("view") if src.get("view") in VIEWS else "list",
        "show": src.get("show") if src.get("show") in SHOWS else "different",
        "sort": src.get("sort") if src.get("sort") in SORTS else "difference",
        "group": src.get("group") is not False,
        "kinds": {kind: (kinds or {}).get(kind) is not False for kind in KINDS},
        "dates": src.get("dates") if src.get("dates") in TOLERANCE else "day",
        "exact": src.get("exact") is True,
        "servers": src.get("servers") is not False,
        "left_out": list(left_out.values())[-LEFT_OUT_MAX:],
    }


def load(owner: str) -> dict[str, Any]:
    try:
        with _LOCK:
            raw = _path(owner).read_text("utf-8")
        return clean(json.loads(raw))
    except (OSError, ValueError):
        return clean({})


def stamp(owner: str) -> tuple[int, int]:
    try:
        stat = _path(owner).stat()
        return stat.st_mtime_ns, stat.st_size
    except OSError:
        return 0, 0


def _save(owner: str, settings: Mapping[str, Any]) -> dict[str, Any]:
    path = _path(owner)
    cleaned = clean(settings)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(cleaned, handle, ensure_ascii=False, indent=2)
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)
    return cleaned


def update(owner: str, changes: Mapping[str, Any]) -> dict[str, Any]:
    with _LOCK:
        current = load(owner)
        wanted = {key: value for key, value in changes.items() if key in current and key != "left_out"}
        if isinstance(wanted.get("kinds"), Mapping):
            wanted["kinds"] = {**current["kinds"], **wanted["kinds"]}
        merged = clean({**current, **wanted})
        return current if merged == current else _save(owner, merged)


def leave_out(owner: str, titles: Iterable[Mapping[str, Any]]) -> list[str]:
    with _LOCK:
        current = load(owner)
        known = {entry["key"] for entry in current["left_out"]}
        added = {entry["key"]: entry for entry in (clean_title(title) for title in titles) if entry and entry["key"] not in known}
        if len(known) + len(added) > LEFT_OUT_MAX:
            raise CompareError("Too many titles")
        if added:
            _save(owner, {**current, "left_out": [*current["left_out"], *added.values()]})
        return list(added)


def put_back(owner: str, keys: Iterable[str]) -> int:
    with _LOCK:
        current = load(owner)
        gone = set(keys)
        kept = [entry for entry in current["left_out"] if entry["key"] not in gone]
        if len(kept) != len(current["left_out"]):
            _save(owner, {**current, "left_out": kept})
        return len(current["left_out"]) - len(kept)
