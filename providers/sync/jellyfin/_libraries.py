# /providers/sync/jellyfin/_libraries.py
# JELLYFIN Module for library membership lookups
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from hashlib import sha256
from threading import Lock
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import quote

from cw_platform.log_context import log_run_id

Getter = Callable[[str, Mapping[str, Any]], tuple[int, Any]]

_MAX_ITEMS = 50_000
_AMBIGUOUS = object()


class LibraryLookupError(RuntimeError):
    pass


class _Server:
    __slots__ = ("folders", "denied", "checked", "items", "run", "lock")

    def __init__(self) -> None:
        self.folders: dict[str, tuple[str, ...]] | None = None
        self.denied = False
        self.checked: set[str] = set()
        self.items: dict[str, str | None] = {}
        self.run = ""
        self.lock = Lock()


_SERVERS: dict[tuple[str, str], _Server] = {}
_SERVERS_LOCK = Lock()


def server_key(server: Any, credential: Any, user_id: Any = "") -> tuple[str, str]:
    token = sha256(f"{credential or ''}|{str(user_id or '').strip().lower()}".encode()).hexdigest()[:16]
    return str(server or "").strip().rstrip("/").lower(), token


def _state(key: tuple[str, str]) -> _Server:
    state = _SERVERS.get(key)
    if state is None:
        with _SERVERS_LOCK:
            state = _SERVERS.setdefault(key, _Server())
    return state


def client_getter(client: Any) -> Getter:
    def get(path: str, params: Mapping[str, Any]) -> tuple[int, Any]:
        try:
            response = client.get(path, params=dict(params))
        except Exception:
            return 0, None
        status = int(getattr(response, "status_code", 0) or 0)
        if status != 200:
            return status, None
        try:
            return status, response.json()
        except Exception:
            return 0, None
    return get


def adapter_key(adapter: Any) -> tuple[str, str]:
    cfg = getattr(adapter, "cfg", None)
    return server_key(getattr(cfg, "server", ""), getattr(cfg, "access_token", ""), getattr(cfg, "user_id", ""))


def _norm(path: Any) -> str:
    text = str(path or "").strip().replace("\\", "/")
    while len(text) > 1 and text.endswith("/"):
        text = text[:-1]
    return text.casefold()


def _read_folders(get: Getter) -> dict[str, tuple[str, ...]] | None:
    status, body = get("/Library/VirtualFolders", {})
    if status in (401, 403):
        raise PermissionError(status)
    if status != 200 or not isinstance(body, list):
        return None
    out: dict[str, tuple[str, ...]] = {}
    for row in body:
        if not isinstance(row, Mapping):
            continue
        lib_id = str(row.get("ItemId") or row.get("Id") or "").strip()
        locations = row.get("Locations") or []
        if not lib_id or not isinstance(locations, (list, tuple)):
            continue
        out[lib_id] = tuple(sorted({_norm(loc) for loc in locations if _norm(loc)}))
    return out


def _load_folders(state: _Server, get: Getter, *, again: bool = False) -> dict[str, tuple[str, ...]] | None:
    if state.denied:
        return None
    if state.folders is not None and not again:
        return state.folders
    with state.lock:
        if state.folders is not None and not again:
            return state.folders
        try:
            folders = _read_folders(get)
        except PermissionError:
            state.denied = True
            return None
        state.run = log_run_id.get()
        if folders is not None:
            if state.folders is not None and folders != state.folders:
                state.items.clear()
            if folders != state.folders:
                state.checked.clear()
            state.folders = folders
        return state.folders


def _match(folders: Mapping[str, tuple[str, ...]], path: str) -> Any:
    best_len = -1
    best: set[str] = set()
    for lib_id, locations in folders.items():
        for loc in locations:
            if path != loc and not path.startswith(loc + "/") and loc != "/":
                continue
            if len(loc) > best_len:
                best_len, best = len(loc), {lib_id}
            elif len(loc) == best_len:
                best.add(lib_id)
    if len(best) > 1:
        return _AMBIGUOUS
    return next(iter(best), None)


def _ancestors(get: Getter, user_id: str, item_id: str) -> str | None:
    status, body = get(f"/Items/{quote(item_id, safe='')}/Ancestors", {"userId": user_id})
    if status != 200 or not isinstance(body, list):
        raise LibraryLookupError(f"jellyfin_library_ancestors_{status or 'invalid'}")
    for row in body:
        if isinstance(row, Mapping) and str(row.get("Type") or "") == "CollectionFolder" and row.get("Id"):
            return str(row["Id"])
    return None


def _remember(state: _Server, item_id: str, lib_id: str | None) -> None:
    if len(state.items) >= _MAX_ITEMS:
        state.items.clear()
    state.items[item_id] = lib_id


def library_of(
    key: tuple[str, str],
    get: Getter,
    user_id: str,
    row: Mapping[str, Any],
    *,
    ancestors: bool = True,
) -> str | None:
    item_id = str(row.get("Id") or "").strip()
    if not item_id:
        raise LibraryLookupError("jellyfin_library_missing_item_id")
    state = _state(key)
    run = log_run_id.get()
    if run and run != state.run and state.folders is not None and not state.denied:
        state.run = run
        _load_folders(state, get, again=True)
    if item_id in state.items:
        return state.items[item_id]
    path = _norm(row.get("Path"))
    found: Any = None
    if path:
        folders = _load_folders(state, get)
        if folders:
            found = _match(folders, path)
            if isinstance(found, str):
                return found
    if not ancestors:
        return None
    lib_id = _ancestors(get, str(user_id or ""), item_id)
    if path and found is None and lib_id and not state.denied and lib_id not in state.checked:
        _load_folders(state, get, again=True)
        state.checked.add(lib_id)
    _remember(state, item_id, lib_id)
    return lib_id


def library_folders(key: tuple[str, str], get: Getter) -> dict[str, tuple[str, ...]] | None:
    return _load_folders(_state(key), get)


def libraries_of(
    key: tuple[str, str],
    get: Getter,
    user_id: str,
    rows: Iterable[Mapping[str, Any]],
) -> dict[str, str | None]:
    out: dict[str, str | None] = {}
    for row in rows:
        item_id = str(row.get("Id") or "").strip()
        if item_id and item_id not in out:
            out[item_id] = library_of(key, get, user_id, row)
    return out


def adapter_library_of(adapter: Any, row: Mapping[str, Any]) -> str | None:
    cfg = getattr(adapter, "cfg", None)
    return library_of(adapter_key(adapter), client_getter(adapter.client), str(getattr(cfg, "user_id", "") or ""), row)


def forget(key: tuple[str, str] | None = None) -> None:
    with _SERVERS_LOCK:
        if key is None:
            _SERVERS.clear()
        else:
            _SERVERS.pop(key, None)
