# /services/activity.py
# CrossWatch - Local Recent Activity Log
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import hashlib
import json
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from _logging import log as BASE_LOG
from cw_platform.config_base import state_dir as cw_state_dir
from cw_platform.local_db import activity as sqlite_activity
from cw_platform.local_db import crosswatch_db_path

LOG = BASE_LOG.child("ACTIVITY")
DEFAULT_LIMIT = 1000
GROUP_WINDOW_SECONDS = 120
_LOCK = threading.RLock()


def state_dir() -> Path:
    return cw_state_dir()


def activity_path() -> Path:
    return crosswatch_db_path(_activity_base_path())


def _activity_base_path() -> Path:
    path = state_dir()
    return path.parent if path.name == ".cw_state" else path


def _now() -> int:
    return int(time.time())


def _as_int(value: Any) -> int | None:
    try:
        if value is None or isinstance(value, bool):
            return None
        text = str(value).strip()
        if not text:
            return None
        return int(float(text))
    except Exception:
        return None


def _compact_dict(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        return {}
    out: dict[str, Any] = {}
    for k, v in value.items():
        key = str(k or "").strip()
        if not key or v in (None, ""):
            continue
        if isinstance(v, (str, int, float, bool)):
            out[key] = v
    return out


def _nested_dict(item: Mapping[str, Any], key: str) -> dict[str, Any]:
    value = item.get(key)
    if not isinstance(value, Mapping):
        return {}
    return {str(k): v for k, v in value.items()}


def _nested_text(item: Mapping[str, Any], key: str, *fields: str) -> str:
    nested = _nested_dict(item, key)
    for field in fields:
        value = str(nested.get(field) or "").strip()
        if value:
            return value
    return ""


def _item_media_type(item: Mapping[str, Any]) -> str:
    media_type = str(item.get("type") or item.get("media_type") or "").strip().lower()
    if media_type in {"movie", "episode"}:
        return media_type
    if isinstance(item.get("episode"), Mapping):
        return "episode"
    if isinstance(item.get("movie"), Mapping):
        return "movie"
    return media_type


def _item_title(item: Mapping[str, Any], media_type: str) -> Any:
    if media_type == "episode":
        return (
            item.get("series_title")
            or item.get("show_title")
            or _nested_text(item, "show", "title", "name")
            or _nested_text(item, "series", "title", "name")
            or item.get("title")
        )
    return item.get("title") or item.get("name") or _nested_text(item, "movie", "title", "name")


def _item_year(item: Mapping[str, Any], media_type: str) -> Any:
    if item.get("year") or item.get("series_year"):
        return item.get("year") or item.get("series_year")
    if media_type == "episode":
        return _nested_dict(item, "show").get("year") or _nested_dict(item, "series").get("year")
    return _nested_dict(item, "movie").get("year")


def _item_season(item: Mapping[str, Any]) -> Any:
    season = item.get("season")
    if isinstance(season, Mapping):
        return season.get("number")
    return season or _nested_dict(item, "episode").get("season")


def _item_episode(item: Mapping[str, Any]) -> Any:
    episode = item.get("episode")
    if isinstance(episode, Mapping):
        return episode.get("number")
    return episode or item.get("number")


def _item_activity_ids(item: Mapping[str, Any], media_type: str) -> dict[str, Any]:
    if media_type == "episode":
        show_ids = {**_compact_dict(_nested_dict(item, "ids").get("show_ids")), **_compact_dict(item.get("show_ids"))}
        for key in ("show", "series"):
            nested_ids = _compact_dict(_nested_dict(item, key).get("ids"))
            if nested_ids:
                show_ids = {**nested_ids, **show_ids}
        if show_ids:
            return {**show_ids, **{f"{key}_show": value for key, value in show_ids.items() if key in {"tmdb", "imdb", "tvdb", "trakt"}}}
    ids = _compact_dict(item.get("ids"))
    if media_type == "episode":
        ids["cw_scope"] = "episode"
    if not ids and media_type == "movie":
        ids = _compact_dict(_nested_dict(item, "movie").get("ids"))
    return ids


def _event_id(item: Mapping[str, Any]) -> str:
    stable = {
        "kind": item.get("kind"),
        "method": item.get("method"),
        "source": item.get("source"),
        "source_instance": item.get("source_instance"),
        "target": item.get("target"),
        "target_instance": item.get("target_instance"),
        "media_type": item.get("media_type"),
        "title": item.get("title"),
        "year": item.get("year"),
        "season": item.get("season"),
        "episode": item.get("episode"),
        "status": item.get("status"),
        "event": item.get("event"),
        "watched_at": item.get("watched_at"),
        "ids": item.get("ids"),
    }
    raw = json.dumps(stable, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:24]


def _target_ref(item: Mapping[str, Any]) -> dict[str, str]:
    return {
        "target": str(item.get("target") or "").strip().lower(),
        "target_instance": str(item.get("target_instance") or "default").strip() or "default",
    }


def _target_key(target: Mapping[str, Any]) -> tuple[str, str]:
    return (
        str(target.get("target") or "").strip().lower(),
        str(target.get("target_instance") or "default").strip() or "default",
    )


def _group_key(item: Mapping[str, Any]) -> tuple[Any, ...]:
    kind = str(item.get("kind") or "").strip().lower()
    event = str(item.get("event") or "").strip().lower()
    is_scrobble_stop = kind == "scrobble" and event == "scrobble_stop"
    ids = item.get("ids") if isinstance(item.get("ids"), Mapping) else {}
    ids_key = "" if is_scrobble_stop else json.dumps(ids, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return (
        kind,
        str(item.get("method") or "").strip().lower(),
        event,
        str(item.get("status") or "").strip().lower(),
        str(item.get("source") or "").strip().lower(),
        str(item.get("source_instance") or "default").strip() or "default",
        str(item.get("media_type") or "").strip().lower(),
        str(item.get("title") or "").strip().lower(),
        _as_int(item.get("year")),
        _as_int(item.get("season")),
        _as_int(item.get("episode")),
        None if is_scrobble_stop else _as_int(item.get("progress")),
        str(item.get("account") or "").strip().lower(),
        ids_key,
    )


def _event_ts(item: Mapping[str, Any]) -> int:
    return _as_int(item.get("captured_at")) or _as_int(item.get("watched_at")) or 0


def _group_route_fanout(items: Iterable[Mapping[str, Any]], *, include_ids: bool = False) -> list[dict[str, Any]]:
    groups: list[dict[str, Any]] = []
    open_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    seen_targets: dict[int, set[tuple[str, str]]] = {}

    for raw in items or []:
        if not isinstance(raw, Mapping):
            continue
        item = dict(raw)
        key = _group_key(item)
        ts = _event_ts(item)
        group = open_by_key.get(key)
        group_ts = _event_ts(group) if group else 0
        if group is None or abs(ts - group_ts) > GROUP_WINDOW_SECONDS:
            target = _target_ref(item)
            item["targets"] = [target] if target["target"] else []
            if include_ids:
                item["event_ids"] = [str(item["id"])]
            groups.append(item)
            open_by_key[key] = item
            seen_targets[id(item)] = {_target_key(target)} if target["target"] else set()
            continue

        if include_ids:
            group["event_ids"].append(str(item["id"]))
        target = _target_ref(item)
        if target["target"]:
            target_key = _target_key(target)
            targets_seen = seen_targets.setdefault(id(group), set())
            if target_key not in targets_seen:
                group.setdefault("targets", []).append(target)
                targets_seen.add(target_key)

    return groups


def add_event(event: Mapping[str, Any], *, limit: int = DEFAULT_LIMIT) -> dict[str, Any] | None:
    media_type = str(event.get("media_type") or "").strip().lower()
    if media_type not in {"movie", "episode"}:
        return None

    captured_at = _as_int(event.get("captured_at")) or _now()
    item: dict[str, Any] = {
        "kind": str(event.get("kind") or "activity").strip().lower() or "activity",
        "method": str(event.get("method") or "").strip().lower(),
        "event": str(event.get("event") or "").strip().lower(),
        "status": str(event.get("status") or "ok").strip().lower() or "ok",
        "source": str(event.get("source") or "").strip().lower(),
        "source_instance": str(event.get("source_instance") or "default").strip() or "default",
        "target": str(event.get("target") or "").strip().lower(),
        "target_instance": str(event.get("target_instance") or "default").strip() or "default",
        "media_type": media_type,
        "title": str(event.get("title") or "").strip(),
        "year": _as_int(event.get("year")),
        "season": _as_int(event.get("season")) if media_type == "episode" else None,
        "episode": _as_int(event.get("episode")) if media_type == "episode" else None,
        "progress": _as_int(event.get("progress")),
        "account": str(event.get("account") or "").strip(),
        "watched_at": _as_int(event.get("watched_at")) or captured_at,
        "captured_at": captured_at,
        "ids": _compact_dict(event.get("ids")),
    }

    if not item["title"]:
        item["title"] = "Untitled"

    item["id"] = str(event.get("id") or "").strip() or _event_id(item)

    with _LOCK:
        cap = max(1, int(limit or DEFAULT_LIMIT))
        sqlite_activity.save_event(_activity_base_path(), item, limit=cap)
    return item


def record_scrobble_event(
    ev: Any,
    *,
    source: str,
    target: str,
    status: str = "ok",
    target_instance: str = "default",
    source_instance: str = "default",
    progress: Any = None,
    captured_at: int | None = None,
    method: str | None = None,
) -> dict[str, Any] | None:
    action = str(getattr(ev, "action", "") or "").strip().lower()
    if action != "stop":
        return None
    media_type = str(getattr(ev, "media_type", "") or "").strip().lower()
    if media_type not in {"movie", "episode"}:
        return None
    if status == "ok" and (getattr(ev, "raw", None) or {}).get("_cw_episode_group_delivery"):
        from cw_platform.scrobble_ack import confirm_scrobble

        confirm_scrobble(ev, target, target_instance)
    raw = getattr(ev, "raw", None)
    if not method and isinstance(raw, Mapping):
        method = str(raw.get("_cw_activity_method") or "").strip().lower() or None
    method = str(method or "watcher").strip().lower() or "watcher"
    result = add_event(
        {
            "kind": "scrobble",
            "method": method,
            "event": "scrobble_stop",
            "status": status,
            "source": source,
            "source_instance": source_instance,
            "target": target,
            "target_instance": target_instance,
            "media_type": media_type,
            "title": getattr(ev, "title", None),
            "year": getattr(ev, "year", None),
            "season": getattr(ev, "season", None),
            "episode": getattr(ev, "number", None),
            "progress": progress if progress is not None else getattr(ev, "progress", None),
            "account": getattr(ev, "account", None),
            "watched_at": captured_at or _now(),
            "captured_at": captured_at or _now(),
            "ids": getattr(ev, "ids", None) or {},
        }
    )
    if result is not None:
        try:
            from api.dashboardAPI import warm_dashboard_widgets

            warm_dashboard_widgets()
        except Exception:
            pass
    try:
        from cw_platform.event_archive.playback_recorder import archive_event

        ev = archive_event(ev)
        if method == "webhook":
            from cw_platform.event_archive import record_webhook

            record_webhook(
                event_type="scrobble_completed" if status == "ok" else "scrobble_failed",
                source_provider=source,
                source_instance=source_instance,
                destination_provider=target,
                destination_instance=target_instance,
                media_type=media_type,
                ids=getattr(ev, "ids", None) or {},
                account=getattr(ev, "account", None),
                progress=progress if progress is not None else getattr(ev, "progress", None),
                session_key=getattr(ev, "session_key", None),
                title=getattr(ev, "title", None),
                year=getattr(ev, "year", None),
                season=getattr(ev, "season", None),
                episode=getattr(ev, "number", None),
                reason=None if status == "ok" else status,
            )
        else:
            from cw_platform.event_archive import record_watch

            record_watch(
                ev,
                action="stop",
                source_provider=source,
                source_instance=source_instance,
                destination_provider=target,
                destination_instance=target_instance,
                status="ok" if status == "ok" else "fail",
                progress=progress if progress is not None else getattr(ev, "progress", None),
            )
    except Exception:
        pass
    return result


def list_events(
    *,
    limit: int = 100,
    offset: int = 0,
    media_type: str = "all",
    status: str = "all",
    kind: str = "all",
    query: str = "",
    since: int | None = None,
    group_routes: bool = True,
) -> dict[str, Any]:
    with _LOCK:
        items = sqlite_activity.list_events(
            _activity_base_path(),
            media_type=media_type,
            status=status,
            kind=kind,
            query=query,
            since=_as_int(since),
        )

    display_items = _group_route_fanout(items) if group_routes else items
    start = max(0, int(offset or 0))
    cap = max(1, min(DEFAULT_LIMIT, int(limit or 100)))
    page = display_items[start:start + cap]
    return {
        "ok": True,
        "items": page,
        "total": len(display_items),
        "offset": start,
        "limit": cap,
        "has_more": start + cap < len(display_items),
        "path": str(activity_path()),
    }


def clear_events(*, kind: str | None = None) -> dict[str, Any]:
    path = activity_path()
    wanted = str(kind or "").strip().lower()
    with _LOCK:
        try:
            result = sqlite_activity.clear_events(_activity_base_path(), kind=wanted or None)
            return {
                "ok": True,
                "path": str(path),
                "existed": bool(result.get("existed")),
                "kind": wanted,
                "removed": int(result.get("removed") or 0),
                "remaining": int(result.get("remaining") or 0),
            }
        except Exception as e:
            LOG.error(f"failed to clear activity log: {type(e).__name__}: {e}")
            return {"ok": False, "error": "clear_activity_failed"}


def remove_scrobble_events(event_ids: list[str], *, allowed: Callable[[Mapping[str, Any]], bool]) -> dict[str, Any]:
    wanted = set(event_ids)
    with _LOCK:
        items = [item for item in sqlite_activity.list_events(_activity_base_path(), status="ok")
                 if item.get("kind") in {"scrobble", "history_sync"}]
        by_id = {str(item["id"]): item for item in items}
        selected: list[str] = []
        groups = 0
        for group in _group_route_fanout(items, include_ids=True):
            if not wanted.intersection(group["event_ids"]):
                continue
            permitted = [key for key in group["event_ids"] if allowed(by_id[key])]
            if not permitted:
                raise PermissionError("profile_scope_denied")
            selected.extend(permitted)
            groups += 1
        removed = sqlite_activity.remove_events(_activity_base_path(), selected)
    if removed:
        from services.hub_changes import mark_changed

        for key in selected:
            item = by_id[key]
            for side in ("source", "target"):
                mark_changed(str(item.get(side) or ""), str(item.get(f"{side}_instance") or "default"))
    return {"ok": True, "removed": groups if removed else 0, "events_removed": removed}


def clear_scrobble_events() -> dict[str, Any]:
    return clear_events(kind="scrobble")


def record_history_sync_items(
    items: Iterable[Mapping[str, Any]],
    *,
    source: str,
    target: str,
    status: str = "ok",
    target_instance: str = "default",
    source_instance: str = "default",
) -> None:
    for item in items or []:
        if not isinstance(item, Mapping):
            continue
        media_type = _item_media_type(item)
        if media_type not in {"movie", "episode"}:
            continue
        add_event(
            {
                "kind": "history_sync",
                "event": "history_add",
                "status": status,
                "source": source,
                "source_instance": source_instance,
                "target": target,
                "target_instance": target_instance,
                "media_type": media_type,
                "title": _item_title(item, media_type),
                "year": _item_year(item, media_type),
                "season": _item_season(item),
                "episode": _item_episode(item),
                "progress": 100,
                "watched_at": item.get("watched_at"),
                "ids": _item_activity_ids(item, media_type),
            }
        )
