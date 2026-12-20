# /services/hub_tracker.py
# CrossWatch - CW Tracker status and notes on Hub rows
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from cw_platform.access_policy import profile_instances_map, request_user, user_can_access_instance
from cw_platform.provider_instances import list_instance_ids, normalize_instance_id
from cw_platform.config_base import CONFIG
from cw_platform.tracker_store import NOTE_STATUSES, TrackerStore, TrackerUnreadable, note_title_key, tracker_context

_SHOW_TYPES = {"show", "shows", "tv", "series", "season", "episode", "anime", "anime_episode"}


def _profile(cfg: Mapping[str, Any], request: Any, requested: Any = "") -> str:
    from api.appAuthAPI import effective_request_profile_id

    return str(effective_request_profile_id(dict(cfg), request, requested) or "").strip()


def _chosen(cfg: Mapping[str, Any], user: Any, admin: bool, chosen: Any) -> str:
    wanted = normalize_instance_id(chosen) if str(chosen or "").strip() else ""
    known = {normalize_instance_id(raw) for raw in list_instance_ids(cfg, "crosswatch") or ["default"]}
    if wanted not in known or not user_can_access_instance(cfg, None if admin else user, "CROSSWATCH", wanted):
        return ""
    return wanted


def tracker_instance(cfg: Mapping[str, Any], request: Any, requested: Any = "", chosen: Any = "") -> str:
    user = request_user(request) if request is not None else None
    admin = not isinstance(user, Mapping) or bool(user.get("is_admin"))
    picked = _chosen(cfg, user, admin, chosen)
    if picked:
        return picked
    profile = _profile(cfg, request, requested)
    if profile:
        found = profile_instances_map(cfg, profile).get("CROSSWATCH") or []
        instance = found[0] if found else ""
    else:
        instance = "default" if admin else ""
    if not instance or not user_can_access_instance(cfg, None if admin else user, "CROSSWATCH", instance):
        return ""
    return instance


def tracker_store(cfg: Mapping[str, Any], instance: str) -> TrackerStore | None:
    if not instance:
        return None
    _, root = tracker_context(cfg, CONFIG, instance)
    store = TrackerStore(root)
    return store if store.db_path.exists() else None


def revision(cfg: Mapping[str, Any], request: Any, requested: Any = "", chosen: Any = "") -> str:
    store = tracker_store(cfg, tracker_instance(cfg, request, requested, chosen))
    if store is None:
        return ""
    try:
        return store.revision()
    except TrackerUnreadable:
        return ""


def _text(value: Any) -> str:
    return str(value or "").strip()


def _ids(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _identity(item: Mapping[str, Any]) -> dict[str, Any]:
    ids = _ids(item.get("ids"))
    kind = _text(item.get("type") or item.get("media_type")).lower()
    if kind in _SHOW_TYPES:
        show_ids = {**_ids(ids.get("show_ids")), **_ids(item.get("show_ids"))}
        own = kind in {"show", "shows", "tv", "series", "anime"}
        tmdb = _text(show_ids.get("tmdb") or item.get("tmdb_show") or item.get("show_tmdb") or ((ids.get("tmdb") or item.get("tmdb")) if own else ""))
        title = _text(item.get("series_title") or item.get("show_title") or item.get("title"))
        year = item.get("series_year") if not own else item.get("year")
        keys = [note_title_key({"show": True, "tmdb": tmdb})] if tmdb else []
        if title:
            keys.append(note_title_key({"show": True, "title": title}))
        return {"keys": keys, "type": "show", "title": title, "year": year, "tmdb": tmdb}
    tmdb = _text(item.get("tmdb") or ids.get("tmdb"))
    imdb = _text(ids.get("imdb") or item.get("imdb"))
    keys = []
    if tmdb:
        keys.append(note_title_key({"tmdb": tmdb}))
    if imdb:
        keys.append(note_title_key({"imdb": imdb}))
    return {"keys": keys, "type": "movie", "title": _text(item.get("title")), "year": item.get("year"), "tmdb": tmdb}


def instances(cfg: Mapping[str, Any], request: Any) -> list[dict[str, str]]:
    from api.trackerAPI import _instances, _user

    return _instances(cfg, _user(request))


def attach_notes(cfg: Mapping[str, Any], request: Any, items: Iterable[Any], requested: Any = "", chosen: Any = "") -> dict[str, Any] | None:
    instance = tracker_instance(cfg, request, requested, chosen)
    store = tracker_store(cfg, instance)
    if store is None:
        return None
    rows = [(item, _identity(item)) for item in items if isinstance(item, dict)]
    try:
        notes = store.notes_for(key for _, ident in rows for key in ident["keys"])
    except TrackerUnreadable:
        return None
    for item, ident in rows:
        if not ident["keys"]:
            continue
        key = next((key for key in ident["keys"] if key in notes), ident["keys"][0])
        note = notes.get(key) or {}
        year = ident["year"] if isinstance(ident["year"], int) else None
        item["cw_note"] = {
            "key": key,
            "status": _text(note.get("status")),
            "notes": bool(_text(note.get("notes")) or note.get("tags")),
            "type": ident["type"],
            "title": ident["title"],
            "year": year,
            "tmdb": ident["tmdb"],
        }
    from cw_platform.tracker_automation import instance_options

    options = instance_options(cfg, instance)
    return {"instance": instance, "tags": _tags(store), "instances": instances(cfg, request), "automatic_status": bool(options.get("automatic_status")),
            "month_review": bool(options.get("month_review")), "wrapped": bool(options.get("wrapped"))}


def _tags(store: TrackerStore) -> list[str]:
    try:
        return [str(row["tag"]) for row in store.note_summary().get("tags") or []]
    except TrackerUnreadable:
        return []


def note_targets(cfg: Mapping[str, Any], instance: str, items: Iterable[Any]) -> dict[str, dict[str, Any]]:
    store = tracker_store(cfg, instance)
    if store is None:
        return {}
    rows = [_identity(item) for item in items if isinstance(item, Mapping)]
    try:
        notes = store.notes_for(key for ident in rows for key in ident["keys"])
    except TrackerUnreadable:
        return {}
    out: dict[str, dict[str, Any]] = {}
    for ident in rows:
        if not ident["keys"]:
            continue
        key = next((key for key in ident["keys"] if key in notes), ident["keys"][0])
        out.setdefault(key, {"title": ident["title"], "year": ident["year"] if isinstance(ident["year"], int) else None})
    return out


def note_matcher(cfg: Mapping[str, Any], request: Any, requested: Any = "", status: Any = "", tag: Any = "", chosen: Any = "") -> Callable[[Any], bool] | None:
    wanted = str(status or "").strip()
    wanted = wanted if wanted in (*NOTE_STATUSES, "none") else ""
    label = " ".join(str(tag or "").split())[:40]
    if not wanted and not label:
        return None
    store = tracker_store(cfg, tracker_instance(cfg, request, requested, chosen))
    if store is None:
        return None
    rows: list[tuple[str, dict[str, Any], int]] = []
    try:
        while True:
            total, batch = store.notes(tag=label, offset=len(rows), limit=200)
            rows.extend(batch)
            if not batch or len(rows) >= total:
                break
    except TrackerUnreadable:
        return None
    by_key = {key: note for key, note, _ in rows}
    by_title = {(str(note.get("type") or ""), _text(note.get("title")).lower()): note for _, note, _ in rows if note.get("title")}

    def find(item: Any) -> Mapping[str, Any] | None:
        ident = _identity(item)
        found = next((by_key[key] for key in ident["keys"] if key in by_key), None)
        if found is None and not ident["tmdb"] and ident["title"]:
            found = by_title.get((ident["type"], ident["title"].lower()))
        return found

    def keep(item: Any) -> bool:
        if not isinstance(item, Mapping):
            return False
        note = find(item)
        if label and note is None:
            return False
        current = _text((note or {}).get("status"))
        if wanted == "none":
            return not current
        return not wanted or current == wanted

    return keep


def reviews(cfg: Mapping[str, Any], request: Any, requested: Any = "", chosen: Any = "") -> dict[str, Any]:
    from cw_platform.tracker_automation import instance_options
    from services.tracker_month import available_month_review, available_wrapped

    instance = tracker_instance(cfg, request, requested, chosen)
    store = tracker_store(cfg, instance)
    if store is None:
        return {"instance": ""}
    options = instance_options(cfg, instance)
    try:
        month = available_month_review(store, cfg) if options.get("month_review") else {}
        wrapped = available_wrapped(store, cfg) if options.get("wrapped") else {}
    except (TrackerUnreadable, OSError):
        month, wrapped = {}, {}
    month = month or {}
    return {"instance": instance, "review_month": month.get("month") or "", "month_titles": month.get("titles") or [], "wrapped": wrapped or {}}
