# services/request_servers/service.py
# CrossWatch - Request server settings, access, selection and requests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any

from cw_platform.access_policy import user_can_access_instance
from cw_platform.modules_registry import REQUEST_SERVERS
from cw_platform.provider_instances import get_instance_block, list_instance_ids, normalize_instance_id, place_display_label
from cw_platform.value_coercion import coerce_bool
from services.request_servers import radarr, sonarr
from services.request_servers.base import (
    ADDED,
    AVAILABLE,
    FAILED,
    MISSING,
    NOT_MONITORED,
    REQUESTED,
    UNCERTAIN_CODES,
    Choices,
    Client,
    RequestServerError,
    Result,
    Title,
    as_int,
    is_configured,
    normalize_server_url,
)
from services.request_servers.radarr import Radarr
from services.request_servers.servarr import epoch
from services.request_servers.sonarr import Sonarr

CLIENTS: dict[str, type[Client]] = {"radarr": Radarr, "sonarr": Sonarr}
MEDIA_KINDS = {"movie": ("radarr",), "show": ("sonarr",)}
USES = ("standard", "4k", "anime")
MASKS = frozenset("*•")
CONNECTION_KEYS = ("server_url", "api_key", "verify_ssl")
SEARCHED = 100
SEARCHED_WITHIN = 24 * 60 * 60
MOMENT = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z")


@dataclass(frozen=True)
class Server:
    kind: str
    instance: str
    label: str
    block: dict[str, Any]

    @property
    def uses(self) -> tuple[str, ...]:
        uses = tuple(use for use in USES if use in (self.block.get("use_for") or []))
        return uses or ("standard",)

    def client(self) -> Any:
        return CLIENTS[self.kind](self.block)


def server_kind(value: Any) -> str:
    kind = str(value or "").strip().lower()
    return kind if kind in REQUEST_SERVERS else ""


def server_block(cfg: Mapping[str, Any], kind: str, instance: Any = None) -> dict[str, Any]:
    block = get_instance_block(cfg, kind, instance) if isinstance(cfg.get(kind), dict) else {}
    return {key: value for key, value in block.items() if key != "instances"}


def get_server(cfg: Mapping[str, Any], kind: Any, instance: Any = None) -> Server | None:
    name = server_kind(kind)
    if not name:
        return None
    inst = normalize_instance_id(instance)
    block = server_block(cfg, name, inst)
    if not is_configured(block):
        return None
    return Server(name, inst, place_display_label(cfg, name, REQUEST_SERVERS[name], inst), block)


def list_servers(cfg: Mapping[str, Any], *kinds: str) -> list[Server]:
    out: list[Server] = []
    for kind in kinds or tuple(REQUEST_SERVERS):
        for instance in list_instance_ids(cfg, kind):
            server = get_server(cfg, kind, instance)
            if server is not None:
                out.append(server)
    return out


def servers_for(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, media_type: str) -> list[Server]:
    return [server for server in list_servers(cfg, *MEDIA_KINDS.get(media_type, ())) if user_can_access_instance(cfg, user, server.kind, server.instance)]


def preselect(servers: list[Server], *, anime: bool = False) -> list[Server]:
    if len(servers) == 1:
        return list(servers)
    for use in (("anime", "standard") if anime else ("standard",)):
        match = next((server for server in servers if use in server.uses), None)
        if match is not None:
            return [match]
    return []


def clean_settings(kind: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if "use_for" in payload:
        raw = payload.get("use_for")
        out["use_for"] = [use for use in USES if use in (raw if isinstance(raw, list) else [])] or ["standard"]
    if "root_folder" in payload:
        out["root_folder"] = str(payload.get("root_folder") or "").strip()[:500]
    if "quality_profile_id" in payload:
        out["quality_profile_id"] = max(0, as_int(payload.get("quality_profile_id")))
    if "tags" in payload:
        raw_tags = payload.get("tags")
        out["tags"] = sorted({as_int(tag) for tag in raw_tags if as_int(tag) > 0}) if isinstance(raw_tags, list) else []
    if "search_on_add" in payload:
        out["search_on_add"] = coerce_bool(payload.get("search_on_add"), True)
    choices = {"radarr": radarr.MONITOR_CHOICES, "sonarr": sonarr.MONITOR_CHOICES}[kind]
    if payload.get("monitor") in choices:
        out["monitor"] = payload["monitor"]
    if kind == "radarr" and payload.get("minimum_availability") in radarr.AVAILABILITY_CHOICES:
        out["minimum_availability"] = payload["minimum_availability"]
    if kind == "sonarr":
        if payload.get("series_type") in sonarr.SERIES_TYPES:
            out["series_type"] = payload["series_type"]
        if "season_folders" in payload:
            out["season_folders"] = coerce_bool(payload.get("season_folders"), True)
        if "dropped_from" in payload:
            raw_tracker = str(payload.get("dropped_from") or "").strip()[:80]
            out["dropped_from"] = normalize_instance_id(raw_tracker) if raw_tracker else ""
    return out


def is_masked(value: Any) -> bool:
    text = str(value or "").strip()
    return bool(text) and set(text) <= MASKS


def merge_connection(block: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(block)
    if "server_url" in payload:
        out["server_url"] = normalize_server_url(payload.get("server_url"))
    key = str(payload.get("api_key") or "").strip()
    if key and not is_masked(key):
        out["api_key"] = key
    if "verify_ssl" in payload:
        out["verify_ssl"] = coerce_bool(payload.get("verify_ssl"), False)
    old, new = normalize_server_url(block.get("server_url")), normalize_server_url(out.get("server_url"))
    if str(block.get("api_key") or "").strip() and old and new != old and not (key and not is_masked(key)):
        raise RequestServerError("api_key_again")
    return out


def settings_of(kind: str, block: Mapping[str, Any]) -> dict[str, Any]:
    from cw_platform.config_base import DEFAULT_CFG

    defaults = {key: value for key, value in DEFAULT_CFG[kind].items() if key not in CONNECTION_KEYS}
    return {**defaults, **{key: value for key, value in block.items() if key in defaults}}


def missing_settings(block: Mapping[str, Any], options: Mapping[str, Any]) -> list[str]:
    out: list[str] = []
    folder, profile = str(block.get("root_folder") or ""), as_int(block.get("quality_profile_id"))
    folders = {str(row.get("path") or "") for row in options.get("root_folders") or []}
    profiles = {as_int(row.get("id")) for row in options.get("quality_profiles") or []}
    tags = {as_int(row.get("id")) for row in options.get("tags") or []}
    if not folder:
        out.append("root_folder_required")
    elif folder not in folders:
        out.append("root_folder_missing")
    if not profile:
        out.append("quality_profile_required")
    elif profile not in profiles:
        out.append("quality_profile_missing")
    if {as_int(tag) for tag in block.get("tags") or []} - tags:
        out.append("tag_missing")
    return out


def carry_settings(block: dict[str, Any], options: Mapping[str, Any]) -> None:
    problems = set(missing_settings(block, options))
    folders = [str(row.get("path") or "") for row in options.get("root_folders") or []]
    if problems & {"root_folder_required", "root_folder_missing"}:
        block["root_folder"] = folders[0] if len(folders) == 1 else ""
    if "quality_profile_missing" in problems:
        block["quality_profile_id"] = 0
    if "tag_missing" in problems:
        block["tags"] = []


def setup_needed(block: Mapping[str, Any]) -> bool:
    return not str(block.get("root_folder") or "").strip() or as_int(block.get("quality_profile_id")) <= 0


def server_row(server: Server) -> dict[str, Any]:
    return {
        "kind": server.kind,
        "instance": server.instance,
        "label": server.label,
        "uses": list(server.uses),
        "setup_needed": setup_needed(server.block),
    }


def server_choices(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, media_type: str, tmdb: Any = None) -> list[dict[str, Any]]:
    servers = servers_for(cfg, user, media_type)
    anime = False
    if as_int(tmdb) and any("anime" in server.uses for server in servers):
        from api.manualAPI import _manual_title_is_anime

        anime = bool(_manual_title_is_anime(dict(cfg), media_type, as_int(tmdb)))
    chosen = {(server.kind, server.instance) for server in preselect(servers, anime=anime)}
    return [{**server_row(server), "preselected": (server.kind, server.instance) in chosen} for server in servers]


def is_admin(user: Mapping[str, Any] | None) -> bool:
    return not isinstance(user, Mapping) or bool(user.get("is_admin"))


def _allowed_server(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, media_type: str) -> Server:
    server = get_server(cfg, kind, instance)
    if server is None:
        raise RequestServerError("not_configured")
    if not user_can_access_instance(cfg, user, server.kind, server.instance):
        raise RequestServerError("not_assigned")
    if server.kind not in MEDIA_KINDS.get(media_type, ()):
        raise RequestServerError("wrong_media_type")
    return server


def _allowed_choices(user: Mapping[str, Any] | None, choices: Choices) -> Choices:
    if is_admin(user):
        return choices
    return replace(choices, root_folder="", quality_profile_id=0, tags=None, search=None)


def complete_title(title: Title) -> Title:
    if title.media_type != "show" or title.tvdb or not title.tmdb:
        return title
    from api.manualAPI import _manual_external_ids

    return replace(title, tvdb=as_int(_manual_external_ids("show", title.tmdb).get("tvdb")))


def request_title(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title, choices: Choices | None = None) -> Result:
    try:
        server = _allowed_server(cfg, user, kind, instance, title.media_type)
    except RequestServerError as exc:
        return Result(FAILED, reason=exc.code)
    return server.client().add(complete_title(title), _allowed_choices(user, choices or Choices()))


STOP_AT_ONCE = frozenset({
    "not_configured", "not_assigned", "wrong_media_type", "invalid_api_key", "invalid_ssl", "invalid_url", "unreachable", "redirected",
    "root_folder_required", "root_folder_missing", "quality_profile_required", "quality_profile_missing", "tag_missing", "language_profile_missing",
})
STOP_AFTER = 3
SHOWN_PROBLEMS = 20


def request_titles(
    cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, titles: Sequence[Title],
    *, done: Callable[[Title, Result], Any], failed: Callable[[Title, Result], Any], step: Callable[[int], Any], stopping: Callable[[], bool],
) -> dict[str, Any]:
    out: dict[str, Any] = {"added": 0, "already": 0, "failed": 0, "left": 0, "reason": "", "problems": []}
    unanswered = 0
    for at, title in enumerate(titles):
        if stopping():
            out.update(left=len(titles) - at, reason="stopped")
            break
        step(at)
        full = complete_title(title)
        try:
            result = request_title(cfg, user, kind, instance, full)
        except RequestServerError as exc:
            result = Result(FAILED, reason=exc.code, message=exc.message)
        if result.outcome != FAILED:
            out["added" if result.outcome == ADDED else "already"] += 1
            unanswered = 0
            done(full, result)
            continue
        unanswered = unanswered + 1 if result.reason in UNCERTAIN_CODES or result.reason == "unconfirmed" else 0
        out["failed"] += 1
        failed(full, result)
        if len(out["problems"]) < SHOWN_PROBLEMS:
            out["problems"].append({"title": title.title, "year": title.year, "reason": result.reason})
        if result.reason in STOP_AT_ONCE or unanswered >= STOP_AFTER:
            out.update(left=len(titles) - at - 1, reason=result.reason)
            break
    return out


def monitor_title(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title, choices: Choices | None = None) -> Result:
    try:
        server = _allowed_server(cfg, user, kind, instance, title.media_type)
    except RequestServerError as exc:
        return Result(FAILED, reason=exc.code)
    allowed = replace(_allowed_choices(user, choices or Choices()), search=(choices or Choices()).search)
    return server.client().monitor(complete_title(title), allowed)


def calendar_rows(found: list[tuple[Server, list[dict[str, Any]]]]) -> list[dict[str, Any]]:
    merged: dict[tuple[int, int, int], list[tuple[Server, dict[str, Any]]]] = {}
    for server, rows in found:
        for row in rows:
            merged.setdefault((row["tmdb"], row["season"], row["episode"]), []).append((server, row))
    out: list[dict[str, Any]] = []
    for (tmdb, season, episode), places in merged.items():
        states = {row["state"] for _server, row in places}
        state = next(name for name in (AVAILABLE, MISSING, REQUESTED, NOT_MONITORED) if name in states)
        chosen = [(server, row) for server, row in places if row["state"] == state]
        if state == NOT_MONITORED:
            servers = [server for server, _row in chosen]
            first = (preselect(servers) or servers)[0]
            chosen = [(server, row) for server, row in chosen if server is first]
        out.append({
            "tmdb": tmdb,
            "season": season,
            "episode": episode,
            "date": chosen[0][1]["date"],
            "state": state,
            "on": [{"server": f"{server.kind.upper()}:{server.instance}", "id": row["id"]} for server, row in chosen],
        })
    return out


def monitor_episodes(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, ids: Sequence[int]) -> Result:
    try:
        server = _allowed_server(cfg, user, kind, instance, "show")
    except RequestServerError as exc:
        return Result(FAILED, reason=exc.code)
    return server.client().monitor_episodes(ids)


def search_result(client: Any, commands: str, items: str, since: str, *, whole: bool = False) -> dict[str, Any]:
    def numbers(text: str) -> list[int]:
        return [number for part in text.split(",")[:SEARCHED] if (number := as_int(part)) > 0]

    recent = bool(MOMENT.fullmatch(since)) and epoch(since) >= time.time() - SEARCHED_WITHIN
    return client.search_result(numbers(commands), numbers(items), since if recent else "", whole=whole)


def manage_title(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title, run: Callable[[Any, Title], Result]) -> Result:
    if not is_admin(user):
        return Result(FAILED, reason="admin_required")
    try:
        server = _allowed_server(cfg, user, kind, instance, title.media_type)
        return run(server.client(), complete_title(title))
    except RequestServerError as exc:
        return Result(FAILED, reason=exc.code, message=exc.message)


def title_releases(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title, season: int | None, episode: int) -> list[dict[str, Any]]:
    server = _allowed_server(cfg, user, kind, instance, title.media_type)
    return server.client().releases(complete_title(title), season, episode)


def season_episodes(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title, season: int) -> list[dict[str, Any]]:
    server = _allowed_server(cfg, user, kind, instance, "show")
    return server.client().episodes(complete_title(title), season)


def title_status(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title) -> dict[str, Any]:
    server = _allowed_server(cfg, user, kind, instance, title.media_type)
    return server.client().status(complete_title(title))


def title_seasons(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, kind: Any, instance: Any, title: Title) -> list[dict[str, Any]]:
    server = _allowed_server(cfg, user, kind, instance, title.media_type)
    if title.media_type != "show":
        return []
    return server.client().seasons(complete_title(title))
