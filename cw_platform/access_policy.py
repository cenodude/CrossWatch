# cw_platform/access_policy.py
# CrossWatch - Managed user profile access policy
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .modules_registry import request_server_names
from .provider_instances import DEFAULT_OVERVIEW_SCOPE, instances_for_user_profile, list_user_profiles, normalize_instance_id, normalize_overview_scope, normalize_user_profile_id, provider_display_key, user_profiles_for_instance

READ_PERMISSION_KEYS = ("dashboard", "watchlist", "playback")

MONITOR_GET_PATHS = frozenset(
    {
        "/api/status",
        "/api/health/details",
        "/api/version",
        "/api/watch/status",
        "/api/watch/currently_watching",
        "/api/watchlist",
        "/api/playback_progress/items",
        "/api/activity/recent",
        "/api/scheduling/status",
        "/api/run/summary",
        "/api/run/unresolved",
        "/api/pairs",
        "/api/pairs/last-runs",
        "/api/snapshots/list",
        "/api/events/status",
        "/api/events/statistics",
        "/api/events/calendar",
        "/api/events/calendar/day",
        "/api/events/recent",
        "/api/events/feed",
        "/api/events/titles",
        "/api/events/search",
        "/api/events/groups",
        "/api/events/tree",
        "/api/events/context",
        "/api/mcp",
    }
)
MONITOR_GET_PREFIXES = ("/api/events/groups/", "/api/events/item/", "/api/events/run/", "/art/tmdb/", "/art/lookup/")
MONITOR_POST_PATHS = frozenset({"/api/mcp"})
MONITOR_ARTWORK_KEYS = frozenset({"cover", "poster", "poster_url", "backdrop_url"})
MONITOR_ARTWORK_PREFIXES = ("/art/", "https://image.tmdb.org/t/p/", "https://images.metahub.space/")


SETTINGS_PERMISSION_KEYS = ("pairs", "scrobbler", "schedule", "connections")

RECONNECT_ROUTES: dict[str, tuple[tuple[str, str], ...]] = {
    "plex": (("POST", "/api/plex/pin/new"),),
    "trakt": (("POST", "/api/trakt/pin/new"),),
    "simkl": (("POST", "/api/simkl/authorize"), ("POST", "/api/simkl/pin/start"), ("POST", "/api/simkl/pin/poll"), ("POST", "/api/simkl/pin/cancel")),
    "anilist": (("POST", "/api/anilist/authorize"), ("GET", "/api/anilist/status")),
    "jellyfin": (("POST", "/api/jellyfin/login"), ("GET", "/api/jellyfin/status"), ("GET", "/api/jellyfin/quickconnect/available"), ("POST", "/api/jellyfin/quickconnect/start"), ("GET", "/api/jellyfin/quickconnect/poll"), ("POST", "/api/jellyfin/quickconnect/cancel")),
    "emby": (("POST", "/api/emby/login"), ("GET", "/api/emby/status")),
    "kitsu": (("POST", "/api/kitsu/connect"), ("GET", "/api/kitsu/status")),
    "stremio": (("POST", "/api/stremio/connect"), ("POST", "/api/stremio/device/start"), ("POST", "/api/stremio/device/poll"), ("POST", "/api/stremio/device/cancel"), ("GET", "/api/stremio/status")),
    "mdblist": (("POST", "/api/mdblist/device/start"), ("POST", "/api/mdblist/device/poll"), ("POST", "/api/mdblist/refresh"), ("GET", "/api/mdblist/status")),
    "myanimelist": (("POST", "/api/myanimelist/oauth/start"), ("POST", "/api/myanimelist/oauth/poll"), ("POST", "/api/myanimelist/oauth/cancel"), ("POST", "/api/myanimelist/refresh"), ("GET", "/api/myanimelist/status")),
    "wetrakr": (("POST", "/api/wetrakr/oauth/start"), ("POST", "/api/wetrakr/oauth/finish"), ("POST", "/api/wetrakr/oauth/cancel"), ("POST", "/api/wetrakr/refresh"), ("GET", "/api/wetrakr/status")),
    "punchplay": (("POST", "/api/punchplay/device/start"), ("POST", "/api/punchplay/device/poll"), ("POST", "/api/punchplay/device/cancel"), ("POST", "/api/punchplay/refresh"), ("GET", "/api/punchplay/status")),
    "bingebase": (("POST", "/api/bingebase/device/start"), ("POST", "/api/bingebase/device/poll"), ("POST", "/api/bingebase/device/cancel"), ("GET", "/api/bingebase/status")),
    "flicklist": (("POST", "/api/flicklist/device/start"), ("POST", "/api/flicklist/device/poll"), ("POST", "/api/flicklist/device/cancel"), ("POST", "/api/flicklist/refresh"), ("GET", "/api/flicklist/status")),
    "movieparadise": (("POST", "/api/movieparadise/device/start"), ("POST", "/api/movieparadise/device/poll"), ("POST", "/api/movieparadise/device/cancel"), ("POST", "/api/movieparadise/refresh"), ("GET", "/api/movieparadise/status")),
    "nuvio": (("POST", "/api/nuvio/device/start"), ("POST", "/api/nuvio/device/poll"), ("POST", "/api/nuvio/device/finish"), ("POST", "/api/nuvio/refresh"), ("GET", "/api/nuvio/status"), ("GET", "/api/nuvio/profiles"), ("POST", "/api/nuvio/profile/select")),
    "silo": (("POST", "/api/silo/device/start"), ("POST", "/api/silo/device/poll"), ("POST", "/api/silo/device/cancel"), ("POST", "/api/silo/refresh"), ("GET", "/api/silo/status"), ("GET", "/api/silo/profiles"), ("POST", "/api/silo/profile/select")),
    "tofa": (("POST", "/api/tofa/device/start"), ("POST", "/api/tofa/device/poll"), ("POST", "/api/tofa/device/cancel"), ("POST", "/api/tofa/refresh"), ("GET", "/api/tofa/status"), ("GET", "/api/tofa/profiles"), ("POST", "/api/tofa/profile/select")),
    "tmdb_sync": (("POST", "/api/tmdb_sync/connect/start"), ("POST", "/api/tmdb_sync/connect/finish"), ("GET", "/api/tmdb_sync/verify")),
    "crosswatch": (("POST", "/api/crosswatch/connect"),),
}
_RECONNECT_INDEX = {(method, path): provider for provider, routes in RECONNECT_ROUTES.items() for method, path in routes}
RECONNECT_LOCKED_FIELDS: dict[str, frozenset[str]] = {
    "/api/trakt/pin/new": frozenset({"client_id", "client_secret"}),
    "/api/jellyfin/login": frozenset({"server", "verify_ssl"}),
    "/api/jellyfin/quickconnect/start": frozenset({"server", "verify_ssl"}),
    "/api/emby/login": frozenset({"server", "verify_ssl", "timeout"}),
    "/api/silo/device/start": frozenset({"server_url", "verify_ssl"}),
    "/api/tofa/device/start": frozenset({"server_url", "verify_ssl"}),
    "/api/flicklist/device/start": frozenset({"client_id"}),
    "/api/tmdb_sync/connect/start": frozenset({"api_key", "read_token"}),
    "/api/tmdb_sync/connect/finish": frozenset({"api_key"}),
}


def reconnect_connection_keys() -> list[str]:
    return sorted({"TMDB" if provider == "tmdb_sync" else provider.upper() for provider in RECONNECT_ROUTES})


def reconnect_route_provider(path: Any, method: Any) -> str:
    return _RECONNECT_INDEX.get((str(method or "GET").upper(), str(path or "").split("?", 1)[0]), "")


def managed_request(request: Any) -> bool:
    try:
        user = getattr(request.state, "cw_user", None)
    except Exception:
        return False
    return isinstance(user, Mapping) and not bool(user.get("is_admin"))


def reconnect_payload(request: Any, path: str, payload: Any) -> Any:
    locked = RECONNECT_LOCKED_FIELDS.get(path)
    if not locked or not isinstance(payload, dict) or not managed_request(request):
        return payload
    return {key: value for key, value in payload.items() if key not in locked}


def clean_managed_permissions(raw: Any) -> dict[str, bool]:
    src = raw if isinstance(raw, Mapping) else {}
    monitor = src.get("monitor") is True
    write = not monitor and bool(src.get("write"))
    out = {
        "dashboard": not monitor and src.get("dashboard") is not False,
        "watchlist": not monitor and src.get("watchlist") is not False,
        "playback": not monitor and src.get("playback") is not False,
        "write": write,
        "monitor": monitor,
    }
    for key in SETTINGS_PERMISSION_KEYS:
        out[key] = write and src.get(key) is not False
    return out


def start_page_choice(user: Mapping[str, Any] | None) -> bool:
    if not isinstance(user, Mapping):
        return False
    if user.get("is_admin"):
        return True
    perms = clean_managed_permissions(user.get("permissions"))
    return perms["write"] and perms["dashboard"]


def start_page(user: Mapping[str, Any] | None) -> str:
    if not isinstance(user, Mapping):
        return "main"
    prefs = user.get("preferences")
    picked = prefs.get("start_page") if isinstance(prefs, Mapping) else None
    if picked in ("main", "hub") and start_page_choice(user):
        return picked
    return "main" if user.get("is_admin") else "hub"


def managed_reconnect_allowed(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, provider: str, instance: Any) -> bool:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")) or not provider:
        return False
    if not clean_managed_permissions(user.get("permissions"))["connections"]:
        return False
    if not str(instance or "").strip():
        return False
    inst = normalize_instance_id(instance)
    if inst == "default" or not user_can_access_instance(cfg, user, provider, inst):
        return False
    return sole_instance_owner_profile_id(cfg, provider, inst) == managed_profile_id(user)


def managed_settings_access(user: Mapping[str, Any] | None) -> bool:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return False
    perms = clean_managed_permissions(user.get("permissions"))
    return any(perms[key] for key in SETTINGS_PERMISSION_KEYS)


def is_monitor_user(user: Mapping[str, Any] | None) -> bool:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return False
    return clean_managed_permissions(user.get("permissions"))["monitor"]


def monitor_api_allowed(user: Mapping[str, Any] | None, path: Any, method: Any = "GET") -> bool:
    verb = str(method or "GET").upper()
    if verb not in {"GET", "POST"}:
        return False
    if not is_monitor_user(user):
        return False
    p = str(path or "").split("?", 1)[0]
    if verb == "POST":
        return p in MONITOR_POST_PATHS
    return p in MONITOR_GET_PATHS or p.startswith(MONITOR_GET_PREFIXES)


def monitor_identity(user: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(user)
    out["is_admin"] = True
    out["profile_id"] = ""
    out["monitor_view"] = True
    return out


def request_is_monitor(request: Any) -> bool:
    try:
        user = getattr(getattr(request, "state", None), "cw_user", None)
    except Exception:
        return False
    return isinstance(user, Mapping) and bool(user.get("monitor_view"))


def _monitor_clean(value: Any) -> Any:
    if isinstance(value, list):
        return [_monitor_clean(row) for row in value]
    if not isinstance(value, Mapping):
        return value
    out: dict[str, Any] = {}
    for key, row in value.items():
        if key == "provider_metadata":
            show_ids = row.get("show_ids") if isinstance(row, Mapping) else None
            out[key] = {"show_ids": show_ids} if show_ids else {}
        elif key in MONITOR_ARTWORK_KEYS and row:
            out[key] = row if str(row).startswith(MONITOR_ARTWORK_PREFIXES) else ""
        else:
            out[key] = _monitor_clean(row)
    return out


def monitor_payload(request: Any, payload: Any) -> Any:
    return _monitor_clean(payload) if request_is_monitor(request) else payload


def managed_user_can_write(user: Mapping[str, Any] | None) -> bool:
    if not isinstance(user, Mapping):
        return False
    if bool(user.get("is_admin")):
        return True
    perms = clean_managed_permissions(user.get("permissions"))
    return bool(perms.get("write"))


def managed_user_permission(user: Mapping[str, Any] | None, key: str) -> bool:
    if not isinstance(user, Mapping):
        return False
    if bool(user.get("is_admin")):
        return True
    perms = clean_managed_permissions(user.get("permissions"))
    return bool(perms.get(str(key or "").strip().lower()))


def managed_profile_id(user: Mapping[str, Any] | None) -> str:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return ""
    return normalize_user_profile_id(user.get("profile_id"))


def profile_instances_map(cfg: Mapping[str, Any], profile_id: Any, *, request_servers: bool = False) -> dict[str, list[str]]:
    pid = normalize_overview_scope(profile_id)
    if not pid:
        return {}
    out: dict[str, list[str]] = {}
    for provider, values in instances_for_user_profile(cfg, pid, request_servers=request_servers).items():
        prov = provider_display_key(provider)
        clean = [normalize_instance_id(value) for value in (values if isinstance(values, list) else [values])]
        keep = [value for value in clean if value]
        if prov and keep:
            out[prov] = keep
    return out


def scope_state_to_instances(state: Any, instances: Mapping[str, Any] | None) -> Any:
    if not instances or not isinstance(state, Mapping):
        return state
    wanted = {
        provider_display_key(provider): {normalize_instance_id(inst) for inst in (values if isinstance(values, (list, set, tuple)) else [values])}
        for provider, values in instances.items()
    }
    providers: dict[str, Any] = {}
    for provider, node in (state.get("providers") or {}).items():
        allowed = wanted.get(provider_display_key(provider))
        if not allowed or not isinstance(node, Mapping):
            continue
        scoped: dict[str, Any] = {k: v for k, v in node.items() if k != "instances"} if "default" in allowed else {}
        insts = node.get("instances")
        if isinstance(insts, Mapping):
            kept = {str(iid): inode for iid, inode in insts.items() if normalize_instance_id(iid) in allowed and isinstance(inode, Mapping)}
            if kept:
                scoped["instances"] = kept
        if scoped:
            providers[str(provider)] = scoped
    return {**state, "providers": providers, "wall": []}


def managed_profile_instances(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> dict[str, list[str]]:
    return profile_instances_map(cfg, managed_profile_id(user))


def origin_owner_instances(cfg: Mapping[str, Any], provider: Any, instance: Any) -> dict[str, list[str]] | None:
    pid = sole_instance_owner_profile_id(cfg, provider, instance)
    if not pid:
        return None
    return profile_instances_map(cfg, pid)


def profile_allows_instance(profile_instances: Mapping[str, list[str]], provider: Any, instance: Any) -> bool:
    prov = provider_display_key(provider)
    inst = normalize_instance_id(instance)
    return bool(prov and inst and inst in list(profile_instances.get(prov) or []))


VIEW_AS_HEADER = "x-cw-view-as"
ASSIGN_PROFILE_HEADER = "x-cw-assign-profile"


VIEW_AS_ALL = {"all", "__all__"}


def _signed_in_admin(request: Any) -> bool:
    try:
        user = getattr(getattr(request, "state", None), "cw_user", None)
    except Exception:
        return False
    return isinstance(user, Mapping) and bool(user.get("is_admin")) and not bool(user.get("monitor_view"))


def view_as_scope_profile(cfg: Mapping[str, Any], request: Any) -> str:
    if not _signed_in_admin(request):
        return ""
    return valid_user_profile_id(cfg, requested_view_as_profile(request))


def requested_assign_profile(cfg: Mapping[str, Any], request: Any) -> str:
    if not _signed_in_admin(request):
        return ""
    try:
        raw = request.headers.get(ASSIGN_PROFILE_HEADER) or ""
    except Exception:
        return ""
    return valid_user_profile_id(cfg, raw)


def requested_view_as_profile(request: Any) -> str:
    query_raw = ""
    try:
        query_raw = str(request.query_params.get("user_profile") or "").strip()
    except Exception:
        query_raw = ""
    if query_raw.lower() in VIEW_AS_ALL or query_raw.lower() == DEFAULT_OVERVIEW_SCOPE:
        return ""
    pid = normalize_user_profile_id(query_raw)
    if pid:
        return pid
    header_raw = ""
    try:
        headers = getattr(request, "headers", None)
        if headers is not None:
            header_raw = headers.get(VIEW_AS_HEADER) or ""
    except Exception:
        header_raw = ""
    return normalize_user_profile_id(header_raw)


def impersonated_user(user: Mapping[str, Any], profile_id: str) -> dict[str, Any]:
    return {
        "id": user.get("id"),
        "username": user.get("username"),
        "is_admin": False,
        "profile_id": profile_id,
        "permissions": {"dashboard": True, "watchlist": True, "playback": True, "write": True},
        "view_as": True,
        "view_as_admin_id": user.get("id"),
    }


def signed_in_user(request: Any) -> Mapping[str, Any] | None:
    try:
        state = getattr(request, "state", None)
        user = getattr(state, "cw_user", None) or getattr(state, "user", None)
    except Exception:
        return None
    return user if isinstance(user, Mapping) else None


def request_user(request: Any) -> Mapping[str, Any] | None:
    user = signed_in_user(request)
    if user is None:
        return None
    if not bool(user.get("is_admin")) or bool(user.get("monitor_view")):
        return user
    pid = requested_view_as_profile(request)
    if not pid:
        return user
    state = getattr(request, "state", None)
    cached = getattr(state, "cw_view_as", None) if state is not None else None
    if isinstance(cached, tuple) and len(cached) == 2 and cached[0] == pid:
        return cached[1] or user

    def _remember(value: dict[str, Any] | None) -> Mapping[str, Any]:
        try:
            setattr(state, "cw_view_as", (pid, value))
        except Exception:
            pass
        return value or user

    try:
        from .config_base import load_config

        cfg = load_config() or {}
    except Exception:
        return _remember(None)
    if not valid_user_profile_id(cfg, pid):
        return _remember(None)
    return _remember(impersonated_user(user, pid))


def user_can_access_instance(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, provider: Any, instance: Any) -> bool:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return True
    if provider_display_key(provider) in request_server_names():
        return profile_allows_instance(profile_instances_map(cfg, managed_profile_id(user), request_servers=True), provider, instance)
    return profile_allows_instance(managed_profile_instances(cfg, user), provider, instance)


def filter_instances_for_user(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, provider: Any, instances: list[str]) -> list[str]:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return instances
    prov = provider_display_key(provider)
    allowed = set(managed_profile_instances(cfg, user).get(prov) or [])
    return [normalize_instance_id(instance) for instance in instances if normalize_instance_id(instance) in allowed]


def pair_refs(pair: Mapping[str, Any]) -> tuple[tuple[str, str], tuple[str, str]]:
    src = provider_display_key(pair.get("source"))
    dst = provider_display_key(pair.get("target"))
    src_inst = normalize_instance_id(pair.get("source_instance") or pair.get("src_instance"))
    dst_inst = normalize_instance_id(pair.get("target_instance") or pair.get("dst_instance"))
    return (src, src_inst), (dst, dst_inst)


def profile_allows_pair(profile_instances: Mapping[str, list[str]], pair: Mapping[str, Any]) -> bool:
    (src, src_inst), (dst, dst_inst) = pair_refs(pair)
    return profile_allows_instance(profile_instances, src, src_inst) and profile_allows_instance(profile_instances, dst, dst_inst)


def pair_profile_id(pair: Mapping[str, Any]) -> str:
    return normalize_user_profile_id(pair.get("profile_id") if isinstance(pair, Mapping) else "")


def profile_label_for_id(cfg: Mapping[str, Any], profile_id: Any) -> str:
    pid = normalize_user_profile_id(profile_id)
    if not pid:
        return ""
    for row in list_user_profiles(cfg):
        if normalize_user_profile_id(row.get("id")) == pid:
            return str(row.get("label") or "").strip()
    return ""


def valid_user_profile_id(cfg: Mapping[str, Any], profile_id: Any) -> str:
    pid = normalize_user_profile_id(profile_id)
    if not pid:
        return ""
    for row in list_user_profiles(cfg):
        if normalize_user_profile_id(row.get("id")) == pid:
            return pid
    return ""


def sole_instance_owner_profile_id(cfg: Mapping[str, Any], provider: Any, instance: Any) -> str:
    owners = user_profiles_for_instance(cfg, provider_display_key(provider), normalize_instance_id(instance))
    if len(owners) != 1:
        return ""
    return normalize_user_profile_id(owners[0].get("id") if isinstance(owners[0], Mapping) else "")


def route_effective_profile_id(cfg: Mapping[str, Any], route: Mapping[str, Any]) -> str:
    explicit = valid_user_profile_id(cfg, route.get("profile_id") if isinstance(route, Mapping) else "")
    if explicit:
        return explicit
    provider = route.get("provider") if isinstance(route, Mapping) else ""
    instance = (route.get("provider_instance") or route.get("providerInstance")) if isinstance(route, Mapping) else ""
    return sole_instance_owner_profile_id(cfg, provider, instance)


def webhook_effective_profile_id(cfg: Mapping[str, Any], webhook: Mapping[str, Any]) -> str:
    try:
        from cw_platform.user_profile_resources import webhook_assigned_profile_id, webhook_resource_id
    except Exception:
        webhook_assigned_profile_id = None
        webhook_resource_id = None
    if callable(webhook_assigned_profile_id) and callable(webhook_resource_id):
        explicit = webhook_assigned_profile_id(
            cfg,
            webhook_resource_id(
                webhook.get("provider"),
                webhook.get("provider_instance"),
                webhook.get("sink"),
                webhook.get("sink_instance"),
            ),
        )
        if explicit:
            return explicit
    provider = webhook.get("provider") if isinstance(webhook, Mapping) else ""
    instance = (webhook.get("provider_instance") or webhook.get("providerInstance")) if isinstance(webhook, Mapping) else ""
    return sole_instance_owner_profile_id(cfg, provider, instance)


def media_account_allowlist_for_profile(cfg: Mapping[str, Any], profile_id: Any) -> dict[str, dict[str, list[str]]]:
    pid = normalize_user_profile_id(profile_id)
    if not pid:
        return {}
    try:
        from providers.scrobble.routes import normalize_routes
        routes = normalize_routes(dict(cfg or {}))
    except Exception:
        routes = []
    out: dict[str, dict[str, list[str]]] = {}
    seen: dict[tuple[str, str], set[str]] = {}
    for route in routes:
        if not isinstance(route, Mapping) or route_effective_profile_id(cfg, route) != pid:
            continue
        filters = route.get("filters")
        if not isinstance(filters, Mapping):
            continue
        raw = filters.get("username_whitelist")
        values = raw if isinstance(raw, list) else [raw]
        provider = provider_display_key(route.get("provider"))
        instance = normalize_instance_id(route.get("provider_instance") or route.get("providerInstance"))
        if not provider or not instance:
            continue
        clean = [str(value or "").strip() for value in values]
        clean = [value for value in clean if value]
        if not clean:
            continue
        bucket = out.setdefault(provider, {}).setdefault(instance, [])
        marker = seen.setdefault((provider, instance), set())
        for text in clean:
            key = text.lower()
            if key not in marker:
                marker.add(key)
                bucket.append(text)
    return out


def decorate_pair_profile(cfg: Mapping[str, Any], pair: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(pair)
    pid = pair_profile_id(pair)
    if pid:
        out["profile_id"] = pid
        label = profile_label_for_id(cfg, pid)
        if label:
            out["profile_label"] = label
    else:
        out.pop("profile_id", None)
        out.pop("profile_label", None)
    return out


def user_can_access_pair(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, pair: Mapping[str, Any]) -> bool:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return True
    pid = managed_profile_id(user)
    assigned = pair_profile_id(pair)
    if not pid or not assigned or assigned != pid:
        return False
    return profile_allows_pair(managed_profile_instances(cfg, user), pair)


def filter_pairs_for_user(cfg: Mapping[str, Any], user: Mapping[str, Any] | None, pairs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not isinstance(user, Mapping) or bool(user.get("is_admin")):
        return [decorate_pair_profile(cfg, pair) for pair in pairs if isinstance(pair, Mapping)]
    return [decorate_pair_profile(cfg, pair) for pair in pairs if isinstance(pair, Mapping) and user_can_access_pair(cfg, user, pair)]


def filter_pairs_for_profile(cfg: Mapping[str, Any], profile_id: Any, pairs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    pid = normalize_overview_scope(profile_id)
    if not pid:
        return [decorate_pair_profile(cfg, pair) for pair in pairs if isinstance(pair, Mapping)]
    instances = profile_instances_map(cfg, pid)
    return [
        decorate_pair_profile(cfg, pair)
        for pair in pairs
        if isinstance(pair, Mapping) and (pid == DEFAULT_OVERVIEW_SCOPE or pair_profile_id(pair) == pid) and profile_allows_pair(instances, pair)
    ]


def pair_ids_for_user(cfg: Mapping[str, Any], user: Mapping[str, Any] | None) -> set[str]:
    pairs = [pair for pair in cfg.get("pairs", []) if isinstance(pair, dict)] if isinstance(cfg.get("pairs"), list) else []
    return {str(pair.get("id") or "").strip() for pair in filter_pairs_for_user(cfg, user, pairs) if str(pair.get("id") or "").strip()}
