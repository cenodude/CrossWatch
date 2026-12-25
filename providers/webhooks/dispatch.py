# providers/webhooks/dispatch.py
# CrossWatch - Media-server webhook scrobble dispatcher
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import copy
from collections.abc import Callable, Mapping
from typing import Any

from cw_platform.identity_links import webhook_identity_map, webhook_identity_sinks
from cw_platform.provider_instances import normalize_instance_id
from cw_platform.access_policy import webhook_effective_profile_id
from cw_platform.user_profile_resources import webhook_assigned_profile_id, webhook_resource_id
from providers.scrobble.anime_mapping import maybe_enrich_event_for_sink
from providers.scrobble.media_filters import event_ignore_reason, log_media_filter_drop
from providers.scrobble.scrobble import ScrobbleAction, ScrobbleEvent, _event_identity
from providers.scrobble.routes import (
    ROUTE_MEDIA_SINKS,
    same_scrobble_endpoint,
    sync_user_endpoints_supported,
    sync_user_match_for_account,
    sync_user_matches,
)
from providers.webhooks.config import sink_configured, webhook_settings, webhook_sink_instance, webhook_sinks


class DispatchResponse:
    def __init__(self, status_code: int, payload: dict[str, Any]) -> None:
        self.status_code = int(status_code)
        self._payload = dict(payload)
        self.text = str(payload)

    def json(self) -> dict[str, Any]:
        return dict(self._payload)


_SINKS: dict[tuple[str, str, str], Any] = {}


def _anime_mapping_enabled(settings: Mapping[str, Any], sink: str) -> bool:
    key = str(sink or "").strip().lower()
    if key not in {"crosswatch", "simkl"}:
        return False
    return bool(settings.get(f"anime_mapping_{key}"))


def _emit(logger: Callable[..., None] | Any | None, msg: str, level: str = "INFO") -> None:
    if not logger:
        return
    try:
        logger(msg, level=level)
    except TypeError:
        try:
            logger(msg, level)
        except Exception:
            pass
    except Exception:
        pass


def _action(path: str) -> ScrobbleAction:
    tail = str(path or "").strip().lower().rsplit("/", 1)[-1]
    if tail == "pause":
        return "pause"
    if tail == "stop":
        return "stop"
    return "start"


def _int(v: Any) -> int | None:
    try:
        return int(v) if v not in (None, "") else None
    except Exception:
        return None


def _make_sink(name: str, instance_id: str, cfg_provider: Callable[[], dict[str, Any]]) -> Any:
    sink = str(name or "").strip().lower()
    key = (sink, normalize_instance_id(instance_id), "webhook")
    if key in _SINKS:
        return _SINKS[key]
    cls: Any
    if sink == "plex":
        from providers.scrobble.plex.sink import PlexSink

        cls = PlexSink
    elif sink == "jellyfin":
        from providers.scrobble.jellyfin.sink import JellyfinSink

        cls = JellyfinSink
    elif sink == "emby":
        from providers.scrobble.emby.sink import EmbySink

        cls = EmbySink
    elif sink == "kodi":
        from providers.scrobble.kodi.sink import KodiSink

        cls = KodiSink
    elif sink == "trakt":
        from providers.scrobble.trakt.sink import TraktSink

        cls = TraktSink
    elif sink == "simkl":
        from providers.scrobble.simkl.sink import SimklSink

        cls = SimklSink
    elif sink == "mdblist":
        from providers.scrobble.mdblist.sink import MDBListSink

        cls = MDBListSink
    elif sink == "crosswatch":
        from providers.scrobble.crosswatch.sink import CrossWatchSink

        cls = CrossWatchSink
    elif sink == "floppy":
        from providers.scrobble.floppy.sink import FloppySink

        cls = FloppySink
    elif sink == "punchplay":
        from providers.scrobble.punchplay.sink import PunchPlaySink

        cls = PunchPlaySink
    elif sink == "bingebase":
        from providers.scrobble.bingebase.sink import BingeBaseSink

        cls = BingeBaseSink
    elif sink == "flicklist":
        from providers.scrobble.flicklist.sink import FlickListSink

        cls = FlickListSink
    elif sink == "wetrakr":
        from providers.scrobble.wetrakr.sink import WeTrakrSink

        cls = WeTrakrSink
    elif sink == "movieparadise":
        from providers.scrobble.movieparadise.sink import MovieParadiseSink

        cls = MovieParadiseSink
    elif sink == "myanimelist":
        from providers.scrobble.myanimelist.sink import MyAnimeListSink

        cls = MyAnimeListSink
    elif sink == "kitsu":
        from providers.scrobble.kitsu.sink import KitsuSink

        cls = KitsuSink
    elif sink == "anilist":
        from providers.scrobble.anilist.sink import AniListSink

        cls = AniListSink
    elif sink == "scrob":
        from providers.scrobble.scrob.sink import ScrobSink

        cls = ScrobSink
    elif sink == "silo":
        from providers.scrobble.silo.sink import SiloSink

        cls = SiloSink
    elif sink == "tofa":
        from providers.scrobble.tofa.sink import TofaSink

        cls = TofaSink
    elif sink == "nuvio":
        from providers.scrobble.nuvio.sink import NuvioSink

        cls = NuvioSink
    elif sink == "stremio":
        from providers.scrobble.stremio.sink import StremioSink

        cls = StremioSink
    else:
        raise ValueError(f"Unknown sink: {sink}")
    for kwargs in (
        {"cfg_provider": cfg_provider, "instance_id": instance_id},
        {"cfg_provider": cfg_provider},
        {"instance_id": instance_id},
        {},
    ):
        try:
            obj = cls(**kwargs)
            _SINKS[key] = obj
            return obj
        except TypeError:
            continue
    obj = cls()
    _SINKS[key] = obj
    return obj


def _route_cfg(cfg: dict[str, Any], provider: str, provider_instance: str, sink: str, sink_instance: str) -> dict[str, Any]:
    out = copy.deepcopy(cfg) if isinstance(cfg, dict) else {}
    sc = out.setdefault("scrobble", {})
    watch = sc.setdefault("watch", {})
    wh = webhook_settings(out, provider, provider_instance)
    resource_id = webhook_resource_id(provider, provider_instance, sink, sink_instance)
    assigned_profile_id = webhook_assigned_profile_id(out, resource_id)
    effective_profile_id = webhook_effective_profile_id(
        out,
        {
            "provider": provider,
            "provider_instance": provider_instance,
            "sink": sink,
            "sink_instance": sink_instance,
        },
    )
    watch["route_id"] = f"webhook:{provider}:{normalize_instance_id(provider_instance)}:{sink}:{sink_instance}"
    watch["route_provider"] = provider
    watch["route_provider_instance"] = normalize_instance_id(provider_instance)
    watch["route_sink"] = sink
    watch["route_sink_instance"] = sink_instance
    watch["event_method"] = "webhook"
    watch["route_profile_id"] = assigned_profile_id
    watch["route_effective_profile_id"] = effective_profile_id
    if sink in {"crosswatch", "simkl"}:
        watch["route_options"] = {"watch": {"anime_mapping": _anime_mapping_enabled(wh, sink)}}
    if sink == "simkl":
        watch["route_options"]["watch"]["simkl_rewatches"] = wh.get("simkl_rewatches") is True
    if sink in ROUTE_MEDIA_SINKS:
        libraries = wh.get("destination_libraries")
        copies = wh.get("update_all_copies")
        selected = libraries.get(sink) if isinstance(libraries, Mapping) else None
        destination: dict[str, Any] = {"libraries": [str(x) for x in selected] if isinstance(selected, list) else []}
        if isinstance(copies, Mapping) and copies.get(sink) is False:
            destination["update_all_copies"] = False
        watch["route_options"] = {"destination": destination}
    if provider == "plex":
        watch["filters"] = dict(wh.get("filters_plex") or {})
    elif provider == "emby":
        watch["filters"] = dict(wh.get("filters_emby") or {})
    elif provider == "jellyfin":
        watch["filters"] = dict(wh.get("filters_jellyfin") or {})
    return out


def _event(
    *,
    provider: str,
    path: str,
    media_type: str,
    ids: Mapping[str, Any] | None,
    title: Any,
    year: Any,
    season: Any,
    episode: Any,
    progress: Any,
    account: Any,
    server_uuid: Any,
    session_key: Any,
    raw: Mapping[str, Any] | None,
) -> ScrobbleEvent:
    raw2 = dict(raw or {})
    raw2["_cw_activity_method"] = "webhook"
    raw2["_cw_source_provider"] = provider
    source_event = str(raw2.get("NotificationType") or raw2.get("Event") or raw2.get("event") or "").lower().replace(".", "").replace("_", "")
    if source_event in {"mediastop", "mediascrobble", "playbackstop", "playbackstopped", "playbackscrobble", "stop", "stopped", "scrobble"}:
        raw2["_cw_playback_action"] = "stop"
    elif source_event in {"mediapause", "playbackpause", "playbackpaused", "pause", "paused"}:
        raw2["_cw_playback_action"] = "pause"
    return ScrobbleEvent(
        action=_action(path),
        media_type="episode" if str(media_type or "").strip().lower() == "episode" else "movie",
        ids={str(k): str(v) for k, v in dict(ids or {}).items() if v not in (None, "")},
        title=str(title).strip() if title not in (None, "") else None,
        year=_int(year),
        season=_int(season),
        number=_int(episode),
        progress=max(0.0, min(100.0, float(progress or 0))),
        account=str(account).strip() if account not in (None, "") else None,
        server_uuid=str(server_uuid).strip() if server_uuid not in (None, "") else None,
        session_key=str(session_key).strip() if session_key not in (None, "") else None,
        raw=raw2,
    )


def dispatch_scrobble(
    provider: str,
    path: str,
    *,
    media_type: str,
    ids: Mapping[str, Any] | None,
    title: Any = None,
    year: Any = None,
    season: Any = None,
    episode: Any = None,
    progress: Any = 0,
    account: Any = None,
    server_uuid: Any = None,
    session_key: Any = None,
    raw: Mapping[str, Any] | None = None,
    cfg: dict[str, Any] | None = None,
    provider_instance: str | None = None,
    logger: Callable[..., None] | Any | None = None,
) -> DispatchResponse:
    cfg = cfg if isinstance(cfg, dict) else {}
    provider_lc = str(provider or "").strip().lower() or "webhook"
    provider_inst = normalize_instance_id(provider_instance)
    wh = webhook_settings(cfg, provider_lc, provider_inst)
    sinks = webhook_sinks(cfg, provider_lc, provider_inst)
    ev = _event(
        provider=provider_lc,
        path=path,
        media_type=media_type,
        ids=ids,
        title=title,
        year=year,
        season=season,
        episode=episode,
        progress=progress,
        account=account,
        server_uuid=server_uuid,
        session_key=session_key,
        raw=raw,
    )
    targets: list[dict[str, Any]] = []
    dispatched: list[str] = []
    for sink in sinks:
        inst = webhook_sink_instance(wh, sink)
        if sink in webhook_identity_sinks(wh) and sync_user_endpoints_supported(provider_lc, provider_inst, sink, inst):
            account, user_id, acc_id, acc_uuid, aliases = _event_identity(ev)
            match = sync_user_match_for_account(
                sync_user_matches(cfg, provider_lc, provider_inst, sink, inst, webhook_identity_map(wh, sink)),
                [account, *aliases],
                account_id=acc_id,
                account_uuid=acc_uuid,
                user_id=user_id,
            )
            if match is None:
                targets.append({"target": sink, "target_instance": inst, "ok": True, "skipped": True, "reason": "no_matched_user"})
                _emit(logger, f"webhook sink {sink}:{inst} skipped: no matched user for {account or user_id or 'unknown'}", "DEBUG")
                continue
            inst = match["sink_instance"]
        if same_scrobble_endpoint(provider_lc, provider_inst, sink, inst):
            targets.append({"target": sink, "target_instance": inst, "ok": False, "skipped": True, "error": "same_source_destination"})
            continue
        route_cfg = _route_cfg(cfg, provider_lc, provider_inst, sink, inst)
        ignore_reason = event_ignore_reason(ev, route_cfg)
        if ignore_reason:
            log_media_filter_drop(ev, ignore_reason)
            _emit(logger, f"webhook sink {sink}:{inst} skipped by media filter: {ignore_reason}", "DEBUG")
            targets.append({"target": sink, "target_instance": inst, "ok": True, "skipped": True, "ignored": True, "reason": ignore_reason})
            continue
        if not sink_configured(cfg, sink, inst):
            targets.append({"target": sink, "target_instance": inst, "ok": False, "skipped": True, "error": "not_configured"})
            _emit(logger, f"webhook sink {sink}:{inst} skipped: not configured in Connections", "WARNING")
            continue
        from cw_platform.event_archive.playback_recorder import prepare_playback, record_playback

        ev = prepare_playback(ev)
        record_playback(ev, route_cfg)
        dispatched.append(sink)

        def _provider(route_cfg: dict[str, Any] = route_cfg) -> dict[str, Any]:
            return route_cfg

        target = {"target": sink, "target_instance": inst, "ok": True}
        try:
            from providers.scrobble.episode_groups import send_grouped

            def send_event(event):
                mapped = bool((event.raw or {}).get("_cw_episode_group"))
                outgoing = event if mapped else maybe_enrich_event_for_sink(event, sink, route_cfg)
                return _make_sink(sink, inst, _provider).send(outgoing, cfg=route_cfg)

            result = send_grouped(ev, route_cfg, send_event)
            if isinstance(result, Mapping):
                target.update({k: result[k] for k in ("ok", "skipped", "reason", "error", "retryable") if k in result})
        except Exception as e:
            target["ok"] = False
            target["error"] = str(e)
            _emit(logger, f"webhook sink {sink}:{inst} failed: {e}", "ERROR")
            if ev.action in ("start", "stop"):
                try:
                    from cw_platform.event_archive import record_watch

                    record_watch(
                        ev, action=ev.action, source_provider=provider_lc, source_instance=provider_inst,
                        destination_provider=sink, destination_instance=inst,
                        status="fail", progress=ev.progress, reason=str(e) or type(e).__name__,
                    )
                except Exception:
                    pass
        if target.get("ok") is False and not target.get("skipped"):
            record_playback(ev, route_cfg, delivery="failed", reason=str(target.get("error") or "unknown"))
        elif target.get("ok") and not target.get("skipped"):
            from cw_platform.event_archive.playback_recorder import mark_progress_stale

            mark_progress_stale(ev, route_cfg)
        targets.append(target)
    ok = not targets or any(bool(t.get("ok")) for t in targets)
    if any(not bool(t.get("ok")) and not bool(t.get("skipped")) for t in targets):
        ok = False
    payload = {
        "action": path,
        "status": 200 if ok else 502,
        "route_dispatch": True,
        "activity_recorded": any(not bool(t.get("skipped")) and bool(t.get("ok")) for t in targets),
        "targets": targets,
    }
    _emit(logger, f"webhook dispatch {path} -> {','.join(dispatched) or 'none'} status={payload['status']}", "DEBUG")
    return DispatchResponse(payload["status"], payload)
