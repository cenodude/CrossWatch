# providers/scrobble/watch_manager.py
# CrossWatch - Watch mode route manager (grouped watchers)
# Copyright (c) 2025-2026 CrossWatch / Cenodude
from __future__ import annotations

import inspect
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, cast

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

from cw_platform.config_base import load_config
from providers.scrobble.routes import ROUTE_POLL_KEYS, build_route_cfg, build_route_cfg_by_id, expand_sync_user_route, find_route, group_poll_seconds, normalize_routes, route_is_self_target
from providers.scrobble.scrobble import Dispatcher, ScrobbleEvent
from providers.scrobble.sources import source_enabled


def _log(msg: str, level: str = "INFO") -> None:
    lvl = (str(level) or "INFO").upper()
    if BASE_LOG is not None:
        try:
            BASE_LOG(str(msg), level=lvl, module="WATCHM")
            return
        except Exception:
            pass
    try:
        print(f"[WATCHM:{lvl}] {msg}")
    except Exception:
        pass


def _supports_kw(fn: Any, name: str) -> bool:
    try:
        return name in inspect.signature(fn).parameters
    except Exception:
        return False


def _stop_blocking(w: Any, timeout: float = 6.0) -> bool:
    if not w:
        return True
    try:
        if hasattr(w, "stop"):
            w.stop()
    except Exception:
        pass
    end = time.monotonic() + max(0.2, float(timeout))
    while time.monotonic() < end:
        try:
            alive = bool(getattr(w, "is_alive", lambda: False)())
        except Exception:
            return True
        if not alive:
            return True
        time.sleep(0.05)
    return False


def _stop_groups(groups: dict[str, Any] | None) -> None:
    if not isinstance(groups, dict):
        return
    for g in list(groups.values()):
        retry_stop = getattr(g, "retry_stop", None)
        if retry_stop is not None:
            retry_stop.set()
        try:
            _stop_blocking(getattr(g, "watcher", None))
        except Exception:
            pass


class MultiDispatcher:
    def __init__(self, dispatchers: list[Dispatcher]) -> None:
        self._dispatchers = list(dispatchers or [])

    def accepts(self, event: ScrobbleEvent) -> bool:
        accepted = False
        for d in self._dispatchers:
            try:
                accepted = bool(d.accepts(event)) or accepted
            except Exception as e:
                _log(f"Route acceptance check error: {e}", "ERROR")
        return accepted

    def dispatch(self, event: ScrobbleEvent) -> bool:
        accepted = False
        for d in self._dispatchers:
            try:
                accepted = bool(d.dispatch(event)) or accepted
            except Exception as e:
                _log(f"Route dispatcher error: {e}", "ERROR")
        return accepted

    def accepts_user(self, event: ScrobbleEvent) -> bool:
        if not self._dispatchers:
            return True
        for d in self._dispatchers:
            try:
                fn = getattr(d, "accepts_user", None)
                if fn is None or bool(fn(event)):
                    return True
            except Exception as e:
                _log(f"Route user gate error: {e}", "ERROR")
                return True
        return False

    def wants_manual_marks(self) -> bool:
        for d in self._dispatchers:
            try:
                fn = getattr(d, "wants_manual_marks", None)
                if callable(fn) and bool(fn()):
                    return True
            except Exception as e:
                _log(f"Route manual marks check error: {e}", "ERROR")
        return False

    def needs_user_resolution(self) -> bool:
        for d in self._dispatchers:
            try:
                fn = getattr(d, "needs_user_resolution", None)
                if callable(fn) and bool(fn()):
                    return True
            except Exception as e:
                _log(f"Route user resolution check error: {e}", "ERROR")
        return False

    def needs_pkc_support(self) -> bool:
        for d in self._dispatchers:
            try:
                fn = getattr(d, "needs_pkc_support", None)
                if callable(fn) and bool(fn()):
                    return True
            except Exception as e:
                _log(f"Route PlexKodiConnect support check error: {e}", "ERROR")
        return False


class _SchedulerEventSink:
    log_delivery = False

    def __init__(self, route_id: str, route_provider: str, route_provider_instance: str) -> None:
        self._route_id = str(route_id or "").strip()
        self._provider = str(route_provider or "").strip().lower()
        self._provider_instance = str(route_provider_instance or "").strip()

    def send(self, event: ScrobbleEvent, *args: Any, **kwargs: Any) -> None:
        try:
            import crosswatch as CW

            payload = CW.scheduler_event_from_scrobble(
                event,
                source="watcher",
                route_id=self._route_id,
                provider=self._provider,
                provider_instance=self._provider_instance,
            )
            CW.scheduler_handle_event(payload)
        except Exception as e:
            _log(f"Scheduler event dispatch failed: {e}", "ERROR")


class _DispatchSink:
    def __init__(self, dispatcher: MultiDispatcher) -> None:
        self._dispatcher = dispatcher

    def send(self, event: ScrobbleEvent, *args: Any, **kwargs: Any) -> bool:
        return self._dispatcher.dispatch(event)


@dataclass
class RouteRunner:
    route_id: str
    route: dict[str, Any]
    sink: Any
    dispatcher: Dispatcher


@dataclass
class WatchGroup:
    provider: str
    provider_instance: str
    watcher: Any
    routes: list[RouteRunner]
    started_at: float
    retry_stop: threading.Event = field(default_factory=threading.Event)


def _retry_deliveries(group: WatchGroup) -> None:
    while not group.retry_stop.wait(1.0):
        for runner in group.routes:
            if group.retry_stop.is_set():
                return
            try:
                runner.dispatcher.retry_pending(group.retry_stop)
            except Exception as exc:
                _log(f"Route retry failed: {exc}", "ERROR")


def _make_sink(name: str, cfg_provider: Callable[[], dict[str, Any]], instance_id: str) -> Any:
    sink = (name or "").strip().lower()
    if not sink:
        raise ValueError("Empty sink")
    cls: Any | None = None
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
            return cls(**kwargs)
        except TypeError:
            continue
    return cls()


def _route_cfg_provider(route_id: str) -> Callable[[], dict[str, Any]]:
    rid = str(route_id or "").strip()

    def _provider() -> dict[str, Any]:
        cfg = load_config() or {}
        built = build_route_cfg_by_id(cfg, rid)
        if not isinstance(built, dict):
            return {"scrobble": {"watch": {"route_id": rid, "route_enabled": False}}}
        if not source_enabled(cfg, "watcher"):
            built["scrobble"]["watch"]["route_enabled"] = False
        return built

    return _provider


def _make_watcher(provider: str, group_dispatcher: MultiDispatcher, cfg_provider: Callable[[], dict[str, Any]], instance_id: str) -> Any:
    prov = (provider or "plex").strip().lower() or "plex"
    make_watch: Any
    if prov == "emby":
        from providers.scrobble.emby.watch import make_default_watch as make_watch
    elif prov == "jellyfin":
        from providers.scrobble.jellyfin.watch import make_default_watch as make_watch
    elif prov == "kodi":
        from providers.scrobble.kodi.watch import make_default_watch as make_watch
    elif prov == "scrob":
        from providers.scrobble.scrob.watch import make_default_watch as make_watch
    elif prov == "stremio":
        from providers.scrobble.stremio.watch import make_default_watch as make_watch
    elif prov == "fetcher":
        from providers.scrobble.fetcher.watch import make_default_watch as make_watch
    elif prov == "silo":
        from providers.scrobble.silo.watch import make_default_watch as make_watch
    elif prov == "tofa":
        from providers.scrobble.tofa.watch import make_default_watch as make_watch
    else:
        from providers.scrobble.plex.watch import make_default_watch as make_watch
        prov = "plex"

    if _supports_kw(make_watch, "dispatcher") or _supports_kw(make_watch, "cfg_provider") or _supports_kw(make_watch, "instance_id"):
        kwargs: dict[str, Any] = {}
        if _supports_kw(make_watch, "dispatcher"):
            kwargs["dispatcher"] = cast(Any, group_dispatcher)
        if _supports_kw(make_watch, "cfg_provider"):
            kwargs["cfg_provider"] = cfg_provider
        if _supports_kw(make_watch, "instance_id"):
            kwargs["instance_id"] = instance_id
        if _supports_kw(make_watch, "sinks"):
            kwargs["sinks"] = []
        return make_watch(**kwargs)

    if prov == "plex":
        try:
            from providers.scrobble.plex.watch import WatchService

            if _supports_kw(WatchService.__init__, "dispatcher"):
                kwargs: dict[str, Any] = {"dispatcher": cast(Any, group_dispatcher)}
                if _supports_kw(WatchService.__init__, "cfg_provider"):
                    kwargs["cfg_provider"] = cfg_provider
                if _supports_kw(WatchService.__init__, "instance_id"):
                    kwargs["instance_id"] = instance_id
                return WatchService(**kwargs)
        except Exception:
            pass

    return make_watch(sinks=[_DispatchSink(group_dispatcher)])


class WatchManager:
    def __init__(self, app: Any) -> None:
        self._app = app
        self._lock = threading.RLock()

    def start_from_config(self) -> dict[str, Any]:
        with self._lock:
            self.stop_all()

            cfg = load_config() or {}
            if not source_enabled(cfg, "watcher"):
                self._app.state.watch_groups = {}
                return self.status()

            routes = [d for r in normalize_routes(cfg) if isinstance(r, dict) and bool(r.get("enabled")) for d in expand_sync_user_route(cfg, r)]
            grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
            for r in routes:
                if route_is_self_target(r):
                    _log(f"Skipping self-targeting route {r.get('id')}", "WARNING")
                    continue
                prov = str(r.get("provider") or "plex").strip().lower() or "plex"
                inst = str(r.get("provider_instance") or "default").strip() or "default"
                grouped.setdefault((prov, inst), []).append(r)

            watch_groups: dict[str, WatchGroup] = {}
            for (prov, inst), rs in grouped.items():
                runners: list[RouteRunner] = []

                for route in rs:
                    route_id = str(route.get("id") or "").strip()
                    route_cfg = _route_cfg_provider(route_id)

                    sink_name = str(route.get("sink") or "").strip().lower()
                    if not sink_name:
                        continue
                    sink_inst = str(route.get("sink_instance") or "default").strip() or "default"
                    try:
                        sink = _make_sink(sink_name, route_cfg, sink_inst)
                    except Exception as e:
                        _log(f"Skipping route with invalid sink '{sink_name}': {e}", "WARNING")
                        continue
                    disp = Dispatcher(
                        [
                            sink,
                            _SchedulerEventSink(
                                route_id,
                                str(route.get("provider") or prov),
                                str(route.get("provider_instance") or inst),
                            ),
                        ],
                        cfg_provider=route_cfg,
                    )
                    runners.append(RouteRunner(route_id=route_id, route=route, sink=sink, dispatcher=disp))

                if not runners:
                    continue

                md = MultiDispatcher([rr.dispatcher for rr in runners])

                def group_cfg_provider(p: str = prov, i: str = inst) -> dict[str, Any]:
                    cfg = load_config() or {}
                    built = build_route_cfg(
                        cfg,
                        {"provider": p, "provider_instance": i, "sink": "", "sink_instance": "default", "filters": {}},
                    )
                    watch_cfg = built.setdefault("scrobble", {}).setdefault("watch", {})
                    for key in ROUTE_POLL_KEYS:
                        poll = group_poll_seconds(cfg, p, i, key)
                        if poll is None:
                            watch_cfg.pop(key, None)
                        else:
                            watch_cfg[key] = poll
                    return built

                watcher = _make_watcher(prov, md, group_cfg_provider, inst)
                if hasattr(watcher, "start_async"):
                    watcher.start_async()
                else:
                    threading.Thread(target=watcher.start, daemon=True).start()

                key = f"{prov}:{inst}"
                watch_groups[key] = WatchGroup(
                    provider=prov,
                    provider_instance=inst,
                    watcher=watcher,
                    routes=runners,
                    started_at=time.time(),
                )
                threading.Thread(target=_retry_deliveries, args=(watch_groups[key],), daemon=True).start()

            self._app.state.watch_groups = watch_groups
            return self.status()

    def stop_all(self, wait: bool = True) -> dict[str, Any]:
        with self._lock:
            groups = getattr(self._app.state, "watch_groups", None)
            groups_copy = dict(groups) if isinstance(groups, dict) else {}
            for group in groups_copy.values():
                group.retry_stop.set()
            self._app.state.watch_groups = {}
            if wait:
                _stop_groups(groups_copy)
            elif groups_copy:
                threading.Thread(target=_stop_groups, args=(groups_copy,), daemon=True).start()
            return self.status()

    def status(self) -> dict[str, Any]:
        groups = getattr(self._app.state, "watch_groups", None)
        if not isinstance(groups, dict):
            groups = {}

        out_groups: list[dict[str, Any]] = []
        out_routes: list[dict[str, Any]] = []

        for k, g in groups.items():
            try:
                alive = bool(getattr(g.watcher, "is_alive", lambda: False)())
            except Exception:
                alive = False
            out_groups.append(
                {
                    "id": k,
                    "provider": g.provider,
                    "provider_instance": g.provider_instance,
                    "running": bool(alive),
                    "routes": list(dict.fromkeys(str(rr.route.get("_cw_parent_route_id") or rr.route.get("id") or "") for rr in (g.routes or []))),
                }
            )
            for rr in (g.routes or []):
                cfg = load_config() or {}
                r = find_route(cfg, rr.route_id) or rr.route or {}
                out_routes.append(
                    {
                        "id": str(r.get("_cw_parent_route_id") or r.get("id") or ""),
                        **({"sync_user": str(r["_cw_sync_user"])} if r.get("_cw_sync_user") else {}),
                        "provider": str(r.get("provider") or g.provider),
                        "provider_instance": str(r.get("provider_instance") or g.provider_instance),
                        "sink": str(r.get("sink") or ""),
                        "sink_instance": str(r.get("sink_instance") or "default"),
                        "enabled": bool(r.get("enabled", True)),
                        "running": bool(alive) and bool(r.get("enabled", True)),
                    }
                )

        return {"groups": out_groups, "routes": out_routes}


def get_manager(app: Any) -> WatchManager:
    mgr = getattr(app.state, "watch_manager", None)
    if isinstance(mgr, WatchManager):
        return mgr
    mgr = WatchManager(app)
    app.state.watch_manager = mgr
    return mgr


def start_from_config(app: Any) -> dict[str, Any]:
    return get_manager(app).start_from_config()


def stop_all(app: Any, wait: bool = True) -> dict[str, Any]:
    return get_manager(app).stop_all(wait=wait)


def status(app: Any) -> dict[str, Any]:
    return get_manager(app).status()


__all__ = (
    "WatchManager",
    "WatchGroup",
    "RouteRunner",
    "MultiDispatcher",
    "get_manager",
    "start_from_config",
    "stop_all",
    "status",
)
