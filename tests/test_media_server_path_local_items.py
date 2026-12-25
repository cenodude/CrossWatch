# tests/test_media_server_path_local_items.py
# CrossWatch - Path matching for Jellyfin and Emby items without external IDs
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime
import json
from typing import Any
from urllib.parse import unquote

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.path_matching import path_keys

STAMP = "2026-10-27T19:00:00Z"
FILES = {
    "one": "/media/home/1990/Birthday/Birthday.mkv",
    "two": "/media/home/1995/Birthday 2/Birthday.mkv",
    "family": "/media/tv/Family/Season 1/Family S01E01.mkv",
    "trips": "/media/tv/Trips/Season 1/Trips S01E01.mkv",
    "alien": "/media/movies/Alien (1979)/Alien.mkv",
}
LOCAL = ("one", "two", "family", "trips")
SERVERS = ["JELLYFIN", "EMBY"]


class Response:
    def __init__(self, payload: Any = None, status: int = 200) -> None:
        self.status_code = status
        self.payload = payload
        self.headers: dict[str, str] = {}
        self.text = json.dumps(payload)

    def json(self) -> Any:
        return self.payload


class MediaServer:
    def __init__(self, prefix: str = "", root: str = "/media") -> None:
        self.prefix = prefix
        self.log: list[tuple[str, str]] = []
        self.reads = 0
        self.saved: dict[str, float] = {}
        self.rows: dict[str, dict[str, Any]] = {}
        for name, path in FILES.items():
            path = root + path.removeprefix("/media")
            row: dict[str, Any] = {"Id": prefix + name, "Path": path, "ProviderIds": {}, "RunTimeTicks": 36_000_000_000,
                                   "UserData": {"Played": False, "PlayCount": 0, "PlaybackPositionTicks": 0}}
            if name in {"family", "trips"}:
                show = name.title()
                self.rows[prefix + "show-" + name] = {"Id": prefix + "show-" + name, "Type": "Series", "Name": show, "ProviderIds": {}, "UserData": {}}
                row.update(Type="Episode", Name="Pilot", SeriesId=prefix + "show-" + name, SeriesName=show, ParentIndexNumber=1, IndexNumber=1)
            elif name == "alien":
                row.update(Type="Movie", Name="Alien", ProductionYear=1979, ProviderIds={"Tmdb": "348"})
            else:
                row.update(Type="Movie", Name="Birthday")
            self.rows[prefix + name] = row

    def watch(self, *names: str, stamp: str | None = STAMP) -> None:
        for name in names:
            data = self.rows[self.prefix + name]["UserData"]
            data.update(Played=True, PlayCount=1)
            data.pop("LastPlayedDate", None)
            if stamp:
                data["LastPlayedDate"] = stamp

    def unwatch(self, *names: str) -> None:
        for name in names:
            self.rows[self.prefix + name]["UserData"] = {"Played": False, "PlayCount": 0, "PlaybackPositionTicks": 0}

    def resume(self, name: str, seconds: int) -> None:
        self.rows[self.prefix + name]["UserData"].update(PlaybackPositionTicks=seconds * 10_000_000, LastPlayedDate=STAMP)

    def watched(self) -> set[str]:
        return {iid.removeprefix(self.prefix) for iid, row in self.rows.items() if row["UserData"].get("Played")}

    def request(self, client: Any, method: str, path: str, *, params: Any = None, json: Any = None) -> Response:
        params = dict(params or {})
        tail = unquote(path).rstrip("/").split("/")
        if method in {"POST", "DELETE"}:
            iid = tail[-2] if tail[-1] == "UserData" else tail[-1]
            assert iid in self.rows, f"unexpected {method} {path}"
            name = iid.removeprefix(self.prefix)
            if tail[-1] == "UserData":
                data = self.rows[iid]["UserData"]
                data.update(json or {})
                if "Played" not in (json or {}):
                    self.log.append(("progress", name))
            elif method == "DELETE":
                self.log.append(("unwatch", name))
                self.unwatch(name)
            else:
                self.log.append(("watch", name))
                raw = str(params.get("DatePlayed") or STAMP)
                self.watch(name, stamp=raw if "T" in raw else datetime.strptime(raw, "%Y%m%d%H%M%S").strftime("%Y-%m-%dT%H:%M:%SZ"))
            return Response({})
        if tail[-1] in {"VirtualFolders", "Sessions"}:
            return Response([])
        if tail[-1] == "Episodes":
            return self.page([r for r in self.rows.values() if r.get("SeriesId") == tail[-2]], params)
        if tail[-1] == "Items":
            return self.items(params)
        if len(tail) > 1 and tail[-2] == "Items":
            row = self.rows.get(tail[-1])
            return Response(row, 200 if row else 404)
        raise AssertionError(f"unexpected {method} {path} {params}")

    def items(self, params: dict[str, Any]) -> Response:
        kinds = set(str(params.get("IncludeItemTypes") or "").split(",")) - {""}
        rows = [r for r in self.rows.values() if not kinds or r["Type"] in kinds]
        since = params.get("MinDateLastSaved") or params.get("MinDateLastSavedForUser")
        if since:
            at = datetime.fromisoformat(since.replace("Z", "+00:00")).timestamp()
            rows = [r for r in rows if self.saved.get(r["Id"], 0) >= at]
        if params.get("Ids") or params.get("ids"):
            wanted = str(params.get("Ids") or params.get("ids")).split(",")
            rows = [r for r in rows if r["Id"] in wanted]
        if params.get("SearchTerm"):
            rows = [r for r in rows if str(params["SearchTerm"]).lower() in r["Name"].lower()]
        if params.get("AnyProviderIdEquals"):
            wanted = {p.lower() for p in str(params["AnyProviderIdEquals"]).split(",")}
            rows = [r for r in rows if wanted & {f"{k}.{v}".lower() for k, v in r["ProviderIds"].items()}]
        if params.get("Filters") == "IsPlayed":
            rows = [r for r in rows if r["UserData"].get("Played")]
            if params.get("Limit") != 1:
                self.reads += 1
        if params.get("Filters") == "IsResumable":
            rows = [r for r in rows if r["UserData"].get("PlaybackPositionTicks")]
        return self.page(rows, params)

    @staticmethod
    def page(rows: list[dict[str, Any]], params: dict[str, Any]) -> Response:
        start = int(params.get("StartIndex") or 0)
        limit = int(params.get("Limit") or 500)
        return Response(json.loads(json.dumps({"Items": rows[start:start + limit], "TotalRecordCount": len(rows)})))


class Plex:
    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.log: list[tuple[str, str]] = []
        self.items: dict[str, dict[str, Any]] = {}
        for n, (name, path) in enumerate(FILES.items(), 101):
            ids: dict[str, str] = {"plex": str(n)}
            extra: dict[str, Any] = {"title": "Birthday"}
            if name in {"family", "trips"}:
                extra = {"type": "episode", "title": "Pilot", "season": 1, "episode": 1, "series_title": name.title()}
            elif name == "alien":
                ids, extra = {"plex": str(n), "tmdb": "348"}, {"title": "Alien", "year": 1979}
            self.items[name] = {"type": "movie", "ids": ids, "media_paths": ["/data" + path.removeprefix("/media")], **extra}

    def watch(self, *names: str) -> None:
        for name in names:
            self.rows[name] = {**self.items[name], "watched": True, "watched_at": STAMP}

    def watched(self) -> set[str]:
        return set(self.rows)

    def _find(self, item: Any) -> str | None:
        hits = [n for n, row in self.items.items() if path_keys(row) & path_keys(item) or canonical_key(row) == canonical_key(item)]
        return hits[0] if len(hits) == 1 else None

    def name(self) -> str:
        return "PLEX"

    label = name

    def features(self) -> dict[str, bool]:
        return {"history": True, "progress": True}

    def capabilities(self) -> dict[str, Any]:
        return {"features": self.features(), "index_semantics": "present"}

    def is_configured(self, _cfg: Any) -> bool:
        return True

    def health(self, *_a: Any, **_kw: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": self.features()}

    def build_index(self, _cfg: Any, *, feature: str) -> dict[str, Any]:
        return {canonical_key(row): dict(row) for row in self.rows.values()}

    def add(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        found = [(name, item) for item in items if (name := self._find(item))]
        for name, item in found:
            self.log.append(("watch" if feature == "history" else "progress", name))
            self.rows[name] = {**self.items[name], **{k: item[k] for k in ("watched", "watched_at", "progress_ms", "progress_at", "duration_ms") if k in item}}
        return {"ok": True, "count": len(found), "confirmed_keys": [canonical_key(item) for _name, item in found]}

    def remove(self, _cfg: Any, items: Any, *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        found = [(name, item) for item in items if (name := self._find(item))]
        for name, _item in found:
            self.log.append(("unwatch", name))
            self.rows.pop(name, None)
        return {"ok": True, "count": len(found), "confirmed_keys": [canonical_key(item) for _name, item in found]}


def _module(provider: str) -> Any:
    import importlib

    return importlib.import_module(f"providers.sync._mod_{provider}")


class Sync:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, base: Any, left: str, right: str, mode: str, feature: str = "history",
                 remove_mode: str = "source_deletes") -> None:
        from test_orchestrator_dry_run_no_side_effects import _cfg

        self.sides: dict[str, Any] = {}
        ops: dict[str, Any] = {}
        state = base / ".cw_state"
        state.mkdir(parents=True, exist_ok=True)
        for provider in (left, right):
            if provider == "PLEX":
                self.sides[provider] = ops[provider] = Plex()
                continue
            module = _module(provider)
            server = self.sides[provider] = MediaServer(provider[0].lower() + "-", root=f"/{provider.lower()}")
            client = module.JFClient if provider == "JELLYFIN" else module.EMBYClient
            monkeypatch.setattr(client, "_request", lambda c, m, p, s=server, **kw: s.request(c, m, p, **kw))
            monkeypatch.setattr(type(module.OPS), "health", lambda *_a, **_kw: {"ok": True, "status": "ok", "features": {"history": True, "progress": True}})
            if provider == "JELLYFIN":
                monkeypatch.setattr(module.JFClient, "server_version", lambda *_a, **_kw: "10.11.0")
            common = __import__(f"providers.sync.{provider.lower()}._common", fromlist=["x"])
            monkeypatch.setattr(common, "STATE_DIR" if provider == "JELLYFIN" else "_STATE_DIR", state)
            ops[provider] = module.OPS
        monkeypatch.setattr("cw_platform.orchestrator._pairs.record_health", lambda *_a: None)
        monkeypatch.setattr("cw_platform.orchestrator.facade.load_sync_providers", lambda: ops)
        monkeypatch.setattr("cw_platform.orchestrator._snapshots.provider_configured", lambda *_a: True)
        monkeypatch.setattr("cw_platform.orchestrator._unresolved.STATE_DIR", state)
        monkeypatch.setattr("cw_platform.orchestrator._blackbox.STATE_DIR", state)
        self.cfg = _cfg(False)
        for provider in (left, right):
            if provider != "PLEX":
                self.cfg[provider.lower()] = {"server": f"http://{provider.lower()}.local", "access_token": "t", "user_id": "u"}
        self.cfg["sync"].update(enable_remove=True, include_observed_deletes=True, drop_guard=False, one_way_remove_mode=remove_mode)
        self.pair = self.cfg["pairs"][0]
        self.pair.update(source=left, target=right, mode=mode, path_matching=True, feature=feature,
                         features={feature: {"enable": True, "add": True, "remove": True, "remove_mode": remove_mode}})
        self.state = state

    def run(self, times: int = 1) -> None:
        from cw_platform.orchestrator import Orchestrator

        for _ in range(times):
            assert not Orchestrator(self.cfg).run()["errors"]

    def log(self) -> dict[str, list[tuple[str, str]]]:
        return {name: sorted(side.log) for name, side in self.sides.items() if side.log}

    def clear(self) -> None:
        for side in self.sides.values():
            side.log.clear()


MODES = [("one-way", "source_deletes"), ("one-way", "mirror"), ("two-way", "source_deletes")]


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_plex_to_server_keeps_same_titles_apart(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, mode: str, remove_mode: str) -> None:
    sync = Sync(monkeypatch, config_base, "PLEX", provider, mode, remove_mode=remove_mode)
    sync.sides["PLEX"].watch(*FILES)
    sync.run(4)
    assert sync.log() == {provider: [("watch", name) for name in sorted(FILES)]}
    sync.clear()
    sync.sides["PLEX"].rows.pop("one")
    sync.sides["PLEX"].rows.pop("trips")
    sync.run(3)
    assert sync.log() == {provider: [("unwatch", "one"), ("unwatch", "trips")]}


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_server_to_plex_keeps_same_titles_apart(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, mode: str, remove_mode: str) -> None:
    sync = Sync(monkeypatch, config_base, provider, "PLEX", mode, remove_mode=remove_mode)
    sync.sides[provider].watch(*FILES)
    sync.run(4)
    assert sync.log() == {"PLEX": [("watch", name) for name in sorted(FILES)]}
    sync.clear()
    sync.sides[provider].unwatch("one", "trips")
    sync.run(3)
    assert sync.log() == {"PLEX": [("unwatch", "one"), ("unwatch", "trips")]}


@pytest.mark.parametrize("mode,remove_mode", MODES)
@pytest.mark.parametrize("left,right", [("JELLYFIN", "EMBY"), ("EMBY", "JELLYFIN")])
def test_jellyfin_and_emby_keep_same_titles_apart(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str) -> None:
    sync = Sync(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode)
    sync.sides[left].watch(*FILES)
    sync.run(4)
    assert sync.log() == {right: [("watch", name) for name in sorted(FILES)]}
    sync.clear()
    sync.sides[left].unwatch("two", "family")
    sync.run(3)
    assert sync.log() == {right: [("unwatch", "family"), ("unwatch", "two")]}


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
@pytest.mark.parametrize("server_first", [False, True])
def test_saved_title_keys_and_toggling_remove_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, mode: str,
                                                      remove_mode: str, server_first: bool) -> None:
    from providers.sync import _path_matching

    left, right = (provider, "PLEX") if server_first else ("PLEX", provider)
    sync = Sync(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode)
    for side in sync.sides.values():
        side.watch(*FILES)
    settle = _path_matching._settle_item_keys

    def titles_only(index: Any, feature: str) -> Any:
        out = {}
        for key, item in index.items():
            if (title := item.get("_cw_title_key")):
                key = title + key[len(key.split("@", 1)[0]):]
                item = {**{k: v for k, v in item.items() if k != "_cw_title_key"}, "ids": {}}
            out[key] = item
        return out

    monkeypatch.setattr(_path_matching, "_settle_item_keys", titles_only)
    monkeypatch.setattr("cw_platform.path_matching.without_replaced_paths", lambda previous, *_a: previous)
    sync.run()
    for side in sync.sides.values():
        side.watch(*FILES)
    sync.clear()
    monkeypatch.setattr(_path_matching, "_settle_item_keys", settle)
    sync.run(3)
    assert not sync.log()
    if remove_mode == "source_deletes":
        for enabled in (False, True, False, True):
            sync.pair["path_matching"] = enabled
            sync.run()
            assert not [entry for log in sync.log().values() for entry in log if entry[0] == "unwatch"]


@pytest.mark.parametrize("left,right", [("JELLYFIN", "EMBY"), ("EMBY", "JELLYFIN")])
@pytest.mark.parametrize("mode,remove_mode", MODES)
def test_unique_titles_still_match_when_paths_differ(config_base: Any, monkeypatch: pytest.MonkeyPatch, left: str, right: str, mode: str, remove_mode: str) -> None:
    sync = Sync(monkeypatch, config_base, left, right, mode, remove_mode=remove_mode)
    for n, side in enumerate(sync.sides.values()):
        side.rows[side.prefix + "one"]["Path"] = f"/folder{n}/Birthday.mkv"
        del side.rows[side.prefix + "two"]
        side.watch("one")
    sync.run(3)
    assert not sync.log()


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
@pytest.mark.parametrize("name", ["one", "alien"])
def test_single_item_full_cycle(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, mode: str, remove_mode: str, name: str) -> None:
    sync = Sync(monkeypatch, config_base, "PLEX", provider, mode, remove_mode=remove_mode)
    plex, server = sync.sides["PLEX"], sync.sides[provider]

    def after(times: int = 3) -> dict[str, list[tuple[str, str]]]:
        sync.clear()
        sync.run(times)
        return sync.log()

    for _ in range(2):
        plex.watch(name)
        assert after(4) == {provider: [("watch", name)]}
        plex.rows.pop(name)
        assert after() == {provider: [("unwatch", name)]}
    plex.watch(name)
    after()
    server.unwatch(name)
    assert after() == ({"PLEX": [("unwatch", name)]} if mode == "two-way" else {})


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("server_first", [False, True])
@pytest.mark.parametrize("mode", ["one-way", "two-way"])
def test_progress_keeps_same_titles_apart(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, server_first: bool, mode: str) -> None:
    left, right = (provider, "PLEX") if server_first else ("PLEX", provider)
    sync = Sync(monkeypatch, config_base, left, right, mode, feature="progress")
    plex, server = sync.sides["PLEX"], sync.sides[provider]
    for n, name in enumerate(LOCAL, 10):
        if server_first:
            server.resume(name, n * 60)
        else:
            plex.rows[name] = {**plex.items[name], "progress_ms": n * 60_000, "duration_ms": 3_600_000, "progress_at": STAMP}
    sync.run(3)
    assert {name: row["progress_ms"] for name, row in plex.rows.items()} == {name: n * 60_000 for n, name in enumerate(LOCAL, 10)}
    assert {name: server.rows[server.prefix + name]["UserData"]["PlaybackPositionTicks"] for name in LOCAL} == {
        name: n * 600_000_000 for n, name in enumerate(LOCAL, 10)}
    assert sync.log() == {right: [("progress", name) for name in sorted(LOCAL)]}


def _index(monkeypatch: pytest.MonkeyPatch, server: MediaServer, provider: str, enabled: bool) -> Any:
    module = _module(provider)
    client = module.JFClient if provider == "JELLYFIN" else module.EMBYClient
    monkeypatch.setattr(client, "_request", lambda c, m, p, **kw: server.request(c, m, p, **kw))
    cfg = {provider.lower(): {"server": "http://local", "access_token": "t", "user_id": "u"}, "_cw_path_matching": enabled}
    return module.OPS.build_index(cfg, feature="history")


@pytest.fixture()
def pair_state(config_base: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    from providers.sync.emby import _common as emby
    from providers.sync.jellyfin import _common as jellyfin

    monkeypatch.setattr(jellyfin, "STATE_DIR", config_base)
    monkeypatch.setattr(emby, "_STATE_DIR", config_base)
    monkeypatch.setenv("CW_PAIR_SCOPE", "pair-1")
    return config_base


@pytest.mark.parametrize("provider", SERVERS)
def test_saved_reads_are_kept_apart_per_path_setting(pair_state: Any, monkeypatch: pytest.MonkeyPatch, provider: str) -> None:
    server = MediaServer()
    server.watch(*FILES)
    plain = _index(monkeypatch, server, provider, False)
    paths = _index(monkeypatch, server, provider, True)
    reads = server.reads
    assert reads
    assert _index(monkeypatch, server, provider, False) == plain
    assert _index(monkeypatch, server, provider, True) == paths
    assert server.reads == reads
    assert not any("guid" in (row.get("ids") or {}) for row in plain.values())
    assert sorted(row["ids"]["guid"].rsplit(":", 1)[1] for row in paths.values() if "guid" in (row.get("ids") or {})) == sorted(LOCAL)
    assert not any("_cw_title_key" in row for index in (plain, paths) for row in index.values())


@pytest.mark.parametrize("provider", SERVERS)
def test_only_colliding_items_with_a_path_get_a_server_key(pair_state: Any, monkeypatch: pytest.MonkeyPatch, provider: str) -> None:
    server = MediaServer()
    server.rows["one"]["Path"] = server.rows["two"]["Path"] = None
    server.watch("one", "family", "alien")
    plain = _index(monkeypatch, server, provider, False)
    paths = _index(monkeypatch, server, provider, True)
    assert set(plain) == set(paths)
    server.watch("two", "trips")
    keys = {key.split("@")[0] for key in _index(monkeypatch, server, provider, True)}
    assert "movie|title:birthday|year:" in keys
    assert sorted(key.split("#")[0].rsplit(":", 1)[1] for key in keys if key.startswith("guid:")) == ["family", "trips"]


def test_untimed_emby_plays_keep_same_titles_apart(pair_state: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    server = MediaServer()
    server.watch(*LOCAL, stamp=None)
    index = _index(monkeypatch, server, "EMBY", True)
    assert sorted(row["emby_item_id"] for row in index.values()) == sorted(LOCAL)


def test_same_item_number_on_two_servers_is_not_the_same_item() -> None:
    from types import SimpleNamespace
    from providers.sync._path_matching import key_by_item

    keys = set()
    for address in ("http://a", "http://b"):
        adapter = SimpleNamespace(path_matching=True, cfg=SimpleNamespace(server=address))
        keys.add(key_by_item(adapter, {"type": "movie", "title": "Birthday", "ids": {}}, "title", "EMBY", "5"))
    assert len(keys) == 2


@pytest.mark.parametrize("provider", SERVERS)
@pytest.mark.parametrize("mode,remove_mode", MODES)
@pytest.mark.parametrize("runs", [1, 2])
def test_state_saved_before_the_fix_removes_nothing(config_base: Any, monkeypatch: pytest.MonkeyPatch, provider: str, mode: str, remove_mode: str, runs: int) -> None:
    sync = Sync(monkeypatch, config_base, "PLEX", provider, mode, remove_mode=remove_mode)
    sync.sides["PLEX"].watch("one", "family", "alien")
    with monkeypatch.context() as old:
        for planner in ("_pairs_oneway", "_pairs_twoway"):
            old.setattr(f"cw_platform.orchestrator.{planner}.without_placeholders", lambda current, *_a, **_kw: current)
            old.setattr(f"cw_platform.orchestrator.{planner}.without_replaced_paths", lambda previous, *_a: previous)
        sync.run(runs)
    sync.clear()
    sync.run(3)
    assert not sync.log()
    sync.sides["PLEX"].rows.pop("one")
    sync.run(2)
    assert sync.log() == {provider: [("unwatch", "one")]}
