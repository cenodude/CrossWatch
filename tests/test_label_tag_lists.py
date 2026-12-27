# tests/test_label_tag_lists.py
# CrossWatch - Plex labels and Emby or Jellyfin tags as playlists
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit
from xml.etree import ElementTree

import pytest

from cw_platform import interactive_reads
from cw_platform import playlists_runner as runner
from cw_platform import run_control
from cw_platform.playlists import BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID, PlaylistPermissionError, PlaylistResource, PlaylistUnavailableError
from providers.sync._mod_PLEX import _PLAYLIST_CAPABILITIES
from providers.sync.emby import _playlists as emby
from providers.sync.jellyfin import _playlists as jelly
from providers.sync.plex import _playlists as pl
from services import playlists as service
from services.playlists import _resource_with_manage_flags
from test_playlists_runner import FakeOps, _mapping, _movie


def _title(key: int, type_: str = "movie", tmdb: int | None = None) -> Any:
    return SimpleNamespace(ratingKey=str(key), type=type_, title=f"T{key}", year=2020, guid=f"plex://{type_}/{key}",
                           guids=[SimpleNamespace(id=f"tmdb://{tmdb or key}")], librarySectionID="1")


class _Server:
    _token = "TOK"

    def __init__(self) -> None:
        self.labels = {"Kids": "7", "Overlay": "8"}
        self.titles: dict[str, list[Any]] = {"1": [_title(1), _title(2)], "2": [_title(3, "show")]}
        self.fail: set[str] = set()
        self.calls: list[str] = []
        self.refuse = ""
        self._session = SimpleNamespace(put="PUT")
        self.every = {str(k): _title(k, "show" if k == 3 else "movie") for k in range(1, 6)}
        self.library = SimpleNamespace(sections=lambda: [
            SimpleNamespace(key="9", type="artist"),
            SimpleNamespace(key="1", type="movie", collections=lambda: []),
            SimpleNamespace(key="2", type="show", collections=lambda: []),
        ])

    def write(self, path: str) -> None:
        if self.refuse:
            raise RuntimeError(self.refuse)
        args = {key: values[0] for key, values in parse_qs(urlsplit(path).query).items()}
        section, add = path.split("/")[3], args.get("label[0].tag.tag")
        name = add or unquote(args["label[].tag.tag-"])
        assert name == "Kids" and args["type"] == ("2" if section == "2" else "1")
        for rk in args["id"].split(","):
            self.titles[section] = [row for row in self.titles[section] if row.ratingKey != rk] + ([self.every[rk]] if add else [])
        self.labels.setdefault("Kids", "7")

    def playlists(self) -> list[Any]:
        return [SimpleNamespace(ratingKey="50", title="Weekend", playlistType="video", smart=False)]

    def query(self, path: str, method: Any = None) -> Any:
        self.calls.append(path)
        if method == "PUT":
            return self.write(path)
        if "labels" in self.fail:
            raise RuntimeError("labels down")
        root = ElementTree.Element("MediaContainer")
        for title, key in self.labels.items():
            ElementTree.SubElement(root, "Directory", title=title, key=key)
        return root

    def fetchItems(self, path: str, container_size: int = 0) -> list[Any]:
        self.calls.append(path)
        section = path.split("/")[3]
        if section in self.fail:
            raise RuntimeError("library down")
        return list(self.titles[section]) if "label=7&" in path else []


@pytest.fixture
def plex(monkeypatch: pytest.MonkeyPatch) -> tuple[_Server, Any]:
    monkeypatch.setattr(pl.cloud_lists, "list_resources", lambda _adapter: [])
    server = _Server()

    def resolve(_adapter: Any, item: Any, **_kw: Any) -> Any:
        obj = server.every.get(str(item["ids"].get("tmdb")))
        if obj is None:
            return None, "", pl.HINT_NOT_IN_LIBRARY
        obj.librarySectionID = "2" if obj.type == "show" else "1"
        return obj, obj.type, ""

    monkeypatch.setattr(pl, "_resolve_object", resolve)
    return server, SimpleNamespace(client=SimpleNamespace(server=server), instance_id="default")


class _PlexOps(FakeOps):
    def __init__(self, adapter: Any) -> None:
        super().__init__("PLEX", {})
        self.adapter = adapter

    def list_playlist_resources(self, cfg: Any, *, instance: Any = None) -> list[PlaylistResource]:
        return pl.list_resources(self.adapter)

    def get_playlist_snapshot(self, cfg: Any, playlist_id: Any, *, instance: Any = None) -> Any:
        return pl.get_snapshot(self.adapter, playlist_id)

    def add_playlist_items(self, cfg: Any, playlist_id: Any, items: Any, *, instance: Any = None) -> Any:
        return pl.add(self.adapter, playlist_id, items)

    def remove_playlist_items(self, cfg: Any, playlist_id: Any, items: Any, *, instance: Any = None) -> Any:
        return pl.remove(self.adapter, playlist_id, items)


def _run(adapter: Any, target: FakeOps) -> dict[str, Any]:
    mapping = _mapping(src_pl="label:Kids")
    mapping["source"]["provider"] = "PLEX"
    mapping["target"]["provider"] = mapping["targets"][0]["provider"] = "SILO"
    return runner.run_mapping({"plex": {}, "silo": {}, "runtime": {}}, mapping, providers={"PLEX": _PlexOps(adapter), "SILO": target})


def _tmdb(target: FakeOps) -> list[str]:
    return sorted(item["ids"]["tmdb"] for item in target.pl["T1"]["items"])


def test_labels_are_listed_last_and_can_be_written(plex) -> None:
    _server, adapter = plex
    rows = pl.list_resources(adapter)
    assert [row.id for row in rows][-2:] == ["label:Kids", "label:Overlay"]
    assert "50" in [row.id for row in rows]
    label = _resource_with_manage_flags(rows[-2], _PlexOps(adapter))
    assert label["endpoint_type"] == "label" and label["writable"]
    assert not any(label[flag] for flag in ("can_reorder", "can_rename", "can_delete"))
    assert "label" in _PLAYLIST_CAPABILITIES["endpoint_types"] and _PLAYLIST_CAPABILITIES["create_endpoint_types"][-1] == "label"


def test_failed_label_list_keeps_the_other_lists(plex) -> None:
    server, adapter = plex
    server.fail.add("labels")
    assert [row.id for row in pl.list_resources(adapter)] == [pl.WATCHLIST_ID, "50"]


def test_label_joins_libraries_and_counts_a_title_once(plex) -> None:
    server, adapter = plex
    server.titles["1"].append(_title(4, tmdb=1))
    snapshot = pl.get_snapshot(adapter, "label:kids")
    assert [(item.item["type"], item.item["ids"]["tmdb"]) for item in snapshot.items] == [("movie", "1"), ("movie", "2"), ("show", "3")]
    assert len([call for call in server.calls if "/all?" in call]) == 2


def test_label_mapping_follows_the_label_and_keeps_manual_titles(plex, config_base) -> None:
    server, adapter = plex
    target = FakeOps("SILO", {"T1": {"name": "Kids", "items": [_movie(99)]}})
    assert _run(adapter, target)["added"] == 3
    server.titles["1"] = [_title(1), _title(5)]
    result = _run(adapter, target)
    assert (result["added"], result["removed"]) == (1, 1)
    assert _tmdb(target) == ["1", "3", "5", "99"]


def test_unreadable_library_stops_the_run_without_removals(plex, config_base) -> None:
    server, adapter = plex
    target = FakeOps("SILO", {"T1": {"name": "Kids", "items": []}})
    _run(adapter, target)
    server.fail.add("2")
    with pytest.raises(RuntimeError, match="library down"):
        _run(adapter, target)
    assert _tmdb(target) == ["1", "2", "3"]


def test_deleted_label_is_missing_and_removes_nothing(plex, config_base) -> None:
    server, adapter = plex
    target = FakeOps("SILO", {"T1": {"name": "Kids", "items": []}})
    _run(adapter, target)
    del server.labels["Kids"]
    with pytest.raises(PlaylistUnavailableError):
        _run(adapter, target)
    assert _tmdb(target) == ["1", "2", "3"]


def test_label_without_titles_removes_what_crosswatch_added(plex, config_base) -> None:
    server, adapter = plex
    target = FakeOps("SILO", {"T1": {"name": "Kids", "items": [_movie(99)]}})
    _run(adapter, target)
    server.titles = {"1": [], "2": []}
    assert _run(adapter, target)["removed"] == 3
    assert _tmdb(target) == ["99"]


def test_review_reuses_the_lists_and_label_it_already_read(plex) -> None:
    server, adapter = plex
    reads = interactive_reads.ReviewReads()
    try:
        with interactive_reads.use_review_reads(reads, collecting=True):
            lists, titles = pl.list_resources(adapter), pl.get_snapshot(adapter, "label:Kids")
        server.fail |= {"labels", "1", "2"}
        with interactive_reads.use_review_reads(reads):
            assert [row.id for row in pl.list_resources(adapter)] == [row.id for row in lists]
            assert pl.get_snapshot(adapter, "label:Kids").ordered_keys() == titles.ordered_keys()
    finally:
        reads.close()


@pytest.mark.parametrize("call", [
    lambda a: pl.reorder(a, "label:Kids", []),
    lambda a: pl.rename(a, "label:Kids", "New"),
    lambda a: pl.delete(a, "label:Kids"),
])
def test_label_cannot_be_renamed_deleted_or_ordered(plex, call) -> None:
    server, adapter = plex
    with pytest.raises(pl.PlaylistUnsupported):
        call(adapter)
    assert server.calls == []


def _to(provider: str, playlist_id: str, target_ops: Any, source: FakeOps) -> dict[str, Any]:
    mapping = _mapping(dst_pl=playlist_id)
    mapping["source"]["provider"] = "SILO"
    mapping["target"]["provider"] = mapping["targets"][0]["provider"] = provider
    return runner.run_mapping({provider.lower(): {}, "silo": {}, "runtime": {}}, mapping, providers={provider: target_ops, "SILO": source})


def _show(tmdb: int) -> dict[str, Any]:
    return {**_movie(tmdb), "type": "show"}


def test_label_destination_follows_the_source_and_keeps_manual_labels(plex, config_base) -> None:
    server, adapter = plex
    del server.labels["Kids"]
    server.titles = {"1": [], "2": []}
    source = FakeOps("SILO", {"L1": {"name": "Kids", "items": [_movie(1), _show(3), _movie(77)]}})
    result = _to("PLEX", "label:Kids", _PlexOps(adapter), source)
    assert result["added"] == 2 and len(result["unresolved"]) == 1
    assert [row.ratingKey for section in "12" for row in server.titles[section]] == ["1", "3"]
    server.titles["1"].append(server.every["5"])
    source.pl["L1"]["items"] = [_movie(2)]
    result = _to("PLEX", "label:Kids", _PlexOps(adapter), source)
    assert (result["added"], result["removed"]) == (1, 2)
    assert [row.ratingKey for section in "12" for row in server.titles[section]] == ["5", "2"]


def test_label_reaches_the_same_title_in_every_library(plex, monkeypatch, cancellable) -> None:
    server, adapter = plex
    server.titles = {"1": [], "2": [], "4": []}
    server.every["40"] = _title(40, tmdb=5)
    sections = server.library.sections()
    server.library = SimpleNamespace(sections=lambda: [*sections, SimpleNamespace(key="4", type="movie", collections=lambda: [])])
    index = {"movie_copies": {"tmdb://5": [("40", "4"), ("5", "1")]}, "show_copies": {"tmdb://5": [("3", "2")]}}
    monkeypatch.setattr(pl, "_hist_build_guid_index", lambda _adapter, _allow, **_kw: index)
    result = pl.add(adapter, "label:Kids", [_movie(5)])
    assert (result["count"], result["confirmed_keys"], result["unresolved"]) == (1, ["tmdb:5"], [])
    assert {section: [row.ratingKey for row in rows] for section, rows in server.titles.items()} == {"1": ["5"], "2": [], "4": ["40"]}
    assert pl.remove(adapter, "label:Kids", [_movie(5)])["confirmed_keys"] == ["tmdb:5"]
    assert not any(server.titles.values())
    write = server.write

    def cancelled_write(path: str) -> None:
        run_control.raise_if_cancelled()
        run_control.request_cancel("*")
        write(path)

    monkeypatch.setattr(server, "write", cancelled_write)
    assert pl.add(adapter, "label:Kids", [_movie(5)])["confirmed_keys"] == ["tmdb:5"]
    assert server.titles["1"] and server.titles["4"]
    assert pl.add(adapter, "label:Kids", [_movie(1)])["confirmed_keys"] == []


def test_label_write_needs_the_server_owner(plex) -> None:
    server, adapter = plex
    server.refuse = "(403) forbidden"
    with pytest.raises(PlaylistPermissionError):
        pl.add(adapter, "label:Kids", [_movie(5)])
    server.refuse = "(500) down"
    assert pl.add(adapter, "label:Kids", [_movie(5)])["confirmed_keys"] == []


def test_labels_are_read_only_for_someone_who_does_not_own_the_server(plex, config_base) -> None:
    server, adapter = plex
    server.readOnlyLibraries = True
    assert not pl.list_resources(adapter)[-1].writable and not pl.create(adapter, "Kids", media_type="label").writable
    assert not pl.get_snapshot(adapter, "label:Kids").resource.writable
    source = FakeOps("SILO", {"L1": {"name": "Kids", "items": [_movie(5)]}})
    with pytest.raises(runner.PlaylistRunError, match="read only"):
        _to("PLEX", "label:Kids", _PlexOps(adapter), source)


def test_new_label_reuses_the_existing_spelling_and_applies_its_titles(plex) -> None:
    _server, adapter = plex
    assert pl.create(adapter, "kids", media_type="label").id == "label:Kids"
    made = pl.create(adapter, "Kids", media_type="label", items=[_movie(5), _movie(77)])
    assert made.extra["seed_unresolved_keys"] == ["tmdb:77"]
    assert "tmdb:5" in pl.get_snapshot(adapter, made.id).by_key()


class _Reply:
    def __init__(self, body: Any = None, status: int = 200) -> None:
        self.status_code, self.body = status, body

    def json(self) -> Any:
        return self.body


class _MediaServer:
    def __init__(self, emby_api: bool) -> None:
        self.emby_api = emby_api
        self.admin = True
        self.status = 204
        self.user_data_ok = True
        self.cancel_on = ""
        self.calls: list[str] = []
        self.rows = {str(n): {"Id": str(n), "Name": f"T{n}", "Type": "Series" if n == 3 else "Movie", "ProductionYear": 2020,
                              "ProviderIds": {"Tmdb": "1" if n == 4 else str(n)}, "Tags": ["space"], "UserData": {"Rating": 8, "IsFavorite": False, "Played": True, "Key": "k"}}
                     for n in range(1, 6)}

    def tag(self, item_id: str, name: str) -> None:
        self.rows[item_id]["Tags"].append(name)

    def tagged(self, name: str) -> list[str]:
        return [key for key, row in self.rows.items() if name in row["Tags"]]

    def _out(self, row: dict[str, Any]) -> dict[str, Any]:
        out = {**row, "Tags": list(row["Tags"]), "UserData": dict(row["UserData"])}
        if self.emby_api:
            out["TagItems"] = [{"Name": tag} for tag in out.pop("Tags")]
        return out

    def get(self, path: str, params: Any = None) -> _Reply:
        run_control.raise_if_cancelled()
        params = params or {}
        self.calls.append(f"GET {path}")
        if path == "/Users/Me":
            return _Reply({"Policy": {"IsAdministrator": self.admin}})
        if path == "/Tags":
            names = sorted({tag for row in self.rows.values() for tag in row["Tags"]})
            return _Reply({"Items": [{"Id": name, "Name": name} for name in names], "TotalRecordCount": len(names)})
        if not path.endswith("/Items"):
            return _Reply(self._out(self.rows[path.rsplit("/", 1)[1]]))
        rows = [self._out(row) for row in self.rows.values()]
        if params.get("Ids"):
            rows = [row for row in rows if row["Id"] == params["Ids"]]
        elif not params.get("Tags"):
            rows = []
        return _Reply({"Items": rows, "TotalRecordCount": len(rows)})

    def post(self, path: str, params: Any = None, json: Any = None) -> _Reply:
        run_control.raise_if_cancelled()
        self.calls.append(f"POST {path}")
        if self.cancel_on and path.startswith(self.cancel_on):
            run_control.request_cancel("*")
        if path.endswith("/UserData"):
            if self.user_data_ok:
                self.rows[path.split("/")[2]]["UserData"].update(json)
            return _Reply(status=204 if self.user_data_ok else 500)
        if self.status != 204:
            return _Reply(status=self.status)
        row = self.rows[path.split("/")[2]]
        if self.emby_api:
            name = json["Tags"][0]["Name"]
            row["Tags"] = [tag for tag in row["Tags"] if tag != name] + ([name] if path.endswith("/Add") else [])
        else:
            row["Tags"] = list(json["Tags"])
            if row["Type"] == "Series":
                row["UserData"] = {"IsFavorite": False}
        return _Reply(status=204)


@pytest.fixture(params=["EMBY", "JELLYFIN"])
def tags(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> tuple[str, Any, _MediaServer, Any]:
    module = emby if request.param == "EMBY" else jelly
    server = _MediaServer(request.param == "EMBY")
    adapter = SimpleNamespace(client=server, cfg=SimpleNamespace(user_id="me"), instance_id="default")
    copies = {"1": ["1", "4"]}
    monkeypatch.setattr(module, "resolve_item_ids", lambda _a, item, feature: copies.get(item["ids"]["tmdb"], [item["ids"]["tmdb"]] if item["ids"]["tmdb"] in server.rows else []))
    ops = _PlexOps(adapter)
    ops.list_playlist_resources = lambda cfg, instance=None: module.list_resources(adapter)
    ops.get_playlist_snapshot = lambda cfg, playlist_id, instance=None: module.get_snapshot(adapter, playlist_id)
    ops.add_playlist_items = lambda cfg, playlist_id, items, instance=None: module.add(adapter, playlist_id, items)
    ops.remove_playlist_items = lambda cfg, playlist_id, items, instance=None: module.remove(adapter, playlist_id, items)
    return request.param, module, server, ops


def test_tag_destination_follows_the_source_and_keeps_other_tags(tags, config_base) -> None:
    provider, _module, server, ops = tags
    source = FakeOps("SILO", {"L1": {"name": "Kids", "items": [_movie(1), _show(3), _movie(77)]}})
    result = _to(provider, "tag:Kids", ops, source)
    assert result["added"] == 2 and len(result["unresolved"]) == 1
    assert server.tagged("Kids") == ["1", "3", "4"]
    server.tag("5", "Kids")
    source.pl["L1"]["items"] = [_movie(2)]
    result = _to(provider, "tag:Kids", ops, source)
    assert (result["added"], result["removed"]) == (1, 2)
    assert server.tagged("Kids") == ["2", "5"]
    assert all("space" in row["Tags"] for row in server.rows.values())
    assert server.rows["3"]["UserData"]["Rating"] == 8 and server.rows["3"]["UserData"]["Played"] is True


def test_tag_source_counts_copies_once_and_ignores_other_tags(tags) -> None:
    _provider, module, server, ops = tags
    for item_id in ("1", "4", "3"):
        server.tag(item_id, "Kids")
    snapshot = module.get_snapshot(ops.adapter, "tag:kids")
    assert sorted(item.item["type"] for item in snapshot.items if item.key) == ["movie", "movie", "show"]
    assert set(snapshot.by_key()) == {"tmdb:1", "tmdb:3#show"}


def test_tag_read_without_tag_data_fails(tags, monkeypatch) -> None:
    _provider, module, server, ops = tags
    monkeypatch.setattr(server, "_out", lambda row: {key: value for key, value in row.items() if key != "Tags"})
    with pytest.raises(RuntimeError, match="incomplete"):
        module.get_snapshot(ops.adapter, "tag:Kids")


def test_tags_are_listed_on_emby_only_and_failures_keep_other_lists(tags, monkeypatch) -> None:
    provider, module, server, ops = tags
    assert [row.id for row in module.list_resources(ops.adapter)] == (["tag:space"] if provider == "EMBY" else [])
    if provider == "EMBY":
        monkeypatch.setattr(module, "_tag_names", lambda _a: 1 / 0)
        assert module.list_resources(ops.adapter) == []


def test_new_tag_writes_nothing_and_reuses_the_existing_spelling(tags) -> None:
    _provider, module, server, ops = tags
    assert module.create(ops.adapter, "SPACE", media_type="tag").id == "tag:space"
    made = module.create(ops.adapter, "New", media_type="tag")
    assert (made.id, made.can_add, made.extra["endpoint_type"]) == ("tag:New", True, "tag")
    assert not any(call.startswith("POST") for call in server.calls)
    seeded = module.create(ops.adapter, "New", media_type="tag", items=[_movie(5), _movie(77)])
    assert seeded.extra["seed_unresolved_keys"] == ["tmdb:77"] and server.tagged("New") == ["5"]


def test_refused_tag_write_is_a_permission_problem(tags) -> None:
    _provider, module, server, ops = tags
    server.status = 403
    with pytest.raises(PlaylistPermissionError):
        module.add(ops.adapter, "tag:Kids", [_movie(5)])
    server.status = 500
    assert module.add(ops.adapter, "tag:Kids", [_movie(5)])["confirmed_keys"] == []


def test_tag_cannot_be_renamed_or_deleted(tags) -> None:
    _provider, module, _server, ops = tags
    for call in (lambda: module.rename(ops.adapter, "tag:Kids", "New"), lambda: module.delete(ops.adapter, "tag:Kids")):
        with pytest.raises(Exception, match="tags must be"):
            call()


@pytest.fixture
def jellyfin(tags) -> tuple[_MediaServer, Any]:
    if tags[0] != "JELLYFIN":
        pytest.skip("Jellyfin only")
    return tags[2], tags[3].adapter


def test_jellyfin_tag_is_read_only_without_an_admin(jellyfin) -> None:
    server, adapter = jellyfin
    server.admin = False
    server.tag("5", "Kids")
    snapshot = jelly.get_snapshot(adapter, "tag:Kids")
    assert len(snapshot.items) == 1 and not snapshot.resource.writable
    assert not jelly.create(adapter, "Kids", media_type="tag").writable


def test_jellyfin_stops_when_series_user_data_is_not_confirmed(jellyfin) -> None:
    server, adapter = jellyfin
    server.user_data_ok = False
    result = jelly.add(adapter, "tag:Kids", [_movie(5), _show(3), _movie(2)])
    assert result["confirmed_keys"] == ["tmdb:5", "tmdb:3#show"] and server.tagged("Kids") == ["3", "5"]
    assert len(result["warnings"]) == 1 and len(result["unresolved"]) == 1


def test_jellyfin_does_not_save_a_title_that_already_has_the_tag(jellyfin) -> None:
    server, adapter = jellyfin
    server.tag("5", "Kids")
    assert jelly.add(adapter, "tag:kids", [_movie(5)])["count"] == 1
    assert not any(call.startswith("POST") for call in server.calls)


def test_saved_tag_stays_selectable_when_the_server_does_not_list_it(tags, monkeypatch) -> None:
    provider, _module, _server, ops = tags
    monkeypatch.setattr(service, "_providers", lambda: {provider: ops})
    cfg = {provider.lower(): {}, "playlists": {"endpoints": [
        {"id": "EP-01", "name": "Kids", "provider": provider, "instance": "default", "playlist_id": "tag:Kids", "playlist_name": "Kids"},
        {"id": "EP-02", "name": "Old", "provider": provider, "instance": "default", "playlist_id": "collection:9", "playlist_name": "Old"},
        {"id": "EP-03", "name": "Else", "provider": "PLEX", "instance": "default", "playlist_id": "label:Kids", "playlist_name": "Kids"},
    ]}}
    rows = service.list_resources(cfg, provider)["resources"]
    assert [(row["id"], row["writable"], row["can_delete"]) for row in rows if row["id"] != "tag:space"] == [("tag:Kids", True, False)]


def _review_then_remove(module: Any, adapter: Any, playlist_id: str) -> dict[str, Any]:
    reads = interactive_reads.ReviewReads()
    try:
        with interactive_reads.use_review_reads(reads, collecting=True):
            item = dict(module.get_snapshot(adapter, playlist_id).items[0].item)
        with interactive_reads.use_review_reads(reads):
            return module.remove(adapter, playlist_id, [item])
    finally:
        reads.close()


def test_reviewed_label_removal_is_applied(plex) -> None:
    server, adapter = plex
    assert _review_then_remove(pl, adapter, "label:Kids")["confirmed_keys"] == ["tmdb:1"]
    assert [row.ratingKey for row in server.titles["1"]] == ["2"]


def test_reviewed_tag_removal_is_applied_to_every_copy(tags) -> None:
    _provider, module, server, ops = tags
    server.tag("1", "Kids")
    server.tag("4", "Kids")
    assert _review_then_remove(module, ops.adapter, "tag:Kids")["confirmed_keys"] == ["tmdb:1"]
    assert server.tagged("Kids") == []


@pytest.fixture
def cancellable():
    run_control.clear_cancel()
    yield
    run_control.clear_cancel()
    run_control.clear_queue_stop()


def test_cancel_during_a_jellyfin_series_save_keeps_the_favorite(jellyfin, cancellable) -> None:
    server, adapter = jellyfin
    server.rows["3"]["UserData"]["IsFavorite"] = True
    server.cancel_on = "/Items/3"
    result = jelly.add(adapter, "tag:Kids", [_show(3), _movie(5)])
    assert server.rows["3"]["UserData"]["IsFavorite"] is True
    assert result["confirmed_keys"] == ["tmdb:3#show"] and server.tagged("Kids") == ["3"]


def test_cancelled_run_remembers_the_tags_it_added(tags, config_base, cancellable) -> None:
    provider, _module, server, ops = tags
    source = FakeOps("SILO", {"L1": {"name": "Kids", "items": [_movie(2)]}})
    _to(provider, "tag:Kids", ops, source)
    source.pl["L1"]["items"] = [_show(3), _movie(5)]
    server.cancel_on = "/Items/3"
    with pytest.raises(run_control.SyncCancelled):
        _to(provider, "tag:Kids", ops, source)
    assert server.tagged("Kids") == ["2", "3"]
    run_control.clear_cancel()
    server.cancel_on = ""
    source.pl["L1"]["items"] = [_movie(5)]
    result = _to(provider, "tag:Kids", ops, source)
    assert (result["added"], result["removed"]) == (1, 2) and server.tagged("Kids") == ["5"]


def test_cancelled_two_way_run_does_not_remove_titles_it_never_tagged(tags, config_base, cancellable) -> None:
    provider, _module, server, ops = tags
    source = FakeOps("SILO", {"L1": {"name": "Kids", "items": [_movie(2), _movie(5)]}})
    mapping = _mapping(dst_pl="tag:Kids")
    mapping["ruleset_id"] = BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID
    mapping["source"]["endpoint_id"] = "EP-S"
    mapping["targets"][0]["endpoint_id"] = "EP-T"
    mapping["source"]["provider"] = "SILO"
    mapping["target"]["provider"] = mapping["targets"][0]["provider"] = provider
    cfg = {provider.lower(): {}, "silo": {}, "runtime": {}}
    server.cancel_on = "/Items/2"
    result = runner.run_mapping(cfg, mapping, providers={provider: ops, "SILO": source})
    assert server.tagged("Kids") == ["2"]
    run_control.clear_cancel()
    server.cancel_on = ""
    runner.run_mapping(cfg, mapping, providers={provider: ops, "SILO": source})
    assert [item["ids"]["tmdb"] for item in source.pl["L1"]["items"]] == ["2", "5"]
    assert server.tagged("Kids") == ["2", "5"]
    assert result["ok"] is False and [row["hint"] for row in result["unresolved"]] == ["tag_add_failed"]


def test_cancel_between_copies_finishes_the_title(tags, cancellable) -> None:
    _provider, module, server, ops = tags
    server.cancel_on = "/Items/1"
    result = module.add(ops.adapter, "tag:Kids", [_movie(1), _movie(2)])
    assert server.tagged("Kids") == ["1", "4"]
    assert result["confirmed_keys"] == ["tmdb:1"] and [row["item"]["key"] for row in result["unresolved"]] == ["tmdb:2"]
    run_control.clear_cancel()
    server.tag("2", "Kids")
    result = module.remove(ops.adapter, "tag:Kids", [_movie(1), _movie(2)])
    assert server.tagged("Kids") == ["2"] and result["confirmed_keys"] == ["tmdb:1"]


def test_copy_that_cannot_be_tagged_is_reported(tags, monkeypatch) -> None:
    _provider, module, server, ops = tags
    post = server.post
    monkeypatch.setattr(server, "post", lambda path, **kw: _Reply(status=500) if path.startswith("/Items/4") else post(path, **kw))
    result = module.add(ops.adapter, "tag:Kids", [_movie(1)])
    assert server.tagged("Kids") == ["1"] and result["confirmed_keys"] == ["tmdb:1"]
    assert [row["hint"] for row in result["unresolved"]] == ["tag_add_failed"]


@pytest.mark.parametrize(("name", "media_type", "ok"), [
    ("kids: age 6+ (safe/ok), tr\u00e8s long #1", "tag", True),
    ("x" * 100, "tag", True),
    ("x" * 101, "tag", False),
    ("a|b", "tag", False),
    ("a\nb", "tag", False),
    (" ", "tag", False),
    ("x" * 21, "collection", False),
    ("a:b", "collection", False),
])
def test_label_and_tag_names_are_freer_than_list_names(tags, monkeypatch, name, media_type, ok) -> None:
    provider, _module, _server, ops = tags
    monkeypatch.setattr(service, "_providers", lambda: {provider: ops})
    monkeypatch.setattr(service, "_save", lambda _cfg: None)
    monkeypatch.setattr(service, "creatable_endpoint_types", lambda _ops: ["collection", "tag"])
    monkeypatch.setattr(ops, "create_playlist", lambda _cfg, new, **_kw: _module.create(ops.adapter, new, media_type="tag"), raising=False)
    made = service.create_provider_playlist({provider.lower(): {}}, provider, "default", name, media_type)
    saved = service.upsert_endpoint({provider.lower(): {}}, {"name": "Kids", "provider": provider, "create": True, "create_name": name, "media_type": media_type})
    assert (made["ok"], saved["ok"]) == (ok, ok)
    if ok:
        assert made["resource"]["name"] == name and saved["endpoint"]["playlist_id"] == f"tag:{name}"


def test_emby_does_not_list_tags_it_cannot_filter(tags) -> None:
    provider, module, server, ops = tags
    server.tag("5", "a|b")
    assert "tag:a|b" not in [row.id for row in module.list_resources(ops.adapter)]
