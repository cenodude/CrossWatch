# tests/test_playlists_item_changes.py
# CrossWatch - Adding and removing single titles on a list from the list page
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.playlists import BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID, PlaylistItem, PlaylistResource, PlaylistSnapshot
from cw_platform import playlists_runner as runner
from cw_platform import provider_instances
from services import playlists as svc


class ListOps:
    def __init__(self, name: str, lists: dict[str, dict[str, Any]], *, library: bool = False):
        self._name = name
        self.lists = lists
        self.library = library
        self.calls: list[tuple[str, str, list[dict[str, Any]]]] = []
        self.reject = False
        self.answer: dict[str, Any] | None = None
        self.fail: Exception | None = None
        self.reads: list[str] = []

    def name(self) -> str:
        return self._name

    def label(self) -> str:
        return self._name.title()

    def capabilities(self) -> dict[str, Any]:
        return {"library_presence": self.library, "playlists": {"reorder": False}}

    def is_configured(self, cfg) -> bool:
        return True

    def _res(self, pid: str) -> PlaylistResource:
        data = self.lists[pid]
        return PlaylistResource(
            provider=self._name,
            id=pid,
            name=data.get("name") or pid,
            kind="smart" if data.get("smart") else "regular",
            can_add=bool(data.get("can_add", True)),
            can_remove=bool(data.get("can_remove", True)),
            media_types=tuple(data.get("media_types") or ("movie", "show")),
            extra={"endpoint_type": data.get("endpoint_type") or "playlist"},
        )

    def list_playlist_resources(self, cfg, *, instance=None):
        self.reads.append("resources")
        return [self._res(pid) for pid in self.lists]

    def get_playlist_snapshot(self, cfg, playlist_id, *, instance=None):
        self.reads.append(playlist_id)
        if self.fail is not None:
            raise self.fail
        items = [PlaylistItem.from_media(m, position=i) for i, m in enumerate(self.lists[playlist_id]["items"])]
        return PlaylistSnapshot(resource=self._res(playlist_id), items=items)

    def create_playlist(self, cfg, name, *, media_type=None, items=None, instance=None, dry_run=False):
        return PlaylistResource(provider=self._name, id="new", name=name)

    def add_playlist_items(self, cfg, playlist_id, items, *, instance=None, dry_run=False):
        self.calls.append(("add", playlist_id, [dict(x) for x in items]))
        if self.reject:
            return {"ok": True, "count": 0, "unresolved": [dict(x) for x in items]}
        if self.answer is not None:
            return dict(self.answer)
        self.lists[playlist_id]["items"].extend(dict(x) for x in items)
        return {"ok": True, "count": len(items), "unresolved": []}

    def remove_playlist_items(self, cfg, playlist_id, items, *, instance=None, dry_run=False):
        self.calls.append(("remove", playlist_id, [dict(x) for x in items]))
        want = {canonical_key(x) for x in items}
        before = self.lists[playlist_id]["items"]
        self.lists[playlist_id]["items"] = [m for m in before if canonical_key(m) not in want]
        return {"ok": True, "count": len(before) - len(self.lists[playlist_id]["items"]), "unresolved": []}

    def reorder_playlist_items(self, cfg, playlist_id, ordered_keys, *, instance=None, dry_run=False):
        return {"ok": True, "count": 0}


def _movie(n: int) -> dict[str, Any]:
    return {"type": "movie", "title": f"M{n}", "ids": {"tmdb": str(n)}}


def _show(n: int) -> dict[str, Any]:
    return {"type": "show", "title": f"S{n}", "ids": {"tmdb": str(n)}}


@pytest.fixture
def providers(monkeypatch):
    provs = {
        "TMDB": ListOps("TMDB", {"A": {"name": "Mine", "items": [_movie(1)]}, "B": {"name": "Films", "items": [], "media_types": ["movie"]}}),
        "TRAKT": ListOps("TRAKT", {"C": {"name": "Copy", "items": [_movie(1)]}, "D": {"name": "Smart", "items": [], "smart": True}}),
        "PLEX": ListOps("PLEX", {"P": {"name": "Plex list", "items": []}}, library=True),
    }
    monkeypatch.setattr(svc, "_providers", lambda: provs)
    monkeypatch.setattr(runner, "_providers", lambda: provs)
    monkeypatch.setattr(svc, "_save", lambda cfg: None)
    return provs


def _cfg() -> dict[str, Any]:
    cfg: dict[str, Any] = {"runtime": {}, "playlists": {"endpoints": [], "mappings": []}, "pairs": []}
    for name, provider, pid in (("Mine", "TMDB", "A"), ("Films", "TMDB", "B"), ("Copy", "TRAKT", "C"), ("Smart", "TRAKT", "D"), ("Plexy", "PLEX", "P")):
        res = svc.upsert_endpoint(cfg, {"name": name, "provider": provider, "instance": "default", "playlist_id": pid})
        assert res["ok"], res
    return cfg


def _eid(cfg: dict[str, Any], name: str) -> str:
    return next(ep["id"] for ep in cfg["playlists"]["endpoints"] if ep["name"] == name)


def _map(cfg: dict[str, Any], source: str, target: str, **extra: Any) -> None:
    cfg["playlists"]["mappings"].append({"id": f"MAP-{len(cfg['playlists']['mappings']) + 1:02d}", "source_endpoint": _eid(cfg, source), "target_endpoints": [_eid(cfg, target)], "membership": "managed_only", "enabled": True, **extra})


def test_write_info_reports_present_titles_and_sync_effects(config_base, providers):
    cfg = _cfg()
    _map(cfg, "Mine", "Copy")
    svc.endpoint_items(cfg, _eid(cfg, "Mine"), refresh=True)

    info = svc.endpoint_write_info(cfg, _eid(cfg, "Mine"))
    assert info["ok"] and info["blocked"] == "" and info["can_add"] and info["can_remove"]
    assert info["present"] == ["tmdb:1#movie"]
    assert info["notes"]["add"] == [{"code": "also_added", "lists": [{"id": _eid(cfg, "Copy"), "name": "Copy", "provider": "TRAKT"}]}]
    assert [n["code"] for n in info["notes"]["remove"]] == ["also_removed"]

    target = svc.endpoint_write_info(cfg, _eid(cfg, "Copy"))
    assert target["blocked"] == "" and target["notes"]["add"] == []
    assert target["notes"]["remove"] == [{"code": "comes_back", "lists": [{"id": _eid(cfg, "Mine"), "name": "Mine", "provider": "TMDB"}]}]


def test_mirror_targets_and_smart_lists_are_blocked(config_base, providers):
    cfg = _cfg()
    _map(cfg, "Mine", "Copy", membership="mirror")

    mirror = svc.endpoint_write_info(cfg, _eid(cfg, "Copy"))
    assert mirror["blocked"] == "mirror" and not mirror["can_add"] and not mirror["can_remove"]
    assert [ref["name"] for ref in mirror["mirrored_by"]] == ["Mine"]
    assert svc.endpoint_write_info(cfg, _eid(cfg, "Smart"))["blocked"] == "read_only"

    res = svc.change_endpoint_item(cfg, _eid(cfg, "Copy"), "add", _movie(7))
    assert res["ok"] is False and res["code"] == "blocked" and res["blocked"] == "mirror"
    assert providers["TRAKT"].calls == []


def test_lists_saved_without_flags_are_checked_with_the_service(config_base, providers):
    cfg = _cfg()
    eid = _eid(cfg, "Smart")
    ep = next(e for e in cfg["playlists"]["endpoints"] if e["id"] == eid)
    for key in ("can_add", "can_remove", "smart", "discovery"):
        ep.pop(key, None)

    assert svc.endpoint_write_info(cfg, eid)["blocked"] == "read_only"
    assert svc.change_endpoint_item(cfg, eid, "add", _movie(7))["code"] == "blocked"
    assert providers["TRAKT"].calls == []


def test_two_way_ruleset_target_copies_back_to_source(config_base, providers):
    cfg = _cfg()
    _map(cfg, "Mine", "Copy", ruleset_id=BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID)
    rule = runner.get_ruleset(cfg, BUILTIN_TRAKT_FREE_ACCOUNT_RULESET_ID)
    assert rule and rule["direction"] == "bidirectional"

    info = svc.endpoint_write_info(cfg, _eid(cfg, "Copy"))
    assert info["blocked"] == ""
    assert [(n["code"], [r["name"] for r in n["lists"]]) for n in info["notes"]["add"]] == [("also_added", ["Mine"])]
    assert [(n["code"], [r["name"] for r in n["lists"]]) for n in info["notes"]["remove"]] == [("also_removed", ["Mine"])]


def test_add_writes_once_and_refreshes_the_items_cache(config_base, providers):
    cfg = _cfg()
    eid = _eid(cfg, "Mine")

    res = svc.change_endpoint_item(cfg, eid, "add", _movie(5))
    assert res["ok"] and res["outcome"] == "added" and res["excluded"] is False
    assert [c[0] for c in providers["TMDB"].calls] == ["add"]
    assert res["endpoint"]["item_count"] == 2
    cached = svc.endpoint_items(cfg, eid)
    assert [row["ids"]["tmdb"] for row in cached["items"]] == ["1", "5"]
    assert "tmdb:5#movie" in svc.endpoint_write_info(cfg, eid)["present"]


def test_add_of_a_title_already_in_the_list_writes_nothing(config_base, providers):
    cfg = _cfg()
    eid = _eid(cfg, "Mine")

    res = svc.change_endpoint_item(cfg, eid, "add", {"type": "movie", "title": "Other", "ids": {"tmdb": 1, "imdb": "tt1"}})
    assert res["ok"] and res["outcome"] == "present"
    assert providers["TMDB"].calls == []
    assert svc.endpoint_items(cfg, eid)["count"] == 1


def test_add_checks_the_kind_of_title_the_list_takes(config_base, providers):
    cfg = _cfg()
    films = _eid(cfg, "Films")
    svc.endpoint_items(cfg, films, refresh=True)

    assert svc.endpoint_write_info(cfg, films)["kinds"] == ["movie"]
    res = svc.change_endpoint_item(cfg, films, "add", _show(3))
    assert res["ok"] is False and res["code"] == "wrong_type"
    assert providers["TMDB"].calls == []
    assert svc.change_endpoint_item(cfg, films, "add", _movie(3))["outcome"] == "added"


def test_a_movie_and_a_show_with_the_same_tmdb_number_are_different_titles(config_base, providers):
    cfg = _cfg()
    eid = _eid(cfg, "Mine")

    assert svc.change_endpoint_item(cfg, eid, "add", _show(1))["outcome"] == "added"
    assert svc.change_endpoint_item(cfg, eid, "remove", _show(99))["outcome"] == "absent"


def test_remove_uses_the_list_row_and_reports_absent_titles(config_base, providers):
    cfg = _cfg()
    eid = _eid(cfg, "Mine")

    res = svc.change_endpoint_item(cfg, eid, "remove", {"type": "movie", "ids": {"tmdb": "1"}})
    assert res["ok"] and res["outcome"] == "removed"
    assert providers["TMDB"].calls == [("remove", "A", [{**_movie(1), "year": None}])]
    assert svc.endpoint_items(cfg, eid)["count"] == 0

    again = svc.change_endpoint_item(cfg, eid, "remove", {"type": "movie", "ids": {"tmdb": "1"}})
    assert again["ok"] and again["outcome"] == "absent"
    assert len(providers["TMDB"].calls) == 1


def test_titles_the_service_refuses_are_reported(config_base, providers):
    cfg = _cfg()
    providers["PLEX"].reject = True

    res = svc.change_endpoint_item(cfg, _eid(cfg, "Plexy"), "add", _movie(4))
    assert res["ok"] is False and res["code"] == "not_taken" and res["library_only"] is True

    providers["TMDB"].reject = True
    other = svc.change_endpoint_item(cfg, _eid(cfg, "Mine"), "add", _movie(4))
    assert other["code"] == "not_taken" and other["library_only"] is False


@pytest.mark.parametrize("answer", [{"ok": False, "count": 1}, {"ok": True, "count": 1, "capacity": "full"}])
def test_failed_or_full_answers_are_not_taken(config_base, providers, answer):
    cfg = _cfg()
    eid = _eid(cfg, "Mine")
    svc.endpoint_items(cfg, eid, refresh=True)
    providers["TMDB"].answer = answer

    res = svc.change_endpoint_item(cfg, eid, "add", _movie(4))
    assert res["ok"] is False and res["code"] == "not_taken"
    assert svc.endpoint_items(cfg, eid)["count"] == 1


def test_a_change_reads_the_list_once_and_is_recorded(config_base, providers, monkeypatch):
    from cw_platform.event_archive import recorder

    events: list[dict[str, Any]] = []
    monkeypatch.setattr(recorder, "record_events", lambda rows, **kw: events.extend(rows) or len(events))
    cfg = _cfg()
    eid = _eid(cfg, "Mine")
    providers["TMDB"].reads.clear()

    assert svc.change_endpoint_item(cfg, eid, "add", _movie(5))["outcome"] == "added"
    assert svc.change_endpoint_item(cfg, eid, "remove", _movie(1))["outcome"] == "removed"
    assert providers["TMDB"].reads == ["A", "A"]
    assert [row["ids"]["tmdb"] for row in svc.endpoint_items(cfg, eid)["items"]] == ["5"]
    assert [(e["event_type"], e["item_key"], e["destination_provider"]) for e in events] == [
        ("playlist_add", canonical_key(_movie(5)), "TMDB"),
        ("playlist_remove", canonical_key(_movie(1)), "TMDB"),
    ]
    assert events[0]["event_hash"] != events[1]["event_hash"]


def test_rows_with_other_ids_still_match(config_base, providers):
    cfg = _cfg()
    eid = _eid(cfg, "Mine")
    providers["TMDB"].lists["A"]["items"] = [{"type": "show", "title": "Only tvdb", "ids": {"tvdb": "81189"}}]
    show = {"type": "show", "title": "Breaking Bad", "ids": {"tmdb": "1396", "tvdb": "81189"}}

    assert svc.change_endpoint_item(cfg, eid, "add", show)["outcome"] == "present"
    assert svc.change_endpoint_item(cfg, eid, "remove", show)["outcome"] == "removed"
    assert providers["TMDB"].calls == [("remove", "A", [{"type": "show", "title": "Only tvdb", "ids": {"tvdb": "81189"}, "year": None}])]


@pytest.mark.parametrize(("error", "reason"), [("PlaylistAuthError", "auth"), ("PlaylistPlanError", "plan"), ("PlaylistUnavailableError", "gone")])
def test_unreadable_lists_say_why(config_base, providers, error, reason):
    import cw_platform.playlists as pl

    cfg = _cfg()
    providers["TMDB"].fail = getattr(pl, error)("nope")

    res = svc.change_endpoint_item(cfg, _eid(cfg, "Mine"), "add", _movie(5))
    assert res["ok"] is False and res["code"] == "unavailable" and res["reason"] == reason
    assert providers["TMDB"].calls == []


def test_paused_syncs_do_not_block_or_add_notes(config_base, providers):
    cfg = _cfg()
    _map(cfg, "Mine", "Copy", membership="mirror", enabled=False)

    info = svc.endpoint_write_info(cfg, _eid(cfg, "Copy"))
    assert info["blocked"] == "" and info["mirrored_by"] == []
    assert info["notes"] == {"add": [], "remove": []}
    assert svc.endpoint_write_info(cfg, _eid(cfg, "Mine"))["notes"] == {"add": [], "remove": []}


def test_excluded_titles_are_flagged(config_base, providers):
    cfg = _cfg()
    cfg["playlists"]["exclusions"] = [{"type": "movie", "tmdb": "8"}]

    assert "tmdb:8#movie" in svc.endpoint_write_info(cfg, _eid(cfg, "Mine"))["excluded"]
    assert svc.change_endpoint_item(cfg, _eid(cfg, "Mine"), "add", _movie(8))["excluded"] is True


def test_items_without_ids_are_rejected(config_base, providers):
    cfg = _cfg()

    res = svc.change_endpoint_item(cfg, _eid(cfg, "Mine"), "add", {"type": "movie", "title": "No ids", "ids": {}})
    assert res["ok"] is False and res["code"] == "bad_item"
    assert providers["TMDB"].calls == []


def _loads(resp) -> dict[str, Any]:
    return json.loads(resp.body.decode("utf-8"))


def test_api_builds_ids_and_keeps_managed_users_in_scope(monkeypatch) -> None:
    from api import playlistsAPI as api
    from api import manualAPI

    alice, bob = "11111111111141118111111111111111", "22222222222242228222222222222222"
    cfg: dict[str, Any] = {"plex": {"instances": {"PLEX-P01": {}, "PLEX-P02": {}}}, "playlists": {"endpoints": [], "mappings": []}}
    provider_instances.ensure_provider_instance_uids(cfg)
    provider_instances.upsert_user_profile(cfg, alice, label="Alice", instances={"PLEX": ["PLEX-P01"]})
    provider_instances.upsert_user_profile(cfg, bob, label="Bob", instances={"PLEX": ["PLEX-P02"]})
    endpoints = [
        {"id": "EP-A", "provider": "PLEX", "instance": "PLEX-P01", "playlist_id": "A"},
        {"id": "EP-B", "provider": "PLEX", "instance": "PLEX-P02", "playlist_id": "B"},
    ]
    seen: list[tuple[str, str, dict[str, Any]]] = []
    monkeypatch.setattr(api, "load_config", lambda: cfg)
    monkeypatch.setattr(api.runner, "get_endpoint", lambda _cfg, eid: next((e for e in endpoints if e["id"] == eid), None))
    monkeypatch.setattr(api.svc, "change_endpoint_item", lambda _cfg, eid, op, item: seen.append((eid, op, item)) or {"ok": True, "outcome": "added"})
    monkeypatch.setattr(manualAPI, "_manual_external_ids", lambda kind, tmdb: {"tmdb": int(tmdb), "imdb": "tt0000042"})
    managed = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": alice}))

    ok = api.api_playlist_endpoint_item_change("EP-A", "add", {"item": {"tmdb": "42", "type": "tv", "title": "Show", "year": "2020-01-01"}}, request=managed)
    denied = api.api_playlist_endpoint_item_change("EP-B", "add", {"item": {"tmdb": "42", "type": "movie"}}, request=managed)
    info_denied = api.api_playlist_endpoint_write_info("EP-B", request=managed)

    assert ok.status_code == 200 and _loads(ok)["outcome"] == "added"
    assert seen == [("EP-A", "add", {"type": "show", "ids": {"tmdb": 42, "imdb": "tt0000042"}, "title": "Show", "year": 2020})]
    assert denied.status_code == 403 and info_denied.status_code == 403


def test_api_hides_lists_the_user_cannot_open(monkeypatch) -> None:
    from api import playlistsAPI as api

    alice = "11111111111141118111111111111111"
    cfg: dict[str, Any] = {"plex": {"instances": {"PLEX-P01": {}, "PLEX-P02": {}}}, "playlists": {"endpoints": [], "mappings": []}}
    provider_instances.ensure_provider_instance_uids(cfg)
    provider_instances.upsert_user_profile(cfg, alice, label="Alice", instances={"PLEX": ["PLEX-P01"]})
    endpoints = [
        {"id": "EP-A", "provider": "PLEX", "instance": "PLEX-P01", "playlist_id": "A"},
        {"id": "EP-C", "provider": "PLEX", "instance": "PLEX-P01", "playlist_id": "C"},
        {"id": "EP-B", "provider": "PLEX", "instance": "PLEX-P02", "playlist_id": "B"},
        {"id": "EP-D", "provider": "PLEX", "instance": "PLEX-P02", "playlist_id": "D"},
    ]
    ref = lambda eid: {"id": eid, "name": f"name {eid}", "provider": "PLEX"}
    info = {
        "ok": True,
        "mirrored_by": [ref("EP-B")],
        "notes": {"add": [{"code": "also_added", "lists": [ref("EP-C"), ref("EP-B"), ref("EP-D")]}], "remove": []},
    }
    monkeypatch.setattr(api, "load_config", lambda: cfg)
    monkeypatch.setattr(api.runner, "get_endpoint", lambda _cfg, eid: next((e for e in endpoints if e["id"] == eid), None))
    monkeypatch.setattr(api.svc, "endpoint_write_info", lambda _cfg, eid: json.loads(json.dumps(info)))
    hidden = {"id": "", "name": "", "provider": "", "hidden": True}

    managed = _loads(api.api_playlist_endpoint_write_info("EP-A", request=SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": alice}))))
    assert managed["mirrored_by"] == [hidden]
    assert managed["notes"]["add"][0]["lists"] == [ref("EP-C"), hidden]

    admin = _loads(api.api_playlist_endpoint_write_info("EP-A", request=SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": True}))))
    assert admin["mirrored_by"] == [ref("EP-B")] and len(admin["notes"]["add"][0]["lists"]) == 3
