from __future__ import annotations

from typing import Any

import pytest

from cw_platform.id_map import canonical_key
from cw_platform.playlists import (
    PlaylistAuthError,
    PlaylistItem,
    PlaylistLinkError,
    PlaylistPlanError,
    PlaylistReadOnlyError,
    PlaylistResource,
    PlaylistSnapshot,
    PlaylistUnavailableError,
    PlaylistUserError,
)
from cw_platform import playlists_runner as runner
from services import playlists as svc


class FakeOps:
    def __init__(self, name: str, playlists: dict[str, dict[str, Any]], reorder: bool = True, rename: bool = True, delete: bool = True):
        self._name = name
        self.pl = playlists
        self.reorder = reorder
        self.rename = rename
        self.delete = delete
        self.calls: list[Any] = []

    def name(self) -> str:
        return self._name

    def label(self) -> str:
        return self._name.title()

    def capabilities(self) -> dict[str, Any]:
        return {"playlists": {"reorder": self.reorder, "rename": self.rename, "delete": self.delete}}

    def is_configured(self, cfg) -> bool:
        return True

    def _res(self, pid: str) -> PlaylistResource:
        data = self.pl[pid]
        return PlaylistResource(
            provider=self._name,
            id=pid,
            name=data.get("name") or pid,
            kind=data.get("kind") or ("smart" if data.get("smart") else "regular"),
            can_add=bool(data.get("can_add", True)),
            can_remove=bool(data.get("can_remove", True)),
            can_reorder=bool(data.get("can_reorder", self.reorder)),
            extra=dict(data.get("extra") or {}),
        )

    def list_playlist_resources(self, cfg, *, instance=None):
        return [self._res(p) for p in self.pl]

    def get_playlist_snapshot(self, cfg, playlist_id, *, instance=None):
        d = self.pl[playlist_id]
        items = [PlaylistItem.from_media(m, position=i) for i, m in enumerate(d["items"])]
        return PlaylistSnapshot(resource=self._res(playlist_id), items=items)

    def create_playlist(self, cfg, name, *, media_type=None, items=None, instance=None, dry_run=False):
        return PlaylistResource(provider=self._name, id="new", name=name)

    def rename_playlist(self, cfg, playlist_id, name, *, instance=None, dry_run=False):
        self.calls.append(("rename", playlist_id, name))
        self.pl[playlist_id]["name"] = name
        return self._res(playlist_id)

    def delete_playlist(self, cfg, playlist_id, *, instance=None, dry_run=False):
        self.calls.append(("delete", playlist_id))
        self.pl.pop(playlist_id, None)
        return {"ok": True, "count": 1}

    def add_playlist_items(self, cfg, playlist_id, items, *, instance=None, dry_run=False):
        self.calls.append(("add", playlist_id))
        d = self.pl[playlist_id]
        existing = {canonical_key(m) for m in d["items"]}
        conf = []
        for it in items:
            k = canonical_key(it)
            if k not in existing:
                d["items"].append(dict(it))
                existing.add(k)
                conf.append(k)
        return {"ok": True, "count": len(conf), "unresolved": [], "confirmed_keys": conf}

    def remove_playlist_items(self, cfg, playlist_id, items, *, instance=None, dry_run=False):
        self.calls.append(("remove", playlist_id))
        d = self.pl[playlist_id]
        want = {canonical_key(x) for x in items}
        conf = [canonical_key(m) for m in d["items"] if canonical_key(m) in want]
        d["items"] = [m for m in d["items"] if canonical_key(m) not in want]
        return {"ok": True, "count": len(conf), "unresolved": [], "confirmed_keys": conf}

    def reorder_playlist_items(self, cfg, playlist_id, ordered_keys, *, instance=None, dry_run=False):
        self.calls.append(("reorder", playlist_id))
        return {"ok": True, "reordered": len(ordered_keys), "count": len(ordered_keys)}


def _movie(n: int) -> dict[str, Any]:
    return {"type": "movie", "title": f"M{n}", "ids": {"tmdb": str(n)}}


@pytest.fixture
def fake_providers(monkeypatch):
    src = {"L1": {"name": "src1", "items": [_movie(1), _movie(2)]}, "L2": {"name": "src2", "items": [_movie(9)]}}
    dst = {"T1": {"name": "dst1", "items": []}, "T2": {"name": "dst2", "items": []}}
    provs = {"TRAKT": FakeOps("TRAKT", src), "PLEX": FakeOps("PLEX", dst)}
    monkeypatch.setattr(svc, "_providers", lambda: provs)
    monkeypatch.setattr(runner, "_providers", lambda: provs)
    monkeypatch.setattr(svc, "_save", lambda cfg: None)
    return provs


def _cfg():
    return {
        "trakt": {"client_id": "x", "access_token": "y"},
        "plex": {"account_token": "z"},
        "runtime": {},
        "playlists": {"endpoints": [], "mappings": []},
        "pairs": [
            {"id": "p1", "source": "TRAKT", "target": "PLEX", "source_instance": "default",
             "target_instance": "default", "mode": "one-way", "enabled": True,
             "features": {"playlists": {"enable": True, "mappings": []}}},
        ],
    }


def _seed_endpoints(cfg):
    e1 = svc.upsert_endpoint(cfg, {"name": "Trakt src", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})
    e2 = svc.upsert_endpoint(cfg, {"name": "Plex dst", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})
    return e1["endpoint"]["id"], e2["endpoint"]["id"]


def test_endpoints_and_mapping_ids(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    assert e1 == "EP-01" and e2 == "EP-02"
    m = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})
    assert m["ok"] and m["created"] and m["mapping"]["id"] == "MAP-01"
    assert m["pair_id"].startswith("pair_playlist_")
    pair = next(p for p in cfg["pairs"] if p["id"] == m["pair_id"])
    assert pair["source"] == "TRAKT"
    assert pair["target"] == "PLEX"
    assert pair["features"]["playlists"]["mappings"] == ["MAP-01"]
    assert pair["features"]["playlists"]["managed_by"] == "playlists"
    maps = svc.list_mappings(cfg)
    assert len(maps) == 1
    assert maps[0]["source"]["provider"] == "TRAKT" and maps[0]["target"]["provider"] == "PLEX"
    assert maps[0]["assigned_pair"] == m["pair_id"]


def test_endpoint_name_is_required_and_short(config_base, fake_providers):
    cfg = _cfg()
    missing = svc.upsert_endpoint(cfg, {"name": "", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})
    assert missing["ok"] is False and "required" in missing["error"]
    long = svc.upsert_endpoint(cfg, {"name": "VeryLongName", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})
    assert long["ok"] is False and "10 characters" in long["error"]
    bad = svc.upsert_endpoint(cfg, {"name": "Bad/Name", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})
    assert bad["ok"] is False and "unsupported" in bad["error"]
    bad_start = svc.upsert_endpoint(cfg, {"name": "$Bad", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})
    assert bad_start["ok"] is False and "letter or number" in bad_start["error"]


def test_created_playlist_name_is_limited_and_safe(config_base, fake_providers):
    cfg = _cfg()
    long = svc.upsert_endpoint(cfg, {"name": "NewList", "provider": "TRAKT", "instance": "default", "create": True, "create_name": "This Playlist Name Is Too Long"})
    assert long["ok"] is False and "20 characters" in long["error"]
    bad = svc.upsert_endpoint(cfg, {"name": "NewList", "provider": "TRAKT", "instance": "default", "create": True, "create_name": "Bad/List"})
    assert bad["ok"] is False and "unsupported" in bad["error"]
    ok = svc.upsert_endpoint(cfg, {"name": "NewList", "provider": "TRAKT", "instance": "default", "create": True, "create_name": "Weekend Movies"})
    assert ok["ok"] is True


def test_provider_playlist_create_is_separate_from_endpoint_create(config_base, fake_providers):
    res = svc.create_provider_playlist(_cfg(), "TRAKT", "default", "Weekend Movies", "playlist")
    assert res["ok"] is True
    assert res["resource"]["id"] == "new"
    assert res["resource"]["name"] == "Weekend Movies"

    bad = svc.create_provider_playlist(_cfg(), "TRAKT", "default", "Bad/List", "playlist")
    assert bad["ok"] is False and "unsupported" in bad["error"]


def test_provider_playlist_manage_flags_and_actions(config_base, fake_providers):
    cfg = _cfg()
    fake_providers["TRAKT"].pl["D1"] = {
        "name": "Trending",
        "items": [],
        "kind": "smart",
        "can_add": False,
        "can_remove": False,
        "extra": {"endpoint_type": "discovery", "source_kind": "discovery", "discovery": True, "virtual": True},
    }
    fake_providers["TRAKT"].pl["W1"] = {
        "name": "Watchlist",
        "items": [],
        "extra": {"builtin": "watchlist"},
    }
    fake_providers["TRAKT"].pl["C1"] = {
        "name": "Collection",
        "items": [],
        "extra": {"endpoint_type": "collection"},
    }

    resources = svc.list_resources(cfg, "TRAKT", "default")["resources"]
    by_id = {r["id"]: r for r in resources}
    assert by_id["L1"]["can_rename"] is True
    assert by_id["L1"]["can_delete"] is True
    assert by_id["D1"]["can_rename"] is False
    assert by_id["W1"]["can_delete"] is False
    assert by_id["C1"]["can_rename"] is True
    assert by_id["C1"]["can_delete"] is False

    renamed = svc.rename_provider_playlist(cfg, "TRAKT", "default", "L1", "Renamed")
    assert renamed["ok"] is True
    assert renamed["resource"]["name"] == "Renamed"

    deleted = svc.delete_provider_playlist(cfg, "TRAKT", "default", "L2")
    assert deleted["ok"] is True
    assert "L2" not in fake_providers["TRAKT"].pl

    blocked = svc.delete_provider_playlist(cfg, "TRAKT", "default", "D1")
    assert blocked["ok"] is False and "cannot be deleted" in blocked["error"]


def test_playlist_resource_errors_do_not_expose_exception_text(config_base, fake_providers):
    def fail(*_args, **_kwargs):
        raise RuntimeError("token=secret-from-provider /srv/crosswatch/internal.py")

    fake_providers["TRAKT"].list_playlist_resources = fail
    res = svc.list_resources(_cfg(), "TRAKT", "default")

    assert res == {"ok": False, "error": "resource listing failed", "resources": []}


def test_playlist_create_errors_do_not_expose_exception_text(config_base, fake_providers):
    def fail(*_args, **_kwargs):
        raise RuntimeError("password=secret-from-provider /srv/crosswatch/internal.py")

    fake_providers["TRAKT"].create_playlist = fail
    res = svc.upsert_endpoint(
        _cfg(),
        {"name": "NewList", "provider": "TRAKT", "instance": "default", "create": True, "create_name": "Weekend Movies"},
    )

    assert res == {"ok": False, "error": "create failed"}


def test_playlist_user_errors_do_not_expose_exception_text(config_base, fake_providers):
    def fail(*_args, **_kwargs):
        raise PlaylistUserError("token=secret-from-provider /srv/crosswatch/internal.py")

    fake_providers["TRAKT"].create_playlist = fail
    res = svc.upsert_endpoint(
        _cfg(),
        {"name": "NewList", "provider": "TRAKT", "instance": "default", "create": True, "create_name": "Weekend Movies"},
    )

    assert res == {"ok": False, "error": "create failed"}


def test_mapping_validation(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    ok, _ = svc.validate_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})
    assert ok
    bad, why = svc.validate_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e1]})
    assert not bad and "differ" in why
    bad2, why2 = svc.validate_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": ["EP-99"]})
    assert not bad2
    bad3, why3 = svc.validate_mapping(cfg, {"name": "", "source_endpoint": e1, "target_endpoints": [e2]})
    assert not bad3 and "required" in why3
    bad4, why4 = svc.validate_mapping(cfg, {"name": "LongMapName", "source_endpoint": e1, "target_endpoints": [e2]})
    assert not bad4 and "10 characters" in why4
    bad5, why5 = svc.validate_mapping(cfg, {"name": "Bad/Map", "source_endpoint": e1, "target_endpoints": [e2]})
    assert not bad5 and "unsupported" in why5


def test_discovery_source_requires_direct_mirror_and_writable_target(config_base, fake_providers):
    cfg = _cfg()
    fake_providers["TRAKT"].pl["D1"] = {
        "name": "Trending Movies",
        "items": [_movie(1)],
        "kind": "smart",
        "can_add": False,
        "can_remove": False,
        "can_reorder": False,
        "extra": {"endpoint_type": "discovery", "source_kind": "discovery", "discovery": True, "virtual": True},
    }
    fake_providers["PLEX"].pl["R1"] = {
        "name": "ReadOnly",
        "items": [],
        "kind": "smart",
        "can_add": False,
        "can_remove": False,
        "can_reorder": False,
    }
    src = svc.upsert_endpoint(cfg, {"name": "Trend", "provider": "TRAKT", "instance": "default", "playlist_id": "D1"})
    dst = svc.upsert_endpoint(cfg, {"name": "PlexDst", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})
    ro = svc.upsert_endpoint(cfg, {"name": "ReadOnly", "provider": "PLEX", "instance": "default", "playlist_id": "R1"})

    assert src["endpoint"]["playlist_type"] == "discovery"
    assert src["endpoint"]["discovery"] is True
    bad = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": src["endpoint"]["id"], "target_endpoints": [dst["endpoint"]["id"]]})
    assert bad["ok"] is False and "mirror" in bad["error"]
    bad_target = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": dst["endpoint"]["id"], "target_endpoints": [src["endpoint"]["id"]]})
    assert bad_target["ok"] is False and "read only" in bad_target["error"]
    bad_ro = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": src["endpoint"]["id"], "target_endpoints": [ro["endpoint"]["id"]], "membership": "mirror"})
    assert bad_ro["ok"] is False and "read only" in bad_ro["error"]
    ok = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": src["endpoint"]["id"], "target_endpoints": [dst["endpoint"]["id"]], "membership": "mirror"})
    assert ok["ok"] is True


def test_preserve_order_rejected_when_target_not_reorderable(config_base, monkeypatch):
    src = {"L1": {"name": "s", "items": [_movie(1)]}}
    dst = {"T1": {"name": "d", "items": []}}
    provs = {"TRAKT": FakeOps("TRAKT", src), "PLEX": FakeOps("PLEX", dst, reorder=False)}
    monkeypatch.setattr(svc, "_providers", lambda: provs)
    monkeypatch.setattr(runner, "_providers", lambda: provs)
    monkeypatch.setattr(svc, "_save", lambda c: None)
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    res = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2], "order": "preserve"})
    assert res["ok"] is False and "ordering" in res["error"]
    assert svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2], "order": "ignore"})["ok"]


def test_preserve_order_uses_endpoint_reorderability(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    for ep in cfg["playlists"]["endpoints"]:
        if ep["id"] == e2:
            ep["can_reorder"] = False

    res = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2], "order": "preserve"})
    assert res["ok"] is False and "ordering" in res["error"]


def test_preview_performs_no_writes(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    prev = svc.preview_mapping(cfg, mid)
    assert prev["ok"] and prev["preview"]["planned_additions"] == 2
    assert fake_providers["PLEX"].calls == []


def test_playlist_preview_errors_do_not_expose_exception_text(config_base, fake_providers, monkeypatch):
    def fail(*_args, **_kwargs):
        raise runner.PlaylistRunError("token=secret-from-runner /srv/crosswatch/internal.py")

    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    monkeypatch.setattr(runner, "preview_mapping", fail)

    res = svc.preview_mapping(cfg, mid)

    assert res == {"ok": False, "error": "preview failed"}


def test_playlist_run_errors_do_not_expose_exception_text(config_base, fake_providers, monkeypatch):
    def fail(*_args, **_kwargs):
        raise RuntimeError("api_key=secret-from-runner /srv/crosswatch/internal.py")

    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    monkeypatch.setattr(runner, "run_mapping", fail)

    res = svc.run_mapping(cfg, mid)

    assert res == {"ok": False, "error": "run failed"}


def test_run_only_selected_mapping(config_base, fake_providers):
    cfg = _cfg()
    e1 = svc.upsert_endpoint(cfg, {"name": "s1", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})["endpoint"]["id"]
    e2 = svc.upsert_endpoint(cfg, {"name": "d1", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})["endpoint"]["id"]
    e3 = svc.upsert_endpoint(cfg, {"name": "s2", "provider": "TRAKT", "instance": "default", "playlist_id": "L2"})["endpoint"]["id"]
    e4 = svc.upsert_endpoint(cfg, {"name": "d2", "provider": "PLEX", "instance": "default", "playlist_id": "T2"})["endpoint"]["id"]
    m1 = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    svc.upsert_mapping(cfg, {"name": "Map2", "source_endpoint": e3, "target_endpoints": [e4]})

    out = svc.run_mapping(cfg, m1)
    assert out["ok"] and out["result"]["added"] == 2
    assert ("add", "T1") in fake_providers["PLEX"].calls
    assert ("add", "T2") not in fake_providers["PLEX"].calls


def test_mapping_run_refreshes_source_and_destination_endpoints(config_base, fake_providers, monkeypatch):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    for endpoint in cfg["playlists"]["endpoints"]:
        endpoint.pop("last_synced", None)
        endpoint["item_count"] = 999
    monkeypatch.setattr(svc.time, "time", lambda: 1234)

    out = svc.run_mapping(cfg, mid)

    assert out["ok"] and out["result"]["added"] == 2
    endpoints = {ep["id"]: ep for ep in cfg["playlists"]["endpoints"]}
    assert endpoints[e1]["last_synced"] == 1234
    assert endpoints[e1]["item_count"] == 2
    assert endpoints[e2]["last_synced"] == 1234
    assert endpoints[e2]["item_count"] == 2


def test_provider_count_summary_merges_endpoint_and_mapping_counts(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    before = svc.provider_count_summary(cfg)
    assert before["providers"]["trakt"] == 2
    assert before["providers"].get("plex", 0) == 0

    out = svc.run_mapping(cfg, mid)
    assert out["ok"] and out["result"]["added"] == 2
    after = svc.provider_count_summary(cfg)
    assert after["providers"]["trakt"] == 2
    assert after["providers"]["plex"] == 2
    assert after["providers_instances"]["plex"]["default"] == 2


def test_clear_activity_resets_playlist_run_metadata(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]
    cfg["playlists"]["endpoints"][0]["last_synced"] = 123
    mapping = next(m for m in cfg["playlists"]["mappings"] if m["id"] == mid)
    mapping["last_result"] = {"ok": False, "finished_at": 456, "added": 2, "removed": 1, "unresolved_count": 7}
    resolved = runner.resolve_mapping_by_id(cfg, mid)
    assert resolved is not None
    runner.save_baseline(resolved, {"tmdb:1"})
    runner.store_result(resolved, {"ok": False, "finished_at": 456, "added": 2, "removed": 1, "unresolved_count": 7})

    rows = svc.activity(cfg)
    run_row = next(row for row in rows if row["type"] == "Run")
    assert run_row["status"] == "warning"
    assert run_row["unresolved"] == 7
    assert "7 unresolved" in run_row["details"]
    assert len(rows) == 3

    cleared = svc.clear_activity(cfg)

    assert cleared["ok"] is True
    assert cleared["removed"] == 3
    assert cleared["activity"] == []
    assert cleared["overview"]["last_sync_epoch"] is None
    assert "last_synced" not in cfg["playlists"]["endpoints"][0]
    assert "last_result" not in mapping
    assert runner.load_result(resolved) is None
    assert runner.load_baseline(resolved) == {"tmdb:1"}
    assert svc.activity(cfg) == []


def test_mappings_for_pair_compat_and_one_pair(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    r1 = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})
    m1 = r1["mapping"]["id"]
    m2 = svc.upsert_mapping(cfg, {"name": "Map2", "source_endpoint": e1, "target_endpoints": [e2]})["mapping"]["id"]

    res = svc.mappings_for_pair(cfg, "p1")
    assert {m["id"] for m in res["mappings"]} == set()
    generated = svc.mappings_for_pair(cfg, r1["pair_id"])
    assert {m["id"] for m in generated["mappings"]} == {m1}

    cfg["pairs"].append({"id": "p2", "source": "TRAKT", "target": "PLEX", "source_instance": "default",
                         "target_instance": "default", "mode": "one-way", "enabled": True,
                         "features": {"playlists": {"enable": True, "mappings": [m2]}}})
    res2 = svc.mappings_for_pair(cfg, "p1")
    assert {m["id"] for m in res2["mappings"]} == set()


def test_mapping_delete_removes_generated_pair(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    res = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})
    mid = res["mapping"]["id"]
    pair_id = res["pair_id"]
    assert any(p["id"] == pair_id for p in cfg["pairs"])

    deleted = svc.delete_mapping(cfg, mid)
    assert deleted["ok"]
    assert not any(p.get("id") == pair_id for p in cfg["pairs"])


def test_mapping_allows_mass_delete_by_default_and_keeps_saved_choice(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    res = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})
    mid = res["mapping"]["id"]
    assert (runner.resolve_mapping_by_id(cfg, mid) or {}).get("allow_mass_delete") is True

    blocked = svc.upsert_mapping(cfg, {"id": mid, "name": "Map1", "source_endpoint": e1, "target_endpoints": [e2], "allow_mass_delete": False})
    assert blocked["ok"]
    assert (runner.resolve_mapping_by_id(cfg, mid) or {}).get("allow_mass_delete") is False

    toggled = svc.upsert_mapping(cfg, {"id": mid, "name": "Map1", "source_endpoint": e1, "target_endpoints": [e2], "enabled": False})
    assert toggled["ok"]
    assert (runner.resolve_mapping_by_id(cfg, mid) or {}).get("allow_mass_delete") is False


def test_list_mappings_repairs_orphan_mapping_pair(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    cfg["playlists"]["mappings"].append({
        "id": "MAP-99",
        "name": "Legacy orphan",
        "source_endpoint": e1,
        "target_endpoints": [e2],
        "ruleset_id": "",
        "membership": "managed_only",
        "order": "ignore",
        "enabled": True,
    })

    maps = svc.list_mappings(cfg)
    repaired = next(m for m in maps if m["id"] == "MAP-99")
    assert repaired["assigned_pair"].startswith("pair_playlist_")
    pair = next(p for p in cfg["pairs"] if p["id"] == repaired["assigned_pair"])
    assert pair["features"]["playlists"]["mappings"] == ["MAP-99"]


def test_endpoint_edit_refreshes_generated_pair(config_base, fake_providers):
    cfg = _cfg()
    e1, e2 = _seed_endpoints(cfg)
    res = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": e1, "target_endpoints": [e2]})
    pair_id = res["pair_id"]

    upd = svc.upsert_endpoint(cfg, {"id": e2, "name": "Plex dst", "provider": "PLEX", "instance": "second", "playlist_id": "T1"})
    assert upd["ok"]
    pair = next(p for p in cfg["pairs"] if p["id"] == pair_id)
    assert pair["target_instance"] == "second"


def _public_res(provider: str, pid: str = "555", name: str = "Noir by snoak") -> PlaylistResource:
    return PlaylistResource(provider=provider, id=pid, name=name, extra={"endpoint_type": "public_list", "public_list": True, "can_rename": False, "can_delete": False})


class LinkOps(FakeOps):
    def resolve_playlist(self, cfg, ref, *, instance=None):
        if "missing" in ref:
            raise PlaylistUnavailableError("The Trakt list missing is private or no longer exists")
        if "boom" in ref:
            raise RuntimeError("token=secret-from-provider")
        if ref == "gone":
            return _public_res(self._name, "gone", "Gone")
        return _public_res(self._name)

    def get_playlist_snapshot(self, cfg, playlist_id, *, instance=None):
        if playlist_id == "555":
            return PlaylistSnapshot(resource=_public_res(self._name), items=[PlaylistItem.from_media(_movie(5))])
        if playlist_id == "gone":
            raise PlaylistUnavailableError("The Trakt list Gone no longer exists")
        return super().get_playlist_snapshot(cfg, playlist_id, instance=instance)


@pytest.fixture
def link_providers(fake_providers):
    fake_providers["TRAKT"] = LinkOps("TRAKT", fake_providers["TRAKT"].pl)
    return fake_providers


def test_resolve_provider_playlist_messages(config_base, link_providers):
    ok = svc.resolve_provider_playlist(_cfg(), "TRAKT", "default", "https://trakt.tv/users/snoak/lists/noir")
    assert ok["ok"] and ok["resource"]["id"] == "555" and ok["resource"]["can_rename"] is False
    missing = svc.resolve_provider_playlist(_cfg(), "TRAKT", "default", "https://trakt.tv/users/x/lists/missing")
    assert missing == {"ok": False, "error": "That list is private, deleted or no longer shared with you"}
    assert svc.resolve_provider_playlist(_cfg(), "TRAKT", "default", "https://trakt.tv/boom") == {"ok": False, "error": "resolve failed"}
    assert svc.resolve_provider_playlist(_cfg(), "PLEX", "default", "https://x/y")["error"] == "this provider cannot add lists by link"


def test_endpoint_from_link_is_stored_read_only(config_base, link_providers):
    cfg = _cfg()
    res = svc.upsert_endpoint(cfg, {"name": "Noir", "provider": "TRAKT", "instance": "default", "playlist_id": "https://trakt.tv/users/snoak/lists/noir"})
    ep = res["endpoint"]
    assert (ep["playlist_id"], ep["playlist_name"], ep["playlist_type"]) == ("555", "Noir by snoak", "public_list")
    assert ep["can_add"] is False and ep["can_remove"] is False and ep["item_count"] == 1
    dst = svc.upsert_endpoint(cfg, {"name": "Plex dst", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})["endpoint"]["id"]
    assert svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": ep["id"], "target_endpoints": [dst]})["ok"]
    ok, why = svc.validate_mapping(cfg, {"name": "Map2", "source_endpoint": dst, "target_endpoints": [ep["id"]]})
    assert not ok and "read only" in why


def test_endpoint_from_bad_link_returns_message(config_base, link_providers):
    res = svc.upsert_endpoint(_cfg(), {"name": "Noir", "provider": "TRAKT", "instance": "default", "playlist_id": "https://trakt.tv/users/x/lists/missing"})
    assert res == {"ok": False, "error": "That list is private, deleted or no longer shared with you"}


def test_unavailable_source_list_message_reaches_the_user(config_base, link_providers):
    cfg = _cfg()
    src = svc.upsert_endpoint(cfg, {"name": "Gone", "provider": "TRAKT", "instance": "default", "playlist_id": "gone"})["endpoint"]["id"]
    dst = svc.upsert_endpoint(cfg, {"name": "Plex dst", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})["endpoint"]["id"]
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": src, "target_endpoints": [dst]})["mapping"]["id"]
    assert svc.run_mapping(cfg, mid) == {"ok": False, "error": "A list in this sync is private, deleted or no longer shared with you"}
    assert svc.preview_mapping(cfg, mid) == {"ok": False, "error": "A list in this sync is private, deleted or no longer shared with you"}


def test_target_auth_failure_asks_to_reconnect(config_base, link_providers, monkeypatch):
    cfg = _cfg()
    src = svc.upsert_endpoint(cfg, {"name": "Trakt src", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})["endpoint"]["id"]
    dst = svc.upsert_endpoint(cfg, {"name": "Plex dst", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})["endpoint"]["id"]
    mid = svc.upsert_mapping(cfg, {"name": "Map1", "source_endpoint": src, "target_endpoints": [dst]})["mapping"]["id"]

    def rejected(*_args, **_kwargs):
        raise PlaylistAuthError("token=secret rejected")

    monkeypatch.setattr(link_providers["PLEX"], "list_playlist_resources", rejected)
    expected = {"ok": False, "error": "A list in this sync cannot be read until you reconnect this provider"}
    assert svc.preview_mapping(cfg, mid) == expected
    assert svc.run_mapping(cfg, mid) == expected


def test_raw_id_endpoint_keeps_read_only_flags_when_snapshot_fails(config_base, link_providers):
    cfg = _cfg()
    ep = svc.upsert_endpoint(cfg, {"name": "Gone", "provider": "TRAKT", "instance": "default", "playlist_id": "gone"})["endpoint"]
    assert (ep["playlist_id"], ep["playlist_name"], ep["playlist_type"]) == ("gone", "Gone", "public_list")
    assert ep["can_add"] is False and ep["can_remove"] is False and "item_count" not in ep
    dst = svc.upsert_endpoint(cfg, {"name": "Plex dst", "provider": "PLEX", "instance": "default", "playlist_id": "T1"})["endpoint"]["id"]
    ok, why = svc.validate_mapping(cfg, {"name": "Map1", "source_endpoint": dst, "target_endpoints": [ep["id"]]})
    assert not ok and "read only" in why


def test_own_list_endpoint_is_not_resolved(config_base, link_providers, monkeypatch):
    monkeypatch.setattr(link_providers["TRAKT"], "resolve_playlist", lambda *a, **k: (_ for _ in ()).throw(AssertionError("resolved")))
    ep = svc.upsert_endpoint(_cfg(), {"name": "Trakt src", "provider": "TRAKT", "instance": "default", "playlist_id": "L1"})["endpoint"]
    assert ep["playlist_id"] == "L1" and ep["can_add"] is True


def test_listed_read_only_flags_survive_failed_refresh(config_base, link_providers, monkeypatch):
    ops = link_providers["TRAKT"]
    ops.pl["pub"] = {"name": "Pub", "items": [], "can_add": False, "can_remove": False, "extra": {"endpoint_type": "liked_list", "public_list": True}}
    real_list = ops.list_playlist_resources
    calls = {"n": 0}

    def flaky(cfg, *, instance=None):
        calls["n"] += 1
        if calls["n"] > 1:
            raise RuntimeError("trakt down")
        return real_list(cfg, instance=instance)

    def broken_snapshot(cfg, playlist_id, *, instance=None):
        raise RuntimeError("trakt down")

    monkeypatch.setattr(ops, "list_playlist_resources", flaky)
    monkeypatch.setattr(ops, "get_playlist_snapshot", broken_snapshot)
    monkeypatch.setattr(ops, "resolve_playlist", lambda *a, **k: (_ for _ in ()).throw(AssertionError("resolved")))
    cfg = _cfg()
    ep = svc.upsert_endpoint(cfg, {"name": "Pub", "provider": "TRAKT", "instance": "default", "playlist_id": "pub"})["endpoint"]
    assert ep["can_add"] is False and ep["can_remove"] is False and ep["playlist_type"] == "liked_list"
    assert svc._endpoint_writable(cfg, ep["id"]) is False


def test_unresolved_snapshot_keeps_stored_discovery_flags(config_base, link_providers, monkeypatch):
    ops = link_providers["TRAKT"]
    cfg = _cfg()
    ep = svc.upsert_endpoint(cfg, {"name": "Noir", "provider": "TRAKT", "instance": "default", "playlist_id": "https://trakt.tv/users/snoak/lists/noir"})["endpoint"]
    stored = runner.pl_root(cfg, create=True)["endpoints"]
    for row in stored:
        if row.get("id") == ep["id"]:
            row.update({"smart": True, "discovery": True, "virtual": True, "source_kind": "discovery"})
    unresolved = PlaylistResource(provider="TRAKT", id="555", name="555", extra={"unresolved": True, "public_list": True})

    def snapshot(cfg, playlist_id, *, instance=None):
        return PlaylistSnapshot(resource=unresolved, items=[PlaylistItem.from_media(_movie(5)), PlaylistItem.from_media(_movie(6))])

    monkeypatch.setattr(ops, "get_playlist_snapshot", snapshot)
    out = svc._refresh_endpoint_meta(cfg, ep["id"])
    assert out is not None
    assert out["smart"] is True and out["discovery"] is True and out["source_kind"] == "discovery"
    assert out["playlist_type"] == "public_list" and out["can_add"] is False and out["item_count"] == 2


def test_name_based_endpoint_is_saved_without_link_resolve(config_base, link_providers, monkeypatch):
    monkeypatch.setattr(link_providers["TRAKT"], "resolve_playlist", lambda *a, **k: (_ for _ in ()).throw(AssertionError("resolved")))
    res = svc.upsert_endpoint(_cfg(), {"name": "Trakt src", "provider": "TRAKT", "instance": "default", "playlist_id": "src1"})
    assert res["ok"] and res["endpoint"]["playlist_id"] == "src1" and res["endpoint"]["can_add"] is True


@pytest.mark.parametrize("exc, expected", [
    (PlaylistUnavailableError("token=secret /srv/internal.py"), "That list is private, deleted or no longer shared with you"),
    (PlaylistReadOnlyError("token=secret /srv/internal.py"), "That list is read only"),
    (PlaylistLinkError("token=secret /srv/internal.py"), "That is not a list link this provider supports"),
    (PlaylistPlanError("token=secret /srv/internal.py"), "That list needs a paid plan on this provider"),
    (PlaylistAuthError("token=secret /srv/internal.py"), "That list cannot be read until you reconnect this provider"),
])
def test_resolve_errors_never_expose_exception_text(config_base, link_providers, monkeypatch, exc, expected):
    def fail(*_args, **_kwargs):
        raise exc

    monkeypatch.setattr(link_providers["TRAKT"], "resolve_playlist", fail)
    res = svc.resolve_provider_playlist(_cfg(), "TRAKT", "default", "https://trakt.tv/users/x/lists/y")
    assert res == {"ok": False, "error": expected}


def test_endpoint_items_served_from_cache_after_refresh(config_base, fake_providers):
    cfg = _cfg()
    e1, _ = _seed_endpoints(cfg)
    fake_providers["TRAKT"].pl["L1"]["items"].append(_movie(3))

    cached = svc.endpoint_items(cfg, e1)
    assert cached["ok"] and [row["title"] for row in cached["items"]] == ["M1", "M2"]

    fresh = svc.endpoint_items(cfg, e1, refresh=True)
    assert fresh["ok"] and fresh["count"] == 3
    assert fresh["items"][2] == {"type": "movie", "title": "M3", "ids": {"tmdb": "3"}, "key": "tmdb:3"}

    preview = next(ep for ep in svc.list_endpoints(cfg) if ep["id"] == e1)["preview"]
    assert [row["ids"] for row in preview] == [{"tmdb": "1"}, {"tmdb": "2"}, {"tmdb": "3"}]


def test_episode_preview_keeps_show_ids_for_posters():
    row = {"type": "episode", "title": "Pilot", "season": 1, "episode": 1, "ids": {"tmdb": "99"}, "show_ids": {"tmdb": "5", "trakt": "7", "imdb": "tt1"}}
    assert svc._preview_row(row) == {"type": "episode", "title": "Pilot", "show_ids": {"tmdb": "5", "imdb": "tt1"}}


def test_endpoint_items_cache_ignored_after_list_change(config_base, fake_providers):
    cfg = _cfg()
    e1, _ = _seed_endpoints(cfg)
    next(ep for ep in cfg["playlists"]["endpoints"] if ep["id"] == e1)["playlist_id"] = "L2"

    assert "preview" not in next(ep for ep in svc.list_endpoints(cfg) if ep["id"] == e1)
    out = svc.endpoint_items(cfg, e1)
    assert out["ok"] and [row["title"] for row in out["items"]] == ["M9"]


def test_endpoint_items_failed_read_is_not_served_stale(config_base, fake_providers, monkeypatch):
    cfg = _cfg()
    e1, _ = _seed_endpoints(cfg)

    def fail(*args, **kwargs):
        raise PlaylistAuthError("expired")

    monkeypatch.setattr(fake_providers["TRAKT"], "get_playlist_snapshot", fail)
    monkeypatch.setattr(svc.time, "time", lambda: 10**10)
    out = svc.endpoint_items(cfg, e1, refresh=True)
    assert out == {"ok": False, "code": "unreadable", "error": "This list could not be read right now.", "endpoint": out["endpoint"]}


def test_endpoint_items_missing_list_drops_cache(config_base, fake_providers, monkeypatch):
    cfg = _cfg()
    e1, _ = _seed_endpoints(cfg)

    def gone(*args, **kwargs):
        raise PlaylistUnavailableError("gone")

    monkeypatch.setattr(fake_providers["TRAKT"], "get_playlist_snapshot", gone)
    out = svc.endpoint_items(cfg, e1, refresh=True)
    assert not out["ok"] and out["code"] == "missing"
    assert "preview" not in next(ep for ep in svc.list_endpoints(cfg) if ep["id"] == e1)


def test_delete_endpoint_drops_items_cache(config_base, fake_providers):
    cfg = _cfg()
    e1, _ = _seed_endpoints(cfg)
    assert svc._items_path(e1).exists()

    assert svc.delete_endpoint(cfg, e1)["ok"]
    assert not svc._items_path(e1).exists()
    assert e1 not in svc._endpoint_previews()


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({"privacy": "Private"}, "private"),
        ({"privacy": "friends"}, "friends"),
        ({"private": False}, "public"),
        ({"private": True}, "private"),
        ({"endpoint_type": "public_list"}, "public"),
        ({}, None),
    ],
)
def test_resource_meta_keeps_list_privacy(extra: dict[str, Any], expected: str | None) -> None:
    meta = svc._resource_meta_from(PlaylistResource(provider="TRAKT", id="1", name="List", extra=extra))
    assert meta.get("privacy") == expected
