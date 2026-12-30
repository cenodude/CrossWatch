# tests/test_crosswatch_profiles.py
# CrossWatch - Local tracker profile tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
import io
from cw_platform import i18n as cw_i18n
import json
import shutil
import zipfile

import pytest

import api.providerInstancesAPI as provider_api
import api.activityAPI as activity_api
import api.editorAPI as editor_api
import api.eventsAPI as events_api
import api.insightAPI as insight_api
import api.authenticationAPI as auth_api
import api.maintenanceAPI as maintenance_api
import api.playbackProgressAPI as playback_api
import api.scrobbleAPI as scrobble_api
import services.editor as editor_service
import services.export as export_service
import cw_platform.tracker_storage as tracker_storage
from cw_platform.tracker_store import TrackerStore
from cw_platform.orchestrator._state_store import StateStore
import cw_platform.provider_instances as provider_instances
from cw_platform.provider_instances import build_pair_config_view, get_provider_block
from providers.sync._mod_CROSSWATCH import CROSSWATCHModule
from tests.i18n_source import english_source

ALICE_PROFILE_ID = "11111111111141118111111111111111"
BOB_PROFILE_ID = "22222222222242228222222222222222"
FRANK_PROFILE_ID = "33333333333343338333333333333333"
PROVIDER_INSTANCE_UID = "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"


def _fake_update(loader, saver):
    def _update(mutator):
        cfg = loader()
        result = mutator(cfg)
        saver(cfg)
        return cfg, result

    return _update


def _admin_req():
    from tests.test_app_auth_api import _request

    return _request("/api/user-profiles")


def _loads_body(body: bytes | memoryview[int]) -> Any:
    return json.loads(bytes(body))


def _provider_key(provider: str) -> str:
    key = provider_instances.provider_key(provider)
    return "tmdb_sync" if key == "tmdb" else key


def _configured_refs(cfg: dict[str, Any], refs: list[tuple[str, str]]) -> dict[str, Any]:
    for provider, instance in refs:
        key = _provider_key(provider)
        block = cfg.setdefault(key, {})
        if not isinstance(block, dict):
            block = {}
            cfg[key] = block
        if instance != "default":
            block.setdefault("instances", {}).setdefault(instance, {})
    provider_instances.ensure_provider_instance_uids(cfg)
    return cfg


def _profile_instances(cfg: dict[str, Any], profile_id: str) -> dict[str, list[str]]:
    for row in provider_instances.list_user_profiles(cfg):
        if row.get("id") == profile_id:
            return dict(row.get("instances") or {})
    return {}


def _currently_watching_state() -> dict[str, Any]:
    return {
        "v": 2,
        "streams": {
            "alice": {
                "source": "plex",
                "provider_instance": "PLEX-P01",
                "state": "playing",
                "title": "Alice Movie",
                "updated": 100,
            },
            "bob": {
                "source": "plex",
                "provider_instance": "PLEX-P02",
                "state": "playing",
                "title": "Bob Movie",
                "updated": 200,
            },
        },
    }


def test_crosswatch_next_profile_uses_cw_prefix_and_label(monkeypatch) -> None:
    store: dict[str, Any] = {"crosswatch": {"root_dir": "/config/.cw_provider"}}

    def fake_load() -> dict[str, Any]:
        return store

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "_invalidate_provider_cache", lambda provider: None)
    monkeypatch.setattr(provider_instances, "generate_provider_instance_uid", lambda _cfg: PROVIDER_INSTANCE_UID)

    res = provider_api.api_provider_instances_create_next("crosswatch", {"label": "Living Room Tracker"}, request=_admin_req())

    assert res == {"ok": True, "id": "CW-P01", "uid": PROVIDER_INSTANCE_UID}
    block = store["crosswatch"]["instances"]["CW-P01"]
    assert block["label"] == "Living Room"
    assert "root_dir" not in block
    assert store["provider_instance_ids"][PROVIDER_INSTANCE_UID] == {"provider": "CROSSWATCH", "instance": "CW-P01"}


def test_provider_instance_update_sets_label_and_user_profile(monkeypatch) -> None:
    store: dict[str, Any] = {
        "jellyfin": {"instances": {"JELLYFIN-P01": {"server": "http://jf"}}},
        "crosswatch": {"instances": {"CW-P01": {"connected": True}}},
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "_invalidate_provider_cache", lambda provider: None)
    monkeypatch.setattr(provider_instances, "generate_user_profile_id", lambda _cfg: ALICE_PROFILE_ID)

    res = provider_api.api_provider_instances_update(
        "jellyfin",
        "JELLYFIN-P01",
        {"label": "Alice JF", "user_profile_label": "Alice"},
     request=_admin_req())
    provider_api.api_provider_instances_update("crosswatch", "CW-P01", {"label": "Alice CW", "user_profile_label": "Alice"}, request=_admin_req())

    assert res["ok"] is True
    assert store["jellyfin"]["instances"]["JELLYFIN-P01"]["label"] == "Alice JF"
    assert store["user_profiles"][ALICE_PROFILE_ID]["label"] == "Alice"
    assert "instances" not in store["user_profiles"][ALICE_PROFILE_ID]
    assert len(store["user_profiles"][ALICE_PROFILE_ID]["instance_uids"]) == 2
    assert _profile_instances(store, ALICE_PROFILE_ID) == {
        "CROSSWATCH": ["CW-P01"],
        "JELLYFIN": ["JELLYFIN-P01"],
    }

    rows = provider_api.api_provider_instances_provider("jellyfin").body
    data = _loads_body(rows)
    row = next(item for item in data if item["id"] == "JELLYFIN-P01")

    assert row["friendly_label"] == "Alice JF"
    assert row["display_label"] == "Alice JF"
    assert row["user_profile_id"] == ALICE_PROFILE_ID
    assert row["user_profile_label"] == "Alice"


def test_provider_instance_update_by_user_profile_id_preserves_label(monkeypatch) -> None:
    store: dict[str, Any] = {
        "jellyfin": {"instances": {"JELLYFIN-P01": {"server": "http://jf"}}},
        "user_profiles": {ALICE_PROFILE_ID: {"label": "Alice Smith", "instances": {}}},
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "_invalidate_provider_cache", lambda provider: None)

    res = provider_api.api_provider_instances_update("jellyfin", "JELLYFIN-P01", {"user_profile_id": ALICE_PROFILE_ID}, request=_admin_req())

    assert res["ok"] is True
    assert store["user_profiles"][ALICE_PROFILE_ID]["label"] == "Alice Smith"
    assert "instances" not in store["user_profiles"][ALICE_PROFILE_ID]
    assert _profile_instances(store, ALICE_PROFILE_ID) == {"JELLYFIN": ["JELLYFIN-P01"]}


def test_user_profile_crud_api(monkeypatch) -> None:
    store: dict[str, Any] = {
        "jellyfin": {"instances": {"JELLYFIN-P02": {"server": "http://jf"}}},
        "scrob": {"instances": {"SCROB-P02": {"token": "x"}}},
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "generate_user_profile_id", lambda _cfg: BOB_PROFILE_ID)

    created = provider_api.api_user_profiles_create({"label": "Bob", "instances": {"JELLYFIN": "JELLYFIN-P02"}}, request=_admin_req())
    updated = provider_api.api_user_profiles_update(BOB_PROFILE_ID, {"label": "Bobby", "instances": {"SCROB": "SCROB-P02"}}, request=_admin_req())
    listed = _loads_body(provider_api.api_user_profiles_all().body)
    deleted = provider_api.api_user_profiles_delete(BOB_PROFILE_ID, request=_admin_req())

    assert created["profile"]["id"] == BOB_PROFILE_ID
    assert created["profile"]["id"] != "bob"
    assert updated["profile"]["label"] == "Bobby"
    assert listed["items"][0]["id"] == BOB_PROFILE_ID
    assert listed["items"][0]["label"] == "Bobby"
    assert listed["items"][0]["instances"] == {"SCROB": ["SCROB-P02"]}
    assert len(listed["items"][0]["instance_uids"]) == 1
    assert deleted == {"ok": True, "deleted": True, "removed_logins": []}


def test_user_profile_validation_errors_do_not_expose_exception_text(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {BOB_PROFILE_ID: {"label": "Bob", "instances": {}}},
    }

    def unsafe_update(_mutator):
        raise ValueError("Traceback: leaked internal path C:\\config\\secret.json")

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(provider_api, "update_config", unsafe_update)

    created = provider_api.api_user_profiles_create({"label": "Alice"}, request=_admin_req())
    updated = provider_api.api_user_profiles_update(BOB_PROFILE_ID, {"label": "Bobby"}, request=_admin_req())

    assert created == {"ok": False, "error": "invalid_user_profile"}
    assert updated == {"ok": False, "error": "invalid_user_profile"}


def test_user_profile_delete_also_removes_its_login(monkeypatch) -> None:
    import api.appAuthAPI as app_auth_api

    store: dict[str, Any] = {
        "user_profiles": {
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P01"]}},
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {}},
        },
        "app_auth": {
            "users": {
                "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {"username": "pascal", "profile_id": BOB_PROFILE_ID},
                "bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb": {"username": "alice", "profile_id": ALICE_PROFILE_ID},
            },
        },
    }
    audited: list[str] = []

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(provider_api, "save_config", lambda cfg: store.update(cfg))
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, lambda cfg: store.update(cfg)))
    monkeypatch.setattr(app_auth_api, "audit_removed_logins", lambda request, cfg, removed: audited.extend(name for _, name in removed))

    response = provider_api.api_user_profiles_delete(BOB_PROFILE_ID, request=_admin_req())

    assert response == {"ok": True, "deleted": True, "removed_logins": ["pascal"]}
    assert BOB_PROFILE_ID not in store["user_profiles"]
    assert list(store["app_auth"]["users"]) == ["bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb"]
    assert audited == ["pascal"]


def test_user_profile_delete_clears_resource_assignments(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {ALICE_PROFILE_ID: {"label": "Pascal", "instances": {"PLEX": ["default"], "SIMKL": ["default"]}}},
        "pairs": [{"id": "pair-1", "source": "PLEX", "target": "SIMKL", "profile_id": ALICE_PROFILE_ID}],
        "scrobble": {
            "watch": {"routes": [{"id": "route-1", "provider": "plex", "sink": "simkl", "profile_id": ALICE_PROFILE_ID}]},
            "webhook": {"user_profile_assignments": {"plex:default:simkl:default": ALICE_PROFILE_ID}},
        },
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))

    deleted = provider_api.api_user_profiles_delete(ALICE_PROFILE_ID, request=_admin_req())

    assert deleted == {"ok": True, "deleted": True, "removed_logins": []}
    assert "profile_id" not in store["pairs"][0]
    assert "profile_id" not in store["scrobble"]["watch"]["routes"][0]
    assert "user_profile_assignments" not in store["scrobble"]["webhook"]


def test_user_profile_resource_assignments_round_trip(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {ALICE_PROFILE_ID: {"label": "Pascal", "instances": {}}},
        "plex": {"pms_token": "plex-token"},
        "mdblist": {"api_key": "mdblist-token"},
        "simkl": {"access_token": "simkl-token"},
        "pairs": [
            {"id": "pair-1", "source": "PLEX", "source_instance": "default", "target": "MDBLIST", "target_instance": "default"},
        ],
        "scrobble": {
            "enabled": True,
            "sources": {"watcher": True, "webhook": True},
            "watch": {"routes": [{"id": "route-1", "provider": "plex", "provider_instance": "default", "sink": "simkl", "sink_instance": "default"}]},
            "webhook": {"profiles": {"plex": {"default": {"enabled": True, "sinks": ["simkl"], "sink_instances": {"simkl": "default"}}}}},
        },
    }
    _configured_refs(store, [("PLEX", "default"), ("MDBLIST", "default"), ("SIMKL", "default")])

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))

    saved = provider_api.api_user_profiles_update(
        ALICE_PROFILE_ID,
        {
            "label": "Pascal",
            "instances": {},
            "resources": {
                "sync_pairs": ["pair-1"],
                "watcher_routes": ["route-1"],
                "webhook_routes": ["plex:default:simkl:default"],
            },
        },
     request=_admin_req())
    listed = _loads_body(provider_api.api_user_profiles_all().body)

    assert saved["ok"] is True
    assert _profile_instances(store, ALICE_PROFILE_ID) == {"MDBLIST": ["default"], "PLEX": ["default"], "SIMKL": ["default"]}
    assert store["pairs"][0]["profile_id"] == ALICE_PROFILE_ID
    assert store["scrobble"]["watch"]["routes"][0]["profile_id"] == ALICE_PROFILE_ID
    assert store["scrobble"]["webhook"]["user_profile_assignments"]["plex:default:simkl:default"] == ALICE_PROFILE_ID
    assert listed["items"][0]["resources"] == {
        "sync_pairs": ["pair-1"],
        "watcher_routes": ["route-1"],
        "webhook_routes": ["plex:default:simkl:default"],
    }
    assert listed["items"][0]["resource_counts"] == {"providers": 3, "resources": 3}

    provider_api.api_user_profiles_update(ALICE_PROFILE_ID, {"label": "Pascal", "instances": {}, "resources": {"sync_pairs": [], "watcher_routes": [], "webhook_routes": []}}, request=_admin_req())

    assert _profile_instances(store, ALICE_PROFILE_ID) == {}
    assert "profile_id" not in store["pairs"][0]
    assert "profile_id" not in store["scrobble"]["watch"]["routes"][0]
    assert "user_profile_assignments" not in store["scrobble"]["webhook"]


def test_user_profile_rejects_duplicate_labels(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {ALICE_PROFILE_ID: {"label": "Pascal", "instances": {}}},
    }

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(provider_api, "save_config", lambda cfg: store.update(cfg))
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, lambda cfg: store.update(cfg)))
    monkeypatch.setattr(provider_api, "generate_user_profile_id", lambda _cfg: BOB_PROFILE_ID)

    created = provider_api.api_user_profiles_create({"label": "pascal"}, request=_admin_req())
    renamed = provider_api.api_user_profiles_update(ALICE_PROFILE_ID, {"label": "  PASCAL  "}, request=_admin_req())

    assert created == {"ok": False, "error": "duplicate_user_profile_label"}
    assert renamed["ok"] is True


def test_user_profile_keeps_several_instances_per_provider(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"JELLYFIN": ["JELLYFIN-P01"]}},
            FRANK_PROFILE_ID: {"label": "Frank", "instances": {"JELLYFIN": ["JELLYFIN-P02"]}},
        }
    }
    _configured_refs(store, [("JELLYFIN", "JELLYFIN-P01"), ("JELLYFIN", "JELLYFIN-P02"), ("JELLYFIN", "JELLYFIN-P03"), ("CROSSWATCH", "CW-P01")])

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))

    updated = provider_api.api_user_profiles_update(
        ALICE_PROFILE_ID,
        {"label": "Alice", "instances": {"JELLYFIN": ["JELLYFIN-P01", "JELLYFIN-P03"], "CROSSWATCH": ["CW-P01"]}},
     request=_admin_req())

    assert updated["profile"]["instances"] == {
        "CROSSWATCH": ["CW-P01"],
        "JELLYFIN": ["JELLYFIN-P01", "JELLYFIN-P03"],
    }
    assert _profile_instances(store, FRANK_PROFILE_ID) == {"JELLYFIN": ["JELLYFIN-P02"]}


def test_user_profiles_list_is_scoped_for_managed_user(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg, _request

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "bob",
            "enabled": True,
            "role": "user",
            "profile_id": BOB_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    token, _exp = auth._issue_session(store, _request("/api/app-auth/login"), user)
    request = _request("/api/user-profiles", method="GET", headers={"cookie": f"{auth.COOKIE_NAME}={token}"})

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))

    data = _loads_body(provider_api.api_user_profiles_all(request).body)

    assert data["items"][0]["id"] == BOB_PROFILE_ID
    assert data["items"][0]["label"] == "Bob"
    assert data["items"][0]["instances"] == {"PLEX": ["PLEX-P02"]}


def test_provider_instances_are_scoped_for_managed_user(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg, _request

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"CROSSWATCH": ["CW-P01"], "PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"CROSSWATCH": ["CW-P02"]}},
    }
    _configured_refs(store, [("CROSSWATCH", "CW-P01"), ("CROSSWATCH", "CW-P02"), ("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "alice",
            "enabled": True,
            "role": "user",
            "profile_id": ALICE_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    token, _exp = auth._issue_session(store, _request("/api/app-auth/login"), user)
    request = _request("/api/provider-instances/CROSSWATCH", method="GET", headers={"cookie": f"{auth.COOKIE_NAME}={token}"})

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))

    crosswatch_rows = _loads_body(provider_api.api_provider_instances_provider("CROSSWATCH", request).body)
    all_rows = _loads_body(provider_api.api_provider_instances_all(_request("/api/provider-instances", method="GET", headers={"cookie": f"{auth.COOKIE_NAME}={token}"})).body)

    assert [row["id"] for row in crosswatch_rows] == ["CW-P01"]
    assert [row["id"] for row in all_rows["CROSSWATCH"]] == ["CW-P01"]
    assert [row["id"] for row in all_rows["PLEX"]] == ["PLEX-P01"]


def test_provider_instances_are_scoped_for_managed_user_api_token(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from api import apiTokensAPI as api_tokens
    from tests.test_app_auth_api import _auth_cfg, _request

    user_id = "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"
    secret = "A" * 32
    raw_token = f"{api_tokens.TOKEN_PREFIX}abcdefabcdefabcd.{secret}"
    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"CROSSWATCH": ["CW-P01"], "PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"CROSSWATCH": ["CW-P02"], "PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("CROSSWATCH", "CW-P01"), ("CROSSWATCH", "CW-P02"), ("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        user_id: {
            "username": "alice",
            "enabled": True,
            "role": "user",
            "profile_id": ALICE_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    store["app_auth"]["api_tokens"] = [
        {
            "id": "abcdefabcdefabcd",
            "version": 2,
            "name": "alice cli",
            "secret": secret,
            "prefix": raw_token[: len(api_tokens.TOKEN_PREFIX) + 16 + 1 + 6],
            "user_id": user_id,
            "username": "alice",
            "created_at": auth._now(),
            "expires_at": 0,
            "last_used_at": 0,
        }
    ]
    request = _request("/api/provider-instances", method="GET", headers={"Authorization": f"Bearer {raw_token}"})

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))

    all_rows = _loads_body(provider_api.api_provider_instances_all(request).body)
    plex_rows = _loads_body(provider_api.api_provider_instances_provider("PLEX", request).body)

    assert [row["id"] for row in all_rows["CROSSWATCH"]] == ["CW-P01"]
    assert [row["id"] for row in all_rows["PLEX"]] == ["PLEX-P01"]
    assert [row["id"] for row in plex_rows] == ["PLEX-P01"]


def test_user_profile_detail_is_scoped_for_managed_user(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg, _request

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "bob",
            "enabled": True,
            "role": "user",
            "profile_id": BOB_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    token, _exp = auth._issue_session(store, _request("/api/app-auth/login"), user)
    request = _request(f"/api/user-profiles/{ALICE_PROFILE_ID}", method="GET", headers={"cookie": f"{auth.COOKIE_NAME}={token}"})

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))

    blocked = provider_api.api_user_profiles_get(ALICE_PROFILE_ID, request)
    own = provider_api.api_user_profiles_get(BOB_PROFILE_ID, _request(f"/api/user-profiles/{BOB_PROFILE_ID}", method="GET", headers={"cookie": f"{auth.COOKIE_NAME}={token}"}))

    assert blocked.status_code == 404
    assert _loads_body(own.body)["profile"]["id"] == BOB_PROFILE_ID


def test_currently_watching_filters_requested_user_profile(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
        }
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])

    monkeypatch.setattr(scrobble_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(scrobble_api, "_cw_load_state", _currently_watching_state)

    data = _loads_body(scrobble_api.api_currently_watching(cast(Any, SimpleNamespace(cookies={})), user_profile=ALICE_PROFILE_ID).body)

    assert data["streams_count"] == 1
    assert [row["title"] for row in data["streams"]] == ["Alice Movie"]
    assert data["currently_watching"]["provider_instance"] == "PLEX-P01"

    from services.hub_changes import mark_changed

    request = cast(Any, SimpleNamespace(cookies={}))
    before = data["hub_revision"]
    mark_changed("PLEX", "PLEX-P02")
    unrelated = _loads_body(scrobble_api.api_currently_watching(request, user_profile=ALICE_PROFILE_ID).body)
    assert unrelated["hub_revision"] == before
    mark_changed("PLEX", "PLEX-P01")
    changed = _loads_body(scrobble_api.api_currently_watching(request, user_profile=ALICE_PROFILE_ID).body)
    assert changed["hub_revision"] != before
    unchanged = _loads_body(scrobble_api.api_currently_watching(request, user_profile=ALICE_PROFILE_ID).body)
    assert unchanged["hub_revision"] == changed["hub_revision"]


def test_currently_watching_filters_shared_instance_by_route_account_allowlist(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["default"]}},
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["default"]}},
        },
        "scrobble": {
            "watch": {
                "routes": [
                    {
                        "id": "R1",
                        "provider": "plex",
                        "provider_instance": "default",
                        "sink": "crosswatch",
                        "sink_instance": "default",
                        "profile_id": ALICE_PROFILE_ID,
                        "filters": {"username_whitelist": ["Alice"]},
                    },
                    {
                        "id": "R2",
                        "provider": "plex",
                        "provider_instance": "default",
                        "sink": "crosswatch",
                        "sink_instance": "default",
                        "profile_id": BOB_PROFILE_ID,
                        "filters": {"username_whitelist": ["id:42"]},
                    },
                ]
            }
        },
    }
    _configured_refs(store, [("PLEX", "default"), ("CROSSWATCH", "default")])
    state = {
        "v": 2,
        "streams": {
            "a": {"source": "PLEX", "provider_instance": "default", "account": "Alice", "state": "playing", "updated": 2, "title": "Alice Movie"},
            "b": {"source": "PLEX", "provider_instance": "default", "account": "Bob", "account_id": "42", "state": "playing", "updated": 1, "title": "Bob Movie"},
        },
    }

    monkeypatch.setattr(scrobble_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(scrobble_api, "_cw_load_state", lambda: json.loads(json.dumps(state)))

    alice = _loads_body(scrobble_api.api_currently_watching(cast(Any, SimpleNamespace(cookies={})), user_profile=ALICE_PROFILE_ID).body)
    bob = _loads_body(scrobble_api.api_currently_watching(cast(Any, SimpleNamespace(cookies={})), user_profile=BOB_PROFILE_ID).body)

    assert [row["title"] for row in alice["streams"]] == ["Alice Movie"]
    assert [row["title"] for row in bob["streams"]] == ["Bob Movie"]


def test_currently_watching_managed_user_forces_own_profile(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg, _request

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "bob",
            "enabled": True,
            "role": "user",
            "profile_id": BOB_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    token, _exp = auth._issue_session(store, _request("/api/app-auth/login"), user)

    monkeypatch.setattr(scrobble_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(scrobble_api, "_cw_load_state", _currently_watching_state)

    data = _loads_body(scrobble_api.api_currently_watching(cast(Any, SimpleNamespace(cookies={auth.COOKIE_NAME: token})), user_profile=ALICE_PROFILE_ID).body)

    assert data["streams_count"] == 1
    assert [row["title"] for row in data["streams"]] == ["Bob Movie"]
    assert data["currently_watching"]["provider_instance"] == "PLEX-P02"


def test_currently_watching_managed_api_token_user_forces_own_profile(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "bob",
            "enabled": True,
            "role": "user",
            "profile_id": BOB_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    request = SimpleNamespace(cookies={}, state=SimpleNamespace(cw_user=user))

    monkeypatch.setattr(scrobble_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(scrobble_api, "_cw_load_state", _currently_watching_state)

    data = _loads_body(scrobble_api.api_currently_watching(cast(Any, request), user_profile="").body)

    assert data["streams_count"] == 1
    assert [row["title"] for row in data["streams"]] == ["Bob Movie"]
    assert data["currently_watching"]["provider_instance"] == "PLEX-P02"


def test_currently_watching_managed_api_token_cannot_request_another_profile(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "bob",
            "enabled": True,
            "role": "user",
            "profile_id": BOB_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    request = SimpleNamespace(cookies={}, state=SimpleNamespace(cw_user=user))

    monkeypatch.setattr(scrobble_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(scrobble_api, "_cw_load_state", _currently_watching_state)

    data = _loads_body(scrobble_api.api_currently_watching(cast(Any, request), user_profile=ALICE_PROFILE_ID).body)

    assert data["streams_count"] == 1
    assert [row["title"] for row in data["streams"]] == ["Bob Movie"]
    assert data["currently_watching"]["provider_instance"] == "PLEX-P02"


def test_currently_watching_admin_can_read_all_or_requested_profile(monkeypatch) -> None:
    store: dict[str, Any] = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
        }
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    request = SimpleNamespace(cookies={}, state=SimpleNamespace(cw_user={"id": "administrator", "is_admin": True}))

    monkeypatch.setattr(scrobble_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(scrobble_api, "_cw_load_state", _currently_watching_state)

    all_data = _loads_body(scrobble_api.api_currently_watching(cast(Any, request), user_profile="").body)
    alice = _loads_body(scrobble_api.api_currently_watching(cast(Any, request), user_profile=ALICE_PROFILE_ID).body)

    assert all_data["streams_count"] == 2
    assert [row["title"] for row in all_data["streams"]] == ["Bob Movie", "Alice Movie"]
    assert alice["streams_count"] == 1
    assert [row["title"] for row in alice["streams"]] == ["Alice Movie"]


def test_playback_progress_filter_for_managed_user_forces_own_profile(monkeypatch) -> None:
    from api import appAuthAPI as auth
    from tests.test_app_auth_api import _auth_cfg, _request

    store: dict[str, Any] = _auth_cfg()
    store["user_profiles"] = {
        ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
    }
    _configured_refs(store, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    store["app_auth"]["users"] = {
        "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa": {
            "username": "bob",
            "enabled": True,
            "role": "user",
            "profile_id": BOB_PROFILE_ID,
            "permissions": {"dashboard": True},
            "password": auth._password_hash("secrett2"),
        }
    }
    user = auth._public_user("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", store["app_auth"]["users"]["aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"])
    token, _exp = auth._issue_session(store, _request("/api/app-auth/login"), user)

    monkeypatch.setattr(playback_api, "load_config", lambda: json.loads(json.dumps(store)))

    filt = playback_api._playback_user_filter(cast(Any, SimpleNamespace(cookies={auth.COOKIE_NAME: token})), ALICE_PROFILE_ID)

    assert filt == {"PLEX": ["PLEX-P02"]}


def test_activity_recent_filters_by_user_profile(monkeypatch) -> None:
    cfg = _configured_refs(
        {"user_profiles": {BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}}}},
        [("PLEX", "PLEX-P02")],
    )
    monkeypatch.setattr(
        activity_api,
        "load_config",
        lambda: json.loads(json.dumps(cfg)),
    )
    monkeypatch.setattr(
        activity_api,
        "list_events",
        lambda **_kwargs: {
            "ok": True,
            "total": 2,
            "items": [
                {"id": "alice", "source": "plex", "source_instance": "default"},
                {"id": "bob", "source": "plex", "source_instance": "PLEX-P02"},
            ],
        },
    )

    data = _loads_body(activity_api.activity_recent(limit=10, user_profile=BOB_PROFILE_ID).body)

    assert data["total"] == 1
    assert [item["id"] for item in data["items"]] == ["bob"]


def test_user_profile_manager_screen_is_mounted() -> None:
    settings_html = english_source(Path("ui_frontend.py").read_text("utf-8"))
    providers_js = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))
    manager_js = english_source(Path("assets/js/user-profiles.js").read_text("utf-8"))
    app_users_js = english_source(Path("assets/js/app-users.js").read_text("utf-8"))
    app_users_css = Path("assets/css/app-users.css").read_text("utf-8")
    css = Path("assets/css/auth-providers.css").read_text("utf-8")

    assert "user-profiles.js" in settings_html
    assert "cwUserProfilesNew" in settings_html
    assert "sec-user-profiles" not in settings_html
    assert "cw-user-profile-manager" in providers_js
    assert "sec-user-profiles" in providers_js
    assert "Manage people and provider instances linked to Managed User accounts." in providers_js
    assert "/api/user-profiles" in manager_js
    assert "/api/provider-instances" in manager_js
    assert "configured_only=true" in manager_js
    assert "Create Alice" not in manager_js
    assert "cw-upm-summary-row" not in manager_js
    assert "cw-upm-instance-user" not in manager_js
    assert "cw-upm-table" not in manager_js
    assert "cw-upm-service-grid" in manager_js
    assert "cw-upw-overlay" in manager_js
    assert "cw-auth-provider-mark cw-upm-card-icon" in manager_js
    assert "cw-auth-add-mark cw-upm-add-mark" in manager_js
    assert "cw-auth-service-copy cw-upm-card-copy" in manager_js
    assert "providerMark(provider)" in manager_js
    assert "cw-upw-providers" in manager_js
    assert "cw-upw-routes" in manager_js
    assert "cw-upm-dialog" not in manager_js
    assert "/api/app-auth/users\", {" not in app_users_js
    assert "cw-app-user-create" not in app_users_js
    assert "cw-app-user-create" not in app_users_css
    assert "cw-app-user-create" not in Path("assets/ui-shell.css").read_text("utf-8")
    assert "setTimeout(() => refresh(), 160);" in app_users_js
    assert '#page-settings #app_auth_fields :is(input:not([type="checkbox"]):not([type="radio"]):not([type="range"]), select, .cw-icon-select, .cw-icon-select-btn)' in app_users_css
    assert "#page-settings #app_auth_fields .cw-auth-totp-field" in app_users_css
    assert "#page-settings #app_auth_fields .cw-auth-plex-field" in app_users_css
    assert "#page-settings #app_auth_fields .cw-auth-totp-field > .cw-settings-inline-action" in app_users_css
    assert "#page-settings #app_auth_fields .cw-auth-plex-field > .cw-settings-inline-action" in app_users_css
    assert "#page-settings #app_auth_fields :is(.cw-auth-totp-field, .cw-auth-plex-field) > .sub" in app_users_css
    assert "grid-template-columns: repeat(2, minmax(0, 1fr));" in app_users_css
    assert "grid-template-columns: repeat(2, minmax(0, 1fr)) !important;" in app_users_css
    wizard_css = Path("assets/css/user-profile-wizard.css").read_text("utf-8")
    assert 'TH(hasLogin ? "profile.manager.ui.deleteWithLogin" : "profile.manager.ui.confirmDelete")' in manager_js
    assert cw_i18n.t("en", "profile.manager.ui.confirmDelete") == "Confirm delete"
    assert "cwUserProfilesOpenNew" in manager_js
    assert "cw-upm-floating-host" in manager_js
    assert "w.confirm" not in manager_js
    assert "manage_accounts" not in manager_js
    assert 'type="radio"' not in manager_js
    assert 'type="checkbox" name="cw-upm-provider-${esc(provider)}"' in manager_js
    assert "input:checked" in manager_js
    assert ".cw-user-profile-manager" in css
    assert ".cw-upm-service-grid" in css
    assert ".cw-upm-dialog" not in css
    assert "flex:0 0 36px;width:36px;height:36px" in css
    assert ".cw-upm-add-mark .material-symbols-rounded{font-size:24px" in css
    assert "/assets/css/user-profile-wizard.css" in settings_html
    assert ".cw-upw-overlay{" in wizard_css
    assert ".cw-upw-overlay .cw-upw-check{" in wizard_css
    assert "@media(prefers-reduced-motion:reduce){" in wizard_css
    assert "btn-app-user-profile-create" in app_users_js
    assert "w.cwUserProfilesOpenNew?.({ login: true });" in app_users_js
    assert 'w.cwUserProfilesOpen?.(target.dataset.profileId, { step: "login" });' in app_users_js
    assert "w.cwUserProfilesOpen = async function cwUserProfilesOpen(id, opts)" in manager_js
    assert "cwAppUsersSavePending" in app_users_js
    assert 'data-user-action="save"' not in app_users_js
    assert 'id="app_user_create_form"' not in settings_html
    assert 'id="btn-app-user-profile-create"' in settings_html
    assert 'autocomplete="username"' in settings_html
    assert "cwAppUsersSavePending" in english_source(Path("assets/helpers/settings-save.js").read_text("utf-8"))
    assert "#page-settings .cw-app-card-head .cw-app-user-add" in app_users_css


def test_events_audit_domain_is_admin_only_for_managed_users(monkeypatch) -> None:
    req = cast(Any, SimpleNamespace(state=SimpleNamespace(cw_user={"id": "u1", "username": "pascal", "is_admin": False})))
    monkeypatch.setattr(events_api, "load_config", lambda: {})

    blocked = events_api.events_groups(domain="audit", request=req)

    assert blocked.status_code == 403
    assert _loads_body(blocked.body)["error"] == "profile_scope_denied"


def test_events_modal_has_admin_only_audits_tab() -> None:
    js = english_source(Path("assets/js/events/index.js").read_text("utf-8"))

    assert 'value: "scrobble", label: "Scrobble"' in js
    assert 'value: "audit", label: "Audits"' in js
    assert 'value: "statistics", label: "Statistics"' in js
    assert js.index('value: "scrobble", label: "Scrobble"') < js.index('value: "audit", label: "Audits"') < js.index('value: "statistics", label: "Statistics"')
    assert 'const canAudit = isAdmin && !String(window.CW?.OverviewProfile?.id || "").trim();' in js
    assert "...(canAudit ? [{ value: \"audit\", label: \"Audits\", icon: \"admin_panel_settings\" }] : [])" in js
    assert 'if (view === "audit" && !canAudit) view = "sync"' in js
    assert 'domain === "audit"' in js


def test_overview_profile_avatar_link_replaces_selector() -> None:
    html = english_source(Path("ui_frontend.py").read_text("utf-8"))
    js = english_source(Path("assets/js/overview-profile.js").read_text("utf-8"))
    css = Path("assets/crosswatch.css").read_text("utf-8")

    assert "cw-nav-profile-link" in html
    assert "cw-nav-profile-avatar" in html
    assert "overview-profile-link" not in html
    assert "overview-profile-avatar" not in html
    assert "overview-profile-select" not in html
    assert "overview-profile-select" not in js
    assert "CW?.IconSelect?.enhance" not in js
    assert "#stats-card.card,#stats-card.cw-main-card{overflow:visible}" in css
    assert ".cw-nav-profile-link" in css
    assert ".cw-nav-profile-avatar img" in css
    assert "overview-profile-control" not in css
    assert "cw-overview-profile-menu" not in css


def test_profile_avatar_is_seeded_in_main_and_profile_html() -> None:
    import ui_frontend

    user = {
        "is_admin": True,
        "username": "admin",
        "display_name": "Pascal",
        "avatar_url": "/api/profile/avatar/admin_user?ts=1785066084",
    }

    main = ui_frontend.get_index_html(include_admin=True, user=user)
    profile = ui_frontend.get_profile_html(user=user)

    assert 'id="cw-nav-profile-avatar" class="cw-nav-profile-avatar" aria-hidden="true" data-cw-avatar-url="/api/profile/avatar?ts=1785066084"><img src="/api/profile/avatar?ts=1785066084" alt=""></span>' in main
    assert 'id="cw-nav-profile-avatar" class="cw-nav-profile-avatar" aria-hidden="true" data-cw-avatar-url="/api/profile/avatar?ts=1785066084"><img src="/api/profile/avatar?ts=1785066084" alt=""></span>' in profile
    assert 'id="profile-settings-avatar" class="cw-account-avatar" aria-hidden="true"><img src="/api/profile/avatar?ts=1785066084" alt=""></span>' in profile
    hub = ui_frontend.get_hub_html(user=user)
    assert 'id="profile-hero-avatar" class="cw-media-hero-avatar" href="/profile"' in hub


def test_account_menu_preserves_existing_avatar_node_for_same_url() -> None:
    js = english_source(Path("assets/helpers/account-menu.js").read_text("utf-8"))
    overview = english_source(Path("assets/js/overview-profile.js").read_text("utf-8"))
    profile = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))

    assert 'const existing = node.querySelector("img")?.getAttribute("src") || "";' in js
    assert "if (url && existing === url)" in js
    assert "normalizeAvatarUrl(value)" in js
    assert "window.CW.AccountMenu.setAvatarNode(avatar, url)" in overview
    assert "window.CW.AccountMenu.setAvatarNode(node, normalized)" in profile


def _mock_avatar_dns(monkeypatch, address: str) -> None:
    import cw_platform.public_url as public_url

    def fake_getaddrinfo(_host, port, *_args, **_kwargs):
        return [(0, 0, 0, "", (address, int(port or 443)))]

    monkeypatch.setattr(public_url.socket, "getaddrinfo", fake_getaddrinfo)


def test_linked_profile_avatar_is_cached_after_first_proxy_fetch(monkeypatch, tmp_path) -> None:
    from api import profileAPI as profile_api

    png = b"\x89PNG\r\n\x1a\ncached-avatar"
    calls = 0

    class FakeAvatarResponse:
        headers = {"Content-Type": "image/png"}

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self, _size=-1):
            return png

    def fake_open(_request):
        nonlocal calls
        calls += 1
        return FakeAvatarResponse()

    _mock_avatar_dns(monkeypatch, "93.184.216.34")
    monkeypatch.setattr(profile_api, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(profile_api, "_open_linked_avatar", fake_open)

    raw = {
        "plex_sso": {
            "linked_thumb": "https://plex.tv/users/cfccf9c5c1d518d1/avatar?c=1785066084",
            "linked_at": 1785066084,
        }
    }

    first = profile_api._avatar_response(raw)
    second = profile_api._avatar_response(raw)

    assert calls == 1
    assert first.headers["cache-control"] == profile_api.AVATAR_CACHE_HEADERS["Cache-Control"]
    assert second.headers["cache-control"] == profile_api.AVATAR_CACHE_HEADERS["Cache-Control"]
    assert len(list((tmp_path / "profile_avatars").glob("linked-*.png"))) == 1


@pytest.mark.parametrize("address", ["127.0.0.1", "10.0.0.5", "169.254.169.254", "::1"])
def test_linked_profile_avatar_skips_non_public_destinations(monkeypatch, tmp_path, address: str) -> None:
    from api import profileAPI as profile_api

    calls = 0

    def fake_open(_request):
        nonlocal calls
        calls += 1
        raise AssertionError("non-public avatar destination fetched")

    _mock_avatar_dns(monkeypatch, address)
    monkeypatch.setattr(profile_api, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(profile_api, "_open_linked_avatar", fake_open)

    raw = {"oidc": {"picture": "https://avatar.example.com/me.png", "linked_at": 1785066084}}
    res = profile_api._avatar_response(raw)

    assert calls == 0
    assert res.media_type == "image/svg+xml"
    assert res.body == profile_api.DEFAULT_AVATAR_SVG
    assert not list(tmp_path.glob("profile_avatars/linked-*"))


@pytest.mark.parametrize(
    ("target", "address", "allowed"),
    [
        ("http://127.0.0.1:18081/internal.png", "127.0.0.1", False),
        ("https://internal.example.com/internal.png", "192.168.1.20", False),
        ("http://cdn.example.com/avatar.png", "93.184.216.34", False),
        ("https://cdn.example.com/avatar.png", "93.184.216.34", True),
    ],
)
def test_linked_profile_avatar_redirects_must_stay_public_https(monkeypatch, target: str, address: str, allowed: bool) -> None:
    import urllib.request

    from api import profileAPI as profile_api

    _mock_avatar_dns(monkeypatch, address)
    handler = profile_api._LinkedAvatarRedirectHandler()
    req = urllib.request.Request("https://avatar.example.com/me.png")

    out = handler.redirect_request(req, None, 302, "Found", {}, target)

    assert (out is not None) is allowed
    if allowed:
        assert out is not None and out.full_url == target


def test_provider_instances_all_can_return_configured_only(monkeypatch) -> None:
    store: dict[str, Any] = {
        "anilist": {"access_token": "ani"},
        "emby": {},
        "jellyfin": {
            "instances": {
                "JELLYFIN-P01": {"server": "http://jf", "access_token": "token"},
                "JELLYFIN-P02": {"server": "http://jf"},
            }
        },
    }

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))

    data = _loads_body(provider_api.api_provider_instances_all(configured_only=True).body)

    assert "ANILIST" in data
    assert "EMBY" not in data
    assert [row["id"] for row in data["JELLYFIN"]] == ["JELLYFIN-P01"]


def test_provider_instances_rows_expose_stable_uid(monkeypatch) -> None:
    store: dict[str, Any] = {
        "plex": {"instances": {"PLEX-P01": {"server_url": "http://plex", "label": "Desk"}}},
        "provider_instance_ids": {
            PROVIDER_INSTANCE_UID: {"provider": "PLEX", "instance": "PLEX-P01"},
        },
    }

    monkeypatch.setattr(provider_api, "load_config", lambda: json.loads(json.dumps(store)))
    monkeypatch.setattr(provider_api, "save_config", lambda cfg: store.update(json.loads(json.dumps(cfg))))
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, lambda cfg: store.update(json.loads(json.dumps(cfg)))))

    data = _loads_body(provider_api.api_provider_instances_provider("plex").body)
    row = next(item for item in data if item["id"] == "PLEX-P01")

    assert row["uid"] == PROVIDER_INSTANCE_UID
    assert provider_instances.provider_instance_ref(store, "plex", PROVIDER_INSTANCE_UID) == ("PLEX", "PLEX-P01")
    assert provider_instances.provider_instance_ref(store, "plex", "PLEX-P01") == ("PLEX", "PLEX-P01")


def test_provider_instance_uid_migration_backfills_existing_refs() -> None:
    cfg: dict[str, Any] = {
        "plex": {"server_url": "http://plex", "instances": {"PLEX-P01": {"server_url": "http://plex-1"}}},
        "jellyfin": {"server": "http://jf"},
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "JELLYFIN": ["default"]}},
        },
        "pairs": [
            {"source": "PLEX", "source_instance": "PLEX-P01", "target": "JELLYFIN", "target_instance": "default"},
        ],
        "provider_instance_ids": {
            "bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb": {"provider": "PLEX", "instance": "PLEX-P99"},
        },
    }

    changed = provider_instances.ensure_provider_instance_uids(cfg)
    records = set((row["provider"], row["instance"]) for row in cfg["provider_instance_ids"].values())

    assert changed is True
    assert records == {("JELLYFIN", "default"), ("PLEX", "PLEX-P01")}
    assert "instances" not in cfg["user_profiles"][ALICE_PROFILE_ID]
    assert len(cfg["user_profiles"][ALICE_PROFILE_ID]["instance_uids"]) == 2
    assert _profile_instances(cfg, ALICE_PROFILE_ID) == {"JELLYFIN": ["default"], "PLEX": ["PLEX-P01"]}
    assert cfg["pairs"][0]["source_instance"] == "PLEX-P01"


def test_deleted_recreated_instance_does_not_keep_old_profile_assignment() -> None:
    cfg: dict[str, Any] = {
        "jellyfin": {"instances": {"JELLYFIN-P02": {"server": "http://old"}}},
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"JELLYFIN": ["JELLYFIN-P02"]}},
        },
    }
    provider_instances.ensure_provider_instance_uids(cfg)
    old_uid = cfg["user_profiles"][ALICE_PROFILE_ID]["instance_uids"][0]

    provider_instances.remove_instance_from_user_profiles(cfg, "JELLYFIN", "JELLYFIN-P02")
    provider_instances.remove_provider_instance_uid(cfg, "JELLYFIN", "JELLYFIN-P02")
    cfg["jellyfin"]["instances"].pop("JELLYFIN-P02")
    cfg["jellyfin"]["instances"]["JELLYFIN-P02"] = {"server": "http://new"}
    new_uid = provider_instances.provider_instance_uid_for(cfg, "JELLYFIN", "JELLYFIN-P02", create=True)

    assert new_uid
    assert new_uid != old_uid
    assert _profile_instances(cfg, ALICE_PROFILE_ID) == {}
    assert provider_instances.user_profile_for_instance(cfg, "JELLYFIN", "JELLYFIN-P02") is None


def test_crosswatch_provider_block_derives_profile_root_when_missing(tmp_path: Path) -> None:
    root = tmp_path / "cw_provider"
    cfg = {"crosswatch": {"root_dir": str(root), "instances": {"CW-P01": {"label": "Kids"}}}}

    block = get_provider_block(cfg, "CROSSWATCH", "CW-P01")

    assert block["label"] == "Kids"
    assert block["root_dir"].replace("\\", "/").endswith("/cw_provider/profiles/CW-P01")


def test_crosswatch_pair_config_view_selects_profile_root(tmp_path: Path) -> None:
    root = tmp_path / "cw_provider"
    cfg = {
        "simkl": {"access_token": "token"},
        "crosswatch": {"root_dir": str(root), "instances": {"CW-P02": {"retention_days": 7}}},
    }

    view = build_pair_config_view(cfg, "SIMKL", "default", "CROSSWATCH", "CW-P02")

    assert view["crosswatch"]["retention_days"] == 7
    assert view["crosswatch"]["root_dir"].replace("\\", "/").endswith("/cw_provider/profiles/CW-P02")


def test_crosswatch_module_uses_profile_root_from_config_view(tmp_path: Path) -> None:
    root = tmp_path / "cw_provider"
    cfg = {"crosswatch": {"root_dir": str(root), "instances": {"CW-P03": {}}}}
    view = build_pair_config_view(cfg, "SIMKL", "default", "CROSSWATCH", "CW-P03")

    mod = CROSSWATCHModule(view)

    assert str(mod.cfg.base_path).replace("\\", "/").endswith("/cw_provider/profiles/CW-P03")


def test_editor_removes_local_tracker_source() -> None:
    editor_js = english_source(Path("assets/js/editor.js").read_text("utf-8"))
    sources_js = english_source(Path("assets/js/editor/sources.js").read_text("utf-8"))
    chrome_js = english_source(Path("assets/js/editor/chrome.js").read_text("utf-8"))
    load_js = english_source(Path("assets/js/editor/load-controller.js").read_text("utf-8"))

    assert 'option value="tracker"' not in editor_js
    assert 'const SOURCES = ["state", "playlist"];' in sources_js
    assert "sourceSel.querySelector('option[value=\"tracker\"]')?.remove();" in sources_js
    assert "sourceSelect.querySelector('option[value=\"tracker\"]')?.remove();" in chrome_js
    assert "/api/editor/tracker/workspaces" not in sources_js
    assert "state.workspace" not in load_js
    assert "if (ctx.snapLabel) ctx.snapLabel.textContent = providerPicker ? \"Provider\" : \"Endpoint\";" in sources_js


def test_editor_rejects_local_tracker_source() -> None:
    assert not hasattr(editor_api, "api_editor_tracker_workspaces")

    try:
        editor_api.api_editor_get_state(kind="watchlist", source="tracker")
    except Exception as exc:
        assert getattr(exc, "status_code", None) == 400
    else:
        raise AssertionError("tracker source should not load")

    try:
        editor_api.api_editor_save_state({"kind": "watchlist", "source": "tracker", "items": {}})
    except Exception as exc:
        assert getattr(exc, "status_code", None) == 400
    else:
        raise AssertionError("tracker source should not save")


def test_tracker_archive_json_import_uses_crosswatch_profile_snapshot_dir(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "cw_provider"
    monkeypatch.setattr(editor_service, "load_config", lambda: {
        "crosswatch": {"root_dir": str(root), "instances": {"CW-P04": {"retention_days": 0}}},
    })

    stats = editor_service.import_tracker_json(
        b'{"items":{"movie:x":{"title":"X"}}}',
        "20260101T000000Z-watchlist.json",
        "CW-P04",
    )

    assert stats["target"] == "snapshot"
    assert [p.name for p in TrackerStore(root / "profiles" / "CW-P04").restore_points("watchlist")] == ["20260101T000000Z-watchlist.json"]
    assert TrackerStore(root).restore_points("watchlist") == []


def test_tracker_archive_ignores_unconfigured_profile_path_input(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "cw_provider"
    outside = tmp_path / "outside"
    monkeypatch.setattr(editor_service, "load_config", lambda: {
        "crosswatch": {"root_dir": str(root), "instances": {"CW-P04": {"retention_days": 0}}},
    })

    stats = editor_service.import_tracker_json(
        b'{"items":{"movie:x":{"title":"X"}}}',
        "watchlist.json",
        "../outside",
    )

    assert stats["target"] == "state"
    assert TrackerStore(root).read_current("watchlist")["items"] == {"movie:x": {"title": "X"}}
    assert not outside.exists()


def test_status_probes_include_crosswatch_profiles(monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import probesAPI as probes

    cfg = {
        "crosswatch": {
            "connected": True,
            "root_dir": "/config/.cw_provider",
            "instances": {
                "CW-P01": {"connected": True, "label": "Desk"},
                "CW-P02": {"connected": True, "enabled": False, "label": "Old"},
            },
        }
    }

    probes.invalidate_provider_caches("crosswatch")
    app = FastAPI()
    probes.register_probes(app, lambda: cfg)

    data = TestClient(app).get("/api/status?fresh=1").json()
    body = json.dumps(data)
    cw = data["providers"]["CROSSWATCH"]

    assert data["crosswatch_connected"] is True
    assert cw["connected"] is True
    assert cw["vip"] is True
    assert cw["vip_text"] == "You've earned it"
    assert cw["instances_summary"]["total"] == 3
    assert cw["instances"]["default"]["configured"] is True
    assert cw["instances"]["CW-P01"]["configured"] is True
    assert cw["instances"]["CW-P02"]["connected"] is False
    assert "Desk" not in body


def test_status_probes_are_scoped_to_managed_user_profile() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import probesAPI as probes

    cfg: dict[str, Any] = {
        "crosswatch": {
            "connected": True,
            "root_dir": "/config/.cw_provider",
            "instances": {
                "CW-P01": {"connected": True, "label": "Alice"},
                "CW-P02": {"connected": True, "label": "Bob"},
            },
        },
        "plex": {"account_token": "plex-token", "server_url": "http://plex"},
        "simkl": {"access_token": "simkl-token", "client_id": "cid"},
        "scrobble": {
            "watch": {
                "routes": [
                    {
                        "id": "route-1",
                        "provider": "plex",
                        "provider_instance": "default",
                        "sink": "simkl",
                        "sink_instance": "default",
                        "profile_id": ALICE_PROFILE_ID,
                    }
                ]
            }
        },
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"CROSSWATCH": ["CW-P01"], "PLEX": ["default"], "SIMKL": ["default"]}},
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"CROSSWATCH": ["CW-P02"]}},
        },
    }
    _configured_refs(cfg, [("CROSSWATCH", "CW-P01"), ("CROSSWATCH", "CW-P02"), ("PLEX", "default"), ("SIMKL", "default")])

    probes.invalidate_provider_caches("crosswatch")
    app = FastAPI()

    @app.middleware("http")
    async def _as_managed_user(request, call_next):
        request.state.cw_user = {"id": "u-bob", "username": "bob", "is_admin": False, "profile_id": BOB_PROFILE_ID}
        return await call_next(request)

    probes.register_probes(app, lambda: cfg)

    providers = TestClient(app).get("/api/status?fresh=1").json()["providers"]

    assert set(providers) == {"CROSSWATCH"}
    assert set(providers["CROSSWATCH"]["instances"]) == {"CW-P02"}


def test_main_status_crosswatch_vip_copy() -> None:
    text = english_source(Path("assets/js/main-status.js").read_text("utf-8"))
    provider_meta = english_source(Path("assets/helpers/provider-meta.js").read_text("utf-8"))
    css = Path("assets/crosswatch.css").read_text("utf-8")

    assert 'case "CROSSWATCH"' in text
    from cw_platform import i18n

    en = i18n.messages("en")
    assert 'T("Plan: {{plan}}", { plan: "VIP" })' in text
    assert '"Free"' in text
    assert 'T("Plan: {{plan}}", { plan: "Premiere" })' in text
    assert "\"You've earned it\"" in text
    assert en["dashboard.status.plan"] == "Plan: {{plan}}"
    assert en["dashboard.status.planFree"] == "Free"
    assert en["dashboard.status.earnedIt"] == "You've earned it"
    assert "SIMKL plan:" not in text
    assert "VIP status" not in text
    assert "Free account" not in text
    assert 'info.key !== "CROSSWATCH"' not in provider_meta
    assert 'CROSSWATCH: { key: "CROSSWATCH"' in provider_meta
    assert "max-width:520px !important" in css
    assert "max-width:340px !important" not in css


def test_crosswatch_tracker_settings_live_only_in_connection_modal() -> None:
    settings_html = english_source(Path("ui_frontend.py").read_text("utf-8"))
    settings_ui = english_source(Path("assets/helpers/settings-ui.js").read_text("utf-8"))
    settings_save = english_source(Path("assets/helpers/settings-save.js").read_text("utf-8"))
    auth_html = Path("providers/auth/_auth_CROSSWATCH.py").read_text("utf-8")
    auth_js = english_source(Path("assets/auth/auth.crosswatch.js").read_text("utf-8"))
    auth_shared = english_source(Path("assets/auth/auth.shared.js").read_text("utf-8"))
    auth_css = Path("assets/css/auth-providers.css").read_text("utf-8")
    providers_ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))

    assert 'data-target="tracker"' not in settings_html
    assert 'data-tab="tracker"' not in settings_html
    assert "Retention, capture and restore snapshots" not in settings_html
    assert "Settings (UI / Security / Local Tracker)" not in settings_html
    assert "loadCrossWatchSnapshots" not in settings_ui
    assert "cw_restore_watchlist" not in settings_save

    assert "cw_tracker_label" in auth_html
    assert 'maxlength="12"' in auth_html
    assert "cw-profile-label-field" in auth_shared
    assert "Display name" in auth_shared
    assert "Max 12" not in auth_shared
    assert "Internal ID stays unchanged" in auth_shared
    assert ".cw-profile-label-field" in auth_css
    assert ".cw-profile-label-input" in auth_css
    assert 'data-sub="auth"' in auth_html
    assert "cw_crosswatch_connect" in auth_html
    assert "Manage Local Tracker Profiles" not in auth_html
    assert "cw-field-help material-symbols-rounded" in auth_html
    assert "cw-tracker-settings-stack" in auth_html
    assert "Local tracker storage" in auth_html
    assert "Restore snapshots" in auth_html
    assert "Local tracker label setting help" in auth_html
    assert "Local tracker progress restore help" in auth_html
    assert "/api/crosswatch/connect" in auth_js
    assert "cw_tracker_msg" not in auth_html
    assert "cw_tracker_msg" not in auth_js
    assert ">Ready<" not in auth_html
    assert 'data-sub="restore"' not in auth_html
    assert "cw_tracker_enabled" not in auth_html
    assert "cw_tracker_enabled" not in auth_js
    assert 'set("enabled"' not in settings_save
    assert "#cw_crosswatch_disconnect" in providers_ui
    assert 'restore: ["restore_page"' not in providers_ui
    assert "Local Tracker Restore" not in providers_ui
    assert "Storage and restore" in providers_ui
    assert "Use instances when you want separate local watchlist, ratings, history, progress or collection data." in providers_ui
    assert 'introSubs: ["auth"]' in providers_ui
    assert 'introSubs: ["auth", "settings"]' not in providers_ui
    assert "cw_crosswatch_disconnect" in auth_html
    assert "cw_tracker_retention_days" in auth_html
    assert "cw_tracker_auto_snapshot" in auth_html
    assert "cw_tracker_max_snapshots" in auth_html
    assert "cw_tracker_root_dir" not in auth_html
    assert "Storage root" not in auth_html
    assert "cw_tracker_root_dir" not in auth_js
    assert "cw_tracker_root_dir" not in settings_save
    assert "cw_tracker_restore_progress" in auth_html


def test_provider_connection_modal_saves_profile_label_before_global_settings() -> None:
    providers_ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))

    label_save = "saveVisibleProfileLabels?.(panel)"
    settings_save = "window.saveSettings?.()"
    assert label_save in providers_ui
    assert settings_save in providers_ui
    assert providers_ui.index(label_save) < providers_ui.index(settings_save)


def test_tmdb_metadata_modal_refreshes_saved_key_before_opening() -> None:
    settings_ui = english_source(Path("assets/helpers/settings-ui.js").read_text("utf-8"))
    settings_save = english_source(Path("assets/helpers/settings-save.js").read_text("utf-8"))
    providers_ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))

    assert "async function cwRefreshTmdbMetadataState" in settings_ui
    assert "cfg?.tmdb?.api_key || cfg?.metadata?.tmdb_api_key" in settings_ui
    assert "window.CW?.AuthShared?.maskSecret" in settings_ui
    assert "window.CW.AuthShared.maskSecret(input, hasKey)" in settings_ui
    assert "window.cwRefreshTmdbMetadataState = cwRefreshTmdbMetadataState" in settings_ui
    assert "cwRefreshTmdbMetadataState," in settings_ui
    assert "serverCfg?.tmdb?.api_key || serverCfg?.metadata?.tmdb_api_key" in settings_save

    opener = providers_ui.split("async function openMetadataProviderForm", 1)[1].split("const overlay = ensureAuthOverlay", 1)[0]
    assert 'if (info.key === "TMDB_METADATA")' in opener
    assert "await window.cwRefreshTmdbMetadataState?.({ force: true })" in opener
    assert opener.index("window.cwMetaProviderEnsure") < opener.index("window.cwRefreshTmdbMetadataState")

    after_enhance = providers_ui.split("enhanceConnectionModal(section, overlay, info.key);", 1)[1].split("requestAnimationFrame", 1)[0]
    assert "window.cwRefreshTmdbMetadataState?.()" in after_enhance


def test_connection_modals_mount_and_bind_before_opening() -> None:
    providers_ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))

    ensure_overlay = providers_ui.split("function ensureAuthOverlay", 1)[1].split("function providerHome", 1)[0]
    assert "slot.appendChild(overlay);" in ensure_overlay
    assert "bindAuthPresentation(slot);" in ensure_overlay
    assert ensure_overlay.index("slot.appendChild(overlay);") < ensure_overlay.index("bindAuthPresentation(slot);")

    add_provider = providers_ui.split("async function openAddConnection", 1)[1].split("async function openAddMetadata", 1)[0]
    assert "bindAuthPresentation(slot);" in add_provider
    assert "await mountAuthProviders();" in add_provider
    assert 'openAuthOverlay("picker", "", "provider")' in add_provider
    assert add_provider.index("await mountAuthProviders();") < add_provider.index('openAuthOverlay("picker", "", "provider")')

    add_metadata = providers_ui.split("async function openAddMetadata", 1)[1].split("const ProvidersUI", 1)[0]
    assert "bindAuthPresentation(slot);" in add_metadata
    assert "await mountMetadataProviders();" in add_metadata
    assert 'openAuthOverlay("picker", "", "metadata")' in add_metadata
    assert add_metadata.index("await mountMetadataProviders();") < add_metadata.index('openAuthOverlay("picker", "", "metadata")')

    metadata_form = providers_ui.split("async function openMetadataProviderForm", 1)[1].split("function pruneEmptyProfileOnClose", 1)[0]
    assert "window.cwBuildTmdbPanel?.();" in metadata_form
    assert "await mountMetadataProviders(true);" in metadata_form
    assert metadata_form.index("window.cwBuildTmdbPanel?.();") < metadata_form.index("await mountMetadataProviders(true);")

    auth_form = providers_ui.split("async function openAuthProviderForm", 1)[1].split("async function openMetadataProviderForm", 1)[0]
    assert "await mountAuthProviders(true);" in auth_form


def test_maintenance_tracker_archive_uses_profile_selector_toolbar() -> None:
    root = Path(__file__).resolve().parents[1]
    modal_js = english_source((root / "assets" / "js" / "maintenance" / "index.js").read_text("utf-8"))
    pages_css = (root / "assets" / "css" / "pages.css").read_text("utf-8")
    icon_select_js = english_source((root / "assets" / "helpers" / "icon-select.js").read_text("utf-8"))
    profile_select_js = english_source((root / "assets" / "helpers" / "profile-select.js").read_text("utf-8"))

    assert '<div class="tracker-instance-row"><label class="tracker-profile-control"><span>Tracker instance</span><select id="cxm-cw-profile"' in modal_js
    assert "archive-btn secondary" in modal_js
    assert 'aria-label="Download Tracker backup"' in modal_js
    assert 'aria-label="Import Tracker backup"' in modal_js
    assert "CW?.ProfileSelect?.enhanceProfile" in modal_js
    assert "cxm-tracker-profile-select" in modal_js
    assert "menuClassName: \"cxm-tracker-profile-menu\"" in modal_js
    assert "menuMinWidth: 220" in modal_js
    assert ".cw-maint .tracker-instance-row .tracker-profile-control :is(select,.cw-icon-select){width:260px;max-width:100%}" in pages_css
    assert "menuMinWidth" in icon_select_js
    assert "menuClassName" in icon_select_js
    assert "...cfg, className:" in profile_select_js


def test_maintenance_rebuild_state_refreshes_main_page_caches() -> None:
    root = Path(__file__).resolve().parents[1]
    modal_js = english_source((root / "assets" / "js" / "maintenance" / "index.js").read_text("utf-8"))
    helper_js = english_source((root / "assets" / "helpers" / "maintenance.js").read_text("utf-8"))

    assert "function applySyncStateReset(result = {})" in helper_js
    assert '"insights.tiles.v1", "cw.dashboardWidgets.data.v1", "cw.profileWidgets.data.v1"' in helper_js
    assert 'prefixes: ["cw.wall.preview.v2."]' in helper_js
    assert 'window.dispatchEvent(new CustomEvent("cw:sync-state-cleared"' in helper_js
    assert "window.CW?.DashboardWidgets?.refresh?.({ force: true, forceConfig: true, preserve: false })" in helper_js
    assert 'if (kind === "state" || kind === "database-rebuild")' in modal_js
    assert "window.CW?.Maintenance?.applySyncStateReset?.(res || { ok: true })" in modal_js
    assert "const notifyTrackerStateChanged = (result = {}) =>" in modal_js
    assert 'window.CW.Maintenance.applySyncStateReset({ ...(result || {}), source: "tracker" })' in modal_js
    assert 'localStorage.removeItem("cw.dashboardWidgets.data.v1")' in modal_js
    assert 'window.dispatchEvent(new CustomEvent("cw:sync-state-cleared"' in modal_js
    assert 'trackerStateChanged = clearState || clearNotes;' in modal_js
    assert 'if (kind === "tracker" && trackerStateChanged)' in modal_js
    assert "if (Number(data?.states || 0) > 0) notifyTrackerStateChanged(data);" in modal_js
    assert "const loadMaintenanceBootStatus = async () =>" in modal_js
    assert "void loadMaintenanceBootStatus();" in modal_js
    assert 'if (section === "tracker") await ensureTrackerProfiles();\n      await refreshSummary();' in modal_js


def test_maintenance_tracker_archive_exports_and_imports_profile_storage(tmp_path: Path, monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    config_dir = tmp_path / "config"
    cache_dir = tmp_path / "cache"
    state_dir = tmp_path / "state"
    root = config_dir / ".cw_provider"
    profile_root = root / "profiles" / "CW-P01"
    snapshot_root = profile_root / "snapshots"
    snapshot_root.mkdir(parents=True)
    cfg = {"crosswatch": {"root_dir": str(root), "instances": {"CW-P01": {"label": "Desk"}}}}
    (config_dir / "config.json").write_text(json.dumps(cfg), "utf-8")
    (profile_root / "watchlist.json").write_text('{"items":{"tmdb:1":{"title":"One"}}}', "utf-8")
    (profile_root / "progress.json").write_text('{"items":{"tmdb:2":{"title":"Two"}}}', "utf-8")
    (snapshot_root / "20260101T000000Z-watchlist.json").write_text('{"items":{}}', "utf-8")

    monkeypatch.setattr(
        maintenance_api,
        "_cw",
        lambda: (cache_dir, config_dir, state_dir, lambda *_args, **_kwargs: None),
    )
    monkeypatch.setattr(editor_service, "load_config", lambda: cfg)
    app = FastAPI()
    app.include_router(maintenance_api.router)
    client = TestClient(app)

    status = client.get("/api/maintenance/crosswatch-tracker", params={"provider_instance": "CW-P01"}).json()
    exported = client.get("/api/maintenance/crosswatch-tracker/export", params={"provider_instance": "CW-P01"})

    assert status["counts"]["state_files"] == 2
    assert exported.status_code == 200
    with zipfile.ZipFile(io.BytesIO(exported.content)) as archive:
        assert set(archive.namelist()) == {
            "watchlist.json",
            "progress.json",
            "snapshots/20260101T000000Z-watchlist.json",
        }

    shutil.rmtree(profile_root)

    imported = client.post(
        "/api/maintenance/crosswatch-tracker/import",
        params={"provider_instance": "CW-P01"},
        files={"file": ("crosswatch-tracker.zip", exported.content, "application/zip")},
    ).json()

    assert imported["ok"] is True
    assert imported["states"] == 2
    assert imported["snapshots"] == 1
    store = TrackerStore(profile_root)
    assert store.read_current("watchlist")["items"] == {"tmdb:1": {"title": "One"}}
    assert store.read_current("progress")["items"] == {"tmdb:2": {"title": "Two"}}
    assert [p.name for p in store.restore_points("watchlist")] == ["20260101T000000Z-watchlist.json"]


def test_crosswatch_profile_delete_removes_profile_storage(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "cw_provider"
    profile_root = root / "profiles" / "CW-P04"
    profile_root.mkdir(parents=True)
    (profile_root / "watchlist.json").write_text("{}", "utf-8")
    store: dict[str, Any] = {"crosswatch": {"root_dir": str(root), "instances": {"CW-P04": {"label": "Desk"}}}}
    monkeypatch.setattr(tracker_storage, "_DEFAULT_TRACKER_ROOT", str(root))

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "_invalidate_provider_cache", lambda provider: None)

    res = provider_api.api_provider_instances_delete("crosswatch", "CW-P04", request=_admin_req())

    assert res["ok"] is True
    assert res["storage"]["removed"] is True
    assert "CW-P04" not in store["crosswatch"]["instances"]
    assert not profile_root.exists()


def test_provider_instance_delete_removes_stable_uid(monkeypatch) -> None:
    store: dict[str, Any] = {
        "plex": {"instances": {"PLEX-P01": {"server_url": "http://plex"}}},
        "provider_instance_ids": {
            PROVIDER_INSTANCE_UID: {"provider": "PLEX", "instance": "PLEX-P01"},
        },
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instance_uids": [PROVIDER_INSTANCE_UID]},
        },
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "_invalidate_provider_cache", lambda provider: None)

    res = provider_api.api_provider_instances_delete("plex", "PLEX-P01", request=_admin_req())

    assert res["ok"] is True
    assert "PLEX-P01" not in store["plex"]["instances"]
    assert store["provider_instance_ids"] == {}
    assert _profile_instances(store, ALICE_PROFILE_ID) == {}

    recreated = provider_api.api_provider_instances_create("plex", "PLEX-P01", {}, request=_admin_req())

    assert recreated["ok"] is True
    assert recreated["uid"] != PROVIDER_INSTANCE_UID
    assert provider_instances.user_profile_for_instance(store, "PLEX", "PLEX-P01") is None


def test_provider_instance_delete_blocks_sync_pair_reference(monkeypatch) -> None:
    store: dict[str, Any] = {
        "jellyfin": {"instances": {"JELLYFIN-P02": {"server": "http://jf"}}},
        "pairs": [
            {
                "id": "alice-sync",
                "enabled": False,
                "source": "CROSSWATCH",
                "source_instance": "CW-P01",
                "target": "JELLYFIN",
                "target_instance": "JELLYFIN-P02",
            }
        ],
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(provider_api, "load_config", fake_load)
    monkeypatch.setattr(provider_api, "save_config", fake_save)
    monkeypatch.setattr(provider_api, "update_config", _fake_update(provider_api.load_config, fake_save))
    monkeypatch.setattr(provider_api, "_invalidate_provider_cache", lambda provider: None)

    res = provider_api.api_provider_instances_delete("jellyfin", "JELLYFIN-P02", request=_admin_req())
    data = _loads_body(res.body)

    assert res.status_code == 409
    assert data["error"] == "provider_in_use"
    assert data["usages"][0]["feature"] == "sync_pair"
    assert "JELLYFIN-P02" in store["jellyfin"]["instances"]


def test_crosswatch_disconnect_removes_connection_and_storage(tmp_path: Path, monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    root = tmp_path / "cw_provider"
    root.mkdir()
    (root / "watchlist.json").write_text("{}", "utf-8")
    store: dict[str, Any] = {"crosswatch": {"root_dir": str(root), "retention_days": 30}}
    monkeypatch.setattr(tracker_storage, "_DEFAULT_TRACKER_ROOT", str(root))

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(auth_api, "load_config", fake_load)
    monkeypatch.setattr(auth_api, "save_config", fake_save)

    app = FastAPI()
    auth_api.register_auth(app)
    data = TestClient(app).post("/api/crosswatch/disconnect").json()

    assert data["ok"] is True
    assert data["storage"]["removed"] is True
    assert "crosswatch" not in store
    assert not root.exists()


def test_crosswatch_connect_creates_connection_config(monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    store: dict[str, Any] = {}

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(auth_api, "load_config", fake_load)
    monkeypatch.setattr(auth_api, "save_config", fake_save)

    app = FastAPI()
    auth_api.register_auth(app)
    data = TestClient(app).post("/api/crosswatch/connect").json()

    assert data == {"ok": True, "instance": "default"}
    assert "root_dir" not in store["crosswatch"]
    assert store["crosswatch"]["connected"] is True
    assert store["crosswatch"]["retention_days"] == 30
    assert store["crosswatch"]["auto_snapshot"] is True
    assert store["crosswatch"]["max_snapshots"] == 14


def test_crosswatch_explicitly_disconnected_config_stays_disconnected() -> None:
    from providers.auth._auth_CROSSWATCH import PROVIDER
    from providers.sync._mod_CROSSWATCH import OPS

    cfg = {"crosswatch": {"root_dir": "/config/.cw_provider", "connected": False}}

    assert PROVIDER.get_status(cfg).connected is False
    assert OPS.is_configured(cfg) is False


def test_crosswatch_config_default_connects_new_install_but_respects_opt_out(tmp_path: Path, monkeypatch) -> None:
    import cw_platform.config_base as config_base

    monkeypatch.setattr(config_base, "CONFIG", tmp_path)
    cfg = config_base.load_config()

    assert cfg["crosswatch"]["connected"] is True

    (tmp_path / "config.json").write_text(json.dumps({"crosswatch": {"root_dir": "/tmp/cw"}}), "utf-8")
    migrated = config_base.load_config()

    assert migrated["crosswatch"]["connected"] is True

    (tmp_path / "config.json").write_text(json.dumps({}), "utf-8")
    removed = config_base.load_config()

    assert removed["crosswatch"]["connected"] is False

    (tmp_path / "config.json").write_text(json.dumps({"crosswatch": {"enabled": False}}), "utf-8")
    disabled = config_base.load_config()

    assert disabled["crosswatch"]["connected"] is False
    assert disabled["crosswatch"]["enabled"] is False


def test_analyzer_treats_crosswatch_as_tracker_provider() -> None:
    import services.analyzer as analyzer

    assert analyzer._is_tracker_to_media_server("CROSSWATCH@CW-P01", ["PLEX"])


def test_profile_labels_are_used_in_analyzer_and_events_modals() -> None:
    analyzer_js = english_source(Path("assets/js/analyzer/index.js").read_text("utf-8"))
    events_js = english_source(Path("assets/js/events/index.js").read_text("utf-8"))
    scrobbler_js = english_source(Path("assets/js/scrobbler.js").read_text("utf-8"))
    dashboard_js = english_source(Path("assets/js/dashboard-widgets.js").read_text("utf-8"))

    assert "/api/provider-instances" in analyzer_js
    assert "row.label" in analyzer_js
    assert "/api/provider-instances" in events_js
    assert "PROFILE_LABELS" in events_js
    assert "row.label" in events_js
    assert "x.profile_label || x.source_label" in scrobbler_js
    assert "x.sink_profile_label" in scrobbler_js
    assert "r.source_label" in scrobbler_js
    assert "r.sink_label" in scrobbler_js
    assert "configuredInstanceLabel(provider, instance)" in dashboard_js
    assert "currentConfig = cfg" in dashboard_js


def test_exporter_options_label_crosswatch_profiles_from_config(tmp_path: Path, monkeypatch) -> None:
    StateStore(tmp_path).save_state(
        {
            "providers": {
                "CROSSWATCH": {
                    "instances": {
                        "CW-P01": {
                            "history": {
                                "baseline": {
                                    "items": {
                                        "tmdb:1": {
                                            "type": "movie",
                                            "title": "Desk Movie",
                                            "ids": {"tmdb": "1"},
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    )
    monkeypatch.setattr(export_service, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(
        export_service,
        "load_config",
        lambda: {"crosswatch": {"instances": {"CW-P01": {"label": "Desk"}}}},
    )

    opts = export_service.api_export_options()

    assert {"id": "CW-P01", "label": "CW-P01 - Desk"} in opts["instances"]["CROSSWATCH"]


def test_editor_import_provider_options_include_instance_labels() -> None:
    editor_api = Path("api/editorAPI.py").read_text("utf-8")
    editor_importers = english_source(Path("assets/js/editor/importers.js").read_text("utf-8"))

    assert "_provider_instance_label" in editor_api
    assert '"instance_label": instance_label' in editor_api
    assert '"display": label if instance == "default" else f"{label} · {instance_label}"' in editor_api
    assert '"instances": [' in editor_api
    assert '"label": _provider_instance_label(cfg, name, inst)' in editor_api
    assert 'typeof x === "object"' in editor_importers
    assert "x.label || x.display_label || id" in editor_importers


def test_non_admin_tabs_are_guarded_in_spa_router() -> None:
    core_js = english_source(Path("assets/helpers/core.js").read_text("utf-8"))
    css = Path("assets/crosswatch.css").read_text("utf-8")

    assert "function canUseRouteTab(tab)" in core_js
    assert "window.CW?.AuthState?.read?.()" in core_js
    assert 'document.documentElement?.dataset?.cwRole === "user"' in core_js
    assert "perms.dashboard !== false" in core_js
    assert "perms.write === true" in core_js
    assert "let tab = allowedRouteTab(name);" in core_js
    assert 'window.addEventListener("cw:overview-profile-changed"' in core_js
    assert ".cw-nav-profile-link" in css
    assert "html[data-cw-role=user][data-cw-perm-write=off] #tab-snapshots" in css
    assert "html[data-cw-role=user][data-cw-perm-dashboard=off] #tab-main:not([data-cw-profile-home])" in css
    assert "html[data-cw-role=user][data-cw-perm-write=off] #ops-card .action-buttons" in css
    assert "html[data-cw-role=user][data-cw-perm-write=off] #cw-quick-add" in css
    assert "#tab-playback" not in css
    assert "#tab-watchlist" not in css
    assert "html[data-cw-role=user][data-cw-perm-write=off] #tab-snapshots" in css


def test_insights_footer_requires_stats_card() -> None:
    js = english_source(Path("assets/js/insights.js").read_text("utf-8"))

    assert 'const stats = $("#stats-card");' in js
    assert 'if (!stats) {' in js
    assert '$("#insights-footer")?.remove();' in js
    assert 'stats.appendChild(foot);' in js
    assert '($("#stats-card") || d.body).appendChild(foot);' not in js


def test_non_admin_shell_omits_admin_only_modules() -> None:
    import ui_frontend

    html = ui_frontend.get_index_html(include_admin=False)

    assert 'data-cw-role="user"' in html
    assert "/assets/js/modals.js" not in html
    assert "/assets/auth/auth_loader.js" not in html
    assert "/assets/js/user-profiles.js" not in html
    assert "/assets/js/app-users.js" not in html
    assert "/assets/js/overview-profile.js" in html
    assert "/assets/js/dashboard-widgets.js" in html
    assert 'id="tab-snapshots"' not in html
    assert 'id="tab-playlists"' not in html
    assert 'id="tab-editor"' not in html
    assert 'id="tab-settings-menu"' not in html
    assert 'id="ops-card"' not in html
    assert 'id="stats-card"' not in html
    assert 'id="dashboard-widgets-card"' not in html
    assert 'id="page-snapshots"' not in html
    assert 'id="page-playlists"' not in html
    assert 'id="page-editor"' not in html
    assert 'id="page-settings"' not in html
    assert "runSync()" not in html
    assert "openAnalyzer()" not in html
    assert "openEvents()" not in html
    assert "openExporter()" not in html
    assert 'id="tab-main"' not in html
    assert 'id="tab-profile" class="tab"' in html
    assert '<a id="tab-main"' not in html
    assert 'id="tab-watchlist"' not in html
    assert 'id="tab-playback"' not in html
    assert 'id="cw-managed-logout"' not in html
    assert 'data-cw-profile-menu-action="logout"' in html
    assert 'id="tab-about-menu"' not in html


def test_non_admin_shell_uses_initial_permissions() -> None:
    import ui_frontend

    watchlist_only = ui_frontend.get_index_html(
        include_admin=False,
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"dashboard": False, "watchlist": True, "playback": False, "write": False}},
    )
    dashboard_only = ui_frontend.get_index_html(
        include_admin=False,
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"dashboard": True, "watchlist": False, "playback": True, "write": False}},
    )
    full_access = ui_frontend.get_index_html(
        include_admin=False,
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"dashboard": True, "watchlist": True, "playback": True, "write": True}},
    )

    assert 'data-cw-perm-dashboard="off"' in watchlist_only
    assert 'data-cw-perm-watchlist="on"' in watchlist_only
    assert 'data-cw-perm-playback="off"' in watchlist_only
    assert 'data-cw-perm-write="off"' in watchlist_only
    assert f'data-cw-profile-id="{ALICE_PROFILE_ID}"' in watchlist_only
    assert 'id="tab-main"' not in watchlist_only
    assert 'id="tab-profile" class="tab"' in watchlist_only
    assert 'id="tab-playback"' not in watchlist_only
    assert 'id="ops-card"' not in watchlist_only
    assert 'id="stats-card"' not in watchlist_only
    assert 'id="dashboard-widgets-card"' not in watchlist_only
    assert 'id="tab-watchlist"' not in watchlist_only
    assert 'id="page-watchlist"' not in watchlist_only

    assert 'data-cw-perm-dashboard="off"' in dashboard_only
    assert 'data-cw-perm-watchlist="off"' in dashboard_only
    assert 'data-cw-perm-playback="on"' in dashboard_only
    assert 'id="tab-main"' not in dashboard_only
    assert 'id="tab-profile" class="tab"' in dashboard_only
    assert 'id="tab-playback"' not in dashboard_only
    assert 'id="tab-watchlist"' not in dashboard_only
    assert 'id="ops-card"' not in dashboard_only
    assert 'id="stats-card"' not in dashboard_only
    assert 'id="dashboard-widgets-card"' not in dashboard_only
    assert 'id="page-watchlist"' not in dashboard_only

    assert 'data-cw-perm-write="on"' in full_access
    assert 'id="ops-card"' in full_access
    assert 'id="tab-snapshots"' in full_access
    assert 'id="tab-playlists"' in full_access
    assert 'id="tab-editor"' in full_access
    assert 'id="cw-managed-logout"' not in full_access
    assert 'data-cw-profile-menu-action="logout"' in full_access
    assert "/assets/js/modals.js" in full_access
    assert 'id="tab-settings-menu"' not in full_access
    assert 'id="tab-about-menu"' not in full_access
    assert 'id="tab-about"' not in full_access
    assert full_access.index('id="tab-main"') < full_access.index('id="tab-snapshots"')
    assert full_access.index('id="tab-snapshots"') < full_access.index('id="tab-playlists"')
    assert full_access.index('id="tab-playlists"') < full_access.index('id="tab-editor"')
    assert full_access.index('id="tab-editor"') < full_access.index('id="cw-nav-profile-menu"')


def test_profile_nav_keeps_read_only_managed_links() -> None:
    import ui_frontend

    html = ui_frontend.get_hub_html(
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "username": "pascal", "permissions": {"dashboard": True, "watchlist": True, "playback": True, "write": False}},
    )

    assert """<button id="tab-profile" class="tab active" type="button" onclick="location.href='/hub'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">bar_chart</span>Hub</button>""" in html
    assert """location.href='/hub#watchlist'">Watchlist</button>""" not in html
    assert """location.href='/hub#playback'">Playback</button>""" not in html
    assert 'href="/hub#watchlist">View all<span' in html
    assert 'href="/hub#playback">View all</a>' in html
    assert 'id="cw-profile-logout"' not in html
    assert 'data-cw-profile-menu-action="logout"' in html
    assert "location.href='/?main=1#main'" not in html
    assert "location.href='/?main=1#snapshots'" not in html


def test_profile_nav_uses_full_user_links_for_write_managed_user() -> None:
    import ui_frontend

    html = ui_frontend.get_hub_html(
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "username": "pascal", "permissions": {"dashboard": True, "watchlist": True, "playback": True, "write": True}},
    )

    assert """<button id="tab-main" class="tab" type="button" onclick="location.href='/?main=1#main'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">sync</span>Sync</button>""" in html
    assert """location.href='/hub#watchlist'">Watchlist</button>""" not in html
    assert """location.href='/hub#playback'">Playback</button>""" not in html
    assert """<button id="tab-snapshots" class="tab" type="button" onclick="location.href='/?main=1#snapshots'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">photo_library</span>Captures</button>""" in html
    assert """<button id="tab-playlists" class="tab" type="button" onclick="location.href='/?main=1#playlists'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">queue_music</span>Playlists</button>""" in html
    assert 'id="tab-tools" class="tab cw-mobile-card"' in html
    assert 'id="cw-tools-menu" role="menu" aria-labelledby="tab-tools" data-href-prefix="/?main=1"' in html
    assert "window.cwToolsMenuSelect('editor')" in html
    assert 'id="tab-maintenance"' not in html
    assert 'id="tab-backups"' not in html
    assert 'href="/hub#watchlist">View all<span' in html
    assert 'href="/hub#playback">View all</a>' in html
    assert 'href="/?main=1#settings">Settings</a>' not in html
    assert 'id="cw-profile-logout"' not in html
    assert 'data-cw-profile-menu-action="logout"' in html


def test_profile_page_redirects_stale_app_hashes_to_the_app_shell() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))

    assert 'window.location?.pathname !== "/profile"' in js
    assert '"playback_progress"' in js
    assert 'window.location.replace(`/?main=1${raw}`)' in js


def test_tools_menu_groups_tool_pages_per_role(monkeypatch) -> None:
    import re

    import ui_frontend

    def tools(html: str) -> list[str]:
        menu = re.search(r'id="cw-tools-menu"[^>]*>(.*?)</div></div>', html)
        assert menu
        return [f"[{group}]" if group else route for route, group in re.findall(r'id="tab-([a-z_]+)" class="cw-menu-item"|data-menu-group="([a-z]+)"', menu.group(1))]

    admin = ui_frontend.get_index_html(include_admin=True, user={"is_admin": True, "username": "admin"})
    managed = ui_frontend.get_index_html(
        include_admin=False,
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "username": "pascal", "permissions": {"dashboard": True, "write": True}},
    )
    read_only = ui_frontend.get_index_html(
        include_admin=False,
        user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "username": "pascal", "permissions": {"dashboard": True, "write": False}},
    )

    assert tools(admin) == ["[monitoring]", "downloads", "events", "logs", "analyzer", "[data]", "editor", "import_export", "[matching]", "fix_match", "title_mappings", "anime_mappings", "[system]", "maintenance", "backups"]
    monkeypatch.setattr(ui_frontend, "_anime_mapping_enabled", lambda: False)
    assert re.search(r'id="tab-anime_mappings"[^>]* hidden ', ui_frontend._tools_menu())
    monkeypatch.setattr(ui_frontend, "_anime_mapping_enabled", lambda: True)
    assert not re.search(r'id="tab-anime_mappings"[^>]* hidden ', ui_frontend._tools_menu())
    monkeypatch.setattr(ui_frontend, "_downloads_connected", lambda: False)
    assert re.search(r'id="tab-downloads"[^>]* hidden ', ui_frontend._tools_menu())
    monkeypatch.setattr(ui_frontend, "_downloads_connected", lambda: True)
    assert not re.search(r'id="tab-downloads"[^>]* hidden ', ui_frontend._tools_menu())
    assert 'id="page-downloads"' in admin
    assert 'id="page-downloads"' not in managed
    assert 'id="page-backups"' in admin
    assert 'id="page-backups"' not in managed
    assert 'onclick="openBackupRestore()"' not in admin
    assert tools(managed) == ["[monitoring]", "events", "logs", "analyzer", "[data]", "editor", "import_export", "[matching]", "fix_match", "title_mappings"]
    assert 'id="tab-tools"' not in read_only
    assert 'id="tab-editor" class="tab"' not in admin
    assert "data-href-prefix" not in admin


def test_profile_page_supports_admin_account() -> None:
    import ui_frontend

    html = ui_frontend.get_hub_html(
        user={"is_admin": True, "username": "admin", "display_name": "Administrator"},
    )

    assert 'data-cw-role="admin"' in html
    assert 'data-cw-profile-id=""' in html
    assert 'id="profile-role" class="cw-profile-role" hidden>Administrator</span>' in html
    assert """<button id="tab-main" class="tab" type="button" onclick="location.href='/#main'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">sync</span>Sync</button>""" in html
    assert """location.href='/hub#watchlist'">Watchlist</button>""" not in html
    assert """location.href='/hub#playback'">Playback</button>""" not in html
    assert """<button id="tab-snapshots" class="tab" type="button" onclick="location.href='/#snapshots'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">photo_library</span>Captures</button>""" in html
    assert """<button id="tab-playlists" class="tab" type="button" onclick="location.href='/#playlists'"><span class="material-symbols-rounded cw-mobile-destination-icon" aria-hidden="true">queue_music</span>Playlists</button>""" in html
    assert 'id="tab-tools" class="tab cw-mobile-card"' in html
    assert 'id="cw-tools-menu" role="menu" aria-labelledby="tab-tools" data-href-prefix="/"' in html
    assert "window.cwToolsMenuSelect('backups')" in html
    assert 'id="tab-settings" class="tab cw-mobile-card"' in html
    assert '<span>Settings</span><span class="tab-caret"' in html
    assert 'id="tab-about" class="tab"' not in html
    assert 'data-cw-account-view="help"' in html
    assert 'data-cw-profile-menu-action="about"' in html
    assert 'id="cw-profile-logout"' not in html
    assert 'onclick="window.cwSettingsMenuLogout()"' not in html
    assert 'data-cw-profile-menu-action="logout"' in html


def test_profile_admin_menu_opens_local_modals_without_main_flash() -> None:
    import subprocess
    import sys
    from html.parser import HTMLParser

    import ui_frontend

    class ScriptCollector(HTMLParser):
        def __init__(self) -> None:
            super().__init__()
            self.in_script = False
            self.scripts: list[str] = []

        def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
            if tag.lower() == "script":
                self.in_script = True
                self.scripts.append("")

        def handle_endtag(self, tag: str) -> None:
            if tag.lower() == "script":
                self.in_script = False

        def handle_data(self, data: str) -> None:
            if self.in_script and self.scripts:
                self.scripts[-1] += data

    html = ui_frontend.get_profile_html(
        user={"is_admin": True, "username": "admin", "display_name": "Administrator"},
    )

    assert "/assets/js/modals/core/styles.css" in html
    assert "/assets/js/modals.js" in html
    assert 'id="cw-help-overlay"' in html
    assert 'window.openHelp = () => window.cwOpenHelp?.();' in html
    assert 'else if (await ensureModals()) window.openAbout?.();' in html
    assert 'window.location.href = "/#" + (paths[pane] || "settings");' in html
    assert "window.__CW_VERSION__" not in html
    assert 'window.location.href = "/?main=1#"' not in html
    assert 'window.location.href = "/?main=1#about"' not in html

    parser = ScriptCollector()
    parser.feed(html)
    menu_script = next(script for script in parser.scripts if "cwToggleSettingsMenu" in script)
    script_path = Path(".pytest_tmp") / "profile-menu-script.js"
    script_path.parent.mkdir(exist_ok=True)
    script_path.write_text(menu_script, encoding="utf-8")
    result = subprocess.run(["node", "--check", str(script_path)], text=True, capture_output=True)
    if result.returncode != 0 and sys.platform.startswith("win"):
        result = subprocess.run(["cmd", "/c", "node", "--check", str(script_path)], text=True, capture_output=True)
    assert result.returncode == 0, result.stderr


def test_main_shell_has_early_hash_route_hint() -> None:
    import ui_frontend

    html = ui_frontend.get_index_html(include_admin=True)
    core_js = english_source(Path("assets/helpers/core.js").read_text("utf-8"))

    assert "data-cw-initial-tab" in html
    assert 'const tabs = new Set(["snapshots", "capture_compare", "playlists", "editor", "analyzer", "events", "logs", "import_export", "interactive_sync", "maintenance", "backups", "downloads", "settings"]);' in html
    assert 'html[data-cw-initial-tab]:not([data-cw-initial-tab="main"]) #ops-card' in html
    assert 'html[data-cw-initial-tab="settings"] #page-settings' in html
    assert 'html[data-cw-initial-tab="backups"] #page-backups' in html
    assert "delete document.documentElement.dataset.cwInitialTab;" in core_js


def test_profile_2fa_setup_uses_spacious_qr_layout() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))
    css = Path("assets/css/profile-page.css").read_text("utf-8")

    assert "cw-profile-qr-code" in js
    assert "cw-profile-qr-copy" in js
    assert "cw-profile-qr-verify" in js
    assert "Scan with your authenticator app</strong><span>Or enter this setup key manually." in js
    assert ".cw-profile-qr{display:grid;grid-template-columns:auto minmax(0,1fr)" in css
    assert ".cw-profile-qr-code{display:grid;place-items:center;width:184px;height:184px" in css
    assert ".cw-profile-qr-copy{display:grid;gap:9px" in css
    assert ".cw-profile-qr-verify{display:grid;grid-template-columns:minmax(120px,1fr) auto" in css


def test_profile_last_watched_uses_provider_branding_icons() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))
    css = Path("assets/css/profile-page.css").read_text("utf-8")

    assert "window.CW?.ProviderMeta?.logoPath?.(provider)" in js
    assert "route.sinks.map(providerIconHtml)" in js
    assert "providerNode.innerHTML = badges;" in js
    assert "cw-profile-provider-badge" in css
    assert "cw-profile-provider-logo" in css
    assert 'const art = watchlistPreviewArt(item) || poster(item, "w780");' in js
    helper = js[js.index("const watchlistPreviewArt ="):js.index("const heroBackdrop =")]
    assert "backdrop_url" not in helper and "background_url" not in helper and "fanart" not in helper
    assert 'return `/art/tmdb/${kind}/${encodeURIComponent(String(id))}?fallback=2&kind=backdrop&av=${document.documentElement.dataset.cwArt || "t"}&size=${encodeURIComponent(size)}&locale=${locale}${watchlistArtEvidence(item)}${window.CW?.ArtChoice?.param?.(kind, id) || ""}`;' in js
    assert 'renderWatchlistFeature($("#profile-watchlist"), watchlistItems, { empty: known && !watchlistItems.length });' in js


def test_profile_show_tmdb_id_reads_nested_ids_show_ids() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))

    # history widget rows nest the show id at ids.show_ids, not at top level
    show = js[js.index("  const showTmdbId = (item) => {"):js.index("  const titleOf =")]
    assert "const idsShowIds = objectOf(ids.show_ids);" in show
    assert "directShowIds.tmdb || idsShowIds.tmdb" in show

    tmdb = js[js.index("  const tmdbId = (item) => {"):js.index("  const showTmdbId =")]
    assert "objectOf(item?.show_ids).tmdb || idsShowIds.tmdb" in tmdb


def test_profile_media_rows_fall_back_to_poster_art() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))

    timeline = js[js.index("function timelineArt(item)"):js.index("function mediaRowPoster(item)")]
    assert 'const cover = poster(item, "w342");' in timeline
    assert 'const art = watchlistPreviewArt(item, "w300") || cover;' in timeline
    assert "backdrop(item)" not in timeline
    rows = js[js.index("function mediaRowPoster(item)"):js.index("const mediaRowLabel =")]
    assert "this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'" in rows
    assert 'const src = watchlistPreviewArt(item, "w300");' in rows


def test_watchlist_widget_hides_stacked_meta_everywhere() -> None:
    helper = english_source(Path("assets/helpers/watchlist-preview.js").read_text("utf-8"))
    shared_css = Path("assets/crosswatch.css").read_text("utf-8")
    css = Path("assets/css/profile-page.css").read_text("utf-8")

    assert '<small class="wl-meta-stacked">${esc(stackedMeta)}</small>' in helper
    assert 'const stackedMeta = [typeLabel, item.year || ""].filter(Boolean).join(" - ");' in helper
    assert '<small class="wl-meta-stacked-updated">${TH("updated {{when}}", {when: timeLabel})}</small>' in helper
    assert "#placeholder-card .poster .cap small.wl-meta-stacked,#placeholder-card .poster .cap small.wl-meta-stacked-updated{display:none !important}" in shared_css
    assert "wl-meta-stacked" not in css


def test_dashboard_layout_tools_are_profile_page_only() -> None:
    shared_css = Path("assets/crosswatch.css").read_text("utf-8")

    assert "body:not(.cw-profile-page) .cw-dashboard-layout-toolbar{display:none}" in shared_css


def test_overview_profile_helper_locks_managed_shell_to_profile() -> None:
    js = english_source(Path("assets/js/overview-profile.js").read_text("utf-8"))

    assert "dataset?.cwProfileId" in js
    assert 'status?.is_admin || authUser?.is_admin' in js
    assert 'activeId = String(state?.profileId || authUser?.profile_id || SHELL_PROFILE_ID || "").trim();' in js
    assert 'else activeId = isAdmin ? storedId() : "";' in js
    assert 'if (!isAdmin) return false;' in js
    assert "if (!menu || !main || !isAdmin) {" in js
    assert "#cw-view-as" not in js
    assert 'isAdmin = Boolean(state.isAdmin) && !SHELL_MANAGED;' in js
    assert 'await window.__cwAuthBootstrapPromise;' in js
    assert 'cw-auth-setup-pending' in js
    assert "overview-profile-select" not in js


def test_quick_add_uses_authenticated_write_gate() -> None:
    js = english_source(Path("assets/js/main.js").read_text("utf-8"))

    assert 'fetch("/api/app-auth/status"' in js
    assert "window.CW?.AuthState?.read?.()" in js
    assert "window.CW?.AuthState?.apply?.(status)" in js
    assert "authWriteAllowed" in js
    assert "auth.permissions.write === true" in js
    assert 'window.addEventListener("cw:auth-state-changed", syncVisibility);' in js
    assert "renderAll();\n  queuePairsRefresh();" in js


def test_setup_wizard_uses_privacy_backdrop() -> None:
    modals = english_source(Path("assets/js/modals.js").read_text("utf-8"))
    host = english_source(Path("assets/js/modals/core/host.js").read_text("utf-8"))
    css = Path("assets/js/modals/core/styles.css").read_text("utf-8")
    flat = Path("assets/themes/flat.css").read_text("utf-8")

    assert "props?.auth_reset_required !== true" in modals
    assert "'cw-welcome-setup-privacy-backdrop'" in modals
    assert "window.openUpgradeWarning = (props = {}) => ModalRegistry.open('upgrade-warning', props);" in modals
    assert "props?.backdropClassName || props?.backdropClass" in host
    assert "this.backdrop.className = 'cx-backdrop';" in host
    assert ".cx-backdrop.cw-welcome-setup-privacy-backdrop" in css
    assert ".cx-backdrop.cw-welcome-setup-privacy-backdrop{background:rgba(2,4,10,.99);}" in css
    assert ".cx-backdrop.cw-welcome-setup-privacy-backdrop:has(#setup-host)" in flat
    assert ".cx-backdrop.cw-welcome-setup-privacy-backdrop:has(#upg-host)" not in flat
    assert "privacy-backdrop:has(#setup-host){background:rgba(2,4,10,0.99)!important;}" in flat


def test_managed_pair_policy_filters_to_profile_instances() -> None:
    from cw_platform.access_policy import filter_pairs_for_user, user_can_access_pair

    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "CROSSWATCH": ["CW-P01"]}},
        },
        "pairs": [
            {"id": "own", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P01", "target": "CROSSWATCH", "target_instance": "CW-P01"},
            {"id": "other", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P02", "target": "CROSSWATCH", "target_instance": "CW-P01"},
            {"id": "unassigned", "source": "PLEX", "source_instance": "PLEX-P01", "target": "CROSSWATCH", "target_instance": "CW-P01"},
        ],
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02"), ("CROSSWATCH", "CW-P01")])
    user = {"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}

    rows = filter_pairs_for_user(cfg, user, list(cfg["pairs"]))

    assert [row["id"] for row in rows] == ["own"]
    assert rows[0]["profile_label"] == "Alice"
    assert user_can_access_pair(cfg, user, cfg["pairs"][0]) is True
    assert user_can_access_pair(cfg, user, cfg["pairs"][1]) is False
    assert user_can_access_pair(cfg, user, cfg["pairs"][2]) is False


def test_managed_pair_endpoints_are_profile_scoped(monkeypatch) -> None:
    import api.syncAPI as sync_api

    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "CROSSWATCH": ["CW-P01"]}},
        },
        "pairs": [
            {"id": "own", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P01", "target": "CROSSWATCH", "target_instance": "CW-P01", "enabled": True},
            {"id": "other", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P02", "target": "CROSSWATCH", "target_instance": "CW-P01", "enabled": True},
        ],
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02"), ("CROSSWATCH", "CW-P01"), ("CROSSWATCH", "CW-P02")])
    request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}))

    monkeypatch.setattr(sync_api, "_env", lambda: (lambda: json.loads(json.dumps(cfg)), lambda next_cfg: cfg.update(next_cfg)))

    listed = _loads_body(sync_api.api_pairs_list(cast(Any, request)).body)
    blocked = sync_api.api_pairs_update(
        "own",
        sync_api.PairPatch(target_instance="CW-P02"),
        cast(Any, request),
    )
    denied_delete = sync_api.api_pairs_delete("other", request=cast(Any, request))

    assert [row["id"] for row in listed] == ["own"]
    assert blocked == {"ok": False, "error": "profile_scope_denied"}
    assert denied_delete == {"ok": False, "error": "profile_scope_denied"}


def test_playlist_managed_pairs_use_playlist_api(monkeypatch) -> None:
    import api.syncAPI as sync_api

    cfg = {
        "pairs": [
            {
                "id": "pair_playlist_abc123",
                "source": "TRAKT",
                "source_instance": "default",
                "target": "PLEX",
                "target_instance": "default",
                "enabled": True,
                "features": {
                    "playlists": {
                        "enable": True,
                        "mappings": ["MAP-01"],
                        "managed_by": "playlists",
                        "mapping_id": "MAP-01",
                    }
                },
            }
        ],
    }
    saves: list[dict[str, Any]] = []
    monkeypatch.setattr(sync_api, "_env", lambda: (lambda: cfg, lambda next_cfg: saves.append(next_cfg)))

    blocked_update = sync_api.api_pairs_update("pair_playlist_abc123", sync_api.PairPatch(enabled=False), request=cast(Any, None))
    blocked_delete = sync_api.api_pairs_delete("pair_playlist_abc123", request=cast(Any, None))

    assert blocked_update == {"ok": False, "error": "playlist_managed_pair"}
    assert blocked_delete == {"ok": False, "error": "playlist_managed_pair"}
    assert cfg["pairs"][0]["enabled"] is True
    assert saves == []


def test_managed_events_are_profile_scoped_to_assigned_pairs() -> None:
    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "MDBLIST": ["MDBLIST-P01"]}},
        },
        "pairs": [
            {"id": "pair_plex_mdblist", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P01", "target": "MDBLIST", "target_instance": "MDBLIST-P01"},
            {"id": "pair_trakt_scrob", "source": "TRAKT", "source_instance": "default", "target": "SCROB", "target_instance": "default"},
        ],
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02"), ("MDBLIST", "MDBLIST-P01"), ("TRAKT", "default"), ("SCROB", "default")])
    request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}))

    assert events_api._event_row_allowed(
        cfg,
        cast(Any, request),
        {"pair_key": "MDBLIST-PLEX", "source_provider": "PLEX", "destination_provider": "MDBLIST"},
        False,
    ) is True
    assert events_api._event_row_allowed(
        cfg,
        cast(Any, request),
        {"event_type": "plan_created", "source_provider": "PLEX", "source_instance": "PLEX-P01", "destination_provider": "MDBLIST", "destination_instance": "MDBLIST-P01"},
        False,
    ) is True
    assert events_api._event_row_allowed(
        cfg,
        cast(Any, request),
        {"event_type": "plan_created", "source_provider": "PLEX", "source_instance": "PLEX-P02", "destination_provider": "MDBLIST", "destination_instance": "MDBLIST-P01"},
        False,
    ) is False
    assert events_api._event_row_allowed(
        cfg,
        cast(Any, request),
        {"pair_key": "SCROB-TRAKT", "source_provider": "TRAKT", "destination_provider": "SCROB"},
        False,
    ) is False


def test_pair_endpoints_persist_profile_assignment(monkeypatch) -> None:
    import api.syncAPI as sync_api

    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "CROSSWATCH": ["CW-P01"]}},
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"], "MDBLIST": ["MDBLIST-P01"]}},
        },
        "pairs": [],
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02"), ("CROSSWATCH", "CW-P01"), ("MDBLIST", "MDBLIST-P01")])
    saved: list[dict[str, Any]] = []

    def save(next_cfg: dict[str, Any]) -> None:
        data = json.loads(json.dumps(next_cfg))
        saved.append(data)
        cfg.clear()
        cfg.update(data)

    monkeypatch.setattr(sync_api, "_env", lambda: (lambda: cfg, save))

    admin_request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": True}))
    managed_request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": BOB_PROFILE_ID, "permissions": {"write": True}}))

    admin_res = sync_api.api_pairs_add(
        sync_api.PairIn(source="PLEX", source_instance="PLEX-P01", target="CROSSWATCH", target_instance="CW-P01", profile_id=ALICE_PROFILE_ID),
        request=cast(Any, admin_request),
    )
    managed_res = sync_api.api_pairs_add(
        sync_api.PairIn(source="PLEX", source_instance="PLEX-P02", target="MDBLIST", target_instance="MDBLIST-P01", profile_id=ALICE_PROFILE_ID),
        request=cast(Any, managed_request),
    )
    listed = _loads_body(sync_api.api_pairs_list(cast(Any, admin_request)).body)

    assert admin_res["ok"] is True
    assert managed_res["ok"] is True
    assert [row["profile_id"] for row in listed] == [ALICE_PROFILE_ID, BOB_PROFILE_ID]
    assert [row["profile_label"] for row in listed] == ["Alice", "Bob"]
    assert saved


def test_managed_request_user_uses_cw_user_state() -> None:
    from cw_platform.access_policy import request_user, user_can_access_instance

    user = {"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}
    request = SimpleNamespace(state=SimpleNamespace(cw_user=user))
    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        }
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])

    assert request_user(request) is user
    assert user_can_access_instance(cfg, user, "PLEX", "PLEX-P01") is True
    assert user_can_access_instance(cfg, user, "PLEX", "PLEX-P02") is False


def test_managed_export_options_are_profile_scoped(tmp_path: Path, monkeypatch) -> None:
    StateStore(tmp_path).save_state(
        {
            "providers": {
                "PLEX": {
                    "watchlist": {"baseline": {"items": {"tmdb:1": {"type": "movie", "title": "Other"}}}},
                    "instances": {
                        "PLEX-P01": {"watchlist": {"baseline": {"items": {"tmdb:2": {"type": "movie", "title": "Alice"}}}}},
                        "PLEX-P02": {"watchlist": {"baseline": {"items": {"tmdb:3": {"type": "movie", "title": "Bob"}}}}},
                    },
                }
            }
        }
    )
    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        },
        "plex": {"instances": {"PLEX-P01": {"label": "Alice"}, "PLEX-P02": {"label": "Bob"}}},
    }
    provider_instances.ensure_provider_instance_uids(cfg)
    request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}))

    monkeypatch.setattr(export_service, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(export_service, "load_config", lambda: cfg)

    opts = export_service.api_export_options(request=cast(Any, request))
    sample = export_service.api_export_sample(
        provider="PLEX",
        provider_instance="all",
        feature="watchlist",
        format="letterboxd",
        media_types="movie",
        request=cast(Any, request),
    )

    assert opts["providers"] == ["PLEX"]
    assert opts["instances"]["PLEX"] == [{"id": "PLEX-P01", "label": "PLEX-P01 - Alice"}]
    assert [row["title"] for row in sample["items"]] == ["Alice"]


def test_managed_import_targets_are_profile_scoped(monkeypatch) -> None:
    import services.importer as importer_service

    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"CROSSWATCH": ["CW-P01"]}},
        },
        "crosswatch": {"connected": True, "instances": {"CW-P01": {"label": "Alice"}, "CW-P02": {"label": "Bob"}}},
    }
    provider_instances.ensure_provider_instance_uids(cfg)
    request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}))

    monkeypatch.setattr(importer_service, "load_config", lambda: cfg)
    monkeypatch.setattr(importer_service, "_target_connected", lambda _cfg, _instance: True)

    opts = importer_service.api_import_options(request=cast(Any, request))

    assert opts["targets"] == [{"id": "CW-P01", "label": "Alice", "connected": True}]


def test_managed_editor_send_targets_are_profile_scoped(monkeypatch) -> None:
    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}},
        }
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02")])
    request = SimpleNamespace(state=SimpleNamespace(cw_user={"is_admin": False, "profile_id": ALICE_PROFILE_ID, "permissions": {"write": True}}))
    targets = [
        {"provider": "PLEX", "instance": "PLEX-P01", "label": "Plex"},
        {"provider": "PLEX", "instance": "PLEX-P02", "label": "Plex"},
    ]

    monkeypatch.setattr(editor_api, "load_config", lambda: cfg)
    monkeypatch.setattr(editor_api, "_editor_send_targets", lambda _cfg, _feature: list(targets))

    data = editor_api.api_editor_send_providers(kind="watchlist", request=cast(Any, request))

    assert data["providers"] == [targets[0]]


def test_playing_card_uses_overview_profile_scope() -> None:
    js = english_source(Path("assets/js/playingcard.js").read_text("utf-8"))

    assert "window.CW?.OverviewProfile?.id" in js
    assert "user_profile=${encodeURIComponent(id)}" in js
    assert "window.CW?.OverviewProfile?.ready" in js
    assert 'window.addEventListener("cw:overview-profile-changed"' in js
    assert "CARD.cacheScope !== scope" in js


def test_playing_card_art_starts_early_and_skips_redundant_image_updates() -> None:
    driver = english_source(Path("assets/js/playingcard.js").read_text("utf-8"))
    renderer = english_source(Path("assets/helpers/playing-card.js").read_text("utf-8"))

    assert "const buildBackdropUrl = (p, meta = null)" in driver
    assert "backdrop: buildBackdropUrl(p, meta)" in driver
    assert "if (currentPosterSrc === next) return;" in renderer
    assert "if (currentBackdropValue === next) return;" in renderer


def test_insights_snapshot_selector_saves_crosswatch_profile_choice(monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    store: dict[str, Any] = {
        "crosswatch": {
            "root_dir": "/config/.cw_provider",
            "instances": {"CW-P01": {"label": "Desk"}},
        }
    }

    def fake_load() -> dict[str, Any]:
        return json.loads(json.dumps(store))

    def fake_save(cfg: dict[str, Any]) -> None:
        store.clear()
        store.update(cfg)

    monkeypatch.setattr(insight_api, "_env", lambda: (None, fake_load, fake_save, lambda *a, **k: None))

    app = FastAPI()
    insight_api.register_insights(app)
    res = TestClient(app).post(
        "/api/crosswatch/select-snapshot",
        params={"feature": "ratings", "snapshot": "20260101T000000Z-ratings.json", "provider_instance": "CW-P01"},
    ).json()

    assert res == {
        "ok": True,
        "feature": "ratings",
        "snapshot": "20260101T000000Z-ratings.json",
        "provider_instance": "CW-P01",
    }
    assert store["crosswatch"]["instances"]["CW-P01"]["restore_ratings"] == "20260101T000000Z-ratings.json"
    assert "restore_ratings" not in store["crosswatch"]


def test_insights_crosswatch_snapshots_include_profiles(tmp_path: Path, monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    root = tmp_path / "cw_provider"
    profile_root = root / "profiles" / "CW-P01"
    (root / "snapshots").mkdir(parents=True)
    (profile_root / "snapshots").mkdir(parents=True)
    (root / "snapshots" / "20260101T000000Z-ratings.json").write_text("{}", "utf-8")
    (profile_root / "snapshots" / "20260202T000000Z-ratings.json").write_text("{}", "utf-8")
    cfg = {
        "crosswatch": {
            "root_dir": str(root),
            "instances": {"CW-P01": {"label": "Desk", "restore_ratings": "20260202T000000Z-ratings.json"}},
        }
    }

    monkeypatch.setattr(insight_api, "_env", lambda: (None, lambda: cfg, lambda _cfg: None, lambda *a, **k: None))

    app = FastAPI()
    insight_api.register_insights(app)
    snapshots = TestClient(app).get("/api/insights?history=0").json()["crosswatch_snapshots"]

    profile_rows = {row["id"]: row for row in snapshots["_profiles"]}
    assert profile_rows["CW-P01"]["label"] == "Desk"
    assert "root_dir" not in profile_rows["CW-P01"]
    assert snapshots["ratings"]["actual"] == "20260101T000000Z-ratings.json"
    assert snapshots["_by_profile"]["CW-P01"]["ratings"]["actual"] == "20260202T000000Z-ratings.json"
    assert snapshots["_by_profile"]["CW-P01"]["ratings"]["provider_instance"] == "CW-P01"


def test_insights_are_profile_scoped(monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    cfg: dict[str, Any] = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "MDBLIST": ["MDBLIST-P01"]}},
        },
        "pairs": [
            {"id": "own", "source": "PLEX", "source_instance": "PLEX-P01", "target": "MDBLIST", "target_instance": "MDBLIST-P01"},
            {"id": "other", "source": "PLEX", "source_instance": "PLEX-P02", "target": "SIMKL", "target_instance": "SIMKL-P01"},
        ],
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02"), ("MDBLIST", "MDBLIST-P01"), ("SIMKL", "SIMKL-P01")])
    state = {
        "providers": {
            "PLEX": {
                "instances": {
                    "PLEX-P01": {"watchlist": {"baseline": {"items": {"a": {"type": "movie", "title": "Alice"}}}}},
                    "PLEX-P02": {"watchlist": {"baseline": {"items": {"b": {"type": "movie", "title": "Bob"}}}}},
                }
            },
            "MDBLIST": {"instances": {"MDBLIST-P01": {"watchlist": {"baseline": {"items": {"a": {"type": "movie", "title": "Alice"}}}}}}},
            "SIMKL": {"instances": {"SIMKL-P01": {"watchlist": {"baseline": {"items": {"b": {"type": "movie", "title": "Bob"}}}}}}},
        },
        "wall": [
            {"key": "a", "type": "movie", "sources_by_provider": {"plex": ["PLEX-P01"], "mdblist": ["MDBLIST-P01"]}},
            {"key": "b", "type": "movie", "sources_by_provider": {"plex": ["PLEX-P02"], "simkl": ["SIMKL-P01"]}},
        ],
    }

    cw = SimpleNamespace(REPORT_DIR=None, CACHE_DIR=None, _load_wall_snapshot=lambda: state["wall"], _append_log=lambda *_args, **_kwargs: None)
    monkeypatch.setattr(insight_api, "_env", lambda: (cw, lambda: cfg, lambda _cfg: None, lambda *a, **k: None))
    monkeypatch.setattr(insight_api, "_load_state_features", lambda _features: state)

    app = FastAPI()
    insight_api.register_insights(app)
    data = TestClient(app).get(f"/api/insights?history=0&user_profile={ALICE_PROFILE_ID}").json()

    assert data["user_profile"] == ALICE_PROFILE_ID
    assert data["watchtime"]["movies"] == 1
    assert data["instances_by_provider"] == {"mdblist": ["MDBLIST-P01"], "plex": ["PLEX-P01"]}
    assert data["features"]["watchlist"]["providers"] == {"mdblist": 1, "plex": 1}
    assert all("simkl" not in block for block in (data["providers_by_feature"].values()))


def test_insights_snapshot_modal_is_crosswatch_profile_aware() -> None:
    insights_js = english_source(Path("assets/js/insights.js").read_text("utf-8"))

    assert "CW_SNAPSHOT_PROFILE_KEY" in insights_js
    assert "_by_profile" in insights_js
    assert "cw-snap-profile-select" in insights_js
    assert "provider_instance=" in insights_js
    assert "user_profile=${encodeURIComponent(overviewProfileId())}" in insights_js
    assert '"/config/.cw_provider/snapshots"' not in insights_js


def test_status_probes_resolve_provider_without_configured_default() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import probesAPI as probes

    cases = [
        ("JELLYFIN", "jellyfin", "JELLYFIN-P01", {"server": "http://jf:8096", "access_token": "t"}),
        ("EMBY", "emby", "EMBY-P01", {"server": "http://emby:8096", "access_token": "t"}),
        ("PLEX", "plex", "PLEX-P01", {"account_token": "t"}),
        ("TRAKT", "trakt", "TRAKT-P01", {"access_token": "t", "client_id": "c"}),
        ("SIMKL", "simkl", "SIMKL-P01", {"access_token": "t", "client_id": "c"}),
        ("MDBLIST", "mdblist", "MDBLIST-P01", {"api_key": "k"}),
        ("TAUTULLI", "tautulli", "TAUTULLI-P01", {"server_url": "http://t:8181", "api_key": "k"}),
        ("TRACEARR", "tracearr", "TRACEARR-P01", {"server_url": "http://t:3000", "api_key": "k"}),
    ]

    for prov, ck, inst, blk in cases:
        cfg = {ck: {"instances": {inst: dict(blk)}}}
        probes.invalidate_provider_caches(ck)

        app = FastAPI()
        probes.register_probes(app, lambda cfg=cfg: cfg)
        block = TestClient(app).get("/api/status?fresh=1").json()["providers"][prov]

        summary = block["instances_summary"]
        assert list(block["instances"]) == [inst], prov
        assert summary["total"] == 1, prov
        assert summary["rep"] == inst, prov
        assert block["rep_instance"] == inst, prov
        assert block["instances"][inst]["probed"] is True, prov


def test_status_probes_keep_partially_configured_named_instances() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import probesAPI as probes

    cfg = {
        "kodi": {"instances": {"KODI-P01": {"server": "http://kodi:8080"}}},
        "tmdb_sync": {"instances": {"TMDB-P01": {"api_key": "k"}}},
    }
    for ck in ("kodi", "tmdb"):
        probes.invalidate_provider_caches(ck)

    app = FastAPI()
    probes.register_probes(app, lambda: cfg)
    providers = TestClient(app).get("/api/status?fresh=1").json()["providers"]

    assert list(providers["KODI"]["instances"]) == ["KODI-P01"]
    assert list(providers["TMDB"]["instances"]) == ["TMDB-P01"]


def test_connection_cards_show_default_and_friendly_profile_names() -> None:
    ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))

    assert "function profileFriendlyName(cfg, provider, id)" in ui
    assert "function authProfileSummary(card, cfg)" in ui
    assert "PROFILE_NAME_LIMIT" in ui
    assert "${names.length} instances" in ui
    assert "const onlyDefault = names.length === 1" in ui
    assert "cw-auth-profile-pill" not in ui
    assert "cw-auth-profile-strip" not in ui
    assert '.filter((id) => String(id || "").trim().toLowerCase() !== "default")' not in ui

    css = Path("assets/css/auth-providers.css").read_text("utf-8")
    assert ".cw-auth-profile-summary{" in css
    assert ".cw-auth-profile-pill" not in css
    assert ".cw-auth-profile-strip" not in css
    assert ".cw-auth-profile-pill" not in Path("assets/themes/flat.css").read_text("utf-8")


def test_connection_cards_name_failed_profiles_and_dot_each_profile() -> None:
    ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))

    assert "function failedProfileIds(" in ui
    assert "function authProfileState(" in ui
    assert 'T("Check connection: {{names}}", { names: `${shown}${overflow}` })' in ui
    from cw_platform import i18n as _i18n

    assert _i18n.t("en", "connections.status.checkNamed", names="Kids") == "Check connection: Kids"
    assert "if (entry.configured === true) return \"ok\";" in ui
    assert "data?.instances && typeof data.instances === \"object\"" in ui
    assert "${okCount} of ${names.length} connected" in ui
    assert 'dot: "warn"' in ui
    assert 'item.state === "ok" ? "Connected" : "Check connection"' in ui

    css = Path("assets/css/auth-providers.css").read_text("utf-8")
    assert ".cw-auth-status-dot.ok" in css
    assert ".cw-auth-status-dot.warn" in css
    assert ".cw-auth-status-dot.fail" in css
    assert 'card.status.failed ? "fail" : ""' in ui
    status_text = css.split(".cw-auth-status-text{", 1)[1].split("}", 1)[0]
    assert "text-overflow:ellipsis" in status_text


def test_connection_delete_guard_ignores_unconfigured_default() -> None:
    ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))
    guard = ui.split("function connectionDeleteBlockedByProfiles(", 1)[1].split("\n  }", 1)[0]

    assert 'if (!ids.includes("default")) return false;' in guard
    assert 'ids.some((id) => id !== "default")' in guard


def test_profile_delete_refreshes_config_cache() -> None:
    shared = english_source(Path("assets/auth/auth.shared.js").read_text("utf-8"))
    handler = shared.split("btnDel.addEventListener(", 1)[1].split("\n      });", 1)[0]

    assert "invalidateConfigCache" in handler
    assert "Config?.load?.(true)" in handler
    assert "auth-changed" in handler


def test_profile_switcher_skips_unconfigured_default() -> None:
    shared = english_source(Path("assets/auth/auth.shared.js").read_text("utf-8"))

    assert 'if (want === "default" && defaultRow.configured === false)' in shared
    assert 'item.id !== "default" && item.configured' in shared


def test_auth_remount_preserves_open_connection_overlay() -> None:
    ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))
    body = ui.split("async function mountAuthProviders(", 1)[1].split("initMountedAuthSections(slot);", 1)[0]

    assert 'const overlay = slot.querySelector(":scope > .cw-auth-overlay");' in body
    assert "overlay?.remove();" in body
    assert body.index("overlay?.remove();") < body.index("slot.innerHTML = authHtml;")
    assert "liveSectionIds" in body
    assert "slot.appendChild(overlay);" in body


def test_connection_overlay_ignores_backdrop_clicks() -> None:
    ui = english_source(Path("assets/helpers/providers-ui.js").read_text("utf-8"))
    handler = ui.split("slot.addEventListener(\"click\",", 1)[1].split("\n    });", 1)[0]

    assert "[data-cw-auth-close]" in handler
    assert "closeAuthProviderOverlay();" in handler
    assert "classList?.contains(\"cw-auth-overlay\")" not in handler


def test_status_probes_ignore_pair_reference_to_unconfigured_default() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import probesAPI as probes

    cfg = {
        "jellyfin": {"instances": {"JELLYFIN-P01": {"server": "http://jf:8096", "access_token": "t"}}},
        "pairs": [{"enabled": True, "source": "JELLYFIN", "target": "TRAKT", "features": {"watchlist": {"enable": True}}}],
        "trakt": {"access_token": "t", "client_id": "c"},
    }
    probes.invalidate_provider_caches("jellyfin")

    app = FastAPI()
    probes.register_probes(app, lambda: cfg)
    block = TestClient(app).get("/api/status?fresh=1").json()["providers"]["JELLYFIN"]

    assert block["rep_instance"] == "JELLYFIN-P01"
    assert block["instances_summary"]["rep"] == "JELLYFIN-P01"
    assert block["instances"]["default"]["configured"] is False
    assert block["instances"]["default"]["used"] is True
    assert block["instances"]["JELLYFIN-P01"]["configured"] is True


def test_status_probes_keep_used_default_when_it_is_configured() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api import probesAPI as probes

    cfg = {
        "jellyfin": {
            "server": "http://main:8096",
            "access_token": "t",
            "instances": {"JELLYFIN-P01": {"server": "http://jf:8096", "access_token": "t"}},
        },
        "pairs": [{"enabled": True, "source": "JELLYFIN", "source_instance": "default", "target": "TRAKT", "features": {"watchlist": {"enable": True}}}],
        "trakt": {"access_token": "t", "client_id": "c"},
    }
    probes.invalidate_provider_caches("jellyfin")

    app = FastAPI()
    probes.register_probes(app, lambda: cfg)
    block = TestClient(app).get("/api/status?fresh=1").json()["providers"]["JELLYFIN"]

    assert block["rep_instance"] == "default"
    assert block["instances"]["default"]["configured"] is True


def test_sync_visibility_skips_redundant_select_rebuilds() -> None:
    core = english_source(Path("assets/helpers/core.js").read_text("utf-8"))
    fn = core.split("function applySyncVisibility()", 1)[1].split("\n  }", 1)[0]

    assert "const wanted = PROVIDER_ORDER.filter((key) => allowed.has(key))\n      .sort((a, b) => providerLabel(a).localeCompare(providerLabel(b)" in fn
    assert "current.every((value, i) => value === wanted[i])" in fn
    assert "card.dataset?.prov || card.dataset?.syncProv" in fn
    assert "if (card.style.display !== display)" in fn
    assert "const named = host.querySelectorAll(\".prov-card\");" in fn


def test_auth_dots_batch_layout_reads_before_writes() -> None:
    status = english_source(Path("assets/js/main-status.js").read_text("utf-8"))
    apply_fn = status.split("function applyAuthDots(cfg)", 1)[1].split("\n  }", 1)[0]
    read_fn = status.split("function readDotTargets()", 1)[1].split("\n  }", 1)[0]

    assert "const targets = readDotTargets();" in apply_fn
    assert "const configured = configuredProviderSet(cfg);" in apply_fn
    assert apply_fn.index("readDotTargets()") < apply_fn.index("writeDot(")
    assert "getComputedStyle(head).display" in read_fn
    assert "head.style" not in read_fn


def test_status_provider_visibility_reuses_configured_set() -> None:
    status = english_source(Path("assets/js/main-status.js").read_text("utf-8"))

    assert "function configuredProviderSet(cfg = getCachedConfig())" in status
    assert "isStatusProviderVisible(key, data, cfg = getCachedConfig(), configured = null)" in status
    assert "isStatusProviderVisible(k, providers[k], cfg, configured)" in status
    assert "typeof set.has === \"function\"" in status


def _profile_scoped_webhook_cfg(assigned: bool = True) -> dict[str, Any]:
    profile_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    instance_uid = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    webhook: dict[str, Any] = {"profiles": {"plex": {"default": {"enabled": True, "sinks": ["trakt"]}}}}
    if assigned:
        webhook["user_profile_assignments"] = {"plex:default:trakt:default": profile_id}
    return {
        "plex": {"server_url": "http://plex:32400", "account_token": "t", "instances": {}},
        "trakt": {"client_id": "c", "client_secret": "s", "access_token": "t", "instances": {}},
        "provider_instance_ids": {instance_uid: {"provider": "PLEX", "instance": "default"}},
        # the profile owns the instance in both cases; only the explicit assignment differs
        "user_profiles": {profile_id: {"label": "Alice", "instance_uids": [instance_uid]}},
        "scrobble": {"webhook": webhook},
    }


def test_watcher_route_rows_expose_user_profile_label() -> None:
    import sys

    sys.path.insert(0, "tests")
    from test_scrobble_account_scope import _cfg

    from api.scrobblerManagementAPI import _normalized_routes

    assigned = _normalized_routes(_cfg(profile=True, whitelist=["dad"]), cast(Any, None))[0]
    assert assigned["user_profile_label"] == "Alice"

    # an admin picking a profile-owned instance must NOT mark the route as that profile
    derived = _normalized_routes(_cfg(profile=True, whitelist=["dad"], assign=False), cast(Any, None))[0]
    assert derived["user_profile_label"] == ""
    assert derived["user_profile_id"] == ""

    plain = _normalized_routes(_cfg(profile=False, whitelist=None), cast(Any, None))[0]
    assert plain["user_profile_label"] == ""
    assert plain["user_profile_id"] == ""


def test_webhook_rows_expose_user_profile_without_touching_instance_label() -> None:
    from api.scrobblerManagementAPI import _webhook_cards

    request = cast(Any, SimpleNamespace(base_url="http://cw:9898/", headers={}))

    row = _webhook_cards(_profile_scoped_webhook_cfg(True), request)[0]
    assert row["user_profile_label"] == "Alice"
    assert row["profile_label"] == "Default"

    # owned instance but no explicit assignment must stay unlabelled
    bare = _webhook_cards(_profile_scoped_webhook_cfg(False), request)[0]
    assert bare["user_profile_label"] == ""
    assert bare["profile_label"] == "Default"


def test_route_and_webhook_cards_render_profile_connector() -> None:
    js = english_source(Path("assets/js/scrobbler.js").read_text("utf-8"))

    assert "function profileConnector(row)" in js
    assert "user_profile_label" in js
    # webhook cards iterate x, watcher routes iterate r
    webhooks = js.split("function renderWebhooks(", 1)[1].split("function renderRoutes(", 1)[0]
    routes = js.split("function renderRoutes(", 1)[1]
    assert "${profileConnector(x)}" in webhooks
    assert "${profileConnector(r)}" in routes
    assert '<div class="sc2-rt-conn"><span class="sc2-rt-conn-line"></span></div>' not in webhooks


def test_route_card_accent_is_purple_only_with_user_profile() -> None:
    css = Path("assets/css/components.css").read_text("utf-8")

    # default and live accents stay green for cards without a user profile
    live = css.split(".sc2-route-card.is-live:not(.sc2-route-add-card)::after{", 1)[1].split("}", 1)[0]
    assert "57d889" in live and "124,92,255" not in live

    # purple is opt-in via the card class, and never overrides the disabled state
    assert ".sc2-route-card.has-user-profile:not(.is-disabled):not(.sc2-route-add-card)::after" in css
    assert ".sc2-route-card.has-user-profile.is-live:not(.is-disabled):not(.sc2-route-add-card)::after" in css

    # the connector still absorbs free space so the sink endpoint stays flush right
    assert ".sc2-rt-conn.has-profile{min-width" not in css
    assert "flex:0 1 150px" not in css

    chip = css.split(".sc2-rt-profile{", 1)[1].split("}", 1)[0]
    assert "max-width:min(100%,150px)" in chip
    name = css.split(".sc2-rt-profile-name{", 1)[1].split("}", 1)[0]
    assert "text-overflow:ellipsis" in name


def test_cards_tag_user_profile_class() -> None:
    js = english_source(Path("assets/js/scrobbler.js").read_text("utf-8"))
    webhooks = js.split("function renderWebhooks(", 1)[1].split("function renderRoutes(", 1)[0]
    routes = js.split("function renderRoutes(", 1)[1]

    assert '${x.user_profile_label ? "has-user-profile" : ""}' in webhooks
    assert '${r.user_profile_label ? "has-user-profile" : ""}' in routes


def test_scrobbler_cards_summarize_media_ignore_filters() -> None:
    js = english_source(Path("assets/js/scrobbler.js").read_text("utf-8"))
    webhooks = js.split("function renderWebhooks(", 1)[1].split("function renderRoutes(", 1)[0]
    routes = js.split("function renderRoutes(", 1)[1]

    assert "ignore_agregarr_trailers" in js
    assert "ignored_path_prefixes" in js
    assert "ignored_filename_patterns" in js
    assert "ignored_editions" in js
    assert "function webhookFilterSummary(row = {})" in js
    assert "${esc(webhookFilterSummary(x))}" in webhooks
    assert "${esc(routeFilterSummary(r.filters, linkedSummary(r.match_users === true, r.user_matches), r.match_users === true))}" in routes


def test_pair_config_profile_display_sits_before_mode_control() -> None:
    js = english_source(Path("assets/js/modals/pair-config/index.js").read_text("utf-8"))
    css = Path("assets/js/modals/pair-config/styles.css").read_text("utf-8")

    assert "cx-user-profile-slot" in js
    assert js.index("cx-user-profile-slot") < js.index("flow-mode-inline")
    assert "slot.appendChild(row)" in js
    assert ".flow-control-row" in css
    assert "cx-user-profile-display" in js
    assert "resetPairUserProfileControl(state)" in js
    assert "selected_user_profile_id" in js
    assert "eligiblePairUserProfiles(state)" in js
    assert "profileCanOwnCurrentPair(profile,state)" in js
    assert ".cx-user-profile-display" in css
    assert "cx-user-profile-label" not in js
    assert ">User profile<" not in js
    assert "id=\"cx-user-profile\"" not in js
    assert "enhanceUserProfile" not in js
    assert "display_label||x.label||x.id" in js
    assert 'title="${escHTML(row.id)}"' in js


def test_pair_config_instance_select_hides_unconfigured_default() -> None:
    js = english_source(Path("assets/js/modals/pair-config/index.js").read_text("utf-8"))
    block = js.split("function renderInstanceSelects(", 1)[1].split("function resetPairUserProfileControl(", 1)[0]

    assert '[["default",{id:"default",label:"Default"}]]' not in block
    assert 'typeof x.configured==="boolean"?x.configured:null' in block
    assert 'const gated=all.some(row=>typeof row.configured==="boolean")' in block
    assert "gated?all.filter(row=>row.configured!==false):all.slice()" in block
    assert 'sel.value=ids.includes(want)?want:(lost?"":(ids[0]||""))' in block
    assert 'sel.value=ids.includes(want)?want:"default"' not in block


def test_pair_config_pins_saved_instance_that_became_unconfigured() -> None:
    js = english_source(Path("assets/js/modals/pair-config/index.js").read_text("utf-8"))
    block = js.split("function renderInstanceSelects(", 1)[1].split("function resetPairUserProfileControl(", 1)[0]

    assert "savedInstances:{src:null,dst:null}" in js
    assert "state.savedInstances={src:{provider:state.src,instance:state.src_instance}" in js
    assert 'String(row.provider||"").toUpperCase()!==String(prov||"").toUpperCase()' in block
    assert "if(!scoped&&pin&&pin===want&&!rows.some(row=>row.id===pin))" in block
    assert 'if(scoped) rows=rows.filter(row=>row.id!=="default"&&row.configured!==false)' in block
    assert 'pin==="default"?[stale,...rows]:[...rows,stale]' in block
    assert 'row.stale?T("{{name}} - not configured",{name:row.label}):row.label' in block
    assert 'rows=[{id:"default",label:"Default",stale:!!state.instancesLoaded}]' in block
    assert "state.instancesLoaded=!!r.ok" in js


def test_provider_instances_report_unconfigured_default_beside_configured_profile(monkeypatch) -> None:
    from api import providerInstancesAPI as provider_api

    cfg = {"plex": {"instances": {"PLEX-P01": {"account_token": "tok"}}}}
    monkeypatch.setattr(provider_api, "load_config", lambda: cfg)

    rows = _loads_body(provider_api.api_provider_instances_all().body)["PLEX"]
    by_id = {row["id"]: row for row in rows}

    assert by_id["default"]["configured"] is False
    assert by_id["PLEX-P01"]["configured"] is True

def test_scrobbler_modals_have_conditional_user_profile_display() -> None:
    route_js = english_source(Path("assets/js/modals/scrobbler-route/index.js").read_text("utf-8"))
    webhook_js = english_source(Path("assets/js/modals/scrobbler-webhook/index.js").read_text("utf-8"))
    css = Path("assets/css/components.css").read_text("utf-8")

    assert "/api/user-profiles" in route_js
    assert "/api/user-profiles" in webhook_js
    assert "id=\"scr-user-profile\"" not in route_js
    assert "id=\"scw-user-profile\"" not in webhook_js
    assert "scrm-profile-display" in route_js
    assert "scrm-profile-display" in webhook_js
    assert "profileCanOwnRoute(profile, draft || {})" in route_js
    assert "profileCanOwnWebhook(profile, selectedWebhook())" in webhook_js
    assert "selectedUserProfileId" in route_js
    assert "selectedUserProfileId" in webhook_js
    assert "applyUserProfile" not in route_js
    assert "applyUserProfile" not in webhook_js
    assert "Manual profiles" not in webhook_js
    assert "Unassigned" not in route_js
    assert "profileOptionLabel(profile)" in route_js
    assert "profileOptionLabel(profile)" in webhook_js
    assert "display_label || profile?.label" in route_js
    assert "display_label || profile?.label" in webhook_js
    assert 'title="${esc(p.instance)}"' in route_js
    assert 'title="${esc(p.instance)}"' in webhook_js
    assert ".scrm-profile-row" in css
    assert ".scrm-profile-display" in css


def test_scrobbler_route_and_webhook_modals_are_not_backdrop_dismissible() -> None:
    host_js = Path("assets/js/modals/core/host.js").read_text("utf-8")
    webhook_js = Path("assets/js/modals/scrobbler-webhook/index.js").read_text("utf-8")
    route_js = Path("assets/js/modals/scrobbler-route/index.js").read_text("utf-8")

    assert not any(event in host_js for event in ("click", "pointerdown", "mousedown"))
    assert "if (this.options.dismissible === false) return;" in host_js
    assert "function setBusy(flag) {\n  saving = flag;\n  window.cxSetModalDismissible?.(!flag);" in webhook_js
    assert "function busy(flag) {\n  saving = flag;\n  window.cxSetModalDismissible?.(!flag);" in route_js


def test_version_stamp_file_beats_stale_env(tmp_path, monkeypatch) -> None:
    from api import versionAPI

    cases = [
        ("v0.11.1", "v0.11.0", "v0.11.1"),
        (None, "v0.11.0", "v0.11.0"),
        ("   ", "v0.11.0", "v0.11.0"),
        ("   ", None, versionAPI.FALLBACK_VERSION),
        ("v0.0.0", "v0.0.0", versionAPI.FALLBACK_VERSION),
        ("0.0.0", "v0.0.0", versionAPI.FALLBACK_VERSION),
    ]
    for index, (stamped, environment, expected) in enumerate(cases):
        stamp = tmp_path / f"VERSION-{index}"
        if stamped is not None:
            stamp.write_text(stamped, encoding="utf-8")
        monkeypatch.setattr(versionAPI, "VERSION_FILE", stamp)
        if environment is None:
            monkeypatch.delenv("APP_VERSION", raising=False)
        else:
            monkeypatch.setenv("APP_VERSION", environment)
        assert versionAPI.resolve_current_version() == expected


def test_dockerfile_stamps_version_into_the_image() -> None:
    dockerfile = Path("Dockerfile").read_text("utf-8")

    assert 'RUN printf \'%s\' "${APP_VERSION}" > /app/VERSION' in dockerfile
    # the stamp must be written in the runtime stage, after the app is copied
    assert dockerfile.index("COPY --from=appsrc") < dockerfile.index("/app/VERSION")
    assert "VERSION" in Path(".gitignore").read_text("utf-8")


def test_filter_pairs_for_profile_scopes_by_assignment_and_instances() -> None:
    from cw_platform.access_policy import filter_pairs_for_profile

    cfg = {
        "user_profiles": {
            ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"], "CROSSWATCH": ["CW-P01"]}},
            BOB_PROFILE_ID: {"label": "Bob", "instances": {"PLEX": ["PLEX-P02"]}},
        },
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01"), ("PLEX", "PLEX-P02"), ("CROSSWATCH", "CW-P01")])
    pairs = [
        {"id": "own", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P01", "target": "CROSSWATCH", "target_instance": "CW-P01"},
        {"id": "wrong_instance", "profile_id": ALICE_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P02", "target": "CROSSWATCH", "target_instance": "CW-P01"},
        {"id": "unassigned", "profile_id": "", "source": "PLEX", "source_instance": "PLEX-P01", "target": "CROSSWATCH", "target_instance": "CW-P01"},
        {"id": "other_profile", "profile_id": BOB_PROFILE_ID, "source": "PLEX", "source_instance": "PLEX-P02", "target": "CROSSWATCH", "target_instance": "CW-P01"},
    ]

    kept = [row.get("id") for row in filter_pairs_for_profile(cfg, ALICE_PROFILE_ID, pairs)]
    assert kept == ["own"]

    assert [row.get("id") for row in filter_pairs_for_profile(cfg, "", pairs)] == ["own", "wrong_instance", "unassigned", "other_profile"]


def test_status_probe_scope_accepts_admin_requested_profile(monkeypatch) -> None:
    import api.probesAPI as probes_api

    cfg = {
        "user_profiles": {ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}}},
    }
    _configured_refs(cfg, [("PLEX", "PLEX-P01")])

    from api.appAuthAPI import effective_user_profile_id

    assert effective_user_profile_id(cfg, None, ALICE_PROFILE_ID) == ALICE_PROFILE_ID
    assert effective_user_profile_id(cfg, None, "") == ""

    src = Path("api/probesAPI.py").read_text("utf-8")
    assert 'def api_status(request: Request, fresh: int = Query(0), user_profile: str = Query(""))' in src
    assert "scope_profile = _status_scope_profile(cfg0, request, user_profile)" in src
    assert "managed_scope = bool(scope_profile) or bool(scoped_user and not scoped_user.get(\"is_admin\"))" in src
    assert "filter_pairs_for_profile(cfg, scope_profile," in src
    assert probes_api is not None


def test_status_frontend_sends_selected_profile() -> None:
    api_js = english_source(Path("assets/helpers/api.js").read_text("utf-8"))
    core_js = english_source(Path("assets/helpers/core.js").read_text("utf-8"))

    assert "qs.push(`user_profile=${encodeURIComponent(profile)}`)" in api_js
    assert '`${KEY.status}:${profile || "all"}`' in api_js
    assert "key === KEY.pairs || key === KEY.status" in api_js
    assert "const statusCacheKey = ()" in core_js
    assert "localStorage.setItem(statusCacheKey()" in core_js
    assert 'window.CW?.Cache?.invalidate?.(["status"])' in core_js


def _view_as_request(user: dict[str, Any], *, header: str = "", query: str = "") -> Any:
    return SimpleNamespace(
        state=SimpleNamespace(cw_user=user),
        headers={"x-cw-view-as": header} if header else {},
        query_params={"user_profile": query} if query else {},
    )


def _view_as_cfg() -> dict[str, Any]:
    cfg = {"user_profiles": {ALICE_PROFILE_ID: {"label": "Alice", "instances": {"PLEX": ["PLEX-P01"]}}}}
    _configured_refs(cfg, [("PLEX", "PLEX-P01")])
    return cfg


def test_request_user_impersonates_profile_for_admin(monkeypatch) -> None:
    from cw_platform import access_policy

    cfg = _view_as_cfg()
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda *a, **k: cfg)
    admin = {"id": "administrator", "username": "admin", "is_admin": True}

    plain = access_policy.request_user(_view_as_request(admin))
    assert plain is admin

    scoped = access_policy.request_user(_view_as_request(admin, header=ALICE_PROFILE_ID))
    assert scoped is not None
    assert scoped["is_admin"] is False
    assert scoped["profile_id"] == ALICE_PROFILE_ID
    assert scoped["view_as"] is True
    assert scoped["permissions"]["write"] is True

    via_query = access_policy.request_user(_view_as_request(admin, query=ALICE_PROFILE_ID))
    assert via_query is not None and via_query["profile_id"] == ALICE_PROFILE_ID

    unknown = access_policy.request_user(_view_as_request(admin, header="0" * 32))
    assert unknown is admin


def test_managed_user_cannot_impersonate_another_profile(monkeypatch) -> None:
    from cw_platform import access_policy

    cfg = _view_as_cfg()
    cfg["user_profiles"][BOB_PROFILE_ID] = {"label": "Bob", "instances": {"PLEX": ["PLEX-P01"]}}
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda *a, **k: cfg)
    managed = {"id": "bob", "is_admin": False, "profile_id": BOB_PROFILE_ID, "permissions": {"write": False}}

    scoped = access_policy.request_user(_view_as_request(managed, header=ALICE_PROFILE_ID))
    assert scoped is not None and scoped is managed
    assert scoped["profile_id"] == BOB_PROFILE_ID


def test_view_as_leaves_audit_identity_untouched(monkeypatch) -> None:
    from cw_platform import access_policy

    cfg = _view_as_cfg()
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda *a, **k: cfg)
    admin = {"id": "administrator", "username": "admin", "is_admin": True}
    request = _view_as_request(admin, header=ALICE_PROFILE_ID)

    access_policy.request_user(request)
    assert request.state.cw_user is admin
    assert request.state.cw_user["is_admin"] is True


def test_view_as_header_transport_is_scoped_to_safe_and_allowlisted_calls() -> None:
    api_js = english_source(Path("assets/helpers/api.js").read_text("utf-8"))
    sync_api = Path("api/syncAPI.py").read_text("utf-8")

    assert 'const VIEW_AS_HEADER = "X-CW-View-As";' in api_js
    assert 'const VIEW_AS_WRITE_PATHS = ["/api/run", "/api/export", "/api/import"];' in api_js
    assert 'const viewAsProfile = () => (isManagedUser() ? "" : String(window.CW?.OverviewProfile?.id || "").trim());' in api_js
    assert 'if (method === "GET" || method === "HEAD") return true;' in api_js
    assert "user = request_user(request)" in sync_api


def test_status_badges_hide_out_of_scope_providers() -> None:
    js = english_source(Path("assets/js/main-status.js").read_text("utf-8"))

    assert "function matchesOverviewProfile(key, data)" in js
    assert "if (!matchesOverviewProfile(key, data)) return false;" in js
    assert 'return instances.some((instance) => profile.matchesEndpoint(key, instance));' in js
    assert 'return profile.matchesEndpoint(key, "default");' in js
    assert 'window.addEventListener("cw:overview-profile-changed", () => {' in js


def test_view_as_query_overrides_ambient_header(monkeypatch) -> None:
    from cw_platform import access_policy

    cfg = _view_as_cfg()
    cfg["user_profiles"][BOB_PROFILE_ID] = {"label": "Bob", "instances": {"PLEX": ["PLEX-P01"]}}
    monkeypatch.setattr("cw_platform.config_base.load_config", lambda *a, **k: cfg)
    admin = {"id": "administrator", "is_admin": True}

    def req(header: str = "", query: str = "") -> Any:
        return SimpleNamespace(
            state=SimpleNamespace(cw_user=admin),
            headers={"x-cw-view-as": header} if header else {},
            query_params={"user_profile": query} if query else {},
        )

    both = access_policy.request_user(req(header=ALICE_PROFILE_ID, query=BOB_PROFILE_ID))
    assert both is not None and both["profile_id"] == BOB_PROFILE_ID

    explicit_all = access_policy.request_user(req(header=ALICE_PROFILE_ID, query="all"))
    assert explicit_all is admin

    header_only = access_policy.request_user(req(header=ALICE_PROFILE_ID))
    assert header_only is not None and header_only["profile_id"] == ALICE_PROFILE_ID


def test_events_modal_has_profile_filter_in_more_filters() -> None:
    js = english_source(Path("assets/js/events/index.js").read_text("utf-8"))

    assert "function withEventScope(u, eventScope)" in js
    assert 'if (!url.pathname.startsWith("/api/events/")) return u;' in js
    assert 'url.searchParams.set("user_profile", eventScope || "all");' in js
    assert "const ddProfile = createDropdown({" in js
    assert "const placeProfileDd = () => {" in js
    assert '<div class="ev-mf-field" data-f="profile"><span class="ev-mf-label">Profile</span><span id="ev-f-profile"></span></div>' in js
    assert 'const host = stats ? tabsRightEl : Q("#ev-f-profile", root);' in js
    assert "renderStatsRange(); placeProfileDd(); loadStats();" in js
    assert 'if (isAdmin && (all || k === "profile")) { eventScope = ""; ddProfile.value = ""; }' in js
    assert 'if (isAdmin && eventScope) chips.push({ k: "profile", label: ddProfile.labelOf(eventScope) });' in js


def test_profile_hero_shows_newest_scrobble_or_history() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))

    assert "function renderHero(scrobbleItems, historyItems)" in js
    assert "const item = newestItem([...(scrobbleItems || []), ...(historyItems || [])]);" in js
    assert "renderHero(scrobble, history);" in js
    assert "const watchedEpoch = (item) =>" in js
    assert "relTime(watchedEpoch(item))" in js
    assert "const providerName = (value) => {" in js
    assert 'return String(value.provider || value.name || value.key || "");' in js
    assert 'const providerOf = (item) => providerName(item?.source) || providerName(item?.provider) || providerName(item?.sources?.[0]) || "";' in js
    assert "const providerRoute = (item) => {" in js
    assert "const providerIconHtml = (provider, options = {}) => {" in js
    assert "for (const row of Array.isArray(item?.targets) ? item.targets : []) push(row);" in js
    assert "for (const row of Array.isArray(item?.sources) ? item.sources : []) push(row);" in js
    assert "const sinkHtml = route.sinks.map(providerIconHtml).filter(Boolean).join(\"\");" in js
    assert "cw-profile-provider-badge--icon" in js
    assert "function bindLastWatchedPreview(node) {" in js
    assert "bindLastWatchedPreview(last);" in js
    assert 'node.dataset.previewBound === "1"' in js

    css = Path("assets/css/profile-page.css").read_text("utf-8")
    assert ".cw-profile-provider-badge--icon{gap:0;width:30px;min-width:30px;padding:0;justify-content:center}" in css


def test_continue_watching_cards_show_provider_icons() -> None:
    js = english_source(Path("assets/js/profile-page.js").read_text("utf-8"))
    css = Path("assets/css/pages.css").read_text("utf-8")

    assert "const progressProviders = (item) => {" in js
    assert "for (const row of Array.isArray(item?.providers) ? item.providers : []) push(row);" in js
    assert 'name.toLowerCase() === "combined"' in js
    assert 'const providerStrip = providerIcons ? `<span class="cw-cw-providers">${providerIcons}</span>` : "";' in js
    assert '<span class="cw-cw-foot">${providerStrip}<span>${esc(pausedLabel(item))}</span></span>' in js
    assert ".cw-cw-providers,.cw-hub-providers{display:flex;flex-wrap:wrap;gap:5px}" in css
