# tests/test_ignored_editor.py
# CrossWatch - Tests for ignored items in the Editor: list, undo, access, export, import and backups
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from typing import Any

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from cw_platform.ignored_items import WATCH
from cw_platform.local_db import crosswatch_db_path, manual_policy
from cw_platform.local_db import ignored_items as storage
from cw_platform.playlist_exclusions import entry_rule

FEATURES = {name: {"enable": True} for name in ("history", "ratings", "watchlist")}
CFG: dict[str, Any] = {"pairs": [
    {"id": "p1", "source": "SIMKL", "target": "TRAKT", "name": "Main", "enabled": True, "features": FEATURES},
    {"id": "p2", "source": "SIMKL", "target": "MDBLIST", "enabled": True, "features": FEATURES},
]}
EPISODE = {"type": "episode", "title": "Pilot", "series_title": "Breaking Bad", "season": 1, "episode": 1,
           "ids": {"tvdb": "349232"}, "show_ids": {"tmdb": "1396"}, "watched_at": "2026-01-02T03:04:05Z"}
MOVIE = {"type": "movie", "title": "Heat", "year": 1995, "ids": {"tmdb": "949"}}


@pytest.fixture
def client(config_base, monkeypatch):
    from api import editorAPI as api
    from services import ignored_access

    for module in (api, ignored_access):
        monkeypatch.setattr(module, "load_config", lambda: CFG)
    monkeypatch.setattr(api, "_STATE_BASE", config_base)
    app = FastAPI()

    @app.middleware("http")
    async def user(request: Request, call_next):
        role = request.headers.get("x-role", "admin")
        request.state.user = dict(id=role, is_admin=role == "admin", permissions=dict(write=role != "viewer"))
        return await call_next(request)

    app.include_router(api.router)
    with TestClient(app) as test_client:
        yield test_client


def ignore(client, item, *, what="here", pair_id="p1", feature="history", provider="SIMKL", status=200, role="admin"):
    response = client.post("/api/editor/ignored", headers={"x-role": role}, json=dict(
        what=what, items=[dict(provider=provider, pair_id=pair_id, feature=feature, item=item)]))
    assert response.status_code == status, response.text
    return response.json()


def listed(client, **params):
    return client.get("/api/editor/mappings", params=dict(entry_type="block", **params)).json()


def test_the_list_shows_every_kind_with_what_and_where(client, config_base) -> None:
    manual_policy.save_policy(config_base, {"version": 1, "providers": {"SIMKL": {"ratings": {"blocks": ["imdb:tt0000009"]}}}})
    ignore(client, EPISODE, what="show", pair_id="")
    ignore(client, EPISODE)
    storage.add(config_base, [entry_rule({"type": "movie", "tmdb": "603", "title": "The Matrix"})], "b")
    data = listed(client)
    assert data["total"] == 4
    assert [(row.get("kind"), row["feature"], row["scope"], row["scope_label"]) for row in data["items"]] == [
        ("item", "playlists", "shared", ""), (WATCH, "history", "pair", "Main"), ("show", "", "shared", ""), (None, "ratings", "shared", "All pairs")]
    assert {"provider": "SIMKL", "instance": "default"} in data["sources"] and all(row["provider"] != "*" for row in data["sources"])
    assert [row["corrected"]["title"] for row in listed(client, q="breaking")["items"]] == ["Pilot", "Breaking Bad"]
    assert listed(client, pair_id="p1")["total"] == 1 and listed(client, feature="ratings")["total"] == 2
    assert listed(client, feature="playlists")["total"] == 1 and listed(client, provider="SIMKL")["total"] == 3
    pages = [listed(client, offset=offset, limit=1)["items"] for offset in range(5)]
    assert [len(page) for page in pages] == [1, 1, 1, 1, 0] and [page[0] for page in pages[:4]] == data["items"]
    rules = listed(client, rules_only=True)["rules"]
    assert [("ignored_id" in rule, rule.get("key", "")) for rule in rules] == [(True, "")] * 3 + [(False, "imdb:tt0000009")]


def test_undo_from_the_editor(client, config_base) -> None:
    found = ignore(client, MOVIE, what="item")
    assert client.post("/api/editor/ignored/undo", json=dict(batch=found["batch"])).json() == {"ok": True, "undone": 1}
    assert not listed(client)["total"]
    assert ignore(client, MOVIE, what="item")["added"] == 1 and ignore(client, MOVIE, what="item")["added"] == 0


def test_an_editor_save_keeps_the_ignored_items(client, config_base) -> None:
    ignore(client, EPISODE)
    response = client.post("/api/editor", json=dict(kind="history", source="state", provider="SIMKL", items={}, blocks=["imdb:tt0000005"]))
    assert response.status_code == 200, response.text
    assert listed(client)["total"] == 2


def test_access(client, config_base, monkeypatch) -> None:
    from api import editorAPI as api
    from services import ignored_access

    ignore(client, MOVIE, status=403, role="viewer")
    rule = ignore(client, MOVIE, pair_id="")
    storage.add(config_base, [entry_rule({"type": "movie", "tmdb": "603"})], "lists")
    for module in (api, ignored_access):
        monkeypatch.setattr(module, "user_can_access_instance", lambda _cfg, user, _provider, _instance: bool(user["is_admin"]))
    member = {"x-role": "member"}
    assert client.get("/api/editor/mappings", params=dict(entry_type="block"), headers=member).json()["total"] == 0
    for body in (dict(batch=rule["batch"]), dict(batch="lists")):
        assert client.post("/api/editor/ignored/undo", headers=member, json=body).status_code == 403
    ignore(client, MOVIE, status=403, role="member")
    ignore(client, MOVIE, pair_id="unknown", status=404)
    ignore(client, {"type": "movie", "ids": {}}, status=400)


def test_export_and_import_round_trip(client, config_base) -> None:
    ignore(client, EPISODE)
    ignore(client, EPISODE, what="show", pair_id="")
    ignore(client, {**MOVIE, "ids": {}}, what="item")
    storage.add(config_base, [entry_rule({"type": "movie", "tmdb": "603", "title": "The Matrix"})], "b")
    content = client.get("/api/editor/mappings/export").content
    assert json.loads(content)["version"] == 4 and len(json.loads(content)["ignored"]) == 4
    before = [{key: value for key, value in rule.items() if key not in ("id", "batch")} for rule in storage.rows(config_base)]
    storage.remove(config_base, [rule["id"] for rule in storage.rows(config_base)])
    send = lambda data: client.post("/api/editor/mappings/import", files={"file": ("m.json", data, "application/json")})
    assert send(content).json()["imported"] == 4
    assert [{key: value for key, value in rule.items() if key not in ("id", "batch")} for rule in storage.rows(config_base)] == before
    again = send(content).json()
    assert (again["imported"], again["skipped"]) == (0, 4)
    old = dict(format="crosswatch-mappings-blocks", version=3, records=[dict(provider="SIMKL", feature="ratings", key="imdb:tt0000009", entry_type="block")])
    assert send(json.dumps(old).encode()).json()["imported"] == 1
    assert send(json.dumps({**old, "ignored": json.loads(content)["ignored"]}).encode()).status_code == 400


@pytest.mark.parametrize("with_table", [True, False])
def test_restoring_only_the_mappings_from_a_backup(client, config_base, tmp_path, with_table) -> None:
    from _backup_mapping import merge_mappings

    ignore(client, MOVIE, what="item")
    live = crosswatch_db_path(config_base)
    saved, output = tmp_path / "saved.sqlite3", tmp_path / "out.sqlite3"
    with closing(sqlite3.connect(live)) as current, closing(sqlite3.connect(saved)) as copy:
        current.backup(copy)
        if not with_table:
            copy.execute("DROP TABLE ignored_items")
        copy.commit()
    ignore(client, EPISODE)
    merge_mappings(saved, live, output)
    with closing(sqlite3.connect(output)) as result:
        titles = [row[0] for row in result.execute("SELECT title FROM ignored_items ORDER BY id")]
    assert titles == (["Heat"] if with_table else ["Heat", "Pilot"])


def test_deleting_a_pair_forgets_what_was_ignored_only_there(client, config_base) -> None:
    from services.ignored_items import forget_removed_pairs

    ignore(client, MOVIE)
    ignore(client, EPISODE, pair_id="p2")
    ignore(client, EPISODE, what="show", pair_id="")
    forget_removed_pairs(config_base, {"pairs": CFG["pairs"][1:]})
    assert [rule["pair_id"] for rule in storage.rows(config_base)] == ["", "p2"]
