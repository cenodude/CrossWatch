# tests/test_fetcher.py
# CrossWatch - CrossWatch Fetcher storage, matching and sync tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
import json
import threading
import time
from types import SimpleNamespace as NS

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from api import fetcherAPI
from cw_platform.modules_registry import load_sync_ops
from cw_platform.orchestrator import Orchestrator
from cw_platform.orchestrator._interactive import InteractivePlan
from providers.scrobble.fetcher import watch
from providers.sync import _mod_FETCHER
from services import fetcher, fetcher_match as match, fetcher_store as store, tracker_import

NOW = 1_800_000_000
DAY = 86400
SHOWS = {"Dark": {"tmdb": "70523", "year": 2017, "seasons": {1: ["Secrets", "Lies", "Past and Present"], 2: ["Beginnings and Endings", "Dark Matter"]}}}
MOVIES = {"Heat": [("949", 1995)], "Twin": [("1", 2001), ("2", 2015)]}


@pytest.fixture
def app(config_base, tmp_path, monkeypatch):
    clock = NS(now=NOW)
    cfg = {"crosswatch": {"connected": True, "enabled": True, "root_dir": str(tmp_path / "cw"), "rewatch_window_hours": 12, "auto_snapshot": False},
           "tmdb": {"api_key": "k"}, "fetcher": {}, "pairs": [], "scrobble": {}}
    lock = threading.RLock()
    monkeypatch.setattr(fetcher, "_PENDING", {})

    def update(mutator):
        with lock:
            result = mutator(cfg)
        return cfg, result

    for module in (fetcherAPI, match, store):
        monkeypatch.setattr(module, "load_config", lambda: cfg)
    monkeypatch.setattr(fetcher, "update_config", update)
    monkeypatch.setattr(store, "CONFIG_BASE", lambda: config_base)
    monkeypatch.setattr(store, "now", lambda: clock.now)
    monkeypatch.setattr(fetcher.time, "time", lambda: clock.now)
    monkeypatch.setattr(match, "SEARCH_INTERVAL", 0)
    monkeypatch.setattr(match, "kick", lambda: None)
    monkeypatch.setattr(match, "_enrich", lambda cfg, kind, ids: ids)
    searches, layouts = [], []

    def search(cfg, row, query, *, catalog):
        searches.append(query)
        if row["item"]["type"] == "movie":
            found = [dict(title=query, year=year, ids={"tmdb": tmdb}, exact_title=True) for tmdb, year in MOVIES.get(query, [])]
        else:
            found = [dict(title=query, year=show["year"], ids={"tmdb": show["tmdb"]}, exact_title=True) for name, show in SHOWS.items() if name == query]
        return {"results": found}

    def layout(cfg, provider, instance, ids, seasons):
        layouts.append(dict(ids))
        show = next(show for show in SHOWS.values() if show["tmdb"] == ids["tmdb"])
        return {"title": "", "counts": {n: len(eps) for n, eps in show["seasons"].items()},
                "seasons": {n: [dict(episode=i, title=title) for i, title in enumerate(eps, 1)] for n, eps in show["seasons"].items()}}

    monkeypatch.setattr(match, "search_candidates", search)
    monkeypatch.setattr(match.catalog_lookup, "show_layout", layout)
    api = FastAPI()
    api.include_router(fetcherAPI.router)
    client = TestClient(api)
    state = NS(cfg=cfg, clock=clock, searches=searches, layouts=layouts, client=client, api=api, token="")

    def connect(instance="default"):
        start = client.post("/webhook/fetcher/v1/connect/start", json={"name": "Chrome", "version": "0.1.0"}).json()
        assert client.post(f"/api/import/fetcher/connect/{start['id']}", json={"instance": instance}).status_code == 200
        return client.post("/webhook/fetcher/v1/connect/poll", json={"id": start["id"], "secret": start["secret"]}).json()["token"]

    def post(path, body=None, token=None):
        return client.post(f"/webhook/fetcher/v1/{path}", json=body or {}, headers={"x-crosswatch-token": state.token if token is None else token})

    def turn_on(service="netflix", profile="p1"):
        return post("service", {"service": service, "profile": {"id": profile, "name": "Me"}, "accepted": True})

    state.connect, state.post, state.turn_on = connect, post, turn_on
    state.token = connect()
    assert turn_on().status_code == 200
    return state


def episode(video, title, season_label="Season 1", at=NOW - 10 * DAY, show="Dark", title_id="show-1"):
    return dict(id=video, title_id=title_id, kind="episode", title=title, show_title=show, season_label=season_label, started_at=at * 1000)


def film(video, title, at=NOW - 9 * DAY):
    return dict(id=video, title_id=video, kind="movie", title=title, started_at=at * 1000)


def send(app, items, page=0, done=True, mode="full", service="netflix", profile="p1", **extra):
    return app.post("history", dict(service=service, profile={"id": profile}, page=page, done=done, mode=mode, items=items, **extra))


def details(app, *titles, profile="p1"):
    return app.post("details", dict(service="netflix", profile={"id": profile}, titles=list(titles)))


def show_details(*videos, title="Dark", state="ok", seasons=((1, 3), (2, 2)), title_id="show-1"):
    return dict(id=title_id, state=state, title=title, year=2020, videos=list(videos), seasons=[dict(season=s, count=c) for s, c in seasons])


def video(id, season=None, number=None, title="", offset=95, runtime=100, saved=None):
    return dict(id=id, season=season, number=number, title=title, offset=offset, runtime=runtime, saved_at=(saved or 0) * 1000 or None)


def rows(app, status="", instance="default"):
    with store.reading() as conn:
        found = conn.execute("SELECT * FROM rows WHERE instance=? AND (?='' OR status=?) ORDER BY watched_at DESC, id DESC", (instance, status, status)).fetchall()
    return [dict(id=row["id"], status=row["status"], title=(row["show_title"] or row["t_title"]) if row["kind"] == "episode" else row["t_title"] or row["title"],
                 episode_title=row["title"] if row["kind"] == "episode" else "", watched_at=fetcher.iso(row["watched_at"]), progress=row["progress"],
                 live=row["source"] == "live", reason=row["reason"], match=store.match_of(row), mapped=fetcher.item_of(row)) for row in found]


def statuses(app):
    return {row["title"] + (f"/{row['episode_title']}" if row["episode_title"] else ""): row["status"] for row in rows(app)}


def tracker(app):
    view = {**app.cfg, "_cw_readonly": True, "_cw_current_state_only": True, "_cw_history_rewatches": True}
    return load_sync_ops("CROSSWATCH").build_index(view, feature="history")


def pair(*, rewatches=True, mode="one-way"):
    return {"id": "fetcher", "source": "FETCHER", "target": "CROSSWATCH", "mode": mode, "enabled": True,
            "features": {"history": {"enable": True, "add": True, "remove": False, "rewatches": rewatches}}}


def sync(app, chosen=None, interactive=None):
    cfg = deepcopy({**app.cfg, "pairs": [chosen or pair()], "sync": {"dry_run": False, "enable_add": True, "enable_remove": True}, "runtime": {"debug": False}})
    preview = bool(interactive and interactive.preview)
    return Orchestrator(cfg, interactive=interactive).run(dry_run=preview, write_state_json=not preview)


def fill(app):
    at = NOW - 10 * DAY
    assert send(app, [episode("e1", "Geheimnisse", at=at), episode("e2", "Lügen", at=at + 4000), film("m1", "Heat")]).json()["added"] == 3
    details(app, show_details(video("e1", 1, 1, "Secrets", 3000, 3100, at + 3000), video("e2", 1, 2, "Lies", 1000, 3100, at + 5000)),
            dict(id="m1", state="ok", title="Heat", year=1995, videos=[video("m1", offset=10000, runtime=10200, saved=NOW - 9 * DAY + 10000)]))
    match.run_once()


def test_progress_from_before_the_watch_does_not_count(app):
    at = NOW - 10 * DAY
    send(app, [episode("e1", "Secrets", at=at)])
    details(app, show_details(video("e1", 1, 1, "Secrets", 3000, 3100, at - 60)))
    match.run_once()
    row = rows(app)[0]
    assert (row["status"], row["progress"], row["watched_at"]) == ("no_progress", None, fetcher.iso(at))


def unknown(app, *plays, seasons=((1, 3), (2, 2))):
    names = {(1, 1): "Secrets", (1, 2): "Lies", (1, 3): "Past and Present", (2, 1): "Beginnings and Endings", (2, 2): "Dark Matter"}
    base = NOW - 100 * DAY
    send(app, [episode(f"e{season}{number}", names[season, number], at=base + after) for season, number, after in plays])
    details(app, show_details(*[dict(id=f"e{season}{number}", season=season, number=number, title=names[season, number]) for season, number, _ in plays], seasons=seasons))
    match.run_once()
    return {(row["mapped"]["season"], row["mapped"]["episode"]): row["status"] for row in rows(app)}


@pytest.mark.parametrize("plays, first", [
    ([(1, 1, 0), (1, 2, 4000)], "ready"),
    ([(1, 1, 0), (1, 2, 60)], "no_progress"),
    ([(1, 1, 0), (1, 2, 40 * DAY)], "no_progress"),
    ([(1, 1, 0), (1, 3, 4000)], "no_progress"),
    ([(1, 1, 0), (2, 1, 4000)], "no_progress"),
    ([(1, 3, 0), (2, 1, 4000)], "ready"),
])
def test_only_the_next_episode_settles_an_unknown_ending(app, plays, first):
    found = unknown(app, *plays)
    assert [found[season, number] for season, number, _ in plays] == [first, "no_progress"]


@pytest.mark.parametrize("rewatches", [True, False])
def test_an_unknown_ending_is_asked_once_and_sent_when_ticked(app, rewatches):
    from cw_platform.id_map import REVIEW_FIELD

    unknown(app, (1, 1, 0), (1, 3, 4000))
    send(app, [film("m1", "Heat")])
    details(app, dict(id="m1", state="ok", title="Heat", year=1995, videos=[dict(id="m1")]))
    match.run_once()
    chosen = pair(rewatches=rewatches)
    chosen["features"]["history"]["remove"] = True
    assert sync(app, chosen)["added"] == 0
    plan = InteractivePlan()
    sync(app, chosen, interactive=plan)
    found = {row["item"]["title"]: (key, row) for key, row in plan.rows.items()}
    assert set(found) == {"Secrets", "Past and Present", "Heat"}
    assert {(row["result"], row["selectable"], row["reason_label"]) for _, row in found.values()} == {("unresolved", True, "Not sure if you finished it")}
    assert sync(app, chosen, interactive=InteractivePlan(preview=False, selected={found["Heat"][0]}))["added"] == 1
    before = tracker(app)
    assert [item["title"] for item in before.values()] == ["Heat"] and REVIEW_FIELD not in str(before)
    for _ in range(2):
        result = sync(app, chosen)
        assert (result["added"], result["removed"]) == (0, 0) and tracker(app) == before
        again = InteractivePlan()
        sync(app, chosen, interactive=again)
        assert {row["item"]["title"] for row in again.rows.values()} == {"Secrets", "Past and Present"}

    details(app, dict(id="m1", state="ok", title="Heat", year=1995, videos=[dict(id="m1")]))
    assert [row["title"] for row in rows(app, status="ready")] == ["Heat"]
    assert [item["title"] for item in fetcher.build_index("default", events=rewatches).values()] == ["Heat"]


@pytest.mark.parametrize("rewatches", [True, False])
def test_watches_that_were_only_offered_never_remove_what_the_destination_has(app, rewatches):
    chosen = pair(rewatches=rewatches)
    chosen["features"]["history"]["remove"] = True
    unknown(app, (2, 1, 0), (2, 2, 60))
    uncertain(app)
    fetched = fetcher.build_index("default", events=rewatches, review=True)
    held = [{name: value for name, value in item.items() if name != "_cw_review"} for item in fetched.values() if "_cw_review" in item]
    assert {item.get("series_title") or item["title"] for item in held} == {"Dark", "Berserk", "Twin"}
    load_sync_ops("CROSSWATCH").add({**app.cfg, "_cw_history_rewatches": rewatches}, held, feature="history")
    before = {item["title"] for item in tracker(app).values()}
    assert before
    sync(app, chosen, interactive=InteractivePlan(preview=False, selected=set()))
    result = sync(app, chosen)
    assert result["removed"] == 0 and before <= {item["title"] for item in tracker(app).values()}


@pytest.mark.parametrize("rewatches", [True, False])
def test_a_ticked_title_without_a_media_id_is_not_removed_later(app, rewatches):
    chosen = pair(rewatches=rewatches)
    chosen["features"]["history"]["remove"] = True
    uncertain(app)
    plan = InteractivePlan()
    sync(app, chosen, interactive=plan)
    twin = next(key for key, row in plan.rows.items() if row["item"]["title"] == "Twin")
    sync(app, chosen, interactive=InteractivePlan(preview=False, selected={twin}))
    before = {item["title"] for item in tracker(app).values()}
    result = sync(app, chosen)
    assert result["removed"] == 0 and before <= {item["title"] for item in tracker(app).values()}


def test_a_finished_watch_is_never_hidden_by_an_unknown_one(app):
    fill(app)
    send(app, [film("m9", "Heat", NOW - DAY)])
    details(app, dict(id="m9", state="ok", title="Heat", year=1995, videos=[dict(id="m9")]))
    match.run_once()
    heat = [item for item in fetcher.build_index("default", events=False, review=True).values() if item["title"] == "Heat"]
    assert len(heat) == 1 and "_cw_review" not in heat[0]


@pytest.mark.parametrize("progress, status", [(79.9, "unfinished"), (80, "ready")])
def test_watched_starts_at_eighty_percent(app, progress, status):
    at = NOW - 10 * DAY
    send(app, [film("m1", "Heat", at)])
    details(app, dict(id="m1", state="ok", title="Heat", year=1995, videos=[video("m1", offset=progress, runtime=100, saved=at + 90)]))
    match.run_once()
    assert rows(app)[0]["status"] == status


def test_newer_watch_replaces_an_unfinished_one(app):
    fill(app)
    app.clock.now += DAY
    send(app, [episode("e2", "Lies", at=NOW)], mode="recent")
    assert [row["watched_at"] for row in rows(app, status="reading")] == [fetcher.iso(NOW)]
    plan = app.post("plan").json()["services"]["netflix"]
    assert plan["wants"] == {"show-1": ["e2"]}
    details(app, show_details(video("e2", 1, 2, "Lies", 3000, 3100, NOW + 2000)))
    match.run_once()
    assert len(rows(app)) == 3 and statuses(app)["Dark/Lies"] == "ready"


def test_opening_a_finished_title_again_is_not_a_new_watch(app):
    fill(app)
    app.clock.now += DAY
    send(app, [film("m1", "Heat", NOW)], mode="recent")
    details(app, dict(id="m1", state="ok", title="Heat", year=1995, videos=[video("m1", offset=10100, runtime=10200, saved=NOW + 60)]))
    match.run_once()
    assert [row["status"] for row in rows(app) if row["title"] == "Heat"] == ["unfinished", "ready"]


def test_name_decides_when_number_differs_and_unclear_titles_wait(app):
    at = NOW - 10 * DAY
    send(app, [episode("e1", "x", at=at), episode("e2", "x", at=at + 4000), episode("e3", "x", at=at + 8000), film("m2", "Twin"), film("m3", "Nothing")])
    details(app, show_details(video("e1", 1, 1, "Dark Matter", saved=at + 100), video("e2", None, None, "Lies", saved=at + 4100),
                              video("e3", 1, 3, "Completely other name", saved=at + 8100), seasons=((1, 9),)),
            *[dict(id=i, state="ok", title=t, videos=[video(i, saved=NOW - 9 * DAY + 95)]) for i, t in (("m2", "Twin"), ("m3", "Nothing"))])
    match.run_once()
    found = {row["episode_title"] or row["title"]: row for row in rows(app)}
    assert (found["Dark Matter"]["mapped"]["season"], found["Dark Matter"]["mapped"]["episode"]) == (2, 2)
    assert (found["Lies"]["mapped"]["season"], found["Lies"]["mapped"]["episode"]) == (1, 2)
    assert found["Completely other name"]["status"] == "unclear_episode"
    assert (found["Twin"]["status"], found["Twin"]["reason"]) == ("unclear_title", "several_titles")
    assert (found["Nothing"]["status"], found["Nothing"]["reason"]) == ("unclear_title", "no_title")
    assert len(fetcher.build_index("default", events=False)) == 2


def test_generic_names_need_an_existing_number_and_equal_counts_settle_other_names():
    shape = {"counts": {1: 3}, "seasons": {1: [dict(episode=n, title=t) for n, t in ((1, "One day"), (2, "Two days"), (3, "Three days"))]}}
    entry = lambda season, number, title: dict(season=season, number=number, title=title)
    assert match.map_episode(entry(1, 2, "Aflevering 2"), shape)["episode"] == 2
    assert match.map_episode(entry(1, 9, "Episode 9"), shape) is None
    assert match.map_episode(entry(1, 2, "Een heel andere naam"), shape) is None
    assert match.map_episode(entry(1, 2, "Een heel andere naam"), shape, counts={1: 3})["episode"] == 2
    assert match.map_episode(entry(1, 1, "Three days"), shape, counts={1: 3})["episode"] == 3


def live(app, state, position, at=NOW, video_id="e1", **extra):
    app.clock.now = at + position
    body = dict(service="netflix", profile={"id": "p1"}, id=video_id, title_id="show-1", kind="episode", show_title="Dark", title="Secrets", season=1, number=1,
                state=state, position=position, duration=3000, started_at=at * 1000)
    return app.post("live", {**body, **extra})


def test_live_watch_and_its_history_entry_are_one_watch(app):
    live(app, "playing", 10)
    match.run_once()
    assert rows(app)[0]["status"] == "playing"
    live(app, "stopped", 2900)
    assert (rows(app)[0]["status"], rows(app)[0]["watched_at"]) == ("ready", fetcher.iso(NOW + 2900))
    app.clock.now = NOW + 4000
    assert send(app, [episode("e1", "Secrets", at=NOW + 5)]).json()["added"] == 0
    assert len(rows(app)) == 1
    assert send(app, [episode("e1", "Secrets", at=NOW + 5)], mode="recent").json()["added"] == 0


def test_history_entry_that_arrives_during_playback_becomes_the_live_watch(app):
    app.clock.now = NOW + 60
    send(app, [episode("e1", "Secrets", at=NOW)])
    live(app, "playing", 100)
    live(app, "stopped", 2900)
    match.run_once()
    assert [(row["status"], row["live"]) for row in rows(app)] == [("ready", True)]


def test_live_watch_finished_on_another_device_uses_the_history(app):
    live(app, "stopped", 900)
    app.clock.now = NOW + 5000
    send(app, [episode("e1", "Secrets", at=NOW + 1000)])
    details(app, show_details(video("e1", 1, 1, "Secrets", 2900, 3000, NOW + 3000)))
    match.run_once()
    assert [(row["status"], row["watched_at"]) for row in rows(app)] == [("ready", fetcher.iso(NOW + 3000))]


def test_late_stop_keeps_its_own_time_and_is_not_scrobbled(app):
    live(app, "playing", 10)
    match.run_once()
    app.clock.now = NOW + DAY
    body = dict(service="netflix", profile={"id": "p1"}, id="e1", title_id="show-1", kind="episode", show_title="Dark", title="Secrets", season=1, number=1,
                state="stopped", position=2900, duration=3000, started_at=NOW * 1000, at=(NOW + 2900) * 1000)
    assert app.post("live", body).json()["live"] == "ignored"
    assert [(row["status"], row["watched_at"]) for row in rows(app)] == [("ready", fetcher.iso(NOW + 2900))]


def test_playing_only_the_end_again_is_not_a_second_watch(app):
    live(app, "stopped", 2900)
    match.run_once()
    app.clock.now = NOW + DAY + 100
    body = dict(service="netflix", profile={"id": "p1"}, id="e1", title_id="show-1", kind="episode", show_title="Dark", title="Secrets", season=1, number=1,
                state="stopped", position=2990, duration=3000, started_at=(NOW + DAY) * 1000)
    app.post("live", body)
    match.run_once()
    assert "ready" not in [row["status"] for row in rows(app) if row["watched_at"] != fetcher.iso(NOW + 2900)]
    app.clock.now = NOW + 2 * DAY + 2900
    app.post("live", {**body, "started_at": (NOW + 2 * DAY) * 1000})
    match.run_once()
    assert sorted(row["watched_at"] for row in rows(app) if row["status"] == "ready") == [fetcher.iso(NOW + 2900), fetcher.iso(NOW + 2 * DAY + 2900)]


def test_live_title_is_sent_only_when_certain(app):
    sent, cards = [], []
    service = watch.FetcherWatchService(dispatcher=NS(dispatch=lambda event: sent.append(event) or True), cfg_provider=lambda: {})
    service._card = lambda play, progress, state: cards.append((play.title, state))
    app.api.state.watch_groups = {"g": NS(provider="fetcher", provider_instance="default", watcher=service)}
    app.cfg["scrobble"] = {"enabled": True, "sources": {"watcher": True, "watch": True, "webhook": False}, "mode": "watch", "watch": {"routes": []}}
    assert live(app, "playing", 10).json()["live"] == "not_matched"
    match.run_once()
    assert not sent and cards[0] == ("Dark", "playing")
    assert live(app, "playing", 40).json()["live"] == "sent"
    assert live(app, "stopped", 2900).json()["live"] == "sent"
    assert [(event.action, event.season, event.number, event.ids) for event in sent] == [
        ("start", 1, 1, {"tmdb_show": "70523"}), ("stop", 1, 1, {"tmdb_show": "70523"})]
    assert sent[-1].progress > 95 and sent[-1].server_uuid == "fetcher:default"


def watching(steps):
    sent, cards = [], []
    service = watch.FetcherWatchService(dispatcher=NS(dispatch=lambda event: sent.append(event) or True), cfg_provider=lambda: {})
    service._card = lambda play, progress, state: cards.append((round(progress), state))
    known = watch.Playback(session="s", state="playing", kind="episode", video_id="e1", title="Dark", season=1, number=1, ids={"tmdb_show": "70523"}, duration_ms=3_000_000, known=True)
    for at, changes in steps:
        service.ingest(watch.replace(known, **changes), now=at)
    return service, sent, cards


def test_live_uses_the_progress_that_was_worked_out_not_the_position():
    _, sent, _ = watching([(0, dict(progress=40.0, duration_ms=None)), (60, dict(state="stopped", progress=3.0, position_ms=2_990_000))])
    assert [(event.action, event.progress) for event in sent] == [("start", 40.0), ("stop", 3.0)]


def test_live_session_ends_by_itself_and_only_once():
    service, sent, cards = watching([(0, dict(progress=50.0)), (30, dict(progress=51.0)), (60, dict(state="paused", progress=52.0))])
    assert [event.action for event in sent] == ["start", "pause"] and cards == [(51, "playing")]
    service.sweep(now=60 + watch.CARD_SECONDS)
    assert cards[-1] == (52, "paused")
    service.sweep(now=61 + watch.PAUSED_SECONDS)
    assert [(event.action, event.progress) for event in sent][-1] == ("stop", 52.0) and not service._sessions
    assert service.ingest(watch.Playback(session="s", state="stopped", kind="episode", video_id="e1", title="Dark", progress=52.0, known=True)) == (False, "session_ended")
    assert len(sent) == 3


def test_live_playback_that_is_no_longer_certain_is_not_sent_later():
    service, sent, cards = watching([(0, dict(progress=50.0)), (60, dict(progress=60.0, known=False))])
    service.sweep(now=10 ** 6)
    assert [event.action for event in sent] == ["start"] and cards[-1] == (60, "playing") and not service._sessions


@pytest.mark.parametrize("rewatches", [True, False])
def test_a_pair_sends_every_finished_and_certain_watch_once(app, rewatches):
    fill(app)
    assert statuses(app) == {"Dark/Secrets": "ready", "Dark/Lies": "unfinished", "Heat": "ready"}
    chosen = pair(rewatches=rewatches)
    assert sync(app, chosen)["added"] == 2
    assert {(item["type"], item["watched_at"]) for item in tracker(app).values()} == {
        ("episode", fetcher.iso(NOW - 10 * DAY + 3000)), ("movie", fetcher.iso(NOW - 9 * DAY + 10000))}
    assert sync(app, chosen)["added"] == 0
    send(app, [episode("e3", "Past and Present", at=NOW - 2 * DAY)], mode="recent")
    details(app, show_details(video("e3", 1, 3, "Past and Present", saved=NOW - 2 * DAY + 90)))
    match.run_once()
    assert sync(app, chosen)["added"] == 1 and len(tracker(app)) == 3
    assert app.client.post("/api/import/fetcher/service/netflix", json={"enabled": False}).status_code == 200
    assert sync(app, chosen)["added"] == 0 and len(tracker(app)) == 3


@pytest.mark.parametrize("rewatches", [True, False])
def test_a_watch_the_live_route_already_added_is_not_added_again(app, rewatches):
    live(app, "playing", 10)
    match.run_once()
    live(app, "stopped", 2900)
    scrobbled = dict(type="episode", title="Secrets", series_title="Dark", season=1, episode=1, show_ids={"tmdb": "70523"}, watched_at=fetcher.iso(NOW + 2870))
    load_sync_ops("CROSSWATCH").add({**app.cfg, "_cw_history_rewatches": rewatches}, [scrobbled], feature="history")
    sync(app, pair(rewatches=rewatches))
    assert len(tracker(app)) == 1


def test_a_finished_watch_keeps_its_date(app):
    fill(app)
    before = {row["title"] + row["episode_title"]: row["watched_at"] for row in rows(app, status="ready")}
    app.clock.now += DAY
    details(app, show_details(video("e1", 1, 1, "Secrets", 200, 3100, NOW + 500), video("e2", 1, 2, "Lies", 1000, 3100, NOW - 10 * DAY + 5000)))
    match.run_once()
    assert {row["title"] + row["episode_title"]: row["watched_at"] for row in rows(app, status="ready")} == before


def test_a_long_pause_near_the_end_stays_one_watch(app):
    live(app, "playing", 10)
    match.run_once()
    live(app, "paused", 2600)
    app.clock.now = NOW + 2600 + fetcher.LIVE_OPEN_SECONDS + 5
    with store.writing() as conn:
        conn.execute("UPDATE entries SET open_until=0")
    assert sync(app)["added"] == 1
    body = dict(service="netflix", profile={"id": "p1"}, id="e1", title_id="show-1", kind="episode", show_title="Dark", title="Secrets", season=1, number=1,
                state="stopped", position=2950, duration=3000, started_at=NOW * 1000)
    app.clock.now = NOW + 2 * DAY
    app.post("live", body)
    assert sync(app)["added"] == 0 and len(tracker(app)) == 1


def test_interactive_sync_sends_only_what_was_chosen(app):
    fill(app)
    plan = InteractivePlan()
    sync(app, interactive=plan)
    assert tracker(app) == {}
    found = {row["item"].get("series_title") or row["item"]["title"]: key for key, row in plan.rows.items()}
    assert set(found) == {"Heat", "Dark"}
    sync(app, interactive=InteractivePlan(preview=False, selected={found["Heat"]}))
    assert [item["title"] for item in tracker(app).values()] == ["Heat"]


def uncertain(app):
    fill(app)
    send(app, [episode("x1", "Aflevering 1", season_label="Berserk", show="Berserk", title_id="show-7"), film("m2", "Twin", NOW - 5 * DAY)])
    details(app, dict(id="show-7", state="ok", title="Berserk", videos=[video("x1", 1, 1, "Aflevering 1", saved=NOW - 10 * DAY + 95)]),
            dict(id="m2", state="ok", title="Twin", videos=[video("m2", saved=NOW - 5 * DAY + 95)]))
    match.run_once()


def test_uncertain_titles_are_only_offered_in_interactive_sync(app):
    uncertain(app)
    plan = InteractivePlan()
    sync(app, interactive=plan)
    found = {row["item"].get("series_title") or row["item"]["title"]: row for row in plan.rows.values()}
    assert {name: row["result"] for name, row in found.items()} == {"Dark": "add", "Heat": "add", "Berserk": "unresolved", "Twin": "unresolved"}
    assert found["Berserk"]["item"]["title"] == "Berserk · S01E01 · Aflevering 1" and found["Berserk"]["item"]["ids"] == {}
    assert all(row["selectable"] for row in found.values())
    assert sync(app)["added"] == 2 and len(tracker(app)) == 2


@pytest.mark.parametrize("rewatches", [True, False])
def test_a_correction_from_interactive_sync_is_used_by_the_scheduled_sync(app, config_base, monkeypatch, rewatches):
    from api import editorAPI
    from api.interactiveSyncAPI import prepare_mapping

    uncertain(app)
    monkeypatch.setattr(editorAPI, "_STATE_BASE", config_base)
    chosen = pair(rewatches=rewatches)
    chosen["features"]["history"]["remove"] = True
    plan = InteractivePlan()
    sync(app, chosen, interactive=plan)
    row = next(row for row in plan.rows.values() if row["item"].get("series_title") == "Berserk")
    key, item, blocks = prepare_mapping(row, dict(type="episode", title="The Dragon Slayer", series_title="Berserk", season=1, episode=1, ids={}, show_ids={"tmdb": "67676"}))
    record = {("history", "FETCHER", "default"): {key: dict(original_key=row["key"], original={"title": "Berserk"}, saved_at=1, origin="interactive_sync")}}
    editorAPI._save_policy_manual_batch([("history", "FETCHER", {key: item}, blocks, "default")], mappings=record, pair_id=chosen["id"])
    assert sync(app, chosen)["added"] == 3
    fixed = next(entry for entry in tracker(app).values() if entry.get("series_title") == "Berserk")
    assert (fixed["show_ids"], fixed["season"], fixed["episode"], fixed["watched_at"]) == ({"tmdb": "67676"}, 1, 1, fetcher.iso(NOW - 10 * DAY + 95))
    before = tracker(app)
    again = InteractivePlan()
    sync(app, chosen, interactive=again)
    assert {row["item"]["title"]: row["result"] for row in again.rows.values()} == {"Twin": "unresolved"}
    sync(app, chosen, interactive=InteractivePlan(preview=False, selected=set()))
    result = sync(app, chosen)
    assert (result["added"], result["removed"]) == (0, 0) and tracker(app) == before


def test_normal_and_interactive_runs_take_turns_without_removing_anything(app):
    uncertain(app)
    chosen = pair()
    chosen["features"]["history"]["remove"] = True
    assert sync(app, chosen)["added"] == 2
    before = tracker(app)
    for _ in range(2):
        plan = InteractivePlan()
        sync(app, chosen, interactive=plan)
        assert {row["operation"] for row in plan.rows.values()} == {"add"}
        sync(app, chosen, interactive=InteractivePlan(preview=False, selected=set()))
        result = sync(app, chosen)
        assert (result["added"], result["removed"]) == (0, 0) and tracker(app) == before


def test_import_from_provider_offers_the_connection_and_adds_its_history(app):
    fill(app)
    source = next(row for row in tracker_import.sources(app.cfg) if row["id"] == "FETCHER")
    assert (source["label"], source["features"], [row["id"] for row in source["instances"]]) == ("Fetcher", ["history", "progress"], ["default"])
    chosen, _ = tracker_import.prepare(app.cfg, source="FETCHER", source_instance="default", instance="default", features=["history"])
    sync(app, chosen)
    assert len(tracker(app)) == 2


def test_a_file_from_the_first_version_keeps_its_entries(app):
    fill(app)
    with store.writing() as conn:
        conn.execute("ALTER TABLE entries ADD COLUMN saved_key TEXT NOT NULL DEFAULT ''")
        conn.execute("ALTER TABLE entries ADD COLUMN accepted INTEGER NOT NULL DEFAULT 0")
        conn.execute("CREATE TABLE batches (id INTEGER PRIMARY KEY)")
        conn.execute("UPDATE entries SET saved_key='x', accepted=1 WHERE video_id='m1'")
        conn.execute("ALTER TABLE entries ADD COLUMN decision TEXT NOT NULL DEFAULT ''")
        conn.execute("ALTER TABLE entries ADD COLUMN progress_ok INTEGER NOT NULL DEFAULT 0")
        conn.execute("UPDATE titles SET match_state='unclear', match='', reason='no_title' WHERE title='Heat'")
        conn.execute("PRAGMA user_version=1")
    assert statuses(app) == {"Dark/Secrets": "ready", "Dark/Lies": "unfinished", "Heat": "matching"}
    match.run_once()
    assert statuses(app)["Heat"] == "ready"
    assert send(app, [episode("e9", "Truth", at=NOW - DAY)], mode="recent").json()["added"] == 1


def heat(offset, saved, title="Heat", runtime=10000):
    return dict(id="m1", state="ok", title=title, year=1995, videos=[video("m1", offset=offset, runtime=runtime, saved=saved)])


def start_heat(app, offset, at=NOW - DAY):
    send(app, [film("m1", "Heat", at)], mode="recent")
    details(app, heat(offset, at + offset))
    match.run_once()


def positions(app):
    view = {**app.cfg, "_cw_readonly": True, "_cw_current_state_only": True}
    return {item["title"]: item.get("progress_percent") for item in load_sync_ops("CROSSWATCH").build_index(view, feature="progress").values()}


def both(remove=True):
    chosen = pair(rewatches=False)
    chosen["features"]["progress"] = {"enable": True, "add": True, "remove": remove}
    return chosen


def play(app, state="playing", position=4000.0, started=NOW, at=None, video="m1", title="Heat", duration=10000.0):
    return app.post("live", {"service": "netflix", "profile": {"id": "p1"}, "state": state, "position": position, "duration": duration,
                             "at": (at or app.clock.now) * 1000, **film(video, title, started)})


def test_an_unfinished_title_is_progress_and_moves_to_history_when_finished(app):
    start_heat(app, 4000)
    found = list(fetcher.build_progress("default").values())
    assert len(found) == 1 and "watched_at" not in found[0]
    assert {key: found[0][key] for key in ("type", "ids", "progress_ms", "duration_ms", "progress_percent", "progress_at")} == {
        "type": "movie", "ids": {"tmdb": "949"}, "progress_ms": 4_000_000, "duration_ms": 10_000_000, "progress_percent": 40.0, "progress_at": fetcher.iso(NOW - DAY + 4000)}
    sync(app, both())
    assert positions(app) == {"Heat": 40.0} and not tracker(app)
    app.clock.now += DAY
    send(app, [film("m1", "Heat", NOW)], mode="recent")
    sync(app, both())
    assert positions(app) == {"Heat": 40.0}
    details(app, heat(6000, NOW + 2000))
    sync(app, both())
    assert positions(app) == {"Heat": 60.0} and len(rows(app)) == 1
    send(app, [film("m1", "Heat", NOW + 7200)], mode="recent")
    details(app, heat(9500, NOW + 9000))
    sync(app, both())
    assert positions(app) == {} and [item["title"] for item in tracker(app).values()] == ["Heat"]


@pytest.mark.parametrize("elsewhere, expected", [(None, 60.0), (50.0, 50.0)])
def test_a_position_read_late_is_sent_unless_someone_continued_elsewhere(app, elsewhere, expected):
    start_heat(app, 4000)
    sync(app, both())
    view = {**app.cfg, "_cw_history_rewatches": False}
    ops = load_sync_ops("CROSSWATCH")
    held = next(iter(ops.build_index({**view, "_cw_readonly": True, "_cw_current_state_only": True}, feature="progress").values()))
    changed = {} if elsewhere is None else {"progress_percent": elsewhere, "progress_ms": int(elsewhere * 100_000)}
    ops.add(view, [{**held, **changed, "progress_at": fetcher.iso(NOW + 9000)}], feature="progress")
    send(app, [film("m1", "Heat", NOW)], mode="recent")
    details(app, heat(6000, NOW + 6000))
    for _ in range(2):
        sync(app, both())
        assert positions(app) == {"Heat": expected}


def test_progress_and_history_never_hold_the_same_watch(app):
    fill(app)
    done, going = fetcher.build_index("default", events=False), fetcher.build_progress("default")
    assert {item["title"] for item in done.values()} == {"Secrets", "Heat"} and {item["title"] for item in going.values()} == {"Lies"}
    lies = next(iter(going.values()))
    assert (lies["show_ids"], lies["season"], lies["episode"], lies["ids"]) == ({"tmdb": "70523"}, 1, 2, {})


def test_a_title_without_a_position_is_never_progress(app):
    unknown(app, (1, 1, 0), (1, 3, 4000))
    assert {row["status"] for row in rows(app)} == {"no_progress"} and fetcher.build_progress("default") == {}


@pytest.mark.parametrize("days, sent", [(29, True), (31, False)])
def test_only_recent_positions_are_sent_and_they_stay(app, days, sent):
    searches = len(app.searches)
    start_heat(app, 4000, NOW - days * DAY)
    assert bool(fetcher.build_progress("default")) is sent and (len(app.searches) > searches) is sent
    app.clock.now += 60 * DAY
    assert bool(fetcher.build_progress("default")) is sent


def test_opening_a_title_for_a_moment_keeps_its_position(app):
    start_heat(app, 4000)
    app.clock.now += 60
    play(app, position=20.0, started=app.clock.now)
    assert [item["progress_percent"] for item in fetcher.build_progress("default").values()] == [40.0]
    app.clock.now += 30
    play(app, "stopped", position=50.0, started=NOW + 60)
    assert [item["progress_percent"] for item in fetcher.build_progress("default").values()] == [40.0] and len(rows(app)) == 1


def test_a_player_that_starts_at_zero_keeps_the_known_position(app):
    send(app, [film("m1", "Heat", NOW - 1500)], mode="recent")
    details(app, heat(4000, NOW - 100))
    match.run_once()
    app.clock.now += 60
    play(app, position=1.0, started=app.clock.now)
    assert [item["progress_percent"] for item in fetcher.build_progress("default").values()] == [40.0] and len(rows(app)) == 1
    app.clock.now += 60
    play(app, position=4500.0, started=NOW + 60)
    assert [item["progress_percent"] for item in fetcher.build_progress("default").values()] == [45.0]


@pytest.mark.parametrize("percent, raised", [(60, True), (40, False)])
def test_a_moved_position_with_the_same_date_is_not_older(percent, raised):
    from cw_platform.orchestrator._completed_watches import with_late_positions

    row = lambda value, at: {"type": "movie", "ids": {"tmdb": "949"}, "progress_percent": value, "progress_at": fetcher.iso(at)}
    found = with_late_positions({"k": row(percent, NOW)}, {"k": row(40, NOW)}, {"k": row(40.4, NOW + 900)})
    assert found["k"]["progress_at"] == fetcher.iso(NOW + 901 if raised else NOW)


def test_live_playback_moves_the_position_and_never_finishes_the_older_row(app):
    start_heat(app, 4000)
    before = list(fetcher.build_progress("default"))
    app.clock.now += DAY
    started = app.clock.now
    play(app, position=None, started=started)
    details(app, heat(9900, started + 100))
    assert [row["status"] for row in rows(app)] == ["playing", "unfinished"] and list(fetcher.build_progress("default")) == before
    app.clock.now += 1000
    play(app, position=5000.0, started=started)
    assert [item["progress_ms"] for item in fetcher.build_progress("default").values()] == [5_000_000] and len(rows(app)) == 1
    app.clock.now += 5000
    play(app, "stopped", position=9900.0, started=started)
    assert fetcher.build_progress("default") == {} and [row["status"] for row in rows(app)] == ["ready"]


def test_an_older_position_is_not_asked_again_when_a_newer_watch_is_known(app):
    start_heat(app, 4000, NOW - 7200)
    app.clock.now += 2 * 3600
    send(app, [film("m1", "Heat", NOW)], mode="recent")
    assert app.post("plan").json()["services"]["netflix"]["wants"] == {"m1": ["m1"]}
    details(app, heat(4000, NOW - 3600))
    app.clock.now += 11 * 3600
    details(app, heat(4000, NOW - 3600))
    app.clock.now += 2 * 3600
    assert len(rows(app)) == 2
    assert app.post("plan").json()["services"]["netflix"]["wants"] == {}


def test_a_finished_title_opened_again_is_not_progress(app):
    fill(app)
    app.clock.now += DAY
    send(app, [film("m1", "Heat", NOW)], mode="recent")
    details(app, heat(10100, NOW + 60, runtime=10200))
    assert "Heat" not in {item["title"] for item in fetcher.build_progress("default").values()}


def test_a_service_that_only_gives_a_percentage_has_progress(app):
    assert app.turn_on("crunchyroll").status_code == 200
    send(app, [{**film("m1", "Heat", NOW - DAY), "progress": 40}], service="crunchyroll")
    match.run_once()
    sync(app, both())
    assert positions(app) == {"Heat": 40.0}


@pytest.mark.parametrize("percent, status, progress, history", [(70, "ready", 0, 1), (80, "unfinished", 1, 0), (95, "unfinished", 1, 0)])
def test_the_chosen_percentage_decides_without_reading_again(app, percent, status, progress, history):
    start_heat(app, 7500)
    changed = app.client.post("/api/import/fetcher/settings", json={"watched_percent": percent})
    assert changed.json() == {"ok": True, "watched_percent": percent}
    assert app.client.get("/api/import/fetcher/status").json()["watched_percent"] == percent
    match.run_once()
    assert rows(app)[0]["status"] == status
    assert (len(fetcher.build_progress("default")), len(fetcher.build_index("default", events=False))) == (progress, history)


def test_the_percentage_belongs_to_one_connection_and_has_limits(app):
    assert app.client.get("/api/import/fetcher/status").json()["watched_percent"] == 80
    for value in (49, 96, "x", None, True):
        assert app.client.post("/api/import/fetcher/settings", json={"watched_percent": value}).status_code == 400
    assert "watched_percent" not in app.cfg["fetcher"]
    app.cfg["fetcher"]["instances"] = {"FETCHER-P01": {"label": "Other"}}
    assert app.client.post("/api/import/fetcher/settings?instance=FETCHER-P01", json={"watched_percent": 60}).status_code == 200
    with store.reading() as conn:
        assert (store.watched_percent(conn, "default"), store.watched_percent(conn, "FETCHER-P01")) == (80, 60)


def test_a_higher_percentage_keeps_synced_watches(app):
    start_heat(app, 8500)
    sync(app, pair(rewatches=False))
    assert len(tracker(app)) == 1
    app.client.post("/api/import/fetcher/settings", json={"watched_percent": 90})
    result = sync(app, pair(rewatches=False))
    assert result["removed"] == 0 and len(tracker(app)) == 1


def test_a_file_without_positions_gets_them_from_the_known_percentages(app):
    start_heat(app, 4000)
    send(app, [film("m2", "Twin", NOW - 40 * DAY)], mode="recent")
    details(app, dict(id="m2", state="ok", title="Twin", year=2001, videos=[video("m2", offset=50, saved=NOW - 40 * DAY + 50)]))
    with store.writing() as conn:
        conn.execute("UPDATE titles SET match_state='unclear', match='', reason='no_title' WHERE title='Twin'")
        conn.execute("DROP VIEW rows")
        conn.execute("ALTER TABLE entries DROP COLUMN resume")
        conn.execute("ALTER TABLE entries DROP COLUMN duration")
        conn.execute("PRAGMA user_version=3")
    found = list(fetcher.build_progress("default").values())
    assert [(item["title"], item["progress_percent"], "duration_ms" in item) for item in found] == [("Heat", 40.0, False)]
    with store.reading() as conn:
        assert conn.execute("SELECT match_state FROM titles WHERE title='Twin'").fetchone()[0] == "unclear"
        assert conn.execute("PRAGMA user_version").fetchone()[0] == store.SCHEMA


def test_unreadable_file_is_an_error_and_never_an_empty_history(app):
    fill(app)
    sync(app)
    for extra in ("", "-wal", "-shm"):
        (store.path().parent / f"fetcher.sqlite3{extra}").write_bytes(b"not a database, not a database, not a database" * 40)
    assert app.post("plan").status_code == 503
    with pytest.raises(store.StoreUnreadable):
        _mod_FETCHER.OPS.build_index(app.cfg, feature="history")
    assert _mod_FETCHER.OPS.health(app.cfg)["ok"] is False
    sync(app)
    assert len(tracker(app)) == 2


def test_wrong_revoked_and_foreign_tokens(app, monkeypatch):
    assert app.post("plan", token="x" * 43).status_code == 401
    assert app.post("plan", token="").status_code == 401
    assert "token_hash" in json.dumps(app.cfg["fetcher"]) and app.token not in json.dumps(app.cfg)
    app.cfg["crosswatch"]["instances"] = {"CROSSWATCH-P01": {"label": "Other", "connected": True, "enabled": True}}
    app.cfg["fetcher"]["instances"] = {"FETCHER-P01": {"label": "Other"}}
    other = app.connect("FETCHER-P01")
    fill(app)
    assert app.post("plan", token=other).json()["services"] == {}
    assert app.post("history", dict(service="netflix", profile={"id": "p1"}, items=[]), token=other).json()["error"]["code"] == "service_off"
    monkeypatch.setattr(fetcherAPI, "user_can_access_instance", lambda cfg, user, provider, instance: instance != "default")
    assert app.client.get("/api/import/fetcher/status").status_code == 403
    assert app.client.get("/api/import/fetcher/status", params={"instance": "FETCHER-P01"}).json()["counts"]["total"] == 0
    assert app.post("disconnect").json()["removed"] is True
    assert app.post("plan").status_code == 401
    assert app.post("plan", token=other).status_code == 200


def test_connect_request_needs_its_own_secret_expires_and_works_once(app):
    post = lambda path, body: app.client.post(f"/webhook/fetcher/v1/connect/{path}", json=body)
    start = post("start", {"name": "<b>Fox</b>"}).json()
    assert post("poll", {"id": start["id"], "secret": "x"}).status_code == 403
    assert post("poll", {"id": start["id"], "secret": start["secret"]}).json()["state"] == "waiting"
    assert app.client.get(f"/api/import/fetcher/connect/{start['id']}").json()["code"] == start["code"]
    assert app.client.delete(f"/api/import/fetcher/connect/{start['id']}").json() == {"state": "denied"}
    assert post("poll", {"id": start["id"], "secret": start["secret"]}).json() == {"ok": True, "state": "denied"}
    assert post("poll", {"id": start["id"], "secret": start["secret"]}).status_code == 404
    late = post("start", {}).json()
    app.clock.now += fetcher.CONNECT_SECONDS + 1
    assert app.client.post(f"/api/import/fetcher/connect/{late['id']}", json={}).status_code == 404
    codes = [post("start", {}).status_code for _ in range(fetcher.MAX_PENDING + 1)]
    assert codes[-1] == 429 and codes.count(200) == fetcher.MAX_PENDING


def test_other_profile_is_refused_and_a_new_choice_drops_its_open_entries(app):
    assert send(app, [film("m1", "Heat")], profile="p2").json()["error"]["code"] == "profile_changed"
    fill(app)
    app.turn_on(profile="p2")
    assert rows(app) == []
    assert app.post("plan").json()["services"]["netflix"]["history"]["mode"] == "full"


def test_full_read_continues_after_a_restart_and_then_reads_only_new_entries(app):
    send(app, [film(f"m{n}", f"Film {n}", NOW - n * DAY) for n in range(1, 4)], done=False, total=5)
    history = app.post("plan").json()["services"]["netflix"]["history"]
    assert (history["mode"], history["page"]) == ("full", 1)
    send(app, [film(f"m{n}", f"Film {n}", NOW - n * DAY) for n in range(3, 6)], page=1)
    assert len(rows(app)) == 5
    history = app.post("plan").json()["services"]["netflix"]["history"]
    assert (history["mode"], history["page"], history["until"]) == ("recent", 0, (NOW - 8 * DAY) * 1000)


def test_connected_browser_hears_that_a_check_was_asked(app):
    token = app.connect()
    app.turn_on()
    assert app.post("asked", token=token).json()["asked_at"] == 0
    assert app.client.post("/webhook/fetcher/v1/asked", headers={"X-CrossWatch-Fetcher": "wrong"}).status_code == 401
    fetcher.ask_check("default", "netflix")
    assert app.post("asked", token=token).json()["asked_at"] == NOW
    app.post("service", {"service": "netflix", "enabled": False}, token=token)
    assert app.post("asked", token=token).json()["asked_at"] == 0


def test_uploads_are_checked(app):
    assert send(app, [{"id": "x"}]).json()["error"]["code"] == "unreadable_items"
    assert send(app, [film("m", "Heat")] * (fetcher.MAX_ITEMS + 1)).status_code == 413
    assert app.post("service", {"service": "netflix2", "profile": {"id": "1"}, "accepted": True}).status_code == 400
    assert app.post("service", {"service": "adn", "profile": {"id": "1"}}).json()["error"]["code"] == "warning_required"
    assert app.post("report", {"service": "netflix", "problem": "boom"}).status_code == 400
    assert app.post("report", {"service": "netflix", "problem": "refused"}).status_code == 200
    status = app.client.get("/api/import/fetcher/status").json()
    assert next(row for row in status["services"] if row["id"] == "netflix")["problem"] == "refused"
    send(app, [{**film("m1", "He\u0000at\n<img>"), "progress": float(5)}])
    assert rows(app)[0]["title"] == "He at <img>" or rows(app)[0]["title"] == "Heat <img>"


def test_catalog_failure_is_tried_again_and_never_guesses(app, monkeypatch):
    fill_at = NOW - 10 * DAY
    send(app, [episode("e1", "Secrets", at=fill_at)])
    details(app, show_details(video("e1", 1, 1, "Secrets", saved=fill_at + 90)))
    working = match.catalog_lookup.show_layout
    monkeypatch.setattr(match.catalog_lookup, "show_layout", lambda *a, **k: None)
    match.run_once()
    assert rows(app)[0]["status"] == "matching"
    monkeypatch.setattr(match.catalog_lookup, "show_layout", working)
    match.run_once()
    assert rows(app)[0]["status"] == "ready"


def test_window_shows_each_title_once_with_its_artwork(app, monkeypatch):
    fill(app)
    shown = app.post("plan").json()["shown"]
    assert shown["playing"] == []
    assert [(card["title"], card["art"]) for card in shown["recent"]] == [("Heat", f"movie/{MOVIES['Heat'][0][0]}"), ("Dark", f"tv/{SHOWS['Dark']['tmdb']}")]
    monkeypatch.setattr(fetcher, "revision", lambda kind, tmdb: "abc" if kind == "tv" else "")
    live(app, "playing", 10, video_id="e3", title="Truth", number=3)
    match.run_once()
    shown = app.post("plan").json()["shown"]
    assert [(card["title"], card["season"], card["episode"], card["episode_title"]) for card in shown["recent"]] == [("Heat", None, None, ""), ("Dark", 1, 1, "Secrets")]
    assert [(card["id"], card["title"], card["episode"], card["art"]) for card in shown["playing"]] == [("e3", "Dark", 3, f"tv/{SHOWS['Dark']['tmdb']}?ov=abc")]


def test_unmatched_titles_are_shown_without_artwork(app):
    live(app, "playing", 10, show_title="Nobody knows", title_id="show-9")
    card = app.post("plan").json()["shown"]["playing"][0]
    assert (card["title"], card["art"], card["season"]) == ("Nobody knows", "", None)


def test_artwork_needs_a_connected_browser_and_never_shows_the_placeholder(app, monkeypatch, tmp_path):
    from api import metaAPI

    get = lambda path, token=None: app.client.get(f"/webhook/fetcher/v1/art/{path}", headers={"x-crosswatch-token": app.token if token is None else token})
    monkeypatch.setattr(metaAPI, "load_config", lambda: {})
    assert get("tv/70523").status_code == 404
    poster, asked = tmp_path / "poster.jpg", []
    poster.write_bytes(b"picture")
    answer = {"path": str(poster)}

    def art(request, typ, tmdb_id, **options):
        asked.append((typ, tmdb_id, options["kind"], options["size"], options["ov"]))
        return fetcherAPI.FileResponse(answer["path"], media_type="image/jpeg")

    monkeypatch.setattr(metaAPI, "api_tmdb_art", art)
    assert get("tv/70523", token="").status_code == 401
    assert get("tv/70523?ov=abc").content == b"picture"
    assert get("movie/949?view=backdrop").status_code == 200
    assert asked == [("tv", 70523, "poster", "w342", "abc"), ("movie", 949, "backdrop", "w780", None)]
    assert get("person/1").status_code == 422
    placeholder = metaAPI._placeholder_poster()
    answer["path"] = str(placeholder)
    assert get("tv/70523").status_code == 404


def test_fifty_thousand_entries_stay_fast(app):
    with store.writing() as conn:
        for number in range(500):
            store.put_title(conn, "default", "netflix", f"t{number}", "show", f"Show {number}")
        conn.executemany(
            "INSERT INTO entries (instance, service, profile, video_id, title_id, kind, started_at, watched_at, progress, season, number, title, show_title, detail_at, "
            "m_season, m_episode, m_state) VALUES ('default','netflix','p1',?,?,'episode',?,?,100,1,?,'Name',?,1,1,?,'ok')",
            [(f"v{n}", f"t{n % 500}", NOW - n * 600, NOW - n * 600 + 500, n // 500 + 1, f"Show {n % 500}", n // 500 + 1) for n in range(50000)])
        conn.execute("UPDATE titles SET match_state='certain', match='{\"title\":\"x\",\"year\":2000,\"ids\":{\"tmdb\":\"'||(rowid+1)||'\"}}'")
    began = time.perf_counter()
    assert app.client.get("/api/import/fetcher/status").json()["counts"]["ready"] == 50000
    app.post("plan")
    paged = time.perf_counter() - began
    began = time.perf_counter()
    found = fetcher.build_index("default", events=True)
    assert len(found) == 50000
    assert paged < 6 and time.perf_counter() - began < 40
    assert deepcopy(next(iter(found.values())))["type"] == "episode"


def test_check_now_matches_again_and_everything_can_be_forgotten(app):
    send(app, [film("m2", "Twin")])
    details(app, dict(id="m2", state="ok", title="Twin", year=None, videos=[video("m2", saved=NOW - 9 * DAY + 95)]))
    match.run_once()
    row = rows(app)[0]
    assert row["status"] == "unclear_title"
    MOVIES["Twin"].pop()
    try:
        assert app.client.post("/api/import/fetcher/service/netflix", json={"check": True}).status_code == 200
        match.run_once()
    finally:
        MOVIES["Twin"].append(("2", 2015))
    assert rows(app)[0]["status"] == "ready"
    assert app.client.delete("/api/import/fetcher/data").status_code == 200
    assert rows(app) == [] and app.cfg["fetcher"]["services"] == {} and app.cfg["fetcher"]["browsers"]


def test_support_config_leaves_out_browser_tokens() -> None:
    from cw_platform.config_base import redact_config

    clean = redact_config({"fetcher": {"browsers": [{"id": "b1", "name": "Chrome", "token_hash": "secret-hash"}],
                                       "instances": {"P1": {"browsers": [{"id": "b2", "token_hash": "other-hash"}]}}}})
    assert "secret-hash" not in str(clean) and "other-hash" not in str(clean)
    assert clean["fetcher"]["browsers"][0]["name"] == "Chrome"


def catalog(monkeypatch, found, names=None, layouts=None):
    asked = []

    def search(cfg, row, query, *, catalog):
        asked.append(query)
        return {"results": [dict(title=title, year=year, ids={"tmdb": tmdb}, exact_title=match.norm(title) == match.norm(query)) for title, year, tmdb in found.get(query, [])]}

    def layout(cfg, provider, instance, ids, seasons):
        titles = layouts[ids["tmdb"]]
        return {"title": "", "counts": {1: len(titles)}, "seasons": {1: [dict(episode=n, title=title) for n, title in enumerate(titles, 1)]}}

    monkeypatch.setattr(match, "search_candidates", search)
    monkeypatch.setattr(match, "_catalog_names", lambda cfg, kind, tmdb: (names or {}).get(tmdb, []))
    if layouts:
        monkeypatch.setattr(match.catalog_lookup, "show_layout", layout)
    return asked


@pytest.mark.parametrize("title, year, names, chosen", [
    ("De gevleugelde wraak", 2024, {"929204": ["Wallace & Gromit: De gevleugelde wraak"]}, "929204"),
    ("De gevleugelde wraak", 2019, {"929204": ["Wallace & Gromit: De gevleugelde wraak"]}, None),
    ("Wraak", 2024, {"929204": ["Wallace & Gromit: Wraak"]}, None),
    ("De gevleugelde wraak", 2024, {"929204": ["Something else"]}, None),
])
def test_translated_film_titles_are_recognised(app, monkeypatch, title, year, names, chosen):
    catalog(monkeypatch, {title: [("Vengeance Most Fowl", 2024, "929204"), ("Other", 2011, "5")]}, names)
    send(app, [film("m5", title)])
    details(app, dict(id="m5", state="ok", title=title, year=year, videos=[video("m5", saved=NOW - 9 * DAY + 95)]))
    match.run_once()
    row = rows(app)[0]
    assert (row["match"].get("ids"), row["status"]) == (({"tmdb": chosen}, "ready") if chosen else (None, "unclear_title"))


def test_a_season_that_is_its_own_show_is_found_by_its_name(app, monkeypatch):
    label = "The Lyle and Erik Menendez Story"
    asked = catalog(monkeypatch, {f"Monsters: {label}": [(f"Monsters: {label}", 2024, "225634")]}, layouts={"225634": ["Blame It on the Rain", "Spree"]})
    send(app, [episode("e1", "Blame It on the Rain", season_label=label, show="Monsters")])
    details(app, {**show_details(video("e1", 1, 1, "Blame It on the Rain", saved=NOW - 10 * DAY + 95), title="Monsters", seasons=((1, 2),)), "year": 2024})
    match.run_once()
    assert asked == ["Monsters", f"Monsters: {label}"]
    assert rows(app)[0]["mapped"]["show_ids"] == {"tmdb": "225634"}


@pytest.mark.parametrize("second, chosen", [(["Alpha", "Beta"], "2"), (["One", "Two"], None)])
def test_episode_names_settle_shows_with_the_same_title(app, monkeypatch, second, chosen):
    catalog(monkeypatch, {"Island": [("Island", 2003, "1"), ("Island", 2019, "2")]}, layouts={"1": ["Episode 1", "Episode 2"], "2": second})
    title = "Alpha"
    send(app, [episode("e1", title, show="Island")])
    details(app, show_details(video("e1", 1, 1, title, saved=NOW - 10 * DAY + 95), title="Island", seasons=((1, 2),)))
    match.run_once()
    assert ((rows(app)[0]["mapped"] or {}).get("show_ids") or {}).get("tmdb") == chosen


def test_titles_are_matched_once_a_catalog_is_added(app):
    app.cfg["tmdb"] = {}
    fill(app)
    assert {(row["status"], row["reason"]) for row in rows(app) if row["title"] == "Heat"} == {("unclear_title", "no_catalog")}
    app.cfg["tmdb"] = {"api_key": "k"}
    match.run_once()
    assert statuses(app) == {"Dark/Secrets": "ready", "Dark/Lies": "unfinished", "Heat": "ready"}


def test_everything_that_is_sent_has_ids_and_a_time(app):
    uncertain(app)
    for events in (True, False):
        found = fetcher.build_index("default", events=events)
        assert len(found) == 2
        for item in found.values():
            assert item.get("ids") or item.get("show_ids")
            assert item["watched_at"].endswith("Z") and item["type"] in ("movie", "episode")
            assert item["type"] == "movie" or (item["season"], item["episode"]) == (1, 1)
