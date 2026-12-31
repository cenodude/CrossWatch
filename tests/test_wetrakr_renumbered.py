# tests/test_wetrakr_renumbered.py
# CrossWatch - WeTrakr history and ratings after a season is renumbered
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from datetime import datetime, timedelta

import pytest

from providers.sync.wetrakr import _common as common
from test_wetrakr_journal import paged
from test_wetrakr_sync import EPISODE, WHEN, Response, env

START = datetime.fromisoformat(WHEN.replace("Z", "+00:00"))


def at(hours):
    return (START + timedelta(hours=hours)).isoformat().replace("+00:00", "Z")


class Remote:
    def __init__(self, env, feature, rewatches):
        self.env, self.feature, self.rewatches = env, feature, rewatches
        env.adapter.config["_cw_history_rewatches"] = rewatches
        self.numbers = {1: 9, 2: 11, 3: 12}
        self.watched = {}
        self.clock = 0
        self.fulls = 0
        self.removed = []
        self.last_removed = WHEN
        self.changes_only = {}
        env.server.hook = self
        for episode in (1, 2, 3):
            self.watch(episode)

    def watch(self, episode):
        self.watched[episode] = at(self.clock + 1)
        self.changed()

    def changed(self):
        self.clock += 1
        stamps = {"all": at(self.clock), "last_tracking_watched_at": at(self.clock), "last_tracking_removed_at": self.last_removed,
                  "last_updated_at": at(self.clock), "last_removed_at": self.last_removed}
        self.env.server.activities = {"all": at(self.clock), "ratings": stamps,
                                      "movies": {**stamps, "all": WHEN, "last_tracking_watched_at": WHEN}, "episodes": stamps}

    def row(self, episode, when, changes=False):
        media = {**EPISODE, "id": 500 + episode, "title": f"Episode {episode}", "ids": {"tmdb": 900 + episode},
                 "season_number": 7, "number": (self.changes_only if changes else {}).get(episode, self.numbers[episode])}
        if self.feature == "ratings":
            return {**media, "interactions": {"user": {"rating": {"rating": 7, "rated_at": when}}}}
        if self.rewatches:
            return {"id": f"play-{episode}", "watched_at": when, "episode": media}
        return {**media, "watched_at": when}

    def __call__(self, method, path, kwargs):
        if method == "POST":
            rows = [row for value in kwargs["json"].values() if isinstance(value, list) for row in value]
            gone = [row["id"] - 500 if "id" in row else int(row["ids"]["tmdb"]) - 900 for row in rows]
            self.removed.extend(gone)
            for episode in gone:
                self.watched.pop(episode, None)
            self.last_removed = at(self.clock + 1)
            self.changed()
            return Response({"removed": {"total": len(gone)}, "notFound": {}})
        if path == "/sync/last_activities":
            return Response(self.env.server.activities)
        params = kwargs.get("params", {})
        since = params.get("from_date")
        if not path.endswith("episodes"):
            return paged([], params)
        self.fulls += since is None
        return paged([self.row(episode, when, since is not None) for episode, when in self.watched.items() if since is None or when >= since], params)

    def read(self):
        return sorted((row["episode"], row["ids"]["tmdb"]) for row in self.env.adapter.build_index(self.feature).values())


MODES = pytest.mark.parametrize("feature,rewatches", [("history", False), ("history", True), ("ratings", False)])


@MODES
def test_a_renumbered_season_is_read_once_in_full_and_then_followed(env, feature, rewatches):
    remote = Remote(env, feature, rewatches)
    assert remote.read() == [(9, "901"), (11, "902"), (12, "903")]
    remote.numbers = {1: 9, 2: 10, 3: 11, 4: 12, 5: 13}
    remote.watch(4)
    remote.fulls = 0
    current = [(9, "901"), (10, "902"), (11, "903"), (12, "904")]
    assert remote.read() == current
    assert remote.fulls == 1
    assert remote.read() == current
    remote.watch(5)
    assert remote.read() == [*current, (13, "905")]
    assert remote.fulls == 1


@MODES
def test_a_number_shared_on_wetrakr_is_not_read_in_full_every_sync(env, feature, rewatches, monkeypatch):
    remote = Remote(env, feature, rewatches)
    remote.read()
    warnings = []
    monkeypatch.setattr(common, "log", lambda *args, **fields: warnings.append((args[3], fields.get("key"))) if args[2] == "warn" else None)
    remote.numbers = {1: 9, 2: 11, 3: 12, 4: 12, 5: 13, 6: 14}
    remote.watch(4)
    remote.fulls = 0
    expected = [(9, "901"), (11, "902"), (12, "903"), *([(12, "904")] if rewatches else [])]
    assert remote.read() == expected
    assert remote.fulls == 1
    for number, tmdb, episode in ((13, "905", 5), (14, "906", 6)):
        remote.watch(episode)
        expected.append((number, tmdb))
        assert remote.read() == expected
        assert remote.read() == expected
    assert remote.fulls == 1
    assert (("duplicate_media_identity", "tmdb:1396#s07e12") in warnings) is not rewatches


@MODES
def test_an_unchanged_numbering_keeps_reading_only_new_rows(env, feature, rewatches):
    remote = Remote(env, feature, rewatches)
    remote.read()
    remote.numbers.update({4: 13})
    remote.fulls = 0
    remote.watch(4)
    assert remote.read() == [(9, "901"), (11, "902"), (12, "903"), (13, "904")]
    remote.watch(4)
    remote.read()
    assert remote.fulls == 0
    saved = json.loads(common.cache_path(env.adapter, feature).read_text())["sections"]["episodes"]
    assert "conflicts" not in saved


@pytest.mark.parametrize("button", ["all", "pair"])
def test_a_sync_reset_drops_the_saved_wetrakr_rows(env, config_base, monkeypatch, button):
    from api import maintenanceAPI

    cfg = {"pairs": [{"id": "p1", "source": "WETRAKR", "target": "CROSSWATCH", "features": {"history": {"enable": True}}}]}
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (config_base / "cache", config_base, config_base / ".cw_state", None))
    monkeypatch.setattr(maintenanceAPI, "_load_config_for_state_prune", lambda _dir: cfg)
    remote = Remote(env, "history", False)
    remote.read()
    remote.numbers = {1: 9, 2: 10, 3: 11}
    assert remote.read() == [(9, "901"), (11, "902"), (12, "903")]
    result = (maintenanceAPI.clear_state_minimal() if button == "all" else
              maintenanceAPI.clear_pair_state_route(pair_id="p1", features=None, clear_retry=True))
    assert result["ok"]
    assert not common.cache_path(env.adapter, "history").exists()
    assert remote.read() == [(9, "901"), (10, "902"), (11, "903")]


@MODES
def test_a_season_that_is_numbered_back_is_followed_again(env, feature, rewatches):
    remote = Remote(env, feature, rewatches)
    remote.read()
    first, second = dict(remote.numbers), {1: 9, 2: 10, 3: 11}
    for numbers in (second, first, second):
        remote.numbers = numbers
        remote.watch(3)
        remote.fulls = 0
        assert remote.read() == [(numbers[episode], str(900 + episode)) for episode in (1, 2, 3)]
        assert remote.fulls == 1


@MODES
def test_different_numbers_in_the_change_list_do_not_cause_endless_full_reads(env, feature, rewatches):
    remote = Remote(env, feature, rewatches)
    remote.read()
    remote.changes_only = {3: 20}
    remote.fulls = 0
    for _ in range(6):
        remote.watch(3)
        remote.read()
    assert remote.fulls == 1


@pytest.mark.parametrize("feature", ["history", "ratings"])
def test_only_the_right_episode_is_removed_when_two_share_a_number(env, feature):
    remote = Remote(env, feature, False)
    remote.numbers = {1: 9, 2: 12, 3: 12}
    kept, other = [{"type": "episode", "title": "Episode", "season": 7, "episode": 12, "ids": {"tmdb": str(900 + episode)},
                    "show_ids": dict(common.media_item({**EPISODE, "season_number": 7, "number": 12}, "episode")["show_ids"]),
                    "watched_at": WHEN, "rating": 7} for episode in (2, 3)]
    result = env.adapter.remove(feature, [other])
    assert not result["ok"] and result["unresolved"][0]["reason"] == "ambiguous_media_identity"
    assert not remote.removed and set(remote.watched) == {1, 2, 3}
    without_id = {**kept, "ids": {}}
    assert not env.adapter.remove(feature, [without_id])["ok"] and not remote.removed
    result = env.adapter.remove(feature, [kept])
    assert result["ok"] and not result["unresolved"]
    assert remote.removed == [2] and set(remote.watched) == {1, 3}
