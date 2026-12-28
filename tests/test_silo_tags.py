# tests/test_silo_tags.py
# CrossWatch - Silo tags as a write-only playlist destination
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import re
from typing import Any

import pytest

from cw_platform import interactive_reads
from cw_platform import playlists_runner as runner
from cw_platform import run_control
from cw_platform.playlists import PlaylistPermissionError, PlaylistUnsupportedError
from providers.sync._mod_SILO import OPS
from providers.sync.silo import _common, _playlists
from services import playlists as service
from test_playlists_runner import FakeOps, _mapping, _movie
from test_silo_playlists import ADMIN_CFG, CFG, ResponseStub, _page

DETAIL = re.compile(r"^/catalog/items/(.+)$")


class TagServer:
    def __init__(self, titles: int = 6) -> None:
        self.tags: dict[str, set[str]] = {f"movie-tmdb-{n}": set() for n in range(1, titles + 1)}
        self.listed = list(self.tags)
        self.calls: list[tuple[str, str]] = []
        self.batches: list[list[str]] = []
        self.before: Any = None
        self.curator = True

    def carrying(self, tag: str) -> set[str]:
        return {cid.rsplit("-", 1)[1] for cid, tags in self.tags.items() if tag in tags}

    def details(self) -> int:
        return sum(bool(DETAIL.match(path)) for _method, path in self.calls)

    def __call__(self, _session: Any, method: str, url: str, **kwargs: Any) -> ResponseStub:
        path = url.split("/api/v2", 1)[1]
        self.calls.append((method, path))
        if self.before:
            answer = self.before(method, path, kwargs)
            if answer is not None:
                return answer
        if path == "/collections" or path == "/admin/collections":
            return ResponseStub(200, {"items": [], "groups": []})
        if path == "/catalog":
            movies = [{"content_id": cid, "title": cid, "year": 2020} for cid in self.listed]
            return _page(movies if kwargs["params"]["type"] == "movie" else [])
        if path == "/catalog/custom-tags":
            counts: dict[str, int] = {}
            for tags in self.tags.values():
                for tag in tags:
                    counts[tag] = counts.get(tag, 0) + 1
            return ResponseStub(200, {"items": [{"tag": tag, "title_count": count} for tag, count in counts.items()]})
        found = DETAIL.match(path)
        if found:
            cid = found.group(1)
            if cid not in self.tags:
                return ResponseStub(404, {"type": "x/not_found"})
            return ResponseStub(200, {"content_id": cid, **({"custom_tags": sorted(self.tags[cid])} if self.curator else {})})
        assert (method, path) == ("PATCH", "/admin/items/custom-tags")
        body = kwargs["json"]
        self.batches.append(body["item_ids"])
        if len(body["item_ids"]) > 100 or any(cid not in self.tags for cid in body["item_ids"]):
            return ResponseStub(404, {"type": "x/not_found"})
        after = {cid: (self.tags[cid] | set(body["add"])) - set(body["remove"]) for cid in body["item_ids"]}
        updated = sum(after[cid] != self.tags[cid] for cid in after)
        self.tags.update(after)
        return ResponseStub(200, {"updated": updated, "unchanged": len(after) - updated})


@pytest.fixture
def silo(monkeypatch: pytest.MonkeyPatch, tmp_path: Any, config_base: Any) -> TagServer:
    server = TagServer()
    monkeypatch.setattr(_common, "request_with_auth", server)
    monkeypatch.setattr(_common, "STATE_DIR", tmp_path)
    _common._LIBRARIES.clear()
    yield server
    _common._LIBRARIES.clear()


def _sync(source: list[dict[str, Any]], *, membership: str = "managed_only", interactive: Any = None, dry_run: bool = False) -> dict[str, Any]:
    mapping = _mapping(dst_pl="tag:kids", membership=membership)
    mapping["target"]["provider"] = mapping["targets"][0]["provider"] = "SILO"
    source_ops = FakeOps("TRAKT", {"L1": {"name": "Kids", "items": source}})
    return runner.run_mapping({"trakt": {}, "silo": ADMIN_CFG["silo"], "runtime": {}}, mapping, providers={"TRAKT": source_ops, "SILO": OPS},
                              interactive=interactive, dry_run=dry_run)


def _movies(*numbers: int) -> list[dict[str, Any]]:
    return [_movie(n) for n in numbers]


def test_tags_follow_the_source_and_hand_tags_stay(silo: TagServer) -> None:
    silo.tags["movie-tmdb-1"] = {"kids", "gore"}
    silo.tags["movie-tmdb-6"] = {"kids"}
    first = _sync(_movies(1, 2, 3))
    assert (first["added"], first["unresolved"], first["managed_count"]) == (2, [], 2)
    assert silo.carrying("kids") == {"1", "2", "3", "6"}
    second = _sync(_movies(3))
    assert second["removed"] == 1
    assert silo.carrying("kids") == {"1", "3", "6"} and silo.carrying("gore") == {"1"}


def test_an_unchanged_sync_makes_two_calls(silo: TagServer) -> None:
    _sync(_movies(1, 2, 3))
    silo.calls.clear()
    again = _sync(_movies(1, 2, 3))
    assert (again["added"], again["removed"]) == (0, 0)
    assert silo.calls == [("GET", "/catalog/custom-tags"), ("PATCH", "/admin/items/custom-tags")]


def test_a_tag_removed_by_hand_in_silo_comes_back(silo: TagServer) -> None:
    _sync(_movies(1, 2, 3))
    silo.tags["movie-tmdb-2"].clear()
    assert _sync(_movies(1, 2, 3))["added"] == 1
    assert silo.carrying("kids") == {"1", "2", "3"}


def test_a_tag_moved_by_hand_to_another_title_comes_back(silo: TagServer) -> None:
    _sync(_movies(1, 2, 3))
    silo.tags["movie-tmdb-2"].clear()
    silo.tags["movie-tmdb-6"].add("kids")
    result = _sync(_movies(1, 2, 3))
    assert (result["added"], silo.carrying("kids")) == (1, {"1", "2", "3", "6"})
    assert _sync(_movies(1, 2))["removed"] == 1
    silo.tags["movie-tmdb-3"].add("kids")
    silo.tags["movie-tmdb-1"].clear()
    _sync(_movies(2))
    assert silo.carrying("kids") == {"2", "3", "6"}


def test_a_title_replaced_in_silo_gets_the_tag_again(silo: TagServer) -> None:
    _sync(_movies(1, 2))
    silo.tags.pop("movie-tmdb-2")
    silo.tags["movie-tmdb-6"].add("kids")
    assert _sync(_movies(1, 2))["managed_count"] == 1
    silo.tags["movie-tmdb-2"] = set()
    assert _sync(_movies(1, 2))["added"] == 1
    assert silo.carrying("kids") == {"1", "2", "6"}


def test_a_hand_tag_after_our_tag_was_gone_is_not_ours(silo: TagServer) -> None:
    _sync(_movies(1, 2))
    silo.tags["movie-tmdb-2"].clear()
    _sync(_movies(1))
    silo.tags["movie-tmdb-2"].add("kids")
    _sync(_movies(1, 2))
    _sync(_movies(1))
    assert silo.carrying("kids") == {"1", "2"}


def test_add_only_never_removes(silo: TagServer) -> None:
    _sync(_movies(1, 2), membership="add_only")
    assert _sync(_movies(1), membership="add_only")["removed"] == 0
    assert silo.carrying("kids") == {"1", "2"}
    silo.tags["movie-tmdb-2"].clear()
    silo.tags["movie-tmdb-6"].add("kids")
    assert _sync(_movies(1), membership="add_only")["added"] == 0
    assert silo.carrying("kids") == {"1", "6"}


def test_exact_copy_and_reading_are_refused(silo: TagServer) -> None:
    with pytest.raises(runner.PlaylistRunError, match="exact copy"):
        _sync(_movies(1), membership="mirror")
    with pytest.raises(PlaylistUnsupportedError):
        OPS.get_playlist_snapshot(ADMIN_CFG, "tag:kids")
    assert not silo.batches


def test_one_missing_title_does_not_hold_back_the_others(silo: TagServer) -> None:
    def vanish(method: str, _path: str, _kwargs: Any) -> None:
        if method == "PATCH":
            silo.tags.pop("movie-tmdb-3", None)

    silo.before = vanish
    result = _sync(_movies(1, 2, 3, 4, 5, 9))
    assert silo.carrying("kids") == {"1", "2", "4", "5"} and result["added"] == 4
    assert {row["item"].get("key") or f"tmdb:{row['item']['ids']['tmdb']}": row["hint"] for row in result["unresolved"]} == {"tmdb:3": "tag_add_failed", "tmdb:9": "not_in_library"}


def test_writes_go_in_groups_of_one_hundred(silo: TagServer) -> None:
    silo.tags = {f"movie-tmdb-{n}": set() for n in range(1, 251)}
    silo.listed = list(silo.tags)
    assert _sync(_movies(*range(1, 251)))["added"] == 250
    assert [len(batch) for batch in silo.batches] == [100, 100, 50]


@pytest.mark.parametrize("applied", [True, False])
def test_a_lost_answer_is_checked_before_it_is_reported(silo: TagServer, applied: bool) -> None:
    def lose(method: str, _path: str, kwargs: Any) -> None:
        if method != "PATCH" or "movie-tmdb-3" not in kwargs["json"]["item_ids"]:
            return
        if applied:
            for cid in kwargs["json"]["item_ids"]:
                silo.tags[cid].add("kids")
        raise ConnectionError("lost")

    silo.before = lose
    if not applied:
        with pytest.raises(ConnectionError):
            _sync(_movies(1, 3))
        return
    assert _sync(_movies(1, 3))["added"] == 2
    silo.before = None
    _sync([])
    assert silo.carrying("kids") == set()


def test_a_failed_read_never_claims_a_hand_tag(silo: TagServer) -> None:
    silo.tags = {f"movie-tmdb-{n}": set() for n in range(1, 151)}
    silo.listed = list(silo.tags)
    silo.tags["movie-tmdb-120"].add("kids")
    failures = [ResponseStub(500, {})]
    silo.before = lambda _method, path, _kwargs: failures.pop() if failures and path.endswith("-130") else None
    assert _sync(_movies(*range(1, 151)))["added"] == 100
    silo.before = None
    _sync(_movies(*range(1, 151)))
    _sync([])
    assert silo.carrying("kids") == {"120"}


def test_a_stop_keeps_what_was_done(silo: TagServer, monkeypatch: pytest.MonkeyPatch) -> None:
    silo.tags = {f"movie-tmdb-{n}": set() for n in range(1, 151)}
    silo.listed = list(silo.tags)

    def stop() -> None:
        if silo.batches and not run_control._FINISHING.get():
            raise run_control.SyncCancelled("stop")

    monkeypatch.setattr(_playlists, "raise_if_cancelled", stop)
    assert _sync(_movies(*range(1, 151)))["added"] == 100
    monkeypatch.setattr(_playlists, "raise_if_cancelled", lambda: None)
    assert _sync([])["removed"] == 100
    assert silo.carrying("kids") == set()


def test_a_failed_check_changes_nothing(silo: TagServer) -> None:
    _sync(_movies(1, 2))
    silo.tags["movie-tmdb-3"].add("kids")
    silo.before = lambda _method, path, _kwargs: ResponseStub(500, {}) if DETAIL.match(path) else None
    with pytest.raises(_common.SiloSyncError):
        _sync(_movies(1))
    silo.before = None
    assert _sync(_movies(1))["removed"] == 1
    assert silo.carrying("kids") == {"1", "3"}


def test_a_changed_id_keeps_the_tag_and_stays_ours(silo: TagServer, monkeypatch: pytest.MonkeyPatch) -> None:
    real = _playlists.resolve_item
    monkeypatch.setattr(_common, "resolve_item", lambda a, lib, item, **kw: ("movie-tmdb-1", "movie") if item["ids"].get("imdb") == "tt0000001" else real(a, lib, item, **kw))
    _sync(_movies(1, 2))
    renamed = {"type": "movie", "title": "Other name", "year": 2020, "ids": {"imdb": "tt0000001"}}
    _sync([renamed, _movie(2)])
    assert silo.carrying("kids") == {"1", "2"}
    _sync([_movie(2)])
    assert silo.carrying("kids") == {"2"}


def test_preview_and_review_do_not_write(silo: TagServer) -> None:
    assert _sync(_movies(1, 2), dry_run=True)["added"] == 2
    reads = interactive_reads.ReviewReads()

    class Review:
        preview = False

        def filter(self, *args: Any, **_kw: Any) -> list[Any]:
            return [row for row in args[4] if row["ids"].get("tmdb") != "2"]

    with interactive_reads.use_review_reads(reads, collecting=True):
        _sync(_movies(1, 2), dry_run=True, interactive=Review())
    assert not silo.batches
    with interactive_reads.use_review_reads(reads):
        assert _sync(_movies(1, 2), interactive=Review())["added"] == 1
    reads.close()
    assert silo.carrying("kids") == {"1"}


def test_names_are_stored_the_way_silo_stores_them(silo: TagServer) -> None:
    made = OPS.create_playlist(ADMIN_CFG, "  Kids   Approved ", media_type="tag", items=_movies(1))
    assert (made.id, made.can_read, made.writable) == ("tag:kids approved", False, True)
    assert made.extra["seed_unresolved_keys"] == ["tmdb:1"] and not silo.batches
    with pytest.raises(PlaylistUnsupportedError, match="64"):
        OPS.create_playlist(ADMIN_CFG, "a" * 65, media_type="tag")
    with pytest.raises(PlaylistPermissionError):
        OPS.create_playlist(CFG, "Kids", media_type="tag")
    silo.before = lambda _method, path, _kwargs: ResponseStub(404, {}) if path == "/catalog/custom-tags" else None
    with pytest.raises(PlaylistUnsupportedError, match="update Silo"):
        OPS.create_playlist(ADMIN_CFG, "Kids", media_type="tag")


def test_only_admins_see_tags_and_a_failed_list_keeps_the_rest(silo: TagServer) -> None:
    silo.tags["movie-tmdb-1"] = {"kids"}
    tag = OPS.list_playlist_resources(ADMIN_CFG)[-1]
    assert (tag.id, tag.can_read, tag.extra["item_count"]) == ("tag:kids", False, 1)
    assert [row.id for row in OPS.list_playlist_resources(CFG)] == ["favorites"]
    silo.before = lambda _method, path, _kwargs: ResponseStub(500, {}) if path == "/catalog/custom-tags" else None
    assert [row.id for row in OPS.list_playlist_resources(ADMIN_CFG)] == ["favorites"]


def test_a_profile_that_cannot_see_tags_is_told(silo: TagServer) -> None:
    silo.curator = False
    with pytest.raises(PlaylistPermissionError):
        _sync(_movies(1))
    assert not silo.batches


def test_the_page_shows_our_titles_and_blocks_wrong_use(silo: TagServer, monkeypatch: pytest.MonkeyPatch) -> None:
    source = FakeOps("TRAKT", {"L1": {"name": "Kids", "items": _movies(1, 2)}})
    monkeypatch.setattr(service, "_providers", lambda: {"TRAKT": source, "SILO": OPS})
    monkeypatch.setattr(runner, "_providers", lambda: {"TRAKT": source, "SILO": OPS})
    monkeypatch.setattr(service, "_save", lambda _cfg: None)
    cfg: dict[str, Any] = {"silo": ADMIN_CFG["silo"], "trakt": {}}
    src = service.upsert_endpoint(cfg, {"name": "EPsrc", "provider": "TRAKT", "playlist_id": "L1"})["endpoint"]
    dst = service.upsert_endpoint(cfg, {"name": "EPdst", "provider": "SILO", "create": True, "create_name": "Kids", "media_type": "tag"})["endpoint"]
    assert (dst["playlist_id"], dst["can_read"], dst["item_count"]) == ("tag:kids", False, 0)
    wanted = {"name": "MAP", "source_endpoint": src["id"], "target_endpoints": [dst["id"]], "membership": "managed_only"}
    assert service.validate_mapping(cfg, wanted) == (True, "")
    assert not service.validate_mapping(cfg, {**wanted, "membership": "mirror"})[0]
    assert not service.validate_mapping(cfg, {**wanted, "source_endpoint": dst["id"], "target_endpoints": [src["id"]]})[0]
    assert service.endpoint_write_info(cfg, dst["id"])["blocked"] == "read_only"
    made = service.upsert_mapping(cfg, wanted)
    assert service.run_mapping(cfg, made["mapping"]["id"])["ok"]
    assert silo.carrying("kids") == {"1", "2"}
    shown = service.endpoint_items(cfg, dst["id"], refresh=True)
    assert [row["title"] for row in shown["items"]] == ["M1", "M2"] and shown["endpoint"]["item_count"] == 2
    listed = {row["id"]: row for row in service.list_resources(cfg, "SILO")["resources"]}
    assert listed["tag:kids"]["can_read"] is False and not listed["tag:kids"]["can_rename"]
    long = service.create_provider_playlist(cfg, "SILO", "default", "b" * 65, "tag")
    assert long["ok"] is False and "64" in long["error"]


@pytest.fixture
def two_syncs(silo: TagServer, monkeypatch: pytest.MonkeyPatch) -> Any:
    source = FakeOps("TRAKT", {"L1": {"name": "One", "items": []}, "L2": {"name": "Two", "items": []}})
    providers = {"TRAKT": source, "SILO": OPS}
    monkeypatch.setattr(service, "_providers", lambda: providers)
    monkeypatch.setattr(service, "_save", lambda _cfg: None)

    def build(*tags: str) -> tuple[dict[str, Any], Any]:
        cfg: dict[str, Any] = {"silo": ADMIN_CFG["silo"], "trakt": {}}
        made = {tag: service.upsert_endpoint(cfg, {"name": tag, "provider": "SILO", "create": True, "create_name": tag, "media_type": "tag"})["endpoint"]["id"] for tag in dict.fromkeys(tags)}
        syncs = []
        for name, tag in zip(("L1", "L2"), tags):
            endpoint = service.upsert_endpoint(cfg, {"name": name, "provider": "TRAKT", "playlist_id": name})["endpoint"]["id"]
            syncs.append(service.upsert_mapping(cfg, {"name": name, "source_endpoint": endpoint, "target_endpoints": [made[tag]], "membership": "managed_only"})["mapping"]["id"])

        def run(which: int, *numbers: int, **kwargs: Any) -> dict[str, Any]:
            source.pl[f"L{which}"]["items"] = _movies(*numbers)
            return runner.run_mapping(cfg, runner.resolve_mapping_by_id(cfg, syncs[which - 1]) or {}, providers=providers, **kwargs)

        return cfg, run

    return build


def test_two_syncs_can_share_a_tag(silo: TagServer, two_syncs: Any) -> None:
    silo.tags["movie-tmdb-6"].add("kids")
    cfg, run = two_syncs("kids", "kids")
    run(1, 1, 2, 6)
    assert run(2, 2, 3, 6)["managed_count"] == 2
    assert run(1, 1, dry_run=True)["removed"] == 0
    assert run(1, 1)["removed"] == 0
    assert silo.carrying("kids") == {"1", "2", "3", "6"}
    assert run(2, 3)["removed"] == 1
    assert silo.carrying("kids") == {"1", "3", "6"}


def test_a_switched_off_sync_does_not_hold_a_tag(silo: TagServer, two_syncs: Any) -> None:
    cfg, run = two_syncs("kids", "kids")
    second = cfg["playlists"]["mappings"][1]
    run(2, 1, 2)
    second["enabled"] = False
    assert run(1, 1, 2)["managed_count"] == 0
    second["enabled"] = True
    assert run(1, 1, 2)["managed_count"] == 2
    second["enabled"] = False
    assert run(1, 1)["removed"] == 1
    assert silo.carrying("kids") == {"1"}


def test_syncs_with_other_tags_do_not_mix(silo: TagServer, two_syncs: Any) -> None:
    _cfg, run = two_syncs("kids", "family")
    run(1, 1, 2), run(2, 1, 2)
    assert run(1, 1)["removed"] == 1
    assert (silo.carrying("kids"), silo.carrying("family")) == ({"1"}, {"1", "2"})
