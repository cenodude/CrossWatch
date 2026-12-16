# tests/test_emby_history_gate.py
# CrossWatch - Emby history read gate tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from providers.sync.emby import _common as common
from providers.sync.emby import _history as history


def response(body, status=200):
    return SimpleNamespace(status_code=status, json=lambda: body)


class Server:
    def __init__(self):
        self.rows = [self.movie(n) for n in (1, 2, 3)]
        self.saved_at: dict[str, float] = {}
        self.calls: list[str] = []
        self.stamp_fails = False
        self.page_totals = False

    @staticmethod
    def movie(n, date=None):
        return {"Id": f"m{n}", "Type": "Movie", "Name": f"Movie {n}", "ProviderIds": {"Tmdb": str(n)},
                "UserData": {"Played": True, "LastPlayedDate": date or f"2026-09-0{n}T12:00:00Z"}}

    def played(self, kinds):
        rows = [row for row in self.rows if row["UserData"]["Played"] and row["Type"] in kinds]
        return sorted(rows, key=lambda row: row["UserData"]["LastPlayedDate"], reverse=True)

    def get(self, path, *, params):
        assert path == "/Users/user/Items"
        kinds = set(params["IncludeItemTypes"].split(","))
        if params.get("MinDateLastSavedForUser"):
            self.calls.append("saved")
            since = datetime.strptime(params["MinDateLastSavedForUser"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
            hits = [{"Id": iid} for iid, at in self.saved_at.items() if at >= since]
            page = hits[:params["Limit"]]
            return response({"Items": page, "TotalRecordCount": len(page) if self.page_totals else len(hits)})
        if params.get("Limit") == 1 and params.get("EnableTotalRecordCount") is True:
            self.calls.append("stamp")
            if self.stamp_fails:
                return response({}, 500)
            played = self.played(kinds)
            return response({"Items": played[:1], "TotalRecordCount": min(len(played), 1) if self.page_totals else len(played)})
        self.calls.append("read")
        start = int(params.get("StartIndex") or 0)
        return response({"Items": self.played(kinds)[start:start + int(params.get("Limit") or 50)]})


@pytest.fixture
def em(monkeypatch, tmp_path):
    for name in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(common, "_STATE_DIR", tmp_path)
    monkeypatch.setattr(history, "emby_read_parents", lambda adapter, selected: (sorted(selected) or [None], None))
    monkeypatch.setattr(history, "_shadow_load", lambda: {})
    monkeypatch.setattr(history, "_bb_load", lambda: {})
    monkeypatch.setattr(history, "_history_page_size", lambda *a: 50)
    for name in ("_dbg", "_info", "_warn"):
        monkeypatch.setattr(history, name, lambda *a, **k: None)
    server = Server()
    adapter = SimpleNamespace(
        cfg=SimpleNamespace(server="http://emby", user_id="user", access_token="token"),
        client=SimpleNamespace(get=server.get),
        config={"_cw_pair_scope": "pair-1"},
    )
    return SimpleNamespace(server=server, adapter=adapter, state=tmp_path)


def gate_files(em):
    return sorted(path.name for path in em.state.glob("emby_history_gate.*.json"))


def full_read(em):
    return em.server.calls.count("read") == 2


def test_unchanged_history_is_served_from_the_saved_read(em):
    first = history.build_index(em.adapter)
    assert em.server.calls == ["stamp", "read", "read"]
    assert len(gate_files(em)) == 1
    em.server.calls.clear()
    assert history.build_index(em.adapter) == first
    assert em.server.calls == ["stamp", "saved"]


def test_new_play_reads_history_again(em):
    history.build_index(em.adapter)
    em.server.rows.append(em.server.movie(4))
    em.server.calls.clear()
    index = history.build_index(em.adapter)
    assert full_read(em)
    assert any(ev.get("ids", {}).get("tmdb") == "4" for ev in index.values())


def test_unmark_with_unchanged_count_is_caught_by_the_saved_date(em):
    history.build_index(em.adapter)
    em.server.rows[0]["UserData"]["Played"] = False
    em.server.rows.append(em.server.movie(5, date="2020-01-01T00:00:00Z"))
    now = datetime.now(timezone.utc).timestamp()
    em.server.saved_at.update({"m1": now, "m5": now})
    em.server.calls.clear()
    index = history.build_index(em.adapter)
    assert em.server.calls[:2] == ["stamp", "saved"] and full_read(em)
    tmdb = {ev.get("ids", {}).get("tmdb") for ev in index.values()}
    assert "1" not in tmdb and "5" in tmdb


@pytest.mark.parametrize("saved", ["m2", "s1"])
def test_saved_item_or_show_reads_history_again(em, saved):
    history.build_index(em.adapter)
    em.server.saved_at[saved] = datetime.now(timezone.utc).timestamp()
    em.server.calls.clear()
    history.build_index(em.adapter)
    assert full_read(em)


@pytest.mark.parametrize("kwargs", [{"since": 1_700_000_000}, {"limit": 2}, {"item_ids": ["m1"]}])
def test_partial_reads_skip_the_gate(em, kwargs):
    history.build_index(em.adapter, **kwargs)
    assert "stamp" not in em.server.calls
    assert gate_files(em) == []


@pytest.mark.parametrize("config", [{}, {"_cw_pair_scope": "none"}])
def test_no_pair_scope_skips_the_gate(em, config):
    em.adapter.config = config
    history.build_index(em.adapter)
    assert em.server.calls == ["read", "read"]
    assert gate_files(em) == []


def test_failed_stamp_reads_history_and_saves_nothing(em):
    em.server.stamp_fails = True
    assert len(history.build_index(em.adapter)) == 3
    assert em.server.calls == ["stamp", "read", "read"]
    assert gate_files(em) == []


def test_server_reporting_page_length_as_total_never_uses_the_gate(em):
    em.server.page_totals = True
    history.build_index(em.adapter)
    em.server.calls.clear()
    history.build_index(em.adapter)
    assert em.server.calls == ["stamp", "read", "read"]
    assert gate_files(em) == []


def test_saved_check_sees_a_saved_row_even_without_a_total(em):
    history.build_index(em.adapter)
    em.server.saved_at["m2"] = datetime.now(timezone.utc).timestamp()
    em.server.page_totals = True
    em.server.calls.clear()
    real = em.server.get

    def stamp_with_total(path, *, params):
        if params.get("Limit") == 1 and not params.get("MinDateLastSavedForUser"):
            em.server.page_totals = False
            try:
                return real(path, params=params)
            finally:
                em.server.page_totals = True
        return real(path, params=params)

    em.adapter.client = SimpleNamespace(get=stamp_with_total)
    history.build_index(em.adapter)
    assert full_read(em)


def test_item_id_reads_and_plain_reads_keep_separate_saved_reads(em):
    history.build_index(em.adapter)
    em.adapter.path_matching = True
    em.server.calls.clear()
    index = history.build_index(em.adapter)
    assert full_read(em)
    assert all(ev.get("emby_item_id") for ev in index.values())
    assert len(gate_files(em)) == 2


def test_library_choice_and_account_get_their_own_saved_read(em):
    history.build_index(em.adapter)
    em.adapter.cfg.history_libraries = ["A"]
    history.build_index(em.adapter)
    em.adapter.cfg.access_token = "other"
    history.build_index(em.adapter)
    assert len(gate_files(em)) == 3
