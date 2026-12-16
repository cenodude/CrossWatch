# tests/test_jellyfin_history_gate.py
# CrossWatch - Jellyfin history read gate tests
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from providers.sync.jellyfin import _common as common
from providers.sync.jellyfin import _history as history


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
    def movie(n):
        return {"Id": f"m{n}", "Type": "Movie", "Name": f"Movie {n}", "ProviderIds": {"Tmdb": str(n)},
                "UserData": {"Played": True, "LastPlayedDate": f"2026-09-0{n}T12:00:00Z"}}

    def played(self):
        rows = [row for row in self.rows if row["UserData"]["Played"]]
        return sorted(rows, key=lambda row: row["UserData"]["LastPlayedDate"], reverse=True)

    def get(self, path, *, params):
        if params.get("MinDateLastSaved"):
            self.calls.append("saved")
            since = datetime.strptime(params["MinDateLastSaved"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
            kinds = set(params["IncludeItemTypes"].split(","))
            hits = [iid for iid, at in self.saved_at.items() if at >= since and ("Series" in kinds) == iid.startswith("s")]
            page = [{"Id": iid} for iid in hits[:params["Limit"]]]
            return response({"Items": page, "TotalRecordCount": len(page) if self.page_totals else len(hits)})
        if params.get("Limit") == 1 and params.get("EnableTotalRecordCount") is True:
            self.calls.append("stamp")
            if self.stamp_fails:
                return response({}, 500)
            played = self.played()
            return response({"Items": played[:1], "TotalRecordCount": min(len(played), 1) if self.page_totals else len(played)})
        self.calls.append("read")
        start = int(params.get("StartIndex") or 0)
        return response({"Items": self.played()[start:start + int(params.get("Limit") or 50)]})


@pytest.fixture
def jf(monkeypatch, tmp_path):
    for name in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(common, "STATE_DIR", tmp_path)
    monkeypatch.setattr(history, "jf_read_parents", lambda adapter, selected: (sorted(selected) or [None], None))
    monkeypatch.setattr(history, "_shadow_load", lambda: {})
    monkeypatch.setattr(history, "_bb_load", lambda: {})
    monkeypatch.setattr(history, "_history_page_size", lambda *a: 50)
    for name in ("_dbg", "_info", "_warn"):
        monkeypatch.setattr(history, name, lambda *a, **k: None)
    server = Server()
    adapter = SimpleNamespace(
        cfg=SimpleNamespace(server="http://jf", user_id="user", access_token="token"),
        client=SimpleNamespace(get=server.get),
        config={"_cw_pair_scope": "pair-1"},
    )
    return SimpleNamespace(server=server, adapter=adapter, state=tmp_path)


def gate_files(jf):
    return sorted(path.name for path in jf.state.glob("jellyfin_history_gate.*.json"))


def test_unchanged_history_is_served_from_the_saved_read(jf):
    first = history.build_index(jf.adapter)
    assert jf.server.calls == ["stamp", "read"]
    assert len(gate_files(jf)) == 1
    jf.server.calls.clear()
    assert history.build_index(jf.adapter) == first
    assert jf.server.calls == ["stamp", "saved", "saved"]


def test_new_play_reads_history_again(jf):
    history.build_index(jf.adapter)
    jf.server.rows.append(jf.server.movie(4))
    jf.server.calls.clear()
    index = history.build_index(jf.adapter)
    assert jf.server.calls == ["stamp", "read"]
    assert any(ev.get("ids", {}).get("tmdb") == "4" for ev in index.values())


def test_removed_play_reads_history_again(jf):
    history.build_index(jf.adapter)
    jf.server.rows[0]["UserData"]["Played"] = False
    jf.server.calls.clear()
    index = history.build_index(jf.adapter)
    assert jf.server.calls == ["stamp", "read"]
    assert not any(ev.get("ids", {}).get("tmdb") == "1" for ev in index.values())


@pytest.mark.parametrize("saved", ["m2", "s1"])
def test_saved_item_or_show_reads_history_again(jf, saved):
    history.build_index(jf.adapter)
    jf.server.saved_at[saved] = datetime.now(timezone.utc).timestamp()
    jf.server.calls.clear()
    history.build_index(jf.adapter)
    assert jf.server.calls[-1] == "read"


def test_own_write_drops_the_saved_read(jf):
    history.build_index(jf.adapter)
    common.drop_history_gate("user")
    assert gate_files(jf) == []
    jf.server.calls.clear()
    history.build_index(jf.adapter)
    assert jf.server.calls == ["stamp", "read"]


def test_drop_only_touches_the_same_user(jf):
    history.build_index(jf.adapter)
    common.drop_history_gate("someone-else")
    assert len(gate_files(jf)) == 1


@pytest.mark.parametrize("kwargs", [{"since": 1_700_000_000}, {"limit": 2}, {"item_ids": ["m1"]}])
def test_partial_reads_skip_the_gate(jf, kwargs):
    history.build_index(jf.adapter, **kwargs)
    assert "stamp" not in jf.server.calls
    assert gate_files(jf) == []


@pytest.mark.parametrize("config", [{}, {"_cw_pair_scope": "none"}])
def test_no_pair_scope_skips_the_gate(jf, config):
    jf.adapter.config = config
    history.build_index(jf.adapter)
    assert jf.server.calls == ["read"]
    assert gate_files(jf) == []


def test_failed_stamp_reads_history_and_saves_nothing(jf):
    jf.server.stamp_fails = True
    assert len(history.build_index(jf.adapter)) == 3
    assert jf.server.calls == ["stamp", "read"]
    assert gate_files(jf) == []


def test_library_choice_and_account_get_their_own_saved_read(jf):
    history.build_index(jf.adapter)
    jf.adapter.cfg.history_libraries = ["A"]
    history.build_index(jf.adapter)
    jf.adapter.cfg.access_token = "other"
    history.build_index(jf.adapter)
    assert len(gate_files(jf)) == 3


def test_server_reporting_page_length_as_total_never_uses_the_gate(jf):
    jf.server.page_totals = True
    history.build_index(jf.adapter)
    jf.server.calls.clear()
    history.build_index(jf.adapter)
    assert jf.server.calls == ["stamp", "read"]
    assert gate_files(jf) == []


def test_saved_check_sees_a_saved_row_even_without_a_total(jf):
    history.build_index(jf.adapter)
    jf.server.saved_at["m2"] = datetime.now(timezone.utc).timestamp()
    jf.server.calls.clear()
    real = jf.server.get

    def no_totals(path, *, params):
        r = real(path, params=params)
        if params.get("MinDateLastSaved"):
            body = r.json()
            return response({"Items": body["Items"], "TotalRecordCount": 0})
        return r

    jf.adapter.client = SimpleNamespace(get=no_totals)
    history.build_index(jf.adapter)
    assert jf.server.calls[-1] == "read"
