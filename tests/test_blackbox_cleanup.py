from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from cw_platform.orchestrator import _blackbox

CFG = {"sync": {"blackbox": {"enabled": True, "promote_after": 2, "pair_scoped": True, "cooldown_days": 30}}}


def _read(p: Path) -> dict[str, Any]:
    return json.loads(p.read_text("utf-8")) if p.exists() else {}


def _write(p: Path, data: dict[str, Any]) -> None:
    p.write_text(json.dumps(data), encoding="utf-8")


def test_promotion_drops_flap_row(monkeypatch: Any, tmp_path: Path) -> None:
    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_SCOPE", "cw2_abc")
    first = _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_ABC", cfg=CFG)
    assert first["promoted_keys"] == []
    res = _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_ABC", cfg=CFG)
    assert res["promoted_keys"] == ["tmdb:1"]
    assert "tmdb:1" in _read(tmp_path / "simkl_history.cw2_abc.blackbox.json")
    assert "tmdb:1" not in _read(tmp_path / "simkl_history.cw2_abc.flap.json")


def test_other_pair_success_does_not_interrupt_promotion(monkeypatch: Any, tmp_path: Path) -> None:
    from cw_platform.orchestrator._pairs import _pair_env
    from cw_platform.orchestrator._reviewed import issue_run_id

    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    key = "imdb:tt1234567@1700000000"
    cfg = {"sync": {"blackbox": {"enabled": True, "promote_after": 3, "pair_scoped": True}}}
    token = issue_run_id.set("")
    try:
        for attempt in range(1, 4):
            issue_run_id.set(f"run-{attempt}")
            with _pair_env({}, i=0, src="CROSSWATCH", dst="TRAKT", mode="one-way", feature="history", scope="cw2_a"):
                result = _blackbox.record_attempts("TRAKT", "history", [key], pair="CW2_A", cfg=cfg)
                assert result["promoted_keys"] == ([key] if attempt == 3 else [])
            with _pair_env({}, i=1, src="PLEX", dst="TRAKT", mode="one-way", feature="history", scope="cw2_b"):
                _blackbox.record_success("TRAKT", "history", [key], pair="CW2_B", cfg=cfg)
            if attempt < 3:
                assert _read(tmp_path / "trakt_history.cw2_a.flap.json")[key]["consecutive"] == attempt
        issue_run_id.set("run-4")
        assert _blackbox.load_blackbox_keys("TRAKT", "history", pair="CW2_A") == {key}
        assert _blackbox.record_success("TRAKT", "history", [key], pair="CW2_B", cfg=cfg)["blackbox_removed"] == 1
        assert not _blackbox.load_blackbox_keys("TRAKT", "history", pair="CW2_A")
    finally:
        issue_run_id.reset(token)


def test_explicit_pair_selects_its_own_streak_without_pair_environment(monkeypatch: Any, tmp_path: Path) -> None:
    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    for pair in ("CW2_A", "CW2_B"):
        result = _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair=pair, cfg=CFG)
        assert result["promoted_keys"] == []
    _blackbox.record_success("SIMKL", "history", ["tmdb:1"], pair="CW2_B", cfg=CFG)
    assert _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_B", cfg=CFG)["promoted"] == 0
    assert _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_A", cfg=CFG)["promoted"] == 1


def test_shared_mode_still_resets_shared_streak(monkeypatch: Any, tmp_path: Path) -> None:
    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    cfg = {"sync": {"blackbox": {"pair_scoped": False, "promote_after": 2}}}
    _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_A", cfg=cfg)
    _blackbox.record_success("SIMKL", "history", ["tmdb:1"], pair="CW2_B", cfg=cfg)
    assert _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_A", cfg=cfg)["promoted"] == 0


def test_failed_promotion_keeps_previous_streak(monkeypatch: Any, tmp_path: Path) -> None:
    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_A", cfg=CFG)
    with monkeypatch.context() as patch:
        def fail_replace(self: Path, target: Path) -> Path:
            raise OSError("disk full")

        patch.setattr(Path, "replace", fail_replace)
        failed = _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_A", cfg=CFG)
    assert not failed["ok"] and not failed["promoted_keys"]
    assert _read(tmp_path / "simkl_history.cw2_a.flap.json")["tmdb:1"]["consecutive"] == 1
    assert not list(tmp_path.glob("*.tmp"))
    assert _blackbox.record_attempts("SIMKL", "history", ["tmdb:1"], pair="CW2_A", cfg=CFG)["promoted"] == 1


def test_success_clears_promoted_items_and_their_stale_counters_across_scopes(monkeypatch: Any, tmp_path: Path) -> None:
    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    monkeypatch.setenv("CW_PAIR_SCOPE", "cw2_new")
    _write(tmp_path / "simkl_history.cw2_old.blackbox.json", {"tmdb:1": {"reason": "x", "since": 1}, "tmdb:2": {"reason": "x", "since": 1}})
    _write(tmp_path / "simkl_history.crosswatch-simkl.blackbox.json", {"tmdb:1": {"reason": "x", "since": 1}})
    _write(tmp_path / "simkl_history.cw2_old.flap.json", {"tmdb:1": {"consecutive": 3}, "tmdb:3": {"consecutive": 1}})
    _write(tmp_path / "simkl_watchlist.cw2_old.blackbox.json", {"tmdb:1": {"reason": "x", "since": 1}})

    res = _blackbox.record_success("SIMKL", "history", ["tmdb:1", "tmdb:3"], pair="CW2_NEW", cfg=CFG)

    assert res["blackbox_removed"] == 2
    assert _read(tmp_path / "simkl_history.cw2_old.blackbox.json") == {"tmdb:2": {"reason": "x", "since": 1}}
    assert _read(tmp_path / "simkl_history.crosswatch-simkl.blackbox.json") == {}
    assert _read(tmp_path / "simkl_history.cw2_old.flap.json") == {"tmdb:3": {"consecutive": 1}}
    assert "tmdb:1" in _read(tmp_path / "simkl_watchlist.cw2_old.blackbox.json")
    assert not (tmp_path / "simkl_history.cw2_new.flap.json").exists()


def test_prune_drops_idle_stale_and_blackboxed_flap_rows(monkeypatch: Any, tmp_path: Path) -> None:
    monkeypatch.setattr(_blackbox, "STATE_DIR", tmp_path)
    now = int(time.time())
    _write(tmp_path / "simkl_history.cw2_a.blackbox.json", {"tmdb:3": {"reason": "x", "since": now}})
    _write(
        tmp_path / "simkl_history.cw2_a.flap.json",
        {
            "tmdb:1": {"consecutive": 0, "last_success_ts": now},
            "tmdb:2": {"consecutive": 2, "last_attempt_ts": now - 40 * 86400},
            "tmdb:3": {"consecutive": 3, "last_attempt_ts": now},
            "tmdb:4": {"consecutive": 1, "last_attempt_ts": now},
        },
    )

    _blackbox.prune_blackbox(cooldown_days=30)

    assert list(_read(tmp_path / "simkl_history.cw2_a.flap.json")) == ["tmdb:4"]
    assert "tmdb:3" in _read(tmp_path / "simkl_history.cw2_a.blackbox.json")


def test_clear_unresolved_all_scopes(monkeypatch: Any, tmp_path: Path) -> None:
    from cw_platform.orchestrator import _unresolved

    monkeypatch.setattr(_unresolved, "STATE_DIR", tmp_path)
    _write(tmp_path / "simkl_history.unresolved.cw2_a.json", {"tmdb:1": {"hint": "x"}, "tmdb:2": {"hint": "x"}})
    _write(tmp_path / "simkl_history.unresolved.unscoped.json", {"tmdb:1": {"hint": "x"}})
    _write(tmp_path / "simkl_history.unresolved.pending.cw2_a.json", {"keys": ["tmdb:1"], "items": {"tmdb:1": {}}, "hints": {"tmdb:1": "x"}})
    _write(tmp_path / "simkl_watchlist.unresolved.cw2_a.json", {"tmdb:1": {"hint": "x"}})

    res = _unresolved.clear_unresolved_all_scopes("SIMKL", "history", ["tmdb:1"])

    assert res["count"] == 3
    assert list(_read(tmp_path / "simkl_history.unresolved.cw2_a.json")) == ["tmdb:2"]
    assert _read(tmp_path / "simkl_history.unresolved.unscoped.json") == {}
    assert _read(tmp_path / "simkl_history.unresolved.pending.cw2_a.json") == {"keys": [], "items": {}, "hints": {}}
    assert "tmdb:1" in _read(tmp_path / "simkl_watchlist.unresolved.cw2_a.json")


def test_orphaned_unresolved_scope() -> None:
    from services.analyzer import _orphaned_unresolved_scope

    active = {"cw2_a"}
    assert not _orphaned_unresolved_scope({"scope": "cw2_a"}, active)
    assert not _orphaned_unresolved_scope({"scope": "pending.cw2_a"}, active)
    assert not _orphaned_unresolved_scope({}, active)
    assert _orphaned_unresolved_scope({"scope": "cw2_old"}, active)
    assert _orphaned_unresolved_scope({"scope": "pending.unscoped"}, active)
