# tests/test_connection_status_prune.py
# CrossWatch - Connection status files left behind by rotated credentials are cleaned up
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import time

import pytest

from cw_platform import connection_status as status


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setattr(status, "_root", lambda: tmp_path)
    monkeypatch.setattr(status, "_LAST_PRUNE", [0.0])
    return tmp_path


def _file(root, name, data, age_days):
    path = root / name
    path.write_text(json.dumps(data), "utf-8")
    stamp = time.time() - age_days * 86400
    os.utime(path, (stamp, stamp))
    return path


def test_prune_removes_only_old_connected_status(root) -> None:
    rotated = _file(root, "punchplay." + "a" * 64 + ".json", {"connected": True}, 8)
    failing = _file(root, "punchplay." + "b" * 64 + ".json", {"connected": False, "failed_since": 1}, 30)
    recent = _file(root, "punchplay." + "c" * 64 + ".json", {"connected": True}, 6)
    marker = _file(root, "punchplay.invalidated.json", {"ts": 1}, 90)
    temp = _file(root, "punchplay." + "d" * 64 + ".123.tmp", {}, 8)
    other = _file(root, "notes.txt", {}, 90)

    assert status.prune() == 2

    assert not rotated.exists() and not temp.exists()
    assert failing.exists() and recent.exists() and marker.exists() and other.exists()


def test_update_prunes_at_most_once_per_interval(root, monkeypatch) -> None:
    monkeypatch.setattr(status, "identity", lambda provider, cfg: "punchplay." + cfg["id"] * 64)
    monkeypatch.setattr(status, "bust_status", lambda: None)
    calls = []
    monkeypatch.setattr(status, "prune", lambda now=None: calls.append(now) or 0)

    status.update("punchplay", {"id": "e"}, connected=True, checked_at=time.time())
    status.update("punchplay", {"id": "f"}, connected=True, checked_at=time.time())

    assert len(calls) == 1
    assert json.loads((root / ("punchplay." + "e" * 64 + ".json")).read_text())["connected"] is True


def test_missing_status_reads_as_unknown(root, monkeypatch) -> None:
    monkeypatch.setattr(status, "_name", lambda provider: "punchplay")
    monkeypatch.setattr(status, "identity", lambda provider, cfg: "punchplay." + "a" * 64)
    _file(root, "punchplay." + "a" * 64 + ".json", {"connected": True}, 8)
    status.prune()
    assert status.peek("punchplay", {}) == {}
