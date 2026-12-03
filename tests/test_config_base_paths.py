# tests/test_config_base_paths.py
# CrossWatch - Every config path comes from CONFIG_BASE
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from cw_platform import config_base
from cw_platform.provider_instances import crosswatch_profile_root

ROOT = Path(__file__).resolve().parent.parent
LITERAL = re.compile(r"""(["'`])/config(?:/[^"'`]*)?\1""")
SKIP = {"tests", "build", "docs", "node_modules", "locales", "__pycache__", ".git", ".venv", "venv"}


def _sources():
    yield from ROOT.glob("*.py")
    for top in ("api", "assets", "cli", "cw_platform", "providers", "services"):
        for folder, dirs, files in os.walk(ROOT / top):
            dirs[:] = [name for name in dirs if name not in SKIP and not name.startswith(".")]
            for name in files:
                if name.endswith((".py", ".js", ".mjs")):
                    yield Path(folder) / name


def test_only_config_base_knows_the_docker_config_folder():
    found = []
    for path in _sources():
        if path == ROOT / "cw_platform" / "config_base.py":
            continue
        for number, line in enumerate(path.read_text("utf-8", errors="replace").splitlines(), 1):
            if line.lstrip().startswith("@"):
                continue
            if LITERAL.search(line):
                found.append(f"{path.relative_to(ROOT)}:{number}")
    assert not found, found


def test_old_default_tracker_folders_are_dropped_and_custom_ones_kept():
    cfg = {
        "crosswatch": {
            "root_dir": "/config/.cw_provider/",
            "instances": {
                "CW-P01": {"root_dir": "/config/.cw_provider/profiles/CW-P01"},
                "CW-P02": {"root_dir": "/data/trackers/two"},
                "CW-P03": {"root_dir": "/config/.cw_provider/profiles/CW-P01"},
            },
        }
    }
    config_base._normalize_tracker_roots(cfg)
    instances = cfg["crosswatch"]["instances"]
    assert "root_dir" not in cfg["crosswatch"]
    assert "root_dir" not in instances["CW-P01"]
    assert instances["CW-P02"]["root_dir"] == "/data/trackers/two"
    assert instances["CW-P03"]["root_dir"] == "/config/.cw_provider/profiles/CW-P01"


def test_old_instance_folder_is_kept_when_the_main_tracker_folder_is_custom(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("CONFIG_BASE", str(tmp_path))
    legacy = "/config/.cw_provider/profiles/CW-P01"
    cfg = {"crosswatch": {"root_dir": str(tmp_path / "custom"), "instances": {"CW-P01": {"root_dir": legacy}}}}
    before = crosswatch_profile_root(cfg["crosswatch"], "CW-P01", cfg["crosswatch"]["instances"]["CW-P01"])
    config_base._normalize_tracker_roots(cfg)
    assert cfg["crosswatch"]["instances"]["CW-P01"]["root_dir"] == legacy
    assert crosswatch_profile_root(cfg["crosswatch"], "CW-P01", cfg["crosswatch"]["instances"]["CW-P01"]) == before == tmp_path / ".cw_provider" / "profiles" / "CW-P01"


def test_tracker_folders_resolve_under_config_base(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setenv("CONFIG_BASE", str(tmp_path))
    assert config_base.tracker_root(None) == tmp_path / ".cw_provider"
    assert crosswatch_profile_root({}, "CW-P01") == tmp_path / ".cw_provider" / "profiles" / "CW-P01"
    assert crosswatch_profile_root({}, "CW-P01", {"root_dir": "/config/.cw_provider/profiles/CW-P09"}) == tmp_path / ".cw_provider" / "profiles" / "CW-P09"
    assert crosswatch_profile_root({}, "CW-P01", {"root_dir": str(tmp_path / "own")}) == tmp_path / "own"
