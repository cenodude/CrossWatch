# tests/test_build_files.py
# CrossWatch - Build information tests
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import io
import json
import zipfile

import pytest

from cw_platform import build_files


@pytest.fixture
def app(tmp_path):
    for name, text in {"main.py": "a = 1\n", "api/one.py": "b = 2\n", "assets/app.js": "c()\n", "notes.txt": "x", "__pycache__/main.py": "z"}.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return tmp_path


def test_an_untouched_build_is_original(app) -> None:
    mark = build_files.write_list(app)
    result = build_files.compare(app)
    assert (result["status"], result["changed_files"], result["fingerprint"]) == ("original", 0, mark)


def test_changed_added_and_missing_files_are_named(app) -> None:
    mark = build_files.write_list(app)
    (app / "main.py").write_text("a = 3\n", encoding="utf-8")
    (app / "api/two.py").write_text("d = 4\n", encoding="utf-8")
    (app / "assets/app.js").unlink()
    (app / "notes.txt").write_text("y", encoding="utf-8")
    result = build_files.compare(app)
    assert result == {"status": "changed", "fingerprint": mark, "changed_files": 3, "modified": ["main.py"], "added": ["api/two.py"], "missing": ["assets/app.js"]}


def test_a_rewritten_list_shows_another_fingerprint(app) -> None:
    mark = build_files.write_list(app)
    (app / "main.py").write_text("a = 3\n", encoding="utf-8")
    build_files.write_list(app)
    result = build_files.compare(app)
    assert result["status"] == "original"
    assert result["fingerprint"] != mark


def test_missing_or_broken_list_is_reported(app) -> None:
    assert build_files.compare(app) == {"status": "no_list"}
    (app / build_files.LIST_NAME).write_text("[]", encoding="utf-8")
    assert build_files.compare(app) == {"status": "unreadable_list"}


def test_support_bundle_carries_the_result(app, monkeypatch) -> None:
    from services import support

    build_files.write_list(app)
    (app / "main.py").write_text("a = 3\n", encoding="utf-8")
    found = build_files.compare(app)
    monkeypatch.setattr(support.build_files, "compare", lambda: found)
    archive = zipfile.ZipFile(io.BytesIO(support.build_bundle(None, ["diagnostics"])))
    assert json.loads(archive.read("diagnostics/build.json")) == found
    assert json.loads(archive.read("manifest.json"))["build"] == {"status": "changed", "fingerprint": found["fingerprint"], "changed_files": 1}


@pytest.fixture
def fresh_check(monkeypatch):
    monkeypatch.setattr(build_files, "_CHECK", {"thread": None, "mark": ""})


@pytest.mark.parametrize("result, mark", [
    ({"status": "original", "changed_files": 0}, ""),
    ({"status": "changed", "changed_files": 2}, "+2"),
    ({"status": "no_list"}, "+src"),
    ({"status": "unreadable_list"}, "+unknown"),
])
def test_version_mark_is_short_and_checked_once(fresh_check, monkeypatch, result, mark) -> None:
    calls = []
    monkeypatch.setattr(build_files, "compare", lambda **_kwargs: calls.append(1) or result)
    assert build_files.version_mark() == mark
    assert build_files.version_mark() == mark
    assert len(calls) == 1


def test_a_failing_check_never_breaks_startup(fresh_check, monkeypatch) -> None:
    def broken(**_kwargs):
        raise RuntimeError("disk")

    monkeypatch.setattr(build_files, "compare", broken)
    assert build_files.version_mark() == "+unknown"


def test_the_mark_is_not_sent_to_other_services(fresh_check, monkeypatch) -> None:
    from api.versionAPI import get_version
    from cw_platform.app_version import user_agent

    monkeypatch.setattr("api.versionAPI._cached_latest_release", lambda _marker: {"latest": None, "html_url": ""})
    monkeypatch.setattr(build_files, "compare", lambda **_kwargs: {"status": "changed", "changed_files": 2})
    assert build_files.version_mark() == "+2"
    assert "+2" not in user_agent()
    assert "+2" not in str(get_version())


def test_the_quick_check_only_reads_files_with_another_size_or_date(app, monkeypatch) -> None:
    import os

    build_files.write_list(app)
    read = []
    real = build_files._digest
    monkeypatch.setattr(build_files, "_digest", lambda path: read.append(path.name) or real(path))
    assert build_files.compare(app, quick=True)["status"] == "original"
    assert read == []

    info = (app / "main.py").stat()
    os.utime(app / "main.py", (info.st_atime, info.st_mtime + 60))
    assert build_files.compare(app, quick=True)["status"] == "original"
    assert read == ["main.py"]

    (app / "main.py").write_text("a = 3\n", encoding="utf-8")
    os.utime(app / "main.py", (info.st_atime, info.st_mtime + 60))
    (app / "api/two.py").write_text("d = 4\n", encoding="utf-8")
    quick = build_files.compare(app, quick=True)
    assert quick == build_files.compare(app)
    assert (quick["modified"], quick["added"]) == (["main.py"], ["api/two.py"])


def test_sync_output_names_the_version_first_and_last(monkeypatch) -> None:
    from api import syncAPI
    from cw_platform.app_version import app_version

    lines = []
    monkeypatch.setattr(syncAPI, "_sync_progress_ui", lines.append)
    monkeypatch.setattr(build_files, "version_mark", lambda: "+2")
    syncAPI._sync_exit(0)
    assert lines == [f"CrossWatch {app_version()}+2", "[SYNC] exit code: 0"]
