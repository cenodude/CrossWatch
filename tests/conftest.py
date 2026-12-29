# CrossWatch test scripts
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

os.environ.setdefault("CW_TRAKT_PACING", "0")
os.environ["CW_SYNC_EXECUTION"] = "thread"


@pytest.fixture()
def config_base(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("CONFIG_BASE", str(tmp_path))
    from cw_platform import config_base as _cb

    monkeypatch.setattr(_cb, "CONFIG", tmp_path, raising=False)
    return tmp_path


@pytest.fixture(autouse=True)
def _isolated_cw_mappings(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    if request.node.get_closest_marker("real_cw_mappings"):
        return
    from cw_platform.anime_mapping import cw_mappings

    empty = tmp_path_factory.getbasetemp() / "cw_mappings_empty.json"
    if not empty.exists():
        empty.write_bytes(b'{"schema_version": 1, "revision": "2000-01-01.0", "entries": []}')
    monkeypatch.setattr(cw_mappings, "BUNDLED_PATH", empty)


@pytest.fixture(autouse=True)
def _made_up_providers_have_no_connection_status(monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.modules_registry import provider_names
    from cw_platform.orchestrator import _pairs

    known = {name.upper() for name in provider_names(upper=False)} | {"TMDB_SYNC"}
    record = _pairs.record_health
    monkeypatch.setattr(_pairs, "record_health", lambda name, *args, **kwargs: record(name, *args, **kwargs) if str(name).upper() in known else None)


@pytest.fixture(autouse=True)
def _isolated_analyzer_cache(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    from services import analyzer_rows_store

    held: list[Path] = []

    def store_path() -> Path:
        base = os.environ.get("CONFIG_BASE")
        if not base:
            if not held:
                held.append(tmp_path_factory.mktemp("analyzer_cache"))
            base = str(held[0])
        return Path(base) / "cache" / "analyzer" / "rows.sqlite3"

    monkeypatch.setattr(analyzer_rows_store, "store_path", store_path)


@pytest.fixture(autouse=True)
def _no_mdblist_write_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.mdblist import _collection, _history, _ratings

    for module in (_collection, _history, _ratings):
        monkeypatch.setattr(module, "WRITE_DELAY_MS", 0)


@pytest.fixture(autouse=True)
def _isolated_plex_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.plex import _common as plex_common

    monkeypatch.setattr(plex_common, "STATE_DIR", tmp_path / "plex_state")
    monkeypatch.setattr(plex_common, "_CLOUD_IDS", None)
    monkeypatch.setattr(plex_common, "_CLOUD_IDS_DIRTY", False)
    monkeypatch.setattr(plex_common, "_IDS_LOADED", False)
    monkeypatch.setattr(plex_common, "_IDS_DIRTY", False)
    monkeypatch.setattr(plex_common, "_HYDRATE_FAILED", set())
    monkeypatch.setattr(plex_common, "_IDS_CLEARED", False)
    monkeypatch.setattr(plex_common, "_IDS_GROUPS", set())
    monkeypatch.setattr(plex_common, "_IDS_FORGOTTEN", set())
    monkeypatch.setattr(plex_common, "_IDS_GROUP_SCOPES", {})


@pytest.fixture(autouse=True)
def _isolated_jellyfin_libraries(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.jellyfin import _libraries as jellyfin_libraries

    monkeypatch.setattr(jellyfin_libraries, "_SERVERS", {})


@pytest.fixture(autouse=True)
def _isolated_emby_libraries(monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.emby import _libraries as emby_libraries

    monkeypatch.setattr(emby_libraries, "_SERVERS", {})


@pytest.fixture(autouse=True)
def _isolated_flicklist_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.flicklist import _common as flicklist_common

    monkeypatch.setattr(flicklist_common, "STATE_DIR", tmp_path / "flicklist_state")


@pytest.fixture(autouse=True)
def _isolated_scrob_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.scrob import _common as scrob_common

    monkeypatch.setattr(scrob_common, "STATE_DIR", tmp_path / "scrob_state")
    monkeypatch.setattr(scrob_common, "_HISTORY_GEN", {})


@pytest.fixture(autouse=True)
def _isolated_floppy_state(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.sync.floppy import _common as floppy_common

    monkeypatch.setattr(floppy_common, "STATE_DIR", tmp_path / "floppy_state")


@pytest.fixture(autouse=True)
def _isolated_play_window(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from cw_platform.local_db import db as local_db
    from providers.scrobble import _play_window

    monkeypatch.setattr(_play_window, "get_conn", lambda base=None: local_db.get_conn(tmp_path))


@pytest.fixture(autouse=True)
def _isolated_profile_index(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from services import profile_history_store

    monkeypatch.setattr(profile_history_store, "STORE_DIR", tmp_path / "profile_index")


@pytest.fixture(autouse=True)
def _isolated_tmdb_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from providers.metadata import _meta_TMDB

    original = _meta_TMDB.TmdbProvider._disk_cache_dir

    def isolated(self):
        if self._disk_dir is None:
            self._disk_dir = tmp_path / "tmdb_cache"
            self._disk_dir.mkdir(parents=True, exist_ok=True)
        return original(self)

    monkeypatch.setattr(_meta_TMDB.TmdbProvider, "_disk_cache_dir", isolated)


@pytest.fixture(autouse=True)
def _idle_operation_lock(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    if request.node.get_closest_marker("real_operation_lock"):
        return
    from services import tracker_automation, tracker_check

    monkeypatch.setattr(tracker_automation, "operation_busy", lambda *args, **kwargs: False)
    monkeypatch.setattr(tracker_check, "operation_busy", lambda *args, **kwargs: False)
