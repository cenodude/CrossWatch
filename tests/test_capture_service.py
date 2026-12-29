from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import time

import pytest


class FakeSyncOps:
    def __init__(self, feature_rows: dict[str, list[dict]]) -> None:
        self.feature_rows = feature_rows

    def is_configured(self, _cfg: dict) -> bool:
        return True

    def features(self) -> dict[str, bool]:
        return {
            "watchlist": "watchlist" in self.feature_rows,
            "ratings": "ratings" in self.feature_rows,
            "history": "history" in self.feature_rows,
            "progress": "progress" in self.feature_rows,
        }

    def build_index(self, _cfg: dict, *, feature: str) -> dict[str, dict]:
        rows = self.feature_rows.get(feature, [])
        return {str(row["id"]): dict(row) for row in rows}


def _patch_snapshot_env(monkeypatch, snapshots, tmp_path: Path, ops, ts: datetime) -> None:
    monkeypatch.setattr(snapshots, "CONFIG", tmp_path)
    monkeypatch.setattr(snapshots, "_utc_now", lambda: ts)
    monkeypatch.setattr(snapshots, "load_sync_ops", lambda provider: ops if provider == "PLEX" else None)
    monkeypatch.setattr(
        snapshots,
        "build_provider_config_view",
        lambda cfg, pid, inst: {"provider": pid, "instance": inst},
    )


def test_single_capture_name(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ts = datetime(2026, 3, 16, 9, 30, 0, tzinfo=timezone.utc)
    ops = FakeSyncOps(
        {
            "watchlist": [
                {"id": "m1", "type": "movie", "title": "Arrival"},
                {"id": "s1", "type": "show", "title": "Dark"},
            ]
        }
    )

    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, ts)

    created = snapshots.create_snapshot("PLEX", "watchlist", cfg={"version": "test"})

    assert created["ok"] is True
    assert created["label"] == "capture"
    assert created["path"].endswith("__watchlist__capture.json")

    saved_file = tmp_path / "snapshots" / created["path"]
    assert saved_file.exists()

    loaded = snapshots.read_snapshot(created["path"])
    assert loaded["feature"] == "watchlist"
    assert loaded["label"] == "capture"
    assert loaded["stats"]["count"] == 2


def test_single_capture_progress_tracks_items(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ts = datetime(2026, 3, 16, 9, 35, 0, tzinfo=timezone.utc)
    ops = FakeSyncOps(
        {
            "watchlist": [
                {"id": "m1", "type": "movie", "title": "Arrival"},
                {"id": "s1", "type": "show", "title": "Dark"},
            ]
        }
    )

    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, ts)

    created = snapshots.create_snapshot("PLEX", "watchlist", cfg={"version": "test"}, progress_id="test-progress-single")
    progress = snapshots.get_capture_progress("test-progress-single")

    assert created["ok"] is True
    assert progress is not None
    assert progress["done"] is True
    assert progress["stage"] == "done"
    assert progress["percent"] == 100
    assert progress["current_feature"] == "watchlist"
    assert progress["items_done"] == 2


def test_capture_activity_updates_progress_message() -> None:
    import services.snapshots as snapshots

    snapshots._capture_progress_start("activity-test", provider="PLEX", instance="default", feature="history", feature_total=4)
    snapshots.record_capture_activity(
        "activity-test",
        provider="PLEX",
        feature="history",
        event="live_watched.section",
        fields={"section_title": "Kids", "rows_returned": 33, "rows_seen": 33, "totalSize": 33},
    )
    progress = snapshots.get_capture_progress("activity-test")

    assert progress is not None
    assert progress["activity_seq"] == 1
    assert progress["current_feature"] == "history"
    assert progress["feature_items"] == 33
    assert progress["message"] == "Scanning Kids: 33 returned / 33 seen / 33 total"


def test_background_capture_job_finishes_with_result_path(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ts = datetime(2026, 3, 16, 9, 40, 0, tzinfo=timezone.utc)
    ops = FakeSyncOps({"watchlist": [{"id": "m1", "type": "movie", "title": "Arrival"}]})
    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, ts)

    job = snapshots.start_capture_job("PLEX", "watchlist", cfg={"version": "test"}, progress_id="test-job")

    assert job["ok"] is True
    assert job["progress_id"] == "test-job"
    progress = None
    for _ in range(50):
        progress = snapshots.get_capture_progress("test-job")
        if progress and progress.get("done"):
            break
        time.sleep(0.02)

    assert progress is not None
    assert progress["done"] is True
    assert progress["ok"] is True
    assert progress["result_path"].endswith("__watchlist__capture.json")


def test_full_capture_bundle(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ts = datetime(2026, 3, 16, 10, 0, 0, tzinfo=timezone.utc)
    ops = FakeSyncOps(
        {
            "watchlist": [{"id": "m1", "type": "movie", "title": "Heat"}],
            "ratings": [{"id": "m1", "type": "movie", "title": "Heat", "rating": 9}],
            "history": [{"id": "e1", "type": "episode", "title": "Pilot"}],
        }
    )

    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, ts)

    created = snapshots.create_snapshot("PLEX", "all", label="nightly", cfg={"version": "test"})

    assert created["ok"] is True
    assert created["feature"] == "all"
    assert created["label"] == "nightly"
    assert created["stats"]["count"] == 3
    assert created["stats"]["features"] == {"watchlist": 1, "ratings": 1, "history": 1}

    child_paths = {child["feature"]: child["path"] for child in created["children"] if "path" in child}
    assert set(child_paths) == {"watchlist", "ratings", "history"}

    bundle = snapshots.read_snapshot(created["path"])
    assert bundle["feature"] == "all"
    assert len(bundle["children"]) == 3

    listed_paths = {row["path"] for row in snapshots.list_snapshots()}
    assert created["path"] in listed_paths
    assert set(child_paths.values()).issubset(listed_paths)


class _EndAwareOps(FakeSyncOps):
    def __init__(self, feature_rows: dict[str, list[dict]], configured: bool = True) -> None:
        super().__init__(feature_rows)
        self.configured = configured
        self.calls: list[str] = []

    def is_configured(self, _cfg: dict) -> bool:
        return self.configured

    def build_index(self, cfg: dict, *, feature: str) -> dict[str, dict]:
        self.calls.append(feature)
        return super().build_index(cfg, feature=feature)

    def capture_done(self) -> None:
        self.calls.append("done")


def test_provider_hears_once_when_a_full_capture_ends(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ops = _EndAwareOps({"watchlist": [{"id": "m1", "type": "movie"}], "ratings": [{"id": "m1", "type": "movie", "rating": 9}]})
    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, datetime(2026, 3, 16, 10, 0, 0, tzinfo=timezone.utc))

    assert snapshots.create_snapshot("PLEX", "all", cfg={"version": "test"})["ok"] is True
    assert ops.calls == ["watchlist", "ratings", "done"]


def test_provider_hears_when_a_capture_fails(tmp_path: Path, monkeypatch) -> None:
    import pytest
    import services.snapshots as snapshots

    ops = _EndAwareOps({"watchlist": []}, configured=False)
    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, datetime(2026, 3, 16, 10, 0, 0, tzinfo=timezone.utc))

    with pytest.raises(ValueError):
        snapshots.create_snapshot("PLEX", "watchlist", cfg={"version": "test"})
    assert ops.calls == ["done"]


def test_failed_capture_never_keeps_an_api_key(tmp_path: Path, monkeypatch) -> None:
    from services import snapshots

    def boom(*_args, **_kwargs):
        raise RuntimeError("Max retries exceeded with url: /api/lists?api_key=SECRET123&page=1")

    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, FakeSyncOps({"watchlist": []}), datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc))
    monkeypatch.setattr(snapshots, "_create_single_snapshot", boom)

    result = snapshots.create_snapshot("PLEX", "all", cfg={"version": "test"})
    saved = (snapshots._snapshots_dir() / result["path"]).read_text(encoding="utf-8")
    with pytest.raises(RuntimeError):
        snapshots.create_snapshot("PLEX", "watchlist", cfg={"version": "test"}, progress_id="leak-check")
    progress = snapshots.get_capture_progress("leak-check")

    assert result["ok"] is False and "Max retries exceeded" in saved
    assert "SECRET123" not in saved + str(result) + str(progress)


def test_full_capture_progress_tracks_feature_total(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ts = datetime(2026, 3, 16, 10, 5, 0, tzinfo=timezone.utc)
    ops = FakeSyncOps(
        {
            "watchlist": [{"id": "m1", "type": "movie", "title": "Heat"}],
            "ratings": [{"id": "m1", "type": "movie", "title": "Heat", "rating": 9}],
            "history": [{"id": "e1", "type": "episode", "title": "Pilot"}],
        }
    )

    _patch_snapshot_env(monkeypatch, snapshots, tmp_path, ops, ts)

    created = snapshots.create_snapshot("PLEX", "all", label="nightly", cfg={"version": "test"}, progress_id="test-progress-all")
    progress = snapshots.get_capture_progress("test-progress-all")

    assert created["ok"] is True
    assert progress is not None
    assert progress["done"] is True
    assert progress["feature_total"] == 3
    assert progress["total_items"] == 3


def test_capture_retention_keeps_newest(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    ops = FakeSyncOps({"watchlist": [{"id": "m1", "type": "movie", "title": "Heat"}]})
    _patch_snapshot_env(
        monkeypatch,
        snapshots,
        tmp_path,
        ops,
        datetime(2026, 3, 16, 10, 0, 0, tzinfo=timezone.utc),
    )

    stamps = [
        datetime(2026, 3, 14, 10, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 3, 15, 10, 0, 0, tzinfo=timezone.utc),
        datetime(2026, 3, 16, 10, 0, 0, tzinfo=timezone.utc),
    ]
    paths: list[str] = []
    for ts in stamps:
        monkeypatch.setattr(snapshots, "_utc_now", lambda ts=ts: ts)
        created = snapshots.create_snapshot("PLEX", "watchlist", label=ts.strftime("%Y-%m-%d"), cfg={"version": "test"})
        paths.append(created["path"])

    monkeypatch.setattr(snapshots, "_utc_now", lambda: datetime(2026, 3, 16, 12, 0, 0, tzinfo=timezone.utc))
    cleaned = snapshots.enforce_capture_retention(
        "PLEX",
        "watchlist",
        instance_id="default",
        max_captures=2,
        auto_delete_old=True,
    )

    assert cleaned["ok"] is True
    assert paths[0] in cleaned["deleted"]

    remaining = {row["path"] for row in snapshots.list_snapshots()}
    assert paths[0] not in remaining
    assert {paths[1], paths[2]}.issubset(remaining)


def test_delete_all_captures_preserves_unrelated_files(tmp_path: Path, monkeypatch) -> None:
    import services.snapshots as snapshots

    monkeypatch.setattr(snapshots, "CONFIG", tmp_path)
    capture_root = tmp_path / "snapshots"
    first_day = capture_root / "2026-03-15"
    second_day = capture_root / "2026-03-16"
    first_day.mkdir(parents=True)
    second_day.mkdir(parents=True)

    capture_paths = [
        first_day / "first.json",
        first_day / "second.json",
        second_day / "third.json",
    ]
    for path in capture_paths:
        path.write_text("{}", encoding="utf-8")

    keep = capture_root / "README.txt"
    keep.write_text("not a capture", encoding="utf-8")

    result = snapshots.delete_all_snapshots()

    assert result["ok"] is True
    assert result["deleted_count"] == 3
    assert result["summary"] == {
        "removed_files": 3,
        "removed_items": 0,
        "freed_bytes": 6,
    }
    assert all(not path.exists() for path in capture_paths)
    assert keep.exists()
    assert not first_day.exists()
    assert not second_day.exists()


@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
def test_restore_api_refuses_a_dry_run_and_never_restores(monkeypatch, dry_run, background):
    from api import snapshotsAPI as api

    started = []
    monkeypatch.setattr(api, "load_config", lambda: {})
    monkeypatch.setattr(api, "read_snapshot", lambda _path: {"provider": "PLEX"})
    monkeypatch.setattr(api, "_snapshot_allowed", lambda *_args: True)
    monkeypatch.setattr(api, "user_can_access_instance", lambda *_args: True)
    monkeypatch.setattr(api, "request_user", lambda _request: None)
    monkeypatch.setattr(api, "restore_snapshot", lambda path, **_kw: started.append(path) or {"ok": True})
    monkeypatch.setattr(api, "start_restore_job", lambda path, **_kw: started.append(path) or {"progress_id": "job"})

    response = api.api_snapshots_restore({"path": "a.json", "dry_run": dry_run, "background": background}, None)

    assert started == ([] if dry_run else ["a.json"])
    assert response.status_code == (400 if dry_run else 202 if background else 200)
    if dry_run:
        assert b"snapshot_restore_dry_run_unsupported" in response.body
