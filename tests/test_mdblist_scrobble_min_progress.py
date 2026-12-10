# tests/test_mdblist_scrobble_min_progress.py
# CrossWatch - MDBList scrobble calls carry the user watched threshold
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

import pytest

from providers.scrobble.mdblist import sink


@pytest.mark.parametrize(
    ("scrobble", "expected"),
    [
        ({}, 90),
        ({"mdblist": {"watched_at": 95}}, 95),
        ({"mdblist": {"watched_at": 70}}, 70),
        ({"mdblist": {"watched_at": 40}}, 50),
        ({"trakt": {"watched_at": 85.6}}, 86),
        ({"mdblist": {"watched_at": 100}}, 100),
    ],
)
def test_min_progress_follows_user_threshold(scrobble: dict[str, Any], expected: int) -> None:
    assert sink._min_progress({"scrobble": scrobble}) == expected


def test_post_sends_min_progress_as_query(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class Auth:
        def request_with_auth(self, provider: str, session: Any, method: str, url: str, **kwargs: Any) -> Any:
            seen.update(kwargs, url=url)
            return None

    monkeypatch.setattr(sink, "_provider_auth", lambda: Auth())
    target = sink.MDBListSink.__new__(sink.MDBListSink)
    target._instance_id = "default"

    target._post("/scrobble/pause", {"progress": 85.0}, "key", {"scrobble": {"mdblist": {"watched_at": 92}}})

    assert seen["url"].endswith("/scrobble/pause")
    assert seen["params"] == {"apikey": "key", "min_progress": 92}
    assert "min_progress" not in seen["json"]
