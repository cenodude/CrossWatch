# tests/test_api_cache_headers.py
# CrossWatch - API responses are never cached except a versioned profile picture
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import asyncio

import pytest
from fastapi.responses import Response
from starlette.requests import Request

import crosswatch

CACHED = "private, max-age=31536000, immutable"


def _run(path: str, query: str = "", headers: dict[str, str] | None = None, status: int = 200) -> Response:
    request = Request({"type": "http", "method": "GET", "path": path, "query_string": query.encode(), "headers": []})

    async def call_next(_request: Request) -> Response:
        return Response(b"x", status_code=status, headers=headers or {})

    return asyncio.run(crosswatch.cache_headers_for_api(request, call_next))


def test_a_versioned_profile_picture_stays_cached() -> None:
    assert _run("/api/profile/avatar", "ts=123", {"Cache-Control": CACHED}).headers["cache-control"] == CACHED
    assert _run("/api/profile/avatar/u1", "ts=123", {"Cache-Control": CACHED}).headers["cache-control"] == CACHED
    assert _run("/api/user-profiles/p1/avatar", "ts=123", {"Cache-Control": CACHED}).headers["cache-control"] == CACHED


@pytest.mark.parametrize("path,query,headers,status", [
    ("/api/profile/avatar", "", {"Cache-Control": CACHED}, 200),
    ("/api/profile/avatar", "ts=123", {}, 200),
    ("/api/profile/avatar", "ts=123", {"Cache-Control": CACHED}, 404),
    ("/api/pairs", "ts=123", {"Cache-Control": CACHED}, 200),
])
def test_every_other_api_response_is_not_stored(path: str, query: str, headers: dict[str, str], status: int) -> None:
    assert _run(path, query, headers, status).headers["cache-control"] == "no-store"
