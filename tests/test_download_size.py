# tests/test_download_size.py
# CrossWatch - Downloads are sent in blocks, not line by line or all at once
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import asyncio
import json

import pytest
from fastapi import FastAPI

from api import maintenanceAPI
from services import editor, support


def pieces(path):
    app = FastAPI()
    app.include_router(maintenanceAPI.router)
    route = next(route.path for route in maintenanceAPI.router.routes if route.path.endswith(path))
    sent = []

    async def receive():
        await asyncio.sleep(3600)

    async def send(message):
        sent.append(message)

    scope = {"type": "http", "method": "GET", "path": route, "raw_path": route.encode(), "query_string": b"", "headers": [], "http_version": "1.1",
             "scheme": "http", "server": ("test", 80), "client": ("test", 1), "root_path": ""}
    asyncio.run(asyncio.wait_for(app(scope, receive, send), 20))
    headers = dict(sent[0]["headers"])
    return sent[0]["status"], headers, [message["body"] for message in sent[1:] if message.get("body")]


@pytest.mark.parametrize("path,kind,name", [
    ("/support/state", b"application/json", b"crosswatch-state-all-"),
    ("/support/bundle", b"application/zip", b"crosswatch-support-"),
    ("/crosswatch-tracker/export", b"application/zip", b"crosswatch-tracker.zip"),
])
def test_a_download_with_many_lines_is_sent_in_blocks(config_base, monkeypatch, path, kind, name):
    payload = {"providers": {}, "wall": [{"title": f"Movie {number}"} for number in range(9000)]}
    zipped = b"PK\n" * 100_000
    monkeypatch.setattr(maintenanceAPI, "_cw", lambda: (config_base / "cache", config_base, config_base / ".cw_state", None))
    monkeypatch.setattr(maintenanceAPI, "_cw_tracker_context", lambda *_a: ("default", None))
    monkeypatch.setattr(support, "build_state", lambda _pairs: {"payload": payload, "meta": {"scope": "all"}})
    monkeypatch.setattr(support, "build_bundle", lambda *_a: zipped)
    monkeypatch.setattr(editor, "export_tracker_zip", lambda _inst: zipped)

    status, headers, sent = pieces(path)
    body = b"".join(sent)

    assert status == 200 and max(map(len, sent)) == 65536 and len(sent) == -(-len(body) // 65536) > 1
    assert (json.loads(body) == payload) if kind.endswith(b"json") else body == zipped
    assert headers[b"content-type"] == kind
    assert name in headers[b"content-disposition"]
