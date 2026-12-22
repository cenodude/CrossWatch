# tests/test_webhook_responsiveness.py
# CrossWatch - Media webhook responsiveness and event ordering
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import asyncio
import sys
import threading
from importlib import import_module
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI


@pytest.mark.parametrize("provider", ["plex", "jellyfin", "emby", "plexwatcher"])
def test_slow_webhook_keeps_api_responsive_and_preserves_order(monkeypatch, provider):
    from api import scrobbleAPI as api

    app = FastAPI()
    app.include_router(api.router)
    scheduled = []
    calls = []
    release = threading.Event()
    cfg = {"test": True}
    runtime = SimpleNamespace(_UIHostLogger=lambda *_: lambda *a, **kw: None)
    monkeypatch.setitem(sys.modules, "crosswatch", runtime)
    monkeypatch.setattr(api, "_debug_on", lambda: False)
    monkeypatch.setattr(api, "_resolve_media_webhook_request", lambda *_: (cfg, "home", None))
    monkeypatch.setattr(api, "_resolve_plexwatcher_target", lambda *_: ("global", cfg, None))
    monkeypatch.setattr(api, "_emit_scheduler_webhook_event",
                        lambda source, payload, result: scheduled.append((source, payload["id"])))

    @app.get("/probe")
    async def probe():
        return {"ok": True}

    async def check():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        loop_thread = threading.get_ident()

        def process(payload, headers, **kwargs):
            if provider == "plexwatcher":
                assert kwargs["cfg_override"] is cfg
            else:
                assert kwargs["cfg"] is cfg and kwargs["provider_instance"] == "home"
            number = payload["id"]
            calls.append((number, headers["x-event"], kwargs["raw"], threading.get_ident()))
            if number == 1:
                loop.call_soon_threadsafe(started.set)
                if threading.get_ident() != loop_thread:
                    assert release.wait(5)
            return {"ok": True, "id": number}

        if provider == "plexwatcher":
            monkeypatch.setattr(import_module("providers.scrobble.plex.watch"), "process_rating_webhook", process)
        else:
            monkeypatch.setattr(import_module(f"providers.webhooks.{provider}"), "process_webhook", process)

        other = "emby" if provider == "jellyfin" else "jellyfin"
        monkeypatch.setattr(import_module(f"providers.webhooks.{other}"), "process_webhook",
                            lambda **kwargs: {"ok": True, "id": kwargs["payload"]["id"]})

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            async def post(number):
                return await client.post(f"/webhook/{provider}", json={"id": number, "event": "media.rate"},
                                         headers={"x-event": str(number)})

            first = asyncio.create_task(post(1))
            try:
                await asyncio.wait_for(started.wait(), timeout=3)
                second = asyncio.create_task(post(2))
                await asyncio.wait({second}, timeout=0.1)
                assert (await client.get("/probe")).json() == {"ok": True}
                other_response = await asyncio.wait_for(client.post(f"/webhook/{other}", json={"id": 3}), timeout=2)
                assert other_response.json() == {"ok": True, "id": 3}
                assert scheduled == [(other, 3)]
                assert not first.done()
                assert not second.done()
                assert len(calls) == 1
            finally:
                release.set()
            responses = await asyncio.gather(first, second)
            for number, response in enumerate(responses, 1):
                assert response.status_code == 200
                assert response.json() == {"ok": True, "id": number}
                assert calls[number - 1][:3] == (number, str(number), response.request.content)
                assert calls[number - 1][3] != loop_thread
            assert scheduled[1:] == ([] if provider == "plexwatcher" else [(provider, 1), (provider, 2)])

    asyncio.run(check())


def test_cancelled_webhook_holds_its_place_until_processing_finishes():
    from api import scrobbleAPI as api

    async def check():
        request = api.Request({"type": "http", "app": FastAPI(), "headers": []})
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = threading.Event()
        order = []

        def process(payload, **kwargs):
            number = payload["id"]
            order.append(("start", number))
            if number == 1:
                loop.call_soon_threadsafe(started.set)
                assert release.wait(5)
            order.append(("finish", number))
            return {"ok": True}

        def submit(number):
            return asyncio.create_task(api._run_media_webhook(request, "plexwatcher", process, {"id": number}))

        first = submit(1)
        try:
            await asyncio.wait_for(started.wait(), timeout=3)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            queued = submit(2)
            await asyncio.sleep(0)
            queued.cancel()
            with pytest.raises(asyncio.CancelledError):
                await queued
            last = submit(3)
            await asyncio.wait({last}, timeout=0.1)
            assert order == [("start", 1)]
        finally:
            release.set()
        assert await asyncio.wait_for(last, timeout=3) == {"ok": True}
        assert order == [("start", 1), ("finish", 1), ("start", 3), ("finish", 3)]

    asyncio.run(check())
