# services/action_jobs.py
# CrossWatch - Background runs for editor, Quick add and list actions with progress per account
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import contextvars
import json
import logging
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from typing import Any

from fastapi import HTTPException
from starlette.responses import Response

from cw_platform.provider_instances import normalize_instance_id

_LOG = logging.getLogger("crosswatch.action_jobs")

KEEP_PER_USER = 20
FOLLOW_SECONDS = 5.0
OPS = ("add", "remove", "copy", "quick", "list_add", "list_remove", "download")
FEATURES = ("watchlist", "history", "ratings", "progress", "collection")
MESSAGES = (
    "Another provider operation is running. Try again when it finishes.",
    "Another sync is running. Try again when it finishes.",
    "The removal targets changed. Check the selection again.",
    "Selected provider instance has no matching synced records",
    "Sync pair not found for this feature",
    "Write permission required",
)

_JOBS: dict[str, dict[str, Any]] = {}
_LOCK = threading.Lock()
_CURRENT: contextvars.ContextVar[str | None] = contextvars.ContextVar("cw_action_job", default=None)
_INSIDE: contextvars.ContextVar[bool] = contextvars.ContextVar("cw_action_job_inside", default=False)


def owner(request: Any) -> str:
    from api.notificationsAPI import _user_id

    return _user_id(request)


def account_key(provider: Any, instance: Any) -> str:
    return f"{str(provider or '').strip().upper()}:{normalize_instance_id(instance or 'default')}"


def _text(value: Any, limit: int = 200) -> str:
    return value.strip()[:limit] if isinstance(value, str) else ""


def _count(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


def _href(value: Any) -> str:
    text = _text(value, 500)
    return text if text.startswith("/") and not text.startswith("//") and "\\" not in text else "/"


def _label(provider: str, instance: str) -> str:
    try:
        from cw_platform.provider_usage import provider_label

        return provider_label(provider.lower(), instance) or provider
    except Exception:
        return provider


def _accounts(raw: Any) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in raw if isinstance(raw, list) else []:
        if not isinstance(row, Mapping):
            continue
        provider = str(row.get("provider") or "").strip().upper()
        if not provider:
            continue
        instance = normalize_instance_id(row.get("instance") or "default")
        key = account_key(provider, instance)
        out.setdefault(key, {"key": key, "provider": provider, "instance": instance, "label": _label(provider, instance),
                             "state": "waiting", "phase": "", "done": 0, "total": 0})
    return out


def _prune(user: str) -> None:
    mine = [job for job in _JOBS.values() if job["owner"] == user and job["state"] != "running"]
    mine.sort(key=lambda job: job["started_at"])
    for job in mine[:max(0, len(mine) - KEEP_PER_USER + 1)]:
        _JOBS.pop(job["id"], None)


def start(request: Any, payload: Mapping[str, Any], run: Callable[[dict[str, Any]], Any], *, stale_views: bool = False, audit: str = "") -> dict[str, Any] | None:
    meta = payload.get("background")
    if not isinstance(meta, Mapping):
        return None
    user = owner(request)
    if not user:
        raise HTTPException(403, "Unauthorized")
    body = {key: value for key, value in payload.items() if key != "background"}
    op = meta.get("op") if meta.get("op") in OPS else "add"
    feature = meta.get("feature") if meta.get("feature") in FEATURES else ""
    job = {
        "id": uuid.uuid4().hex, "owner": user, "op": op, "feature": feature, "count": _count(meta.get("count")),
        "title": _text(meta.get("title")), "list": _text(meta.get("list")), "href": _href(meta.get("href")),
        "state": "running", "status": 0, "error": "", "result": None, "accounts": _accounts(meta.get("accounts")),
        "started_at": time.time(), "finished_at": None, "seen": False, "followed": time.time(),
    }
    with _LOCK:
        _prune(user)
        _JOBS[job["id"]] = job
    try:
        request.state.cw_background_job = job["id"]
    except Exception:
        pass
    context = contextvars.copy_context()
    thread = threading.Thread(target=context.run, args=(_work, job["id"], run, body, stale_views, request, audit), daemon=True, name="cw-action-job")
    thread.start()
    with _LOCK:
        return {"ok": True, "job": _view(job)}


def _unpack(out: Any) -> tuple[int, Any]:
    if isinstance(out, Response):
        try:
            data = json.loads(bytes(out.body or b"null"))
        except Exception:
            data = None
        return int(out.status_code or 200), data
    return 200, out


def _result_rows(result: Any) -> list[Mapping[str, Any]]:
    rows = result.get("results") if isinstance(result, Mapping) else None
    return [row for row in rows if isinstance(row, Mapping)] if isinstance(rows, list) else []


def _audit(request: Any, area: str, status: int, job_id: str) -> None:
    user = getattr(getattr(request, "state", None), "cw_user", None)
    if not area or not isinstance(user, Mapping):
        return
    try:
        from cw_platform.event_archive.audit import record_audit

        record_audit(
            "api_action", actor=user, request=request, status="success" if 200 <= status < 400 else "failed",
            target_type=area, target_id=str(getattr(getattr(request, "url", None), "path", "") or ""),
            message=f"{user.get('username') or 'User'} used {area.replace('_', ' ')}",
            fields={"method": "POST", "status_code": status, "job": job_id}, source_kind="api",
        )
    except Exception:
        pass


def _work(job_id: str, run: Callable[[dict[str, Any]], Any], body: dict[str, Any], stale_views: bool, request: Any = None, audit: str = "") -> None:
    _CURRENT.set(job_id)
    status, result, error = 500, None, ""
    try:
        status, result = _unpack(run(body))
        if status >= 400 and isinstance(result, Mapping):
            error = _text(result.get("error") or result.get("detail"), 300)
    except HTTPException as exc:
        status = int(exc.status_code)
        error = next((text for text in MESSAGES if text == exc.detail), "")
    except Exception:
        _LOG.exception("Background action %s failed", job_id)
        status, error = 500, ""
    if stale_views:
        try:
            from services import profile_history_store

            profile_history_store.edited()
        except Exception:
            pass
        try:
            from services.view_cache import CACHES

            for cache in CACHES:
                cache.mark_stale()
        except Exception:
            pass
    _audit(request, audit, status, job_id)
    rows = {account_key(row.get("provider"), row.get("instance")): row for row in _result_rows(result)}
    with _LOCK:
        job = _JOBS.get(job_id)
        if job is None:
            return
        failed = status >= 400
        whole_ok = isinstance(result, Mapping) and result.get("ok") is not False
        for key, acc in job["accounts"].items():
            row = rows.get(key)
            if row is not None:
                acc["state"] = "done" if row.get("ok") is not False else "issues"
            elif acc["state"] in ("waiting", "running"):
                acc["state"] = "failed" if failed else "done" if whole_ok else "issues"
        job.update(state="failed" if failed else "done", status=status, error=error, result=result, finished_at=time.time())


def _current() -> dict[str, Any] | None:
    job_id = _CURRENT.get()
    return _JOBS.get(job_id) if job_id else None


def _account(job: dict[str, Any], identity: tuple[str, str]) -> dict[str, Any]:
    key = account_key(*identity)
    acc = job["accounts"].get(key)
    if acc is None:
        provider, instance = str(identity[0]).upper(), normalize_instance_id(identity[1])
        acc = job["accounts"][key] = {"key": key, "provider": provider, "instance": instance,
                                      "label": _label(provider, instance), "state": "waiting", "phase": "", "done": 0, "total": 0}
    return acc


def account_run(identity: tuple[str, str], run: Callable[[tuple[str, str]], Any]) -> Any:
    if _CURRENT.get() is None or _INSIDE.get():
        return run(identity)
    with _LOCK:
        job = _current()
        if job is not None:
            _account(job, identity)["state"] = "running"
    token = _INSIDE.set(True)
    try:
        result = run(identity)
    finally:
        _INSIDE.reset(token)
    entry = result[0] if isinstance(result, tuple) and result else result
    with _LOCK:
        job = _current()
        if job is not None:
            _account(job, identity)["state"] = "issues" if isinstance(entry, Mapping) and entry.get("ok") is False else "done"
    return result


def stop(request: Any, job_id: str) -> bool:
    user = owner(request)
    with _LOCK:
        job = _JOBS.get(str(job_id or ""))
        if job is None or not user or job["owner"] != user or job["state"] != "running":
            return False
        job["stop"] = True
        return True


def stopping() -> bool:
    with _LOCK:
        return bool((_current() or {}).get("stop"))


def account_step(identity: tuple[str, str], done: int | None = None, total: int | None = None, phase: str | None = None) -> None:
    if _CURRENT.get() is None:
        return
    with _LOCK:
        job = _current()
        if job is not None:
            acc = _account(job, identity)
            if done is not None:
                acc["done"] = _count(done)
            if total is not None:
                acc["total"] = _count(total)
            if phase is not None:
                acc["phase"] = _text(phase, 20)


def _view(job: Mapping[str, Any], *, result: bool = True) -> dict[str, Any]:
    out = {key: job[key] for key in ("id", "op", "feature", "count", "title", "list", "href", "state", "status", "error", "started_at", "finished_at")}
    out["accounts"] = [dict(acc) for acc in job["accounts"].values()]
    if result and job["state"] != "running":
        out["result"] = job["result"]
    return out


def get(request: Any, job_id: str, *, follow: bool = False, away: bool = False) -> dict[str, Any] | None:
    user = owner(request)
    with _LOCK:
        job = _JOBS.get(str(job_id or ""))
        if job is None or not user or job["owner"] != user:
            return None
        if away:
            job.update(followed=0.0, seen=False)
        elif follow:
            job["followed"] = time.time()
            if job["state"] != "running":
                job["seen"] = True
        return _view(job)


def for_bell(user: str, *, now: float | None = None) -> list[dict[str, Any]]:
    now = time.time() if now is None else now
    with _LOCK:
        jobs = [job for job in _JOBS.values() if job["owner"] == user]
        shown = [_view(job, result=False) | {"result_ok": isinstance(job["result"], Mapping) and job["result"].get("ok") is not False}
                 for job in jobs
                 if now - job["followed"] >= FOLLOW_SECONDS and (job["state"] == "running" or not job["seen"])]
    return sorted(shown, key=lambda job: job["started_at"], reverse=True)


def reset() -> None:
    with _LOCK:
        _JOBS.clear()
