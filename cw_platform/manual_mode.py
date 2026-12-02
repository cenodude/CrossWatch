# cw_platform/manual_mode.py
# CrossWatch - Manual mode scoped to the Quick add, Hub or Editor action that writes to one account
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True)
class ManualScope:
    provider: str
    instance: str = ""
    feature: str = ""


_SCOPE: ContextVar[ManualScope | None] = ContextVar("cw_manual_scope", default=None)


@contextmanager
def manual(provider: str, instance: str = "", feature: str = "") -> Iterator[None]:
    scope = ManualScope(str(provider or "").strip().upper(), str(instance or "").strip(), str(feature or "").strip().lower())
    token = _SCOPE.set(scope)
    try:
        yield
    finally:
        _SCOPE.reset(token)


def current() -> ManualScope | None:
    return _SCOPE.get()


def active(provider: str) -> bool:
    scope = _SCOPE.get()
    return scope is not None and scope.provider == str(provider or "").strip().upper()
