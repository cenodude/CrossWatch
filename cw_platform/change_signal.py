# cw_platform/change_signal.py
# CrossWatch - notify listeners after stored state changes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import threading
from collections.abc import Callable

_LISTENERS: list[Callable[[str], None]] = []
_LOCK = threading.Lock()


def subscribe(listener: Callable[[str], None]) -> None:
    with _LOCK:
        if listener not in _LISTENERS:
            _LISTENERS.append(listener)


def unsubscribe(listener: Callable[[str], None]) -> None:
    with _LOCK:
        if listener in _LISTENERS:
            _LISTENERS.remove(listener)


def notify(kind: str) -> None:
    with _LOCK:
        listeners = list(_LISTENERS)
    for listener in listeners:
        try:
            listener(kind)
        except Exception:
            pass
