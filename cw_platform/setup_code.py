# cw_platform/setup_code.py
# CrossWatch - One-time code for the first administrator sign-in
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hmac
import re
import secrets
import threading
from typing import Any

_ALPHABET = "23456789ABCDEFGHJKMNPQRSTUVWXYZ"
_HALF = 4
_LOCK = threading.Lock()
_STATE = {"value": ""}


def _clean(value: Any) -> str:
    return re.sub(r"[^A-Z0-9]+", "", str(value or "").upper())


def _show(value: str) -> None:
    line = "=" * 60
    print(
        f"\n{line}\n  CrossWatch setup code: {value}\n"
        "  Enter it on the setup screen to create the administrator.\n"
        f"  A restart makes a new code.\n{line}\n",
        flush=True,
    )


def ready() -> str:
    with _LOCK:
        if not _STATE["value"]:
            halves = ["".join(secrets.choice(_ALPHABET) for _ in range(_HALF)) for _ in range(2)]
            _STATE["value"] = "-".join(halves)
            _show(_STATE["value"])
        return _STATE["value"]


def matches(value: Any) -> bool:
    return hmac.compare_digest(_clean(value).encode("utf-8"), _clean(ready()).encode("utf-8"))


def clear() -> None:
    with _LOCK:
        _STATE["value"] = ""
