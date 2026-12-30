# services/request_servers/attempts.py
# CrossWatch - What Autopilot tries again later, and what it says about that in the log
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections import Counter

from _logging import log
from services.request_servers import library, service
from services.request_servers.base import FAILED, NOT_SEARCHED, UNCERTAIN_CODES, Result

_SAID: dict[str, str] = {}


def say_once(rule: str, about: str, text: str, level: str = "WARN") -> None:
    key = f"{rule}:{about}"
    if _SAID.get(key, "") == text:
        return
    _SAID[key] = text
    if text:
        log(f"Autopilot ({rule}): {text}", level=level, module="DOWNLOADS")


def reset() -> None:
    _SAID.clear()


class Attempts:
    def __init__(self, rule: str) -> None:
        self.rule = rule
        self.closed: set[tuple[str, str]] = set()
        self.missed: Counter[tuple[str, str]] = Counter()

    def again(self, server: service.Server, result: Result, title: str) -> bool:
        place = library.place_of(server)
        stop = result.reason in service.STOP_AT_ONCE
        if result.outcome != FAILED or not (stop or result.reason in UNCERTAIN_CODES or result.reason == "unconfirmed"):
            self.missed.pop(place, None)
            if result.reason == NOT_SEARCHED:
                self.closed.add(place)
            return False
        self.missed[place] += 1
        if stop or self.missed[place] >= service.STOP_AFTER:
            self.closed.add(place)
        log(f"Autopilot ({self.rule}): not sent, {result.reason}, tried again later ({title}, {server.instance})", level="WARN", module=server.kind.upper())
        return True
