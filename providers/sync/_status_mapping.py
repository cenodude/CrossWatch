# providers/sync/_status_mapping.py
# CrossWatch - Native status adapter contract and capability registry.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import importlib
import json
from dataclasses import dataclass
from typing import Any

from cw_platform.run_control import SyncCancelled, raise_if_cancelled
from cw_platform.status_mapping import Capabilities, Observation, ReadState, Status


ADAPTERS = ("crosswatch", "simkl", "anilist", "myanimelist", "kitsu", "punchplay", "wetrakr", "floppy", "trakt", "mdblist", "publicmetadb", "scrob", "movieparadise", "bingebase", "nuvio")
LABELS = {"watching": "Watching", "on_hold": "On hold", "dropped": "Dropped", "completed": "Completed"}
ORDER = tuple(LABELS)


def digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()


def complete_fields(value: Any, schema: dict[str, tuple[type, ...]]) -> bool:
    return isinstance(value, dict) and all(key in value and type(value[key]) in kinds for key, kinds in schema.items())


@dataclass
class Record:
    native_id: str
    media: str
    item: dict[str, Any]
    observation: Observation
    raw: dict[str, Any]


def skipped(native_id: str, media: str, item: dict[str, Any], code: str) -> Record:
    return Record(native_id, media, item, Observation(ReadState.UNKNOWN, native_status=code), {"_cw_skipped": code})


def observation(native: str, statuses: dict[str, Status], protected: Any, *, watchlisted: bool, rewatching: bool = False) -> Observation:
    status = statuses.get(native)
    if status is None:
        return Observation(ReadState.UNKNOWN, native_status=str(native or ""))
    return Observation(ReadState.PRESENT, status, native, digest(protected), watchlisted, rewatching)


def adapter_class(provider: str):
    key = str(provider).lower()
    if key not in ADAPTERS:
        return None
    return importlib.import_module(f"providers.sync.{key}._status").StatusAdapter


def provider_caps(provider: str) -> dict[str, Any]:
    cls = adapter_class(provider)
    if cls is None:
        return {}
    return {
        "opt_in": "history.use_source_status", "labels": LABELS,
        "media": {media: {
            "readable": [s for s in ORDER if Status(s) in caps.readable],
            "writable": [s for s in ORDER if Status(s) in caps.writable],
            "defaults": {s: {"include": s in {"on_hold", "dropped"} and Status(s) in caps.writable, "target": s}
                         for s in ORDER if Status(s) in caps.readable and Status(s) in caps.writable},
            "effects": cls.effects,
        } for media, caps in cls.capabilities.items()},
        "batch_writes": bool(cls.local_writes or callable(getattr(cls, "write_many", None))),
        **({"notice": cls.notice} if cls.notice else {}),
    }


class NativeStatusAdapter:
    capabilities: dict[str, Capabilities] = {}
    effects: dict[str, str] = {}
    notice = ""
    creates_missing = False
    local_writes = False

    def __init__(self, cfg: dict[str, Any]):
        self.cfg = cfg

    def read(self) -> dict[str, Record]:
        raise NotImplementedError

    def read_record(self, reference: Record) -> Record | None:
        snapshot = self.read()
        return snapshot.get(reference.native_id) or self.missing_record(reference, snapshot)

    def write(self, record: Record, desired: Status) -> None:
        raise NotImplementedError

    def missing_record(self, source: Record, snapshot: dict[str, Record]) -> Record | None:
        return None

    def skip_unidentified(self, code: str) -> None:
        self.unidentified = [*getattr(self, "unidentified", []), code]

    def blockers(self, record: Record, desired: Status) -> tuple[str, ...]:
        if record.observation.rewatching:
            return ("Rewatching entries are preserved.",)
        if desired == Status.COMPLETED:
            return ("Completed can create watched history or change dates.",)
        return ()


class StatusWriteNotSent(RuntimeError):
    pass


def write_batches(entries: list[tuple[Record, Status]], row, send, *, size: int) -> list[BaseException | None]:
    results: list[BaseException | None] = [None] * len(entries)
    groups: dict[Any, list[tuple[int, Any]]] = {}
    for index, (record, desired) in enumerate(entries):
        try:
            key, payload = row(record, desired)
        except Exception as exc:
            results[index] = exc
            continue
        groups.setdefault(key, []).append((index, payload))
    size = max(1, int(size))
    cancelled: SyncCancelled | None = None
    for key, rows in groups.items():
        for start in range(0, len(rows), size):
            part = rows[start:start + size]
            if cancelled is None:
                try:
                    raise_if_cancelled()
                except SyncCancelled as exc:
                    cancelled = exc
            if cancelled is not None:
                failed = dict.fromkeys(range(len(part)), cancelled)
            else:
                try:
                    failed = send(key, [payload for _, payload in part])
                except SyncCancelled as exc:
                    cancelled = exc
                    failed = dict.fromkeys(range(len(part)), RuntimeError("status_write_interrupted"))
                except Exception as exc:
                    failed = dict.fromkeys(range(len(part)), exc)
            for position, error in failed.items():
                results[part[position][0]] = error
    return results


def _echo_rows(value: Any):
    if isinstance(value, dict):
        if "ids" in value or "id" in value:
            yield value
            return
        for child in value.values():
            yield from _echo_rows(child)
    elif isinstance(value, (list, tuple)):
        for child in value:
            yield from _echo_rows(child)
    elif value:
        yield value


def _same_row(sent: dict[str, Any], row: dict[str, Any]) -> bool:
    if "id" in sent:
        return str(row.get("id")) == str(sent["id"])
    own, ids = sent.get("ids"), row.get("ids")
    return isinstance(own, dict) and bool(own) and isinstance(ids, dict) and all(str(ids.get(key)) == str(value) for key, value in own.items())


def echo_failures(sent: list[dict[str, Any]], error: Exception, *echoes: Any) -> dict[int, Exception]:
    rows = list(_echo_rows(echoes))
    if len(sent) == 1 and rows:
        return {0: error}
    failed: dict[int, Exception] = {}
    for row in rows:
        if isinstance(row, dict):
            failed.update(dict.fromkeys((position for position, item in enumerate(sent) if _same_row(item, row)), error))
    return failed


ANIME_CAPS = {media: Capabilities(frozenset(Status), frozenset({Status.WATCHING, Status.ON_HOLD, Status.DROPPED}))
              for media in ("movies", "shows")}
