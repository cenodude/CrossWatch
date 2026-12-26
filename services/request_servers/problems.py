# services/request_servers/problems.py
# CrossWatch - Why a download is stuck and what helps
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

RETRY = "retry"
REMOVE = "remove"
MANUAL = ""
NO_METADATA = ("metadata", RETRY)

_RULES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("dangerous", RETRY, ("potentially dangerous file", "executable file", "rejected extension")),
    ("space", MANUAL, ("not enough free space", "not enough space", "no space left", "disk full", "disk is full", "unpack status: space")),
    ("path", MANUAL, ("remote path mapping", "path does not exist or is not accessible", "not a valid local path", "intermediate path", "path matches client base download directory")),
    ("client", MANUAL, ("unable to communicate", "unable to connect", "download client unavailable")),
    ("import", MANUAL, ("failed to import",)),
    ("unknown", MANUAL, ("is reporting an error", "is reporting missing files", "with dht disabled")),
    ("already", REMOVE, ("not an upgrade", "not a quality revision upgrade", "not a custom format upgrade", "already imported", "contains more episodes than this file")),
    ("match", MANUAL, (
        "matched to series by id", "matched to movie by id", "title mismatch", "unable to parse", "unexpected considering", "not found in the grabbed release",
        "manually import", "wasn't grabbed by", "unknown series", "unknown movie", "invalid season or episode", "have individual episode mappings",
    )),
    ("waiting", MANUAL, ("still being unpacked", "tba title", "does not have a title", "locked file")),
    ("files", RETRY, (
        "no files found are eligible", "missing files", "found archive file", "sample", "no audio tracks", "unsupported extension", "invalid video file",
        "partial season packs", "no files to import", "were not imported or missing from the release", "split into multiple files",
    )),
    ("metadata", RETRY, ("metadata",)),
    ("stalled", RETRY, (
        "stalled", "no connections", "vastgelopen zonder verbindingen", "ohne verbindung stehen geblieben", "无连接而停止", "無連線而停止", "bloqué sans aucune connexion",
        "parada sin conexiones", "parado sem conexões", "utknęło bez połączeń", "нет соединений", "bağlantı kesildi",
    )),
    ("failed", RETRY, ("unpacking failed", "unpack failed", "repair failed", "par2", "aborted", "failed")),
)
_FAILED_STATES = frozenset({"failed", "failedpending"})
_IMPORT_STATES = frozenset({"importblocked", "importpending"})


def explain(text: str, state: str, status: str) -> tuple[str, str]:
    message, state, status = text.lower(), state.lower(), status.lower()
    for code, fix, marks in _RULES:
        if any(mark in message for mark in marks):
            return code, fix
    if status == "downloadclientunavailable":
        return "client", MANUAL
    if status == "failed" or state in _FAILED_STATES:
        return "failed", RETRY
    if state in _IMPORT_STATES:
        return "import", MANUAL
    return "unknown", MANUAL
