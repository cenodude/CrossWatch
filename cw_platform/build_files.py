# cw_platform/build_files.py
# CrossWatch - Build information
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

APP_DIR = Path(__file__).resolve().parent.parent
LIST_NAME = ".build-files.json"
_SUFFIXES = frozenset({".py", ".js", ".mjs", ".css", ".html", ".json", ".sh"})
_SKIP_DIRS = frozenset({"__pycache__", "node_modules"})
_NAME_LIMIT = 200
_LOCK = threading.Lock()
_CHECK: dict[str, Any] = {"thread": None, "mark": ""}


def _digest(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _stamp(path: Path) -> list[int]:
    info = path.stat()
    return [info.st_size, int(info.st_mtime)]


def scan(root: Path, built: Mapping[str, str] | None = None, stamps: Mapping[str, Any] | None = None) -> dict[str, str]:
    found: dict[str, str] = {}
    for folder, dirs, names in os.walk(root):
        dirs[:] = [name for name in dirs if name not in _SKIP_DIRS and not name.startswith(".")]
        for name in names:
            path = Path(folder) / name
            if name == LIST_NAME or path.suffix.lower() not in _SUFFIXES:
                continue
            key = path.relative_to(root).as_posix()
            try:
                same = bool(built and stamps and key in built and stamps.get(key) == _stamp(path))
                found[key] = built[key] if built and same else _digest(path)
            except OSError:
                found[key] = "unreadable"
    return dict(sorted(found.items()))


def fingerprint(files: Mapping[str, str]) -> str:
    text = "".join(f"{name}\0{digest}\n" for name, digest in sorted(files.items()))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]


def write_list(root: Path = APP_DIR) -> str:
    files = scan(root)
    mark = fingerprint(files)
    stamps = {name: _stamp(root / name) for name in files}
    (root / LIST_NAME).write_text(json.dumps({"fingerprint": mark, "files": files, "stamps": stamps}) + "\n", encoding="utf-8")
    return mark


def compare(root: Path = APP_DIR, *, quick: bool = False) -> dict[str, Any]:
    try:
        data = json.loads((root / LIST_NAME).read_text(encoding="utf-8"))
        built = {str(name): str(digest) for name, digest in data["files"].items()}
        stamps = dict(data.get("stamps") or {}) if quick else None
    except FileNotFoundError:
        return {"status": "no_list"}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return {"status": "unreadable_list"}
    running = scan(root, built, stamps)
    modified = [name for name, digest in built.items() if name in running and running[name] != digest]
    added = [name for name in running if name not in built]
    missing = [name for name in built if name not in running]
    total = len(modified) + len(added) + len(missing)
    return {
        "status": "changed" if total else "original",
        "fingerprint": fingerprint(built),
        "changed_files": total,
        "modified": modified[:_NAME_LIMIT],
        "added": added[:_NAME_LIMIT],
        "missing": missing[:_NAME_LIMIT],
    }


def _check() -> None:
    try:
        result = compare(quick=True)
    except Exception:
        result = {"status": "error"}
    status = result["status"]
    marks = {"original": "", "no_list": "+src", "changed": f"+{result.get('changed_files')}"}
    _CHECK["mark"] = marks.get(status, "+unknown")


def start() -> threading.Thread:
    with _LOCK:
        if _CHECK["thread"] is None:
            _CHECK["thread"] = threading.Thread(target=_check, name="build-files", daemon=True)
            _CHECK["thread"].start()
        return _CHECK["thread"]


def version_mark(wait: float = 5.0) -> str:
    start().join(wait)
    return str(_CHECK["mark"])


if __name__ == "__main__":
    print(f"Build files: {write_list()}")
