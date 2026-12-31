# services/provider_copies.py
# CrossWatch - Saved provider data that a sync reset has to read again
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

ACCOUNT_COPIES: dict[str, tuple[tuple[str, str], ...]] = {
    "BINGEBASE": (("state/bingebase", "*.json"),),
    "EMBY": ((".cw_state", "emby_history_gate.*.json"),),
    "FLICKLIST": ((".cw_state", "flicklist_history.cache.*.json"),),
    "FLOPPY": ((".cw_state", "floppy.list.*.json"), (".cw_state", "floppy.history.*.json")),
    "JELLYFIN": ((".cw_state", "jellyfin_history_gate.*.json"),),
    "MOVIEPARADISE": (("state/movieparadise", "*.json"),),
    "NUVIO": ((".cw_state", "nuvio_feed.*.json"),),
    "PUNCHPLAY": ((".cw_state/punchplay", "feed.*.json"),),
    "SCROB": ((".cw_state", "scrob.history.*.json"),),
    "SILO": ((".cw_state", "silo_library.*.json"),),
    "SIMKL": ((".cw_state", "simkl.status_mapping.all_items.*.json"),),
    "STREMIO": ((".cw_state", "stremio_library.*.json"),),
    "TOFA": ((".cw_state", "tofa_library.*.json"), (".cw_state", "tofa_feed_*.json")),
    "TRAKT": ((".cw_state", "trakt_status.*.json"),),
    "WETRAKR": (("state/wetrakr", "*.json"),),
}
PAIR_COPIES = (
    "emby_history.emby.blackbox.*.json",
    "emby_history.shadow.*.json",
    "jellyfin_history.shadow.*.json",
    "jellyfin_ratings.shadow.*.json",
    "mdblist_collection.shadow.*.json",
    "mdblist_dropped.index.*.json",
    "mdblist_history.events.*.json",
    "mdblist_ratings.index.*.json",
    "mdblist_status.lists.*.json",
    "mdblist_watchlist.shadow.*.json",
    "simkl.progress.shadow.*.json",
    "simkl.ratings.shadow.*.json",
    "simkl.watchlist.shadow.*.json",
    "simkl_dropped.index.*.json",
    "trakt_collection.shadow.*.json",
    "trakt_dropped.index.*.json",
    "trakt_progress.index.*.json",
    "trakt_ratings.index.*.json",
    "trakt_watchlist.shadow.*.json",
)
OWN_FOLDERS = frozenset({"state/bingebase", "state/movieparadise", "state/wetrakr"})
KEEPS_DROPPED_TITLES = frozenset({"BINGEBASE"})


def is_pair_copy(name: str) -> bool:
    return any(fnmatch(name, pattern) for pattern in PAIR_COPIES)


def account_copies(config_dir: str | Path, providers: Iterable[str] | None = None) -> list[Path]:
    wanted = ACCOUNT_COPIES if providers is None else {str(name).strip().upper() for name in providers} & ACCOUNT_COPIES.keys()
    return sorted(path for provider in wanted for folder, pattern in ACCOUNT_COPIES[provider]
                  for path in (Path(config_dir) / folder).glob(pattern)
                  if path.is_file() and (folder not in OWN_FOLDERS or "." not in path.stem))


def pair_copies(state_dir: str | Path) -> list[Path]:
    root = Path(state_dir)
    return sorted(path for path in root.iterdir() if path.is_file() and is_pair_copy(path.name)) if root.is_dir() else []


def _providers(pair: Any) -> set[str]:
    return {str(pair.get(side) or "").strip().upper() for side in ("source", "target")} - {""} if isinstance(pair, Mapping) else set()


def pair_account_copies(config_dir: str | Path, cfg: Mapping[str, Any], pair_id: str, features: Iterable[str]) -> list[Path]:
    from cw_platform.orchestrator._pairs import _feature_list_for_pair

    pairs = cfg.get("pairs")
    reset = set(features)
    mine: set[str] = set()
    others: set[str] = set()
    for pair in pairs if isinstance(pairs, list) else []:
        own = isinstance(pair, Mapping) and str(pair.get("id") or "") == str(pair_id)
        if own:
            mine.update(_providers(pair))
        if not own or {name.strip().lower() for name in _feature_list_for_pair(pair)} - reset:
            others.update(_providers(pair))
    return account_copies(config_dir, mine - (KEEPS_DROPPED_TITLES & others))


def remove(paths: Iterable[Path]) -> dict[str, Any]:
    out: dict[str, Any] = {"files": [], "bytes": 0, "errors": []}
    for path in paths:
        try:
            size = path.stat().st_size
            path.unlink()
        except FileNotFoundError:
            continue
        except OSError as exc:
            out["errors"].append(f"{path.name}: {type(exc).__name__}")
            continue
        out["files"].append(path.name)
        out["bytes"] += size
    return out
