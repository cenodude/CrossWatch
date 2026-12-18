#!/usr/bin/env python3
# /scripts/fix_nested_tracker_profiles.py
# CrossWatch - Merges CW Tracker profile stores that the watcher wrote one folder too deep back into the profile (issue #2109)
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from cw_platform.config_base import CONFIG_BASE, load_config
from cw_platform.history_events import history_epoch_from_item
from cw_platform.id_map import canonical_key
from cw_platform.provider_instances import build_provider_config_view, crosswatch_profile_root, normalize_instance_id
from cw_platform.tracker_store import DB_NAME, TrackerStore
from providers.scrobble.routes import tracker_rewatch_window_hours
from providers.sync._mod_CROSSWATCH import CROSSWATCHModule

MERGED = ("history", "progress", "ratings")
NO_LOOKUPS = ("tmdb", "metadata")
ISSUE = "https://github.com/cenodude/CrossWatch/issues/2109"
WARNING = (
    f"WARNING: this script repairs the nested CW Tracker profile folders from issue #2109 ({ISSUE}).\n"
    "Only run it if that issue affects you, and only after updating CrossWatch to a version with the fix.\n"
    "It changes your tracker data. Make a backup first and do not run it while a sync is running."
)
DESCRIPTION = (
    "Repair for issue #2109. Finds CW Tracker profile stores that the watcher wrote to profiles/<profile>/profiles/<profile>/ "
    "and merges their history, progress and ratings into the profile. "
    "Update CrossWatch first, otherwise the watcher keeps writing to the nested folder. "
    "Without --apply nothing is changed."
)


def nested_stores(root: Path, name: str) -> tuple[list[Path], list[Path]]:
    stores: list[Path] = []
    extras: list[Path] = []
    level = root
    while True:
        holder = level / "profiles"
        if not holder.is_dir():
            break
        extras.extend(entry for entry in holder.iterdir() if entry.name != name)
        level = holder / name
        if not level.is_dir():
            break
        if (level / DB_NAME).is_file():
            stores.append(level)
    return stores, extras


def _base_view(cfg: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in cfg.items() if key not in NO_LOOKUPS}


def _reader(cfg: Mapping[str, Any], root: Path) -> CROSSWATCHModule:
    return CROSSWATCHModule({
        **_base_view(cfg),
        "crosswatch": {"root_dir": str(root), "connected": True},
        "_cw_readonly": True,
        "_cw_current_state_only": True,
        "_cw_history_rewatches": True,
    })


def _writer(cfg: Mapping[str, Any], name: str, root: Path) -> CROSSWATCHModule:
    view = build_provider_config_view(_base_view(cfg), "crosswatch", name)
    if Path(str((view.get("crosswatch") or {}).get("root_dir") or "")) != root:
        raise RuntimeError(f"profile {name} does not resolve to {root}")
    return CROSSWATCHModule({
        **view,
        "_cw_history_rewatches": True,
        "_cw_history_rewatch_window": tracker_rewatch_window_hours(cfg) * 3600,
    })


def _items(reader: CROSSWATCHModule, feature: str) -> list[dict[str, Any]]:
    return [dict(item) for item in reader.build_index(feature).values()]


def _last_plays(reader: CROSSWATCHModule) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in reader.build_index("history").values():
        key = canonical_key(item)
        epoch = history_epoch_from_item(item)
        if key and epoch is not None:
            out[key] = max(out.get(key, 0), epoch)
    return out


def _open_progress(items: list[dict[str, Any]], plays: Mapping[str, int]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for item in items:
        at = history_epoch_from_item({"watched_at": item.get("progress_at")})
        watched = plays.get(canonical_key(item) or "")
        if watched is not None and (at is None or watched >= at):
            continue
        out.append(item)
    return out


def _other_content(store: TrackerStore) -> list[str]:
    counts = store.counts()
    found = [f"{feature} ({count})" for feature, count in counts.items() if count and feature not in MERGED]
    playlists = store.read_playlists()
    if playlists:
        found.append("playlists")
    return found


def _backup(root: Path, stamp: str) -> Path | None:
    source = root / DB_NAME
    if not source.is_file():
        return None
    target = root / f"{DB_NAME}.before-merge-{stamp}"
    src = sqlite3.connect(str(source))
    try:
        dst = sqlite3.connect(str(target))
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    return target


def merge_profile(cfg: Mapping[str, Any], name: str, root: Path, *, apply: bool, stamp: str, out: Any = print) -> bool:
    stores, extras = nested_stores(root, root.name)
    if not stores:
        return True
    out(f"\nProfile {name}: {root}")
    clean = not extras
    for extra in extras:
        out(f"  not touched, unexpected entry: {extra}")
    backed_up = False
    for nested in stores:
        out(f"  nested store: {nested}")
        other = _other_content(TrackerStore(nested))
        if other:
            clean = False
            out(f"    not merged, left in place: {', '.join(other)}")
        source = _reader(cfg, nested)
        found = {feature: _items(source, feature) for feature in MERGED}
        target = _reader(cfg, root)
        plays = _last_plays(target)
        for play in found["history"]:
            key = canonical_key(play)
            epoch = history_epoch_from_item(play)
            if key and epoch is not None:
                plays[key] = max(plays.get(key, 0), epoch)
        progress = _open_progress(found["progress"], plays)
        out(f"    found: {len(found['history'])} plays, {len(found['progress'])} progress "
            f"({len(found['progress']) - len(progress)} already watched), {len(found['ratings'])} ratings")
        if not apply:
            continue
        if not backed_up:
            copy = _backup(root, stamp)
            backed_up = True
            if copy:
                out(f"    backup of the profile store: {copy}")
        writer = _writer(cfg, name, root)
        for feature, items in (("history", found["history"]), ("progress", progress), ("ratings", found["ratings"])):
            if not items:
                continue
            before = len(_reader(cfg, root).build_index(feature))
            result = writer.add(feature, items)
            after = len(_reader(cfg, root).build_index(feature))
            unresolved = len(result.get("unresolved") or [])
            if not result.get("ok") or unresolved:
                clean = False
                out(f"    {feature}: FAILED {result.get('error') or f'{unresolved} items not accepted'}")
                continue
            note = f", {result['window_merged']} within {tracker_rewatch_window_hours(cfg)}h of an existing play" if result.get("window_merged") else ""
            out(f"    {feature}: {before} -> {after} in the profile{note}")
    if not apply:
        return True
    holder = root / "profiles"
    if not clean:
        out(f"  kept {holder} because not everything in it was merged")
        return False
    done = root / f"profiles.merged-{stamp}"
    try:
        holder.rename(done)
        out(f"  moved the nested folder to {done}; delete it once the profile looks right")
    except OSError as exc:
        out(f"  merged, but could not move {holder} ({exc}); stop CrossWatch and move or delete it yourself")
        return False
    return True


def run(cfg: Mapping[str, Any], *, apply: bool, out: Any = print) -> int:
    block = cfg.get("crosswatch")
    base = block if isinstance(block, Mapping) else {}
    instances = base.get("instances")
    stamp = time.strftime("%Y%m%d-%H%M%S")
    seen = 0
    failed = 0
    for raw, profile in (instances.items() if isinstance(instances, Mapping) else ()):
        name = normalize_instance_id(raw)
        if name == "default" or not isinstance(profile, Mapping) or str(profile.get("root_dir") or "").strip():
            continue
        root = crosswatch_profile_root(base, name)
        if not nested_stores(root, root.name)[0]:
            continue
        seen += 1
        try:
            ok = merge_profile(cfg, name, root, apply=apply, stamp=stamp, out=out)
        except Exception as exc:
            ok = False
            out(f"  FAILED: {exc}")
        failed += 0 if ok else 1
    if not seen:
        out("No nested CW Tracker profile stores found.")
        return 0
    if not apply:
        out("\nNothing was changed. Run again with --apply to merge.")
        return 0
    out("\nDone." if not failed else f"\nDone, {failed} profile(s) need attention.")
    return 1 if failed else 0


def run_as_owner(path: Path, out: Any = print) -> None:
    if sys.platform == "win32":
        return
    if os.geteuid() != 0:
        return
    try:
        owner = path.stat()
    except OSError:
        return
    if owner.st_uid == 0:
        return
    os.setgroups([])
    os.setgid(owner.st_gid)
    os.setuid(owner.st_uid)
    out(f"Running as the owner of {path} (uid {owner.st_uid}) so CrossWatch can still write the files.")


def main() -> int:
    parser = argparse.ArgumentParser(description=DESCRIPTION, epilog=WARNING, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="merge the nested stores; without it the script only reports")
    args = parser.parse_args()
    os.environ.setdefault("CW_CROSSWATCH_LOG_LEVEL", "warn")
    print(WARNING)
    run_as_owner(CONFIG_BASE())
    return run(load_config(), apply=args.apply)


if __name__ == "__main__":
    raise SystemExit(main())
