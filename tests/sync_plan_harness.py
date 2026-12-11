# tests/sync_plan_harness.py
# CrossWatch - Records sync plans, final baselines and peak memory for synthetic libraries so sync refactors can prove identical results
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import argparse
import datetime as dt
import gc
import hashlib
import json
import os
import random
import sys
import tempfile
import time
import tracemalloc
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

FEATURES = ("watchlist", "ratings", "history", "collection")
MODES = ("one-way", "two-way")


def _iso(ts: int) -> str:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _show(index: int) -> dict[str, str]:
    return {"tmdb": str(200000 + index), "imdb": f"tt{7000000 + index}", "tvdb": str(300000 + index)}


def _movie(index: int) -> dict[str, Any]:
    return {"type": "movie", "title": f"Movie {index}", "year": 1980 + index % 45,
            "ids": {"tmdb": str(500000 + index), "imdb": f"tt{8000000 + index}"}}


def build_library(size: int, seed: int = 7) -> dict[str, list[dict[str, Any]]]:
    rng = random.Random(seed)
    shows = max(2, size // 50)
    movies = max(4, size // 5)
    stamp = 1500000000
    history: list[dict[str, Any]] = []
    for s in range(shows):
        for e in range(40):
            stamp += 7919
            season, number = e // 10 + 1, e % 10 + 1
            history.append({"type": "episode", "title": f"S{season:02d}E{number:02d}", "series_title": f"Show {s}",
                            "season": season, "episode": number, "show_ids": _show(s),
                            "ids": {"tvdb": str(9000000 + s * 100 + e)}, "watched_at": _iso(stamp)})
    for m in range(movies):
        stamp += 7919
        history.append({**_movie(m), "watched_at": _iso(stamp)})
        if m % 9 == 0:
            history.append({**_movie(m), "watched_at": _iso(stamp + 86400 * 30)})
    watchlist = [{"type": "show", "title": f"Show {s}", "year": 2000 + s % 25, "ids": _show(s)} for s in range(0, shows, 2)]
    watchlist += [_movie(m) for m in range(0, movies, 3)]
    ratings = [{**_movie(m), "rating": 1 + rng.randrange(10), "rated_at": _iso(1600000000 + m * 3600)} for m in range(0, movies, 2)]
    ratings += [{"type": "show", "title": f"Show {s}", "year": 2000 + s % 25, "ids": _show(s), "rating": 1 + rng.randrange(10),
                 "rated_at": _iso(1610000000 + s * 3600)} for s in range(0, shows, 3)]
    collection = [{**_movie(m), "collected_at": _iso(1620000000 + m * 60)} for m in range(0, movies, 2)]
    return {"watchlist": watchlist, "ratings": ratings, "history": history, "collection": collection}


def mutate(library: Mapping[str, list[dict[str, Any]]], seed: int) -> dict[str, list[dict[str, Any]]]:
    rng = random.Random(seed)
    out: dict[str, list[dict[str, Any]]] = {}
    for feature, items in library.items():
        rows = [dict(item) for item in items if rng.random() >= 0.03]
        for row in rows:
            if feature == "ratings" and rng.random() < 0.02:
                row["rating"] = 1 + (int(row["rating"]) % 10)
                row["rated_at"] = _iso(1700000000 + rng.randrange(10**6))
        extra = max(1, len(items) // 20)
        for n in range(extra):
            m = 900000 + seed * 10000 + n
            if feature == "history":
                rows.append({**_movie(m), "watched_at": _iso(1700000000 + n * 600)})
                if n % 4 == 0 and rows:
                    again = dict(rng.choice(rows[: len(items)]))
                    again["watched_at"] = _iso(1710000000 + n * 600)
                    rows.append(again)
            elif feature == "ratings":
                rows.append({**_movie(m), "rating": 1 + n % 10, "rated_at": _iso(1700000000 + n * 600)})
            elif feature == "collection":
                rows.append({**_movie(m), "collected_at": _iso(1700000000 + n * 600)})
            else:
                rows.append(_movie(m))
        out[feature] = rows
    return out


class FakeOps:
    def __init__(self, provider: str, library: Mapping[str, list[dict[str, Any]]], rewatches: bool) -> None:
        self.provider = provider
        self.rewatches = rewatches
        self.calls: list[dict[str, Any]] = []
        self.data: dict[str, bytes] = {}
        self.load(library)

    def load(self, library: Mapping[str, list[dict[str, Any]]]) -> None:
        for feature in FEATURES:
            index: dict[str, Any] = {}
            for item in library.get(feature) or []:
                key = self._key(feature, item, self.rewatches)
                if key:
                    index[key] = item
            self.data[feature] = json.dumps(index, sort_keys=True).encode()

    def _key(self, feature: str, item: Mapping[str, Any], event_mode: bool) -> str:
        from cw_platform.history_events import history_sync_key
        from cw_platform.id_map import canonical_key

        if feature == "history":
            return history_sync_key(item, event_mode=event_mode)
        return canonical_key(item) or ""

    def name(self) -> str:
        return self.provider

    def label(self) -> str:
        return self.provider

    def features(self) -> Mapping[str, bool]:
        return {feature: True for feature in FEATURES}

    def capabilities(self) -> Mapping[str, Any]:
        history: dict[str, Any] = {"upsert": False, "observed_deletes": True}
        if self.rewatches:
            history["rewatches"] = {"read": True, "write": True}
        return {"features": {feature: True for feature in FEATURES}, "observed_deletes": True,
                "index_semantics": "present", "history": history}

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        return True

    def health(self, cfg: Mapping[str, Any], **_: Any) -> dict[str, Any]:
        return {"ok": True, "status": "ok", "features": {feature: True for feature in FEATURES}, "api": {}}

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> dict[str, Any]:
        return json.loads(self.data.get(feature) or b"{}")

    def _write(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], feature: str, op: str, dry_run: bool) -> dict[str, Any]:
        batch = [dict(item) for item in items]
        event_mode = bool(isinstance(cfg, Mapping) and cfg.get("_cw_history_rewatches"))
        keys = [self._key(feature, item, event_mode) for item in batch]
        self.calls.append({"feature": feature, "op": op, "items": sorted(json.dumps(item, sort_keys=True, default=str) for item in batch)})
        if not dry_run:
            index = json.loads(self.data.get(feature) or b"{}")
            for key, item in zip(keys, batch):
                stored = self._key(feature, item, self.rewatches)
                if op == "add":
                    index[stored] = item
                else:
                    index.pop(stored, None)
            self.data[feature] = json.dumps(index, sort_keys=True).encode()
        return {"ok": True, "count": len(batch), "confirmed_keys": keys, "presence_confirmed_keys": keys if op == "add" else [], "unresolved": []}

    def add(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return self._write(cfg, items, feature, "add", dry_run)

    def remove(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return self._write(cfg, items, feature, "remove", dry_run)


def _config(mode: str, rewatches: bool) -> dict[str, Any]:
    features = {feature: {"enable": True, "add": True, "remove": True} for feature in FEATURES}
    features["history"]["rewatches"] = rewatches
    return {
        "runtime": {"debug": False, "snapshot_ttl_sec": 300, "apply_chunk_size": 0, "apply_chunk_pause_ms": 0},
        "sync": {"dry_run": False, "enable_add": True, "enable_remove": True, "include_observed_deletes": True,
                 "allow_mass_delete": True, "drop_guard": False},
        "pairs": [{"id": "p1", "enabled": True, "source": "SRC", "target": "DST", "mode": mode, "features": features}],
    }


def _patch_environment(base: Path, providers: Mapping[str, Any]) -> None:
    os.environ["CONFIG_BASE"] = str(base)
    from cw_platform import config_base
    from cw_platform.orchestrator import _pairs, _pairs_blocklist, _snapshots, facade

    config_base.CONFIG = base
    facade.load_sync_providers = lambda: dict(providers)
    _snapshots.provider_configured = lambda _cfg, _name: True
    _pairs.record_health = lambda *_a, **_k: None
    _pairs_blocklist.load_blackbox_keys = lambda *_a, **_k: set()
    _pairs_blocklist.load_unresolved_keys = lambda *_a, **_k: set()


def _baselines(base: Path) -> dict[str, Any]:
    from cw_platform.orchestrator._state_store import StateStore

    state = StateStore(base).load_state() or {}
    out: dict[str, Any] = {}
    for provider, block in sorted((state.get("providers") or {}).items()):
        for feature, node in sorted((block or {}).items()):
            if isinstance(node, Mapping) and isinstance(node.get("baseline"), Mapping):
                out[f"{provider}:{feature}"] = node["baseline"].get("items") or {}
    return out


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _summary_counts(summary: Mapping[str, Any]) -> dict[str, Any]:
    return {key: summary.get(key) for key in ("added", "removed", "updated", "unresolved", "skipped") if key in summary}


def run_scenario(base: Path, mode: str, rewatches: bool, size: int, memory: bool) -> dict[str, Any]:
    from cw_platform.orchestrator.facade import Orchestrator

    library = build_library(size)
    target = {feature: items[: len(items) // 2] for feature, items in library.items()} if mode == "two-way" else {}
    src = FakeOps("SRC", library, rewatches)
    dst = FakeOps("DST", target, rewatches)
    _patch_environment(base, {"SRC": src, "DST": dst})
    cfg = _config(mode, rewatches)
    (base / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    runs: list[dict[str, Any]] = []
    for step in ("first", "unchanged", "changed"):
        if step == "changed":
            src.load(mutate(library, 11))
            if mode == "two-way":
                dst_now = {feature: list(json.loads(dst.data[feature]).values()) for feature in FEATURES}
                dst.load(mutate(dst_now, 23))
        for ops in (src, dst):
            ops.calls.clear()
        gc.collect()
        if memory:
            tracemalloc.start(1)
            before = tracemalloc.get_traced_memory()[0]
        started = time.perf_counter()
        summary = Orchestrator(cfg).run()
        seconds = round(time.perf_counter() - started, 2)
        peak_mb = None
        if memory:
            peak_mb = round((tracemalloc.get_traced_memory()[1] - before) / 1e6, 1)
            tracemalloc.stop()
        record = {"summary": _summary_counts(summary), "calls": {"SRC": src.calls, "DST": dst.calls}, "baselines": _baselines(base)}
        runs.append({"step": step, "digest": _digest(record), "parts": {name: _digest(value) for name, value in record.items()},
                     "counts": {"src_calls": len(src.calls), "dst_calls": len(dst.calls)}, "summary": record["summary"],
                     "seconds": seconds, "peak_mb": peak_mb, "record": record})
    return {"mode": mode, "rewatches": rewatches, "size": size, "runs": runs}


def run_all(size: int, memory: bool, scenarios: Iterable[tuple[str, bool]] | None = None) -> list[dict[str, Any]]:
    results = []
    for mode, rewatches in scenarios or [(mode, rewatches) for mode in MODES for rewatches in (False, True)]:
        with tempfile.TemporaryDirectory(prefix="cw-plan-", ignore_cleanup_errors=True) as tmp:
            try:
                results.append(run_scenario(Path(tmp), mode, rewatches, size, memory))
            finally:
                from cw_platform.local_db.db import close_conn

                close_conn()
    return results


def compare(left: list[dict[str, Any]], right: list[dict[str, Any]]) -> list[str]:
    problems = []
    for a, b in zip(left, right):
        for ra, rb in zip(a["runs"], b["runs"]):
            if ra["digest"] != rb["digest"]:
                parts = [name for name in ra["parts"] if ra["parts"][name] != rb["parts"].get(name)]
                problems.append(f"{a['mode']} rewatches={a['rewatches']} {ra['step']}: differs in {', '.join(parts)}")
    if len(left) != len(right):
        problems.append("scenario count differs")
    return problems


def _print(results: list[dict[str, Any]]) -> None:
    for scenario in results:
        for run in scenario["runs"]:
            peak = f"{run['peak_mb']} MB" if run["peak_mb"] is not None else "-"
            print(f"{scenario['mode']:8} rewatches={str(scenario['rewatches']):5} {run['step']:9} digest={run['digest']} "
                  f"time={run['seconds']}s peak={peak} {run['summary']}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Record or compare sync plans for synthetic libraries")
    parser.add_argument("--size", type=int, default=2000)
    parser.add_argument("--memory", action="store_true")
    parser.add_argument("--mode", choices=MODES)
    parser.add_argument("--rewatches", choices=("on", "off"))
    parser.add_argument("--out")
    parser.add_argument("--compare", nargs=2, metavar=("BEFORE", "AFTER"))
    args = parser.parse_args(argv)
    if args.compare:
        left, right = (json.loads(Path(path).read_text(encoding="utf-8")) for path in args.compare)
        problems = compare(left, right)
        print("\n".join(problems) if problems else "identical")
        return 1 if problems else 0
    scenarios = [(mode, rewatches) for mode in MODES for rewatches in (False, True)
                 if (not args.mode or mode == args.mode) and (not args.rewatches or rewatches == (args.rewatches == "on"))]
    results = run_all(args.size, args.memory, scenarios)
    _print(results)
    if args.out:
        Path(args.out).write_text(json.dumps(results, sort_keys=True, default=str), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
