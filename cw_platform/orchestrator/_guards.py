# cw_platform/orchestrator/_guards.py
# CrossWatch - Sync guard reporting
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable, Mapping
from typing import Any, Callable

from ..event_archive.run_scope import scope_key

GUARD_EVENT = "guard:triggered"
GUARD_TITLE_LIMIT = 20
GUARD_RECORD_LIMIT = 50
DOWN_REASONS = {"source_down": "source_down", "provider_down": "target_down"}


def _count(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


def _prov(value: Any) -> str:
    return str(value or "").strip().upper()


def _inst(value: Any) -> str:
    return str(value or "").strip().lower() or "default"


def pair_scope(pair: Mapping[str, Any]) -> str:
    return scope_key(pair.get("source"), pair.get("source_instance"), pair.get("target"), pair.get("target_instance"))


def guard_matches_pair(guard: Mapping[str, Any], pair: Mapping[str, Any]) -> bool:
    pair_id = str(guard.get("pair_id") or "")
    if not pair_id or pair_id != str(pair.get("id") or ""):
        return False
    return scope_key(guard.get("src"), guard.get("src_instance"), guard.get("dst"), guard.get("dst_instance")) == pair_scope(pair)


def guard_title(item: Mapping[str, Any]) -> str:
    season, episode = item.get("season"), item.get("episode")
    show = item.get("series_title") or item.get("show_title")
    title = str(item.get("title") or item.get("name") or "").strip()
    if show and season not in (None, "") and episode not in (None, ""):
        try:
            return f"{str(show).strip()} S{int(season):02d}E{int(episode):02d}"[:200]
        except (TypeError, ValueError):
            pass
    year = item.get("year")
    if title and year not in (None, ""):
        return f"{title} ({year})"[:200]
    return (title or str(show or "").strip())[:200]


def guard_titles(items: Iterable[Any] | None) -> list[str]:
    out: list[str] = []
    for item in items or ():
        if len(out) >= GUARD_TITLE_LIMIT:
            break
        title = guard_title(item) if isinstance(item, Mapping) else str(item or "").strip()[:200]
        if title:
            out.append(title)
    return out


def guard_record(event: str, fields: Mapping[str, Any], route: Mapping[str, Any]) -> dict[str, Any] | None:
    feature = str(fields.get("feature") or route.get("feature") or "")
    if event == "mass_delete:blocked":
        record = {"guard": "mass_delete", "op": "remove", "provider": _prov(fields.get("dst")),
                  "count": _count(fields.get("attempted")), "baseline": _count(fields.get("baseline")),
                  "limit": _count(fields.get("threshold"))}
        titles = [str(t)[:200] for t in (fields.get("titles") or []) if str(t or "").strip()]
        if titles:
            record["titles"] = titles[:GUARD_TITLE_LIMIT]
            record["titles_omitted"] = max(0, record["count"] - len(record["titles"]))
    elif event == "snapshot:suspect":
        prev_count, cur_count = _count(fields.get("prev_count")), _count(fields.get("cur_count"))
        record = {"guard": "drop_guard", "op": "remove", "provider": _prov(fields.get("provider")),
                  "count": max(0, prev_count - cur_count), "prev_count": prev_count, "cur_count": cur_count}
    elif event == "writes:skipped" and str(fields.get("reason") or "") in DOWN_REASONS:
        guard = DOWN_REASONS[str(fields.get("reason"))]
        provider = _prov(fields.get("src") if guard == "source_down" else fields.get("dst"))
        record = {"guard": guard, "op": str(fields.get("op") or "all"), "provider": provider,
                  "count": _count(fields.get("count"))}
    else:
        return None
    src, dst = _prov(route.get("src")), _prov(route.get("dst"))
    reading = record["guard"] in ("drop_guard", "source_down")
    record["provider"] = record["provider"] or (src if reading else dst)
    record.update(src=src, dst=dst, src_instance=_inst(route.get("src_instance")),
                  dst_instance=_inst(route.get("dst_instance")), mode=str(route.get("mode") or "one-way"),
                  feature=feature, pair_id=str(route.get("pair_id") or ""))
    if fields.get("instance"):
        record["provider_instance"] = _inst(fields.get("instance"))
    elif record["provider"] == src and (src != dst or reading):
        record["provider_instance"] = record["src_instance"]
    else:
        record["provider_instance"] = record["dst_instance"]
    if fields.get("target"):
        record["target"] = str(fields.get("target"))[:200]
    record["id"] = hashlib.sha1("|".join(guard_key(record)).encode("utf-8")).hexdigest()[:16]
    return record


def guard_key(record: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(str(record.get(k) or "") for k in ("pair_id", "guard", "src", "src_instance", "dst", "dst_instance", "feature",
                                                     "provider", "provider_instance", "op", "target"))


def merge_guard(existing: dict[str, Any], record: Mapping[str, Any]) -> dict[str, Any]:
    if existing.get("guard") != "mass_delete":
        merged = {**existing, **record}
        if existing.get("guard") == "target_down":
            merged["count"] = _count(existing.get("count")) + _count(record.get("count"))
        existing.clear()
        existing.update(merged)
        return existing
    existing["count"] = _count(existing.get("count")) + _count(record.get("count"))
    existing.update({k: record[k] for k in ("baseline", "limit") if k in record})
    titles = [*(existing.get("titles") or []), *(record.get("titles") or [])][:GUARD_TITLE_LIMIT]
    if titles:
        existing["titles"] = titles
    existing["titles_omitted"] = max(0, existing["count"] - len(titles))
    return existing


def upsert_guard(records: list[dict[str, Any]], record: Mapping[str, Any], limit: int = GUARD_RECORD_LIMIT) -> None:
    for index, existing in enumerate(records):
        if record.get("id") and existing.get("id") == record.get("id"):
            records[index] = dict(record)
            return
    if len(records) < limit:
        records.append(dict(record))


class GuardCollector:
    def __init__(self, inner: Callable[..., Any]):
        self._inner = inner
        self.records: list[dict[str, Any]] = []
        self._route: dict[str, Any] = {}
        self._pair_id = ""

    def emit(self, event: str, **fields: Any) -> Any:
        result = self._inner(event, **fields)
        try:
            record = self._observe(str(event or ""), fields)
        except Exception:
            record = None
        if record is not None:
            self._inner(GUARD_EVENT, **record)
        return result

    def _observe(self, event: str, fields: Mapping[str, Any]) -> dict[str, Any] | None:
        if event == "run:pair":
            self._pair_id = str(fields.get("pair_id") or "")
            self._route = dict(src=fields.get("src"), dst=fields.get("dst"), feature="", pair_id=self._pair_id,
                               mode=str(fields.get("mode") or "one-way"),
                               src_instance=fields.get("src_instance") or "default", dst_instance=fields.get("dst_instance") or "default")
            return None
        if event == "run:feature":
            self._route = {**self._route, "feature": fields.get("feature")}
            return None
        if event == "feature:start":
            self._route = dict(src=fields.get("src"), dst=fields.get("dst"), feature=fields.get("feature"),
                               mode=self._route.get("mode") or "one-way", pair_id=self._pair_id,
                               src_instance=self._route.get("src_instance") or os.environ.get("CW_PAIR_SRC_INSTANCE") or "default",
                               dst_instance=self._route.get("dst_instance") or os.environ.get("CW_PAIR_DST_INSTANCE") or "default")
            return None
        if event == "two:start":
            self._route = dict(src=fields.get("a"), dst=fields.get("b"), feature=fields.get("feature"), mode="two-way", pair_id=self._pair_id,
                               src_instance=self._route.get("src_instance") or os.environ.get("CW_PAIR_SRC_INSTANCE") or "default",
                               dst_instance=self._route.get("dst_instance") or os.environ.get("CW_PAIR_DST_INSTANCE") or "default")
            return None
        record = guard_record(event, fields, self._route)
        if record is None:
            return None
        for existing in self.records:
            if existing.get("id") == record["id"]:
                return dict(merge_guard(existing, record))
        if len(self.records) >= GUARD_RECORD_LIMIT:
            return None
        self.records.append(record)
        return dict(record)

    def summary(self) -> dict[str, Any]:
        return {"guarded": len(self.records), "guards": [dict(r) for r in self.records]}
