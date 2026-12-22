# services/statistics.py
# CrossWatch - Statistics and Metrics Management
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import difflib
import logging
import re
import threading
import time
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cw_platform.local_db import statistics as sqlite_statistics
from cw_platform.local_db.operation_lock import exclusive_operation
from cw_platform.local_db.legacy_files import STATISTICS_JSON, legacy_path

from cw_platform.config_base import CONFIG
from cw_platform.id_map import _norm_type, _se_fragment, episode_own_ids

REPORT_DIR = CONFIG / "sync_reports"
_LOG = logging.getLogger("crosswatch.statistics")
_REFRESH_FEATURES = ("watchlist", "history", "ratings", "playlists")

_GUID_TMDB_RE = re.compile(r"tmdb://(?:movie|tv)/(\d+)", re.I)
_GUID_IMDB_RE = re.compile(r"(tt\d{5,})", re.I)
_GUID_TVDB_RE = re.compile(r"tvdb://(\d+)", re.I)


def _canon_feature(name: Any) -> str:
    s = (str(name or "")).strip().lower()
    if s in ("watch", "watched", "history", "scrobble", "scrobbling"):
        return "history"
    if s.startswith("rating"):
        return "ratings"
    if s.startswith("playlist"):
        return "playlists"
    if s.startswith("progress") or s in ("resume", "playback", "position"):
        return "progress"
    if s in ("wl", "watchlist"):
        return "watchlist"
    return s if s in ("watchlist", "ratings", "history", "progress", "playlists", "collection") else "watchlist"


_IDCORE_RE = re.compile(r"^(?P<p>[a-z0-9]+):(?:(?:movie|tv|show|episode|season):)?(?P<i>[^:]+)$", re.I)
_SIMILAR_RATIO = 0.92
_SIMILAR_JACCARD = 0.85


def _norm_title(s: str) -> str:
    s = unicodedata.normalize("NFKD", s or "")
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).casefold()
    s = re.sub(r"\([^)]*\)|\[[^\]]*\]", " ", s)
    s = s.replace("&", " and ")
    s = re.sub(r"[^a-z0-9]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    toks = s.split()
    if toks and toks[0] in {"the", "a", "an"}:
        s = " ".join(toks[1:])
    return s


def _idcore(k: str) -> tuple[str | None, str | None]:
    m = _IDCORE_RE.match(str(k) or "")
    return (m.group("p"), m.group("i")) if m else (None, None)


def _provset(m: dict[str, Any]) -> set[str]:
    provs = {str(p).lower() for p in (m.get("providers") or [])}
    if not provs:
        s = str(m.get("src") or "").lower()
        if s and s != "both":
            provs = {s}
    return provs


class _TitleIndex:
    def __init__(self, titles: set[str]) -> None:
        self.tokens = {t: frozenset(t.split()) for t in titles}
        self.counts = {t: Counter(t) for t in titles}
        self.by_token: dict[str, list[str]] = defaultdict(list)
        self.by_len: dict[int, list[str]] = defaultdict(list)
        for t, toks in self.tokens.items():
            for tok in toks:
                self.by_token[tok].append(t)
            self.by_len[len(t)].append(t)
        self.memo: dict[str, frozenset[str]] = {}

    def similar(self, a: str) -> frozenset[str]:
        hit = self.memo.get(a)
        if hit is not None:
            return hit
        ta = frozenset(a.split())
        ca = Counter(a)
        la = len(a)
        pool: set[str] = set()
        for tok in ta:
            pool.update(self.by_token.get(tok, ()))
        for n in range(int(la * _SIMILAR_RATIO / (2 - _SIMILAR_RATIO)), int(la * (2 - _SIMILAR_RATIO) / _SIMILAR_RATIO) + 2):
            pool.update(self.by_len.get(n, ()))
        out: set[str] = set()
        for b in pool:
            if a == b:
                out.add(b)
                continue
            tb = self.tokens[b]
            if ta and len(ta & tb) / len(ta | tb) >= _SIMILAR_JACCARD:
                out.add(b)
                continue
            total = la + len(b)
            if not total or 2.0 * sum((ca & self.counts[b]).values()) / total < _SIMILAR_RATIO:
                continue
            if difflib.SequenceMatcher(None, a, b).ratio() >= _SIMILAR_RATIO:
                out.add(b)
        hit = self.memo[a] = frozenset(out)
        return hit


class Stats:
    def __init__(self, path: Path | None = None) -> None:
        raw_path = Path(path) if path else None
        self.base_path = raw_path.parent if raw_path is not None and raw_path.suffix else (raw_path or CONFIG)
        self.path = raw_path or legacy_path(self.base_path, STATISTICS_JSON)
        self.lock = threading.Lock()

    @property
    def data(self) -> dict[str, Any]:
        return sqlite_statistics.load_statistics(self.base_path)

    def insight_data(self, *, samples: int, http: bool) -> dict[str, Any]:
        return sqlite_statistics.load_insight_statistics(self.base_path, samples=samples, http=http)

    def raw(self) -> dict[str, Any]:
        out = self.data
        inventories = sqlite_statistics.current_inventories(self.base_path)
        out["current"] = inventories.pop("watchlist", {})
        out["current_by_feature"] = inventories
        return out

    # helpers
    @staticmethod
    def _title_of(d: dict[str, Any]) -> str:
        return (
            d.get("title")
            or d.get("name")
            or d.get("original_title")
            or d.get("original_name")
            or ""
        ).strip()

    @staticmethod
    def _year_of(d: dict[str, Any]) -> int | None:
        y = d.get("year") or d.get("release_year") or d.get("first_air_year")
        if isinstance(y, int):
            return y
        for k in ("release_date", "first_air_date", "aired", "premiered", "date"):
            v = d.get(k)
            if isinstance(v, str) and len(v) >= 4 and v[:4].isdigit():
                try:
                    return int(v[:4])
                except Exception:
                    pass
        return None

    @staticmethod
    def _fallback_key(d: dict[str, Any]) -> str | None:
        t = Stats._title_of(d)
        if not t:
            return None
        y = Stats._year_of(d)
        return f"title:{t.lower()}:{y}" if y else f"title:{t.lower()}"

    @staticmethod
    def _extract_ids(d: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        ids = d.get("ids") or d.get("external_ids") or {}
        if isinstance(ids, dict):
            for k in ("tmdb", "imdb", "tvdb", "simkl", "slug"):
                v = ids.get(k)
                if v and k not in out:
                    out[k] = v
        for k in ("imdb", "imdb_id", "tt"):
            v = d.get(k)
            if v and "imdb" not in out:
                out["imdb"] = v
        for k in ("tmdb", "tmdb_id", "id_tmdb", "tmdb_movie", "tmdb_show"):
            v = d.get(k)
            if v and "tmdb" not in out:
                out["tmdb"] = v
        for k in ("tvdb", "tvdb_id"):
            v = d.get(k)
            if v and "tvdb" not in out:
                out["tvdb"] = v
        for k in ("simkl", "simkl_id"):
            v = d.get(k)
            if v and "simkl" not in out:
                out["simkl"] = v
        if "slug" not in out and isinstance(d.get("slug"), (str, int)):
            out["slug"] = d.get("slug")
        g = (d.get("guid") or d.get("Guid") or "").strip()
        if isinstance(g, str) and "://" in g:
            m = _GUID_IMDB_RE.search(g)
            if m and "imdb" not in out:
                out["imdb"] = m.group(1)
            m = _GUID_TMDB_RE.search(g)
            if m and "tmdb" not in out:
                out["tmdb"] = m.group(1)
            m = _GUID_TVDB_RE.search(g)
            if m and "tvdb" not in out:
                out["tvdb"] = m.group(1)
            if "tmdb" not in out and "tmdb://" in g.lower():
                try:
                    tail = g.split("tmdb://", 1)[1]
                    num = tail.split("/", 1)[-1].split("?", 1)[0]
                    if num.isdigit():
                        out["tmdb"] = num
                except Exception:
                    pass
        return out

    @staticmethod
    def _kind(d: Mapping[str, Any]) -> str:
        typ = _norm_type(d.get("type"))
        if typ in ("show", "anime"):
            return "tv"
        return typ if typ in ("episode", "season") else "movie"

    @staticmethod
    def _id_aliases(ids: Mapping[str, Any], kind: str, suffix: str = "") -> list[str]:
        out: list[str] = []
        tmdb = ids.get("tmdb")
        if tmdb is not None:
            try:
                out.append(f"tmdb:{kind}:{int(tmdb)}{suffix}")
            except Exception:
                pass
        imdb = ids.get("imdb")
        if isinstance(imdb, str):
            imdb = imdb.lower()
            if not imdb.startswith("tt") and imdb.isdigit():
                imdb = f"tt{imdb}"
            out.append(f"imdb:{imdb}{suffix}")
        tvdb = ids.get("tvdb")
        if tvdb is not None:
            try:
                out.append(f"tvdb:{kind}:{int(tvdb)}{suffix}")
            except Exception:
                pass
        slug = ids.get("slug")
        if isinstance(slug, (str, int)):
            out.append(f"slug:{kind}:{slug}{suffix}")
        return out

    @staticmethod
    def _aliases(d: dict[str, Any]) -> list[str]:
        kind = Stats._kind(d)
        ids = Stats._extract_ids(d)
        if kind not in ("episode", "season"):
            fb = Stats._fallback_key(d)
            return list(dict.fromkeys(Stats._id_aliases(ids, kind) + ([fb] if fb else [])))
        frag = _se_fragment(d) or ""
        raw_show = d.get("show_ids")
        show_ids = Stats._extract_ids(dict(raw_show)) if isinstance(raw_show, Mapping) else {}
        out = Stats._id_aliases(show_ids, "tv", frag) if frag else []
        out.extend(Stats._id_aliases(episode_own_ids(ids, show_ids), kind))
        series = str(d.get("series_title") or d.get("show_title") or "").strip().lower()
        if series and frag and not out:
            out.append(f"title:{series}{frag}")
        return list(dict.fromkeys(out))

    def _counts_by_source(self, cur: Sequence[Mapping[str, Any]]) -> dict[str, int]:
        out: dict[str, int] = {}
        seen_provs: set[str] = set()
        for v in cur:
            provs = {str(p).lower() for p in (v or {}).get("providers", [])}
            if not provs:
                src = str((v or {}).get("src") or "").lower()
                if src and src != "both":
                    provs = {src}
            seen_provs |= provs
        for p in seen_provs:
            out[p] = 0
            out[f"{p}_total"] = 0
        out["both"] = 0

        for v in cur:
            provs = {str(p).lower() for p in (v or {}).get("providers", [])}
            if not provs:
                src = str((v or {}).get("src") or "").lower()
                if src and src != "both":
                    provs = {src}
            if not provs:
                continue
            if len(provs) == 1:
                p = next(iter(provs))
                out[p] = out.get(p, 0) + 1
            else:
                out["both"] += 1
            for p in provs:
                out[f"{p}_total"] = out.get(f"{p}_total", 0) + 1
        return out

    def _count_at(self, ts_floor: int) -> int:
        return sqlite_statistics.count_at(self.base_path, ts_floor)

    def _describe(self, item: Mapping[str, Any], provider: str, member: str) -> tuple[list[str], str, str, str]:
        d = dict(item)
        aliases = self._aliases(d)
        key = aliases[0] if aliases else f"fallback:{provider.lower()}:{member}"
        return aliases, key, self._title_of(d), (d.get("type") or "").lower()

    # Feature totals
    def _feature_totals(
        self,
        feature: str,
        *,
        added: int = 0,
        removed: int = 0,
        updated: int = 0,
        src: str = "",
        run_id: str | None = None,
        expand_events: bool = True,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        f = _canon_feature(feature)
        now_epoch = int(time.time())
        row = {
            "ts": now_epoch,
            "feature": f,
            "added": int(added) or 0,
            "removed": int(removed) or 0,
            "updated": int(updated) or 0,
            "src": (src or "").upper(),
            "run_id": run_id or "",
            "kind": "agg",
        }
        events: list[dict[str, Any]] = []
        if expand_events:
            for act, n in (("add", row["added"]), ("remove", row["removed"]), ("update", row["updated"])):
                events.extend(
                    {
                        "ts": now_epoch,
                        "action": act,
                        "feature": f,
                        "key": f"agg:{f}:{act}:{now_epoch}:{i}",
                        "source": src or "",
                        "title": "",
                        "type": "",
                    }
                    for i in range(max(0, int(n)))
                )
        return row, events

    def record_feature_totals(self, feature: str, **kwargs: Any) -> None:
        row, events = self._feature_totals(feature, **kwargs)
        with self.lock:
            sqlite_statistics.record(self.base_path, events=events, feature_totals=[row])

    # Report ingestion
    def _ingest_latest_report_features_once(self, *, wait: bool = True) -> None:
        try:
            with exclusive_operation(self.base_path, kind="statistics", wait=wait, grace=0):
                self._ingest_reports(wait)
        except RuntimeError as exc:
            if str(exc) != "database_operation_busy":
                raise

    def _ingest_reports(self, wait: bool) -> None:
        try:
            from cw_platform.local_db.sync_reports import base_path_from_report_dir, recent_feature_reports

            reports = recent_feature_reports(base_path_from_report_dir(REPORT_DIR), limit=3)
            if not reports:
                return
            if not self.lock.acquire(blocking=wait):
                return
            try:
                seen = set(sqlite_statistics.ingested_runs(self.base_path))
                for report in reports:
                    run_id = str(report.get("run_id") or report.get("finished_at") or report.get("started_at") or "")
                    if not run_id or run_id in seen:
                        continue
                    totals: list[dict[str, Any]] = []
                    events: list[dict[str, Any]] = []
                    for name, lane in (report.get("features") or {}).items():
                        a = int((lane or {}).get("added") or 0)
                        r = int((lane or {}).get("removed") or 0)
                        u = int((lane or {}).get("updated") or 0)
                        if a or r or u:
                            row, agg = self._feature_totals(
                                name, added=a, removed=r, updated=u, src="REPORT", run_id=run_id, expand_events=True
                            )
                            totals.append(row)
                            events.extend(agg)
                        for kind, act in (
                            ("spotlight_add", "add"),
                            ("spotlight_remove", "remove"),
                            ("spotlight_update", "update"),
                        ):
                            for it in ((lane or {}).get(kind) or [])[:12]:
                                title = it.get("title") or ""
                                events.append(
                                    {
                                        "ts": int(it.get("ts") or time.time()),
                                        "action": act,
                                        "feature": _canon_feature(name),
                                        "key": it.get("key") or f"spot:{_canon_feature(name)}:{act}:{run_id}:{title[:32]}",
                                        "source": it.get("source") or "REPORT",
                                        "title": title,
                                        "type": it.get("type") or "",
                                    }
                                )
                    sqlite_statistics.record(
                        self.base_path,
                        events=events,
                        feature_totals=totals,
                        ingested_runs=[run_id],
                    )
                    break
            finally:
                self.lock.release()
        except Exception:
            pass

    def _pair_updates(
        self,
        prev_map: dict[str, Any],
        cur_map: dict[str, Any],
        removed: list[str],
        added: list[str],
    ) -> list[tuple[str, str]]:
        if not removed or not added:
            return []
        order = {k: i for i, k in enumerate(added)}
        by_core: dict[tuple[str | None, str | None], list[str]] = defaultdict(list)
        by_title: dict[str, list[str]] = defaultdict(list)
        for ak in added:
            name, ident = _idcore(ak)
            if ident:
                by_core[(name, ident)].append(ak)
            title = _norm_title(((cur_map.get(ak) or {}).get("title") or "").strip())
            if title:
                by_title[title].append(ak)
        index = _TitleIndex(set(by_title))
        taken: set[str] = set()
        pairs: list[tuple[str, str]] = []

        for rk in removed:
            rm = prev_map.get(rk) or {}
            core = _idcore(rk)
            provs = _provset(rm)
            title = _norm_title((rm.get("title") or "").strip())
            year = self._year_of(rm)
            cands = set(by_core.get(core, ())) if core[1] else set()
            if title and provs:
                for similar in index.similar(title):
                    cands.update(by_title[similar])

            def matches(ak: str) -> bool:
                if core[1] and _idcore(ak) == core:
                    return True
                am = cur_map.get(ak) or {}
                if not provs & _provset(am):
                    return False
                other = self._year_of(am)
                return not (isinstance(year, int) and isinstance(other, int) and year != other)

            hit = next((ak for ak in sorted(cands - taken, key=order.__getitem__) if matches(ak)), None)
            if hit is not None:
                taken.add(hit)
                pairs.append((rk, hit))

        paired = {rk for rk, _ in pairs}
        removed[:] = [k for k in removed if k not in paired]
        added[:] = [k for k in added if k not in taken]
        return pairs

    # Refresh from the state database
    def refresh(
        self,
        features: Iterable[str] | None = None,
        *,
        sample: bool = True,
        passive: bool = False,
        count_changes: bool = False,
    ) -> dict[str, Any]:
        try:
            with exclusive_operation(self.base_path, kind="statistics", wait=not passive, grace=0):
                return self._refresh(features, sample, passive, count_changes)
        except RuntimeError as exc:
            if passive and str(exc) == "database_operation_busy":
                return {}
            raise

    def _refresh(self, features, sample, passive, count_changes) -> dict[str, Any]:
        wanted = set(features) if features is not None else set(_REFRESH_FEATURES)
        now_epoch = int(time.time())
        now_count: int | None = None

        def changes_for(feat: str) -> sqlite_statistics.Changes:
            def build(result: Mapping[str, Any]) -> dict[str, Any]:
                prev_map, cur_map = dict(result["removed"]), dict(result["added"])
                adds, rems = sorted(cur_map), sorted(prev_map)
                events = [self._event(now_epoch, "update", feat, ak, cur_map.get(ak) or {})
                          for _rk, ak in self._pair_updates(prev_map, cur_map, rems, adds)]
                events.extend(self._event(now_epoch, "add", feat, k, cur_map.get(k) or {}) for k in adds)
                events.extend(self._event(now_epoch, "remove", feat, k, prev_map.get(k) or {}) for k in rems)
                out: dict[str, Any] = {"events": events}
                if feat == "watchlist" and count_changes:
                    totals = {"added": len(adds), "removed": len(rems)}
                    out.update(counters=totals, last_run={**totals, "ts": now_epoch})
                return out
            return build

        if not self.lock.acquire(blocking=not passive):
            return {}
        try:
            for feat in _REFRESH_FEATURES:
                if feat not in wanted:
                    continue
                try:
                    result = sqlite_statistics.refresh_feature(
                        self.base_path, feat, self._describe, passive=passive, on_changes=changes_for(feat)
                    )
                except Exception as exc:
                    _LOG.warning("statistics refresh for %s failed; it is retried on the next refresh: %s", feat, exc)
                    continue
                if result is not None and feat == "watchlist":
                    now_count = int(result.get("count") or 0)
            if "watchlist" in wanted and now_count is None:
                now_count = sqlite_statistics.feature_count(self.base_path, "watchlist")
            if sample and now_count is not None:
                sqlite_statistics.record(self.base_path, samples=[{"ts": now_epoch, "count": now_count}])
        finally:
            self.lock.release()
        if now_count is None:
            return {}
        return {
            "now": now_count,
            "week": self._count_at(now_epoch - 7 * 86400),
            "month": self._count_at(now_epoch - 30 * 86400),
        }

    @staticmethod
    def _event(ts: int, action: str, feature: str, key: str, m: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "ts": ts,
            "action": action,
            "feature": feature,
            "key": key,
            "source": m.get("src", ""),
            "title": m.get("title", ""),
            "type": m.get("type", ""),
        }

    def record_summary(self, added: int = 0, removed: int = 0) -> None:
        with self.lock:
            sqlite_statistics.record(
                self.base_path,
                counters={"added": int(added or 0), "removed": int(removed or 0)},
                last_run={"added": int(added or 0), "removed": int(removed or 0), "ts": int(time.time())},
            )
        self._ingest_latest_report_features_once()

    def reset(self) -> None:
        with self.lock:
            sqlite_statistics.clear_statistics(self.base_path)

    # Overview snapshot
    def overview(self) -> dict[str, Any]:
        self._ingest_latest_report_features_once(wait=False)
        now_epoch = int(time.time())
        week_floor = now_epoch - 7 * 86400
        month_floor = now_epoch - 30 * 86400
        cur = list(sqlite_statistics.current_items(self.base_path, "watchlist"))
        counters, last_run = sqlite_statistics.counters_and_last_run(self.base_path)
        return {
            "ok": True,
            "generated_at": datetime.fromtimestamp(now_epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "now": len(cur),
            "week": self._count_at(week_floor),
            "month": self._count_at(month_floor),
            "added": int(counters.get("added", 0)),
            "removed": int(counters.get("removed", 0)),
            "new": int(last_run.get("added") or 0),
            "del": int(last_run.get("removed") or 0),
            "by_source": self._counts_by_source(cur),
            "window": {
                "week_start": datetime.fromtimestamp(week_floor, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "month_start": datetime.fromtimestamp(month_floor, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        }
