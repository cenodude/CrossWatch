# cw_platform/orchestrator/_planner.py
# planner helpers for orchestrator.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from ..id_map import minimal, ids_from, coalesce_ids, _norm_type, part_fragment
from ._progress_completion import show_group_ids


_STRONG_ID_KEYS: tuple[str, ...] = ("tmdb", "imdb", "tvdb", "trakt")


def _strong_keys(item: Mapping[str, Any]) -> set[str]:
    out: set[str] = set()

    def _tok(k: str, v: Any) -> str | None:
        if v is None:
            return None
        s = str(v).strip().lower()
        return f"{k}:{s}" if s else None

    typ = _norm_type(item.get("type"))
    ids = ids_from(item)
    if typ not in ("season", "episode"):
        for k in _STRONG_ID_KEYS:
            t = _tok(k, ids.get(k))
            if t:
                if k == "tmdb" and typ in ("show", "anime"):
                    t += "#show"
                out.add(t + part_fragment(item))
        return out

    show_ids: Mapping[str, Any] = {}
    show_ids_raw = item.get("show_ids")
    if isinstance(show_ids_raw, Mapping) and show_ids_raw:
        show_ids = coalesce_ids(show_ids_raw) or {}

    if typ == "episode" and show_ids:
        for k in _STRONG_ID_KEYS:
            own = ids.get(k)
            if own is None or str(own).strip() == "":
                continue
            show = show_ids.get(k)
            if show is not None and str(show).strip().lower() == str(own).strip().lower():
                continue
            t = _tok(k, own)
            if t:
                out.add(f"{t}#episode")

    s = item.get("season") if item.get("season") is not None else item.get("season_number")
    e = item.get("episode") if item.get("episode") is not None else item.get("episode_number")
    try:
        sn = int(s) if s is not None else None
        en = int(e) if e is not None else None
    except Exception:
        for k in _STRONG_ID_KEYS:
            t = _tok(k, ids.get(k))
            if t:
                out.add(f"{t}#episode" if typ == "episode" else t)
        return out

    frag: str | None = None
    if typ == "season" and sn is not None:
        frag = f"#season:{sn}"
    elif typ == "episode" and sn is not None and en is not None:
        frag = f"#s{str(sn).zfill(2)}e{str(en).zfill(2)}"

    if not frag:
        for k in _STRONG_ID_KEYS:
            t = _tok(k, ids.get(k))
            if t:
                out.add(f"{t}#episode" if typ == "episode" else t)
        return out

    source_ids: Mapping[str, Any] = show_ids or ids

    for k in _STRONG_ID_KEYS:
        t = _tok(k, source_ids.get(k))
        if t:
            out.add(f"{t}{frag}")

    return out


# Presence helpers
def diff(
    src_idx: Mapping[str, Any],
    dst_idx: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    add: list[dict[str, Any]] = []
    rem: list[dict[str, Any]] = []
    dst_alias: set[str] = set()
    for dv in (dst_idx or {}).values():
        if isinstance(dv, Mapping):
            dst_alias |= _strong_keys(dv)

    src_alias: set[str] = set()
    for sv in (src_idx or {}).values():
        if isinstance(sv, Mapping):
            src_alias |= _strong_keys(sv)

    for k, v in (src_idx or {}).items():
        if k in (dst_idx or {}):
            continue
        if isinstance(v, Mapping) and (_strong_keys(v) & dst_alias):
            continue
        add.append(minimal(v))

    for k, v in (dst_idx or {}).items():
        if k in (src_idx or {}):
            continue
        if isinstance(v, Mapping) and (_strong_keys(v) & src_alias):
            continue
        rem.append(minimal(v))

    return add, rem


# Ratings helpers
def _round_half_up(f: float) -> int:
    return int(f + 0.5) if f >= 0 else int(f - 0.5)


def _norm_rating(v: Any) -> int | None:
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:
        try:
            f = float(str(v).strip())
        except Exception:
            return None

    if f <= 0:
        return None

    if 10 < f <= 100:
        f = f / 10.0

    n = _round_half_up(f)
    return n if 1 <= n <= 10 else None


def _rating_step(value: Any) -> float:
    try:
        step = float(value)
    except Exception:
        return 1.0
    return step if 0.0 < step <= 1.0 else 1.0


def _quantize_rating(v: Any, step: float, *, allow_zero: bool = False) -> float | None:
    if allow_zero:
        try:
            if Decimal(str(v)) == 0:
                return 0.0
        except InvalidOperation:
            pass
    if step >= 1.0:
        n = _norm_rating(v)
        return None if n is None else float(n)
    if v is None:
        return None
    try:
        f = float(v)
    except Exception:
        try:
            f = float(str(v).strip())
        except Exception:
            return None
    if f <= 0:
        return None
    if 10 < f <= 100:
        f = f / 10.0
    try:
        value, precision = Decimal(str(f)), Decimal(str(step))
        if not value.is_finite():
            return None
        q = float((value / precision).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * precision)
    except (InvalidOperation, ValueError, ZeroDivisionError):
        return None
    return q if (0 <= q <= 10 if allow_zero else 0 < q <= 10) else None


def _pick_rating_quantized(d: Any, step: float, *, allow_zero: bool = False) -> float | None:
    if not isinstance(d, dict):
        return None
    for k in ("rating", "user_rating", "score", "value"):
        if k in d and d.get(k) is not None:
            return _quantize_rating(d.get(k), step, allow_zero=allow_zero)
    return None


def _pick_rating(d: Any) -> int | None:
    if not isinstance(d, dict):
        return None

    for k in ("rating", "user_rating", "score", "value"):
        if k in d and d.get(k) is not None:
            return _norm_rating(d.get(k))
    return None


def _pick_rated_at(d: Any) -> str | None:
    if not isinstance(d, dict):
        return None
    v = (d.get("rated_at") or d.get("ratedAt") or d.get("user_rated_at") or "").strip()
    return v or None


def _ts_epoch(s: str | None) -> int | None:
    if not s:
        return None
    s = str(s).strip()
    if s.isdigit():
        try:
            n = int(s)
            return n // 1000 if len(s) >= 13 else n
        except Exception:
            return None
    try:
        from datetime import datetime, timezone
        return int(
            datetime.fromisoformat(s.replace("Z", "+00:00"))
            .astimezone(timezone.utc)
            .timestamp()
        )
    except Exception:
        return None


def _pack_minimal_with_rating(item: Mapping[str, Any], rating: float) -> dict[str, Any]:
    it = minimal(item)
    it["rating"] = int(rating) if float(rating).is_integer() else rating
    ra = _pick_rated_at(item)
    if ra:
        it["rated_at"] = ra
    return it


def diff_ratings(
    src_idx: Mapping[str, Any],
    dst_idx: Mapping[str, Any],
    *,
    propagate_timestamp_updates: bool = False,
    step: float = 1.0,
    allow_zero: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    upserts: list[dict[str, Any]] = []
    unrates: list[dict[str, Any]] = []
    step = _rating_step(step)

    for k, sv in (src_idx or {}).items():
        rs = _pick_rating_quantized(sv, step, allow_zero=allow_zero)
        if rs is None:
            continue

        dv = (dst_idx or {}).get(k)
        rd = _pick_rating_quantized(dv, step, allow_zero=allow_zero) if dv is not None else None

        if dv is None:
            upserts.append(_pack_minimal_with_rating(sv, rs))
            continue

        if rd is None or rd != rs:
            upserts.append(_pack_minimal_with_rating(sv, rs))
            continue

        if propagate_timestamp_updates:
            ts_s = _ts_epoch(_pick_rated_at(sv))
            ts_d = _ts_epoch(_pick_rated_at(dv))
            if ts_s is not None and ts_d is not None and ts_s > ts_d:
                upserts.append(_pack_minimal_with_rating(sv, rs))

    for k, dv in (dst_idx or {}).items():
        if k not in (src_idx or {}):
            if _pick_rating_quantized(dv, step, allow_zero=allow_zero) is not None:
                unrates.append(minimal(dv))

    return upserts, unrates

def diff_progress(
    src_idx: dict[str, Any],
    dst_idx: dict[str, Any],
    *,
    fcfg: Mapping[str, Any] | None = None,
    propagate_timestamp_updates: bool = False,
    target_idx: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:

    cfg = dict(fcfg or {})
    min_seconds = int(cfg.get("min_seconds") or cfg.get("minSeconds") or 60)
    delta_seconds = int(cfg.get("delta_seconds") or cfg.get("deltaSeconds") or 30)
    max_percent = float(cfg.get("max_percent") or cfg.get("maxPercent") or 95)
    max_percent_min_duration_seconds = int(
        cfg.get("max_percent_min_duration_seconds")
        or cfg.get("maxPercentMinDurationSeconds")
        or 0
    )

    def _as_int(v: Any) -> int | None:
        try:
            if v is None:
                return None
            if isinstance(v, bool):
                return None
            n = int(float(v))
            return n
        except Exception:
            return None

    def _progress_ms(it: Mapping[str, Any] | None) -> int | None:
        if not it:
            return None
        for k in ("progress_ms", "progressMs", "viewOffset", "progress"):
            v = _as_int(it.get(k))
            if v is not None:
                return v
        return None

    def _duration_ms(it: Mapping[str, Any] | None) -> int | None:
        if not it:
            return None
        for k in ("duration_ms", "durationMs", "duration"):
            v = _as_int(it.get(k))
            if v is not None and v > 0:
                return v
        return None

    def _progress_percent(it: Mapping[str, Any] | None) -> float | None:
        if not it:
            return None
        for k in ("progress_percent", "progressPercent", "percent", "position_percent", "resume_percent"):
            try:
                v = it.get(k)
                if v is None or isinstance(v, bool):
                    continue
                p = float(v)
                if p == p:
                    return max(0.0, min(100.0, p))
            except Exception:
                continue
        return None

    def _epoch(v: Any) -> int | None:
        if v is None:
            return None
        try:
            if isinstance(v, (int, float)):
                return int(v)
            s = str(v).strip()
            if not s:
                return None
            if s.isdigit():
                return int(s)
            from datetime import datetime
            s = s.replace("Z", "+00:00")
            return int(datetime.fromisoformat(s).timestamp())
        except Exception:
            return None

    def _progress_epoch(it: Mapping[str, Any] | None) -> int | None:
        if not it:
            return None
        for k in ("progress_at", "progressAt", "last_played", "lastPlayed", "lastViewedAt"):
            v = it.get(k)
            ep = _epoch(v)
            if ep is not None:
                return ep
        return None

    def _pct(ms: int, dur: int | None) -> float | None:
        if dur is None or dur <= 0:
            return None
        try:
            return (float(ms) / float(dur)) * 100.0
        except Exception:
            return None

    def _at_completion_cutoff(percent: float | None, it: Mapping[str, Any]) -> bool:
        if percent is None or percent < max_percent:
            return False
        if max_percent_min_duration_seconds <= 0:
            return True
        dur = _duration_ms(it)
        if dur is None:
            return True
        return dur >= max_percent_min_duration_seconds * 1000

    def _pack_progress(it: Mapping[str, Any]) -> dict[str, Any]:
        base = minimal(it)
        pm = _progress_ms(it)
        if pm is not None:
            base["progress_ms"] = int(pm)
        pp = _progress_percent(it)
        if pp is not None:
            base["progress_percent"] = round(float(pp), 3)
        dm = _duration_ms(it)
        if dm is not None:
            base["duration_ms"] = int(dm)
        pa = it.get("progress_at") or it.get("progressAt") or it.get("last_played")
        if isinstance(pa, str) and pa.strip():
            base["progress_at"] = pa.strip()
        return base

    upserts: list[dict[str, Any]] = []
    clears: list[dict[str, Any]] = []
    upsert_keys: list[str] = []
    eligible: list[str] = []

    def _upsert(key: str, it: Mapping[str, Any]) -> None:
        upserts.append(_pack_progress(it))
        upsert_keys.append(str(key))

    min_ms = max(0, min_seconds) * 1000
    delta_ms = max(0, delta_seconds) * 1000

    # Upserts
    for k, s_it in (src_idx or {}).items():
        if not isinstance(s_it, Mapping):
            continue
        s_ms = _progress_ms(s_it)
        s_percent = _progress_percent(s_it)
        if (s_ms is None or s_ms <= 0) and (s_percent is None or s_percent <= 0):
            continue
        if s_ms is not None and min_ms and s_ms < min_ms:
            continue
        s_dur = _duration_ms(s_it)
        p = _pct(s_ms, s_dur) if s_ms is not None else s_percent
        if _at_completion_cutoff(p, s_it):
            # Near completion: let history sync handle the played state.
            continue
        eligible.append(str(k))

        d_it = dst_idx.get(k)
        d_ms = _progress_ms(d_it) if isinstance(d_it, Mapping) else None
        d_percent = _progress_percent(d_it) if isinstance(d_it, Mapping) else None

        # If destination has no progress, always upsert.
        if d_ms is None and d_percent is None:
            _upsert(k, s_it)
            continue

        if s_ms is None:
            if s_percent is None:
                continue
            if d_percent is None or abs(float(s_percent) - float(d_percent)) >= 0.1:
                _upsert(k, s_it)
            continue

        if d_ms is None:
            s_pct = _pct(s_ms, s_dur) or s_percent
            if s_pct is None or d_percent is None or abs(float(s_pct) - float(d_percent)) >= 0.1:
                _upsert(k, s_it)
            continue

        if abs(s_ms - d_ms) < delta_ms:
            continue

        s_ep = _progress_epoch(s_it)
        d_ep = _progress_epoch(d_it) if isinstance(d_it, Mapping) else None

        # If source is ahead by a meaningful margin, always upsert.
        if s_ms > d_ms and (s_ms - d_ms) >= delta_ms:
            _upsert(k, s_it)
            continue

        # Avoid regressing progress unless the source is clearly newer.
        if s_ms < d_ms:
            if s_ep is not None and d_ep is not None:
                if s_ep < d_ep:
                    continue

                if (not propagate_timestamp_updates) and s_ep == d_ep:
                    continue
                _upsert(k, s_it)
                continue
            # No timestamps: do not regress.
            continue

        if s_ep is not None and d_ep is not None and s_ep < d_ep:
            continue

        _upsert(k, s_it)

    # Clears
    for k, s_it in (src_idx or {}).items():
        if not isinstance(s_it, Mapping):
            continue
        s_ms = _progress_ms(s_it)
        s_percent = _progress_percent(s_it)
        if not ((s_ms is not None and s_ms <= 0) or (s_ms is None and s_percent is not None and s_percent <= 0)):
            continue

        d_it = (dst_idx or {}).get(k)
        if not isinstance(d_it, Mapping):
            continue
        d_ms = _progress_ms(d_it)
        d_percent = _progress_percent(d_it)
        if (d_ms is None or d_ms <= 0) and (d_percent is None or d_percent <= 0):
            continue

        base = minimal(s_it)
        base["progress_ms"] = 0
        clears.append(base)

    if cfg.get("target_single_resume_per_show") and upserts:
        src_eps = [(k, src_idx[k]) for k in eligible if isinstance(src_idx.get(k), Mapping) and _norm_type(src_idx[k].get("type")) == "episode"]
        held_idx = dst_idx if target_idx is None else target_idx
        dst_eps = [(str(k), it) for k, it in (held_idx or {}).items() if isinstance(it, Mapping) and _norm_type(it.get("type")) == "episode"]
        groups = show_group_ids([it for _, it in src_eps] + [it for _, it in dst_eps])
        src_group = {k: g for (k, _), g in zip(src_eps, groups) if g is not None}
        newest: dict[int, tuple[int, str]] = {}
        for (k, it), g in zip(src_eps, groups):
            if g is None:
                continue
            rank = (_progress_epoch(it) or 0, k)
            if g not in newest or rank > newest[g]:
                newest[g] = rank
        held: dict[int, list[tuple[tuple[Any, Any], int]]] = {}
        for (_k, it), g in zip(dst_eps, groups[len(src_eps):]):
            if g is not None:
                held.setdefault(g, []).append((_episode_coord(it), _progress_epoch(it) or 0))
        kept: list[dict[str, Any]] = []
        for k, packed in zip(upsert_keys, upserts):
            g = src_group.get(k)
            if g is None:
                kept.append(packed)
                continue
            epoch, key = newest[g]
            coord = _episode_coord(src_idx[k])
            if key == k and all(epoch > d_epoch for d_coord, d_epoch in held.get(g, []) if d_coord != coord):
                kept.append(packed)
        upserts = kept

    return upserts, clears


def _episode_coord(item: Mapping[str, Any]) -> tuple[Any, Any]:
    def num(value: Any) -> Any:
        try:
            return int(str(value).strip())
        except Exception:
            return value
    return num(item.get("season")), num(item.get("episode"))
