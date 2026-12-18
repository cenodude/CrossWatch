# /providers/sync/trakt/_common.py
# TRAKT Module for common functions
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, NoReturn

from cw_platform import capture_mode
from cw_platform.app_version import user_agent as http_user_agent
from cw_platform.id_map import minimal as id_minimal, canonical_key
from cw_platform.anime_mapping.service import mapped_or_default_media_type
from cw_platform.run_control import cancel_requested, raise_if_cancelled
from cw_platform.config_base import state_dir as cw_state_dir

from .._mod_common import request_with_retries
from .._log import log as cw_log


class TraktPaginationError(RuntimeError):
    status_code: int | None = None


class TraktPager:
    def __init__(self, feature: str, *, check_cancel: bool = True) -> None:
        self.feature = feature
        self.check_cancel = check_cancel
        self.seen: set[bytes] = set()

    def _fail(self, reason: str, page: int, **fields: Any) -> NoReturn:
        cw_log("TRAKT", self.feature, "warn", "pagination_incomplete", reason=reason, page=page, **fields)
        error = TraktPaginationError(f"Trakt {self.feature} pagination incomplete: {reason} on page {page}")
        status = fields.get("status")
        error.status_code = status if type(status) is int else None
        raise error

    def read(self, response: Any, page: int, *, bucket: str | None = None) -> list[Any]:
        if self.check_cancel:
            raise_if_cancelled()
        if response.status_code != 200:
            self._fail("http_failed", page, status=response.status_code)
        try:
            rows = response.json()
        except Exception:
            self._fail("invalid_json", page)
        if bucket and isinstance(rows, Mapping):
            rows = rows.get(bucket)
        if not isinstance(rows, list):
            self._fail("invalid_response", page)
        headers = {str(k).lower(): v for k, v in (getattr(response, "headers", None) or {}).items()}
        cw_log(
            "TRAKT", self.feature, "debug", "index_page", page=page, rows=len(rows),
            reported_pages=headers.get("x-pagination-page-count"),
            reported_items=headers.get("x-pagination-item-count"),
            applied_limit=headers.get("x-pagination-limit"),
        )
        if not rows:
            return []
        fingerprint = hashlib.sha256(
            json.dumps(sorted(json.dumps(row, sort_keys=True) for row in rows)).encode("utf-8")
        ).digest()
        if fingerprint in self.seen:
            self._fail("repeated_page", page)
        self.seen.add(fingerprint)
        return rows

    @staticmethod
    def last(response: Any, page: int, rows: list[Any]) -> bool:
        headers = {str(k).lower(): v for k, v in (getattr(response, "headers", None) or {}).items()}
        try:
            pages = int(headers["x-pagination-page-count"])
            limit = int(headers["x-pagination-limit"])
        except (KeyError, TypeError, ValueError):
            return False
        return 0 < len(rows) < limit and page >= pages


# headers
def _user_agent() -> str:
    return http_user_agent("TRAKT", override_env="CW_TRAKT_UA")

STATE_DIR: Path | None = None


def _state_dir() -> Path:
    if STATE_DIR is None:
        return cw_state_dir()
    return STATE_DIR


_ACT_MEMO: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_HISTORY_REMOVED: list[float] = [0.0]
_REMOVED_PLAYS: dict[str, None] = {}
_REMOVED_PLAYS_MAX = 5000
_REMOVED_PLAYS_LOCK = threading.Lock()
_SETTINGS_MEMO: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}


def _pair_scope() -> str | None:
    for k in ("CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR"):
        v = os.getenv(k)
        if v and str(v).strip():
            return str(v).strip()
    return None


def _is_capture_mode() -> bool:
    return capture_mode.active("TRAKT")


def _safe_scope(value: str) -> str:
    s = "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(value))
    s = s.strip("_ ")
    while "__" in s:
        s = s.replace("__", "_")
    return s[:96] if s else "default"


def state_file(name: str) -> Path:
    scope = _pair_scope()
    safe = _safe_scope(scope) if scope else "unscoped"
    p = Path(name)
    if p.suffix:
        return _state_dir() / f"{p.stem}.{safe}{p.suffix}"
    return _state_dir() / f"{name}.{safe}"


def account_state_file(name: str) -> Path:
    return _state_dir() / name


def _read_json(path: Path, *, account_wide: bool = False) -> dict[str, Any]:
    if _is_capture_mode() or (_pair_scope() is None and not account_wide):
        return {}
    try:
        return json.loads(path.read_text("utf-8"))
    except Exception:
        return {}


def _write_json(path: Path, data: Mapping[str, Any], *, account_wide: bool = False) -> bool:
    if _is_capture_mode() or (_pair_scope() is None and not account_wide):
        return False
    try:
        _state_dir().mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True), "utf-8")
        os.replace(tmp, path)
    except Exception:
        return False
    return True


STATUS_HINTS = {420: "trakt_limit", 423: "trakt_account_locked", 426: "trakt_vip_required"}


def status_hint(status: Any) -> str:
    try:
        return STATUS_HINTS.get(int(status), f"http:{status}")
    except (TypeError, ValueError):
        return f"http:{status}"


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _chunk(seq: list[Any], n: int) -> Iterable[list[Any]]:
    n = max(1, int(n or 1))
    for i in range(0, len(seq), n):
        yield seq[i : i + n]


def _last_limit_path() -> Path:
    return state_file("trakt_last_limit_error.json")


def _record_limit_error(feature: str) -> None:
    if _is_capture_mode() or _pair_scope() is None:
        return
    try:
        _last_limit_path().parent.mkdir(parents=True, exist_ok=True)
        tmp = _last_limit_path().with_suffix(".tmp")
        tmp.write_text(
            json.dumps(
                {"feature": feature, "ts": _now_iso()},
                ensure_ascii=False,
                sort_keys=True,
            ),
            "utf-8",
        )
        os.replace(tmp, _last_limit_path())
    except Exception as e:
        cw_log("TRAKT", "common", "warn", "limit_error_save_failed", limit_feature=feature, error=str(e))


def headers_for_adapter(adapter: Any) -> dict[str, str]:
    return build_headers(
        {"trakt": {"client_id": adapter.cfg.client_id, "access_token": adapter.cfg.access_token}}
    )


def _watermark_path() -> Path:
    return state_file("trakt.watermarks.json")


def _dropped_path() -> Path:
    return state_file("trakt_dropped.index.json")


def load_watermarks() -> dict[str, str]:
    if _is_capture_mode() or _pair_scope() is None:
        return {}
    raw = _read_json(_watermark_path())
    return {k: str(v) for k, v in (raw or {}).items() if isinstance(k, str) and isinstance(v, str) and v.strip()}


def save_watermark(feature: str, iso_ts: str) -> None:
    if _pair_scope() is None:
        return
    if (_pair_scope() or "").startswith("health:"):
        return
    data = load_watermarks()
    data[str(feature)] = str(iso_ts)
    _write_json(_watermark_path(), data)


def get_watermark(feature: str) -> str | None:
    if _pair_scope() is None:
        return None
    return load_watermarks().get(str(feature))


def update_watermark_if_new(feature: str, iso_ts: str | None) -> str | None:
    if not _iso_ok(iso_ts):
        return get_watermark(feature)
    current = get_watermark(feature)
    new = _max_iso(current, iso_ts)
    if new and new != current:
        save_watermark(feature, new)
    return new


def _iso_ok(value: object) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except Exception:
        return False


def _iso_z(value: str | None) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("invalid ISO timestamp")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _max_iso(a: str | None, b: str | None) -> str | None:
    if not _iso_ok(a):
        return _iso_z(b) if _iso_ok(b) else None
    if not _iso_ok(b):
        return _iso_z(a)
    a_z = _iso_z(a)
    b_z = _iso_z(b)
    dt_a = datetime.fromisoformat(a_z.replace("Z", "+00:00"))
    dt_b = datetime.fromisoformat(b_z.replace("Z", "+00:00"))
    return _iso_z(a if dt_a >= dt_b else b)


def forget_activities_after_write(response: Any, *args: Any, **kwargs: Any) -> None:
    request = getattr(response, "request", None)
    method = str(getattr(request, "method", "") or "").upper()
    status = getattr(response, "status_code", 0)
    if method != "GET" and isinstance(status, int) and 200 <= status < 300:
        _ACT_MEMO.clear()
        if "/sync/history/remove" in str(getattr(request, "url", "") or ""):
            ids = _removed_play_ids(getattr(request, "body", None))
            if ids is None or not _removal_confirmed(response, ids):
                _HISTORY_REMOVED[0] = time.time()
                return
            with _REMOVED_PLAYS_LOCK:
                for ident in ids:
                    _REMOVED_PLAYS.pop(ident, None)
                    _REMOVED_PLAYS[ident] = None
                while len(_REMOVED_PLAYS) > _REMOVED_PLAYS_MAX:
                    _REMOVED_PLAYS.pop(next(iter(_REMOVED_PLAYS)))


def _removed_play_ids(body: Any) -> list[str] | None:
    try:
        doc = json.loads(body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else str(body or ""))
    except (TypeError, ValueError, UnicodeDecodeError):
        return None
    if not isinstance(doc, Mapping) or any(value for key, value in doc.items() if key != "ids"):
        return None
    ids = doc.get("ids")
    if not isinstance(ids, list) or not ids or any(type(value) is not int for value in ids):
        return None
    return [str(value) for value in ids]


def _removal_confirmed(response: Any, ids: list[str]) -> bool:
    try:
        payload = response.json()
    except Exception:
        return False
    if not isinstance(payload, Mapping):
        return False
    deleted = payload.get("deleted") if payload.get("deleted") is not None else payload.get("removed")
    not_found = payload.get("not_found") or {}
    if not isinstance(deleted, Mapping) or not isinstance(not_found, Mapping):
        return False
    total = 0
    for bucket in ("movies", "episodes", "shows", "seasons"):
        value = deleted.get(bucket)
        if value is None:
            continue
        if type(value) is not int or value < 0:
            return False
        total += value
    missing = not_found.get("ids") or []
    if not isinstance(missing, list):
        return False
    absent = {str(value.get("id") if isinstance(value, Mapping) else value) for value in missing}
    return total == len([ident for ident in ids if ident not in absent])


def history_removed_at() -> float:
    return _HISTORY_REMOVED[0]


def removed_history_ids() -> frozenset[str]:
    with _REMOVED_PLAYS_LOCK:
        return frozenset(_REMOVED_PLAYS)


def _page_rows(response: Any) -> list[Any] | None:
    if getattr(response, "status_code", None) != 200:
        return None
    try:
        rows = response.json()
    except Exception:
        return None
    return rows if isinstance(rows, list) else None


def _header_int(response: Any, name: str) -> int | None:
    try:
        return int({str(k).lower(): v for k, v in (getattr(response, "headers", None) or {}).items()}[name])
    except (KeyError, TypeError, ValueError):
        return None


def real_total(get: Callable[[int, int], Any], limit: int = 250) -> int | None:
    first = get(1, 1)
    reported = _header_int(first, "x-pagination-item-count") if _page_rows(first) is not None else None
    if reported is None:
        return None
    size = limit
    page = max(1, -(-reported // size))
    full_below: int | None = None
    for _ in range(20):
        response = get(page, limit)
        rows = _page_rows(response)
        if rows is None:
            return None
        applied = _header_int(response, "x-pagination-limit") or limit
        if applied != size:
            size, full_below = applied, None
            guess = max(1, -(-reported // size))
            if guess != page:
                page = guess
                continue
        if len(rows) >= size:
            full_below = page
            page += 1
            continue
        if rows or page == 1 or full_below == page - 1:
            return (page - 1) * size + len(rows)
        page -= 1
    return None


def fetch_last_activities(
    session: Any,
    headers: Mapping[str, str],
    *,
    timeout: float = 15.0,
    max_retries: int = 3,
) -> dict[str, Any] | None:
    now = time.time()
    key = _settings_memo_key(headers)
    ts, cached = _ACT_MEMO.get(key, (0.0, None))
    if cached is not None and (now - ts) < 10.0:
        return cached
    url = "https://api.trakt.tv/sync/last_activities"
    try:
        r = request_with_retries(
            session,
            "GET",
            url,
            headers=dict(headers),
            timeout=timeout,
            max_retries=max_retries,
        )
        if 200 <= r.status_code < 300:
            data = r.json() if (r.text or "").strip() else {}
            _ACT_MEMO[key] = (now, data)
            return data
        return None
    except Exception:
        return None


def _pos_int(v: Any) -> int | None:
    if not isinstance(v, (int, str)):
        return None
    try:
        n = int(v)
    except Exception:
        return None
    return n if n > 0 else None


def _settings_memo_key(headers: Mapping[str, str]) -> tuple[str, str]:
    lowered = {str(k).lower(): str(v) for k, v in dict(headers or {}).items()}
    return lowered.get("trakt-api-key", ""), lowered.get("authorization", "")


def fetch_user_settings(session: Any, headers: Mapping[str, str], *, timeout: float = 15.0, max_retries: int = 3) -> dict[str, Any] | None:
    global _SETTINGS_MEMO
    if not isinstance(_SETTINGS_MEMO, dict):
        _SETTINGS_MEMO = {}
    now = time.time()
    key = _settings_memo_key(headers)
    ts, cached = _SETTINGS_MEMO.get(key, (0.0, None))
    if cached is not None and (now - ts) < 300.0:
        return cached
    try:
        r = request_with_retries(session, "GET", "https://api.trakt.tv/users/settings", headers=dict(headers), params={"extended": "browsing"}, timeout=timeout, max_retries=max_retries)
        if 200 <= r.status_code < 300:
            data = r.json() if (r.text or "").strip() else {}
            _SETTINGS_MEMO[key] = (now, data)
            return data
    except Exception:
        pass
    return None


def watch_only_once(adapter: Any) -> bool | None:
    settings = fetch_user_settings(
        adapter.client.session,
        headers_for_adapter(adapter),
        timeout=float(getattr(adapter.cfg, "timeout", 15.0) or 15.0),
        max_retries=int(getattr(adapter.cfg, "max_retries", 3) or 3),
    )
    if not isinstance(settings, Mapping):
        return None
    browsing = settings.get("browsing")
    if not isinstance(browsing, Mapping):
        return None
    return bool(browsing.get("watch_only_once", False))


def resolve_watchlist_limit(adapter: Any, cfg: Mapping[str, Any]) -> int | None:
    override = _pos_int(cfg.get("watchlist_limit"))
    if override is not None:
        return override

    settings = fetch_user_settings(
        adapter.client.session,
        headers_for_adapter(adapter),
        timeout=float(getattr(adapter.cfg, "timeout", 15.0) or 15.0),
        max_retries=int(getattr(adapter.cfg, "max_retries", 3) or 3),
    )
    if not isinstance(settings, Mapping):
        return None

    limits = settings.get("limits")
    wl = limits.get("watchlist") if isinstance(limits, Mapping) else None
    item_count = _pos_int(wl.get("item_count")) if isinstance(wl, Mapping) else None
    if item_count is not None:
        return item_count

    user = settings.get("user")
    user = user if isinstance(user, Mapping) else {}
    if not (user.get("vip") or user.get("vip_og") or user.get("vip_ep")):
        return 250
    return None


def extract_latest_ts(activities: Mapping[str, Any], paths: Iterable[Iterable[str]]) -> str | None:
    latest: str | None = None
    for path in paths or []:
        cur: Any = activities
        ok = True
        for key in path:
            if isinstance(cur, Mapping) and key in cur:
                cur = cur[key]
            else:
                ok = False
                break
        if ok and _iso_ok(cur):
            latest = _max_iso(latest, str(cur))
    return latest


def update_watermarks_from_last_activities(activities: Mapping[str, Any] | None) -> dict[str, str]:
    if not isinstance(activities, Mapping):
        return load_watermarks()
    hist = extract_latest_ts(activities, (("movies", "watched_at"), ("episodes", "watched_at")))
    rat = extract_latest_ts(
        activities,
        (("movies", "rated_at"), ("shows", "rated_at"), ("seasons", "rated_at"), ("episodes", "rated_at")),
    )
    wlu = extract_latest_ts(activities, (("watchlist", "updated_at"),))
    update_watermark_if_new("history", hist)
    update_watermark_if_new("ratings", rat)
    update_watermark_if_new("watchlist", wlu)
    return load_watermarks()


def _identity_tokens(item: Mapping[str, Any]) -> set[str]:
    out: set[str] = set()
    try:
        ck = canonical_key(item)
        if ck:
            out.add(str(ck))
    except Exception:
        pass
    ids = item.get("ids") or {}
    if isinstance(ids, Mapping):
        for k, v in ids.items():
            if v is None:
                continue
            sv = str(v).strip()
            if not sv:
                continue
            out.add(f"{str(k).lower()}:{sv.lower()}")
    return out


def load_dropped_show_tokens(adapter: Any) -> set[str]:
    sess = adapter.client.session
    headers = headers_for_adapter(adapter)
    dropped_path = _dropped_path()
    acts = fetch_last_activities(
        sess,
        headers,
        timeout=float(getattr(adapter.cfg, "timeout", 15.0) or 15.0),
        max_retries=int(getattr(adapter.cfg, "max_retries", 3) or 3),
    )
    remote_ts = extract_latest_ts(acts or {}, (("shows", "dropped_at"),))
    cached = _read_json(dropped_path)
    raw_cached_tokens = cached.get("tokens") if isinstance(cached, Mapping) else None
    cached_tokens = raw_cached_tokens if isinstance(raw_cached_tokens, list) else []
    cache_version = int(cached.get("version") or 0) if isinstance(cached, Mapping) else 0
    cache_ok = cache_version >= 2
    if cache_ok and remote_ts and str(cached.get("updated_at") or "").strip() == str(remote_ts).strip():
        return {str(x) for x in cached_tokens if str(x).strip()}
    if cache_ok and not remote_ts and cached_tokens:
        return {str(x) for x in cached_tokens if str(x).strip()}

    tokens: set[str] = set()
    page = 1
    limit = 250
    pager = TraktPager("dropped")
    while True:
        try:
            r = adapter.client.get(
                "https://api.trakt.tv/users/hidden/dropped",
                params={"type": "show", "page": page, "limit": limit},
            )
        except Exception:
            try:
                cw_log("TRAKT", "common", "warn", "dropped_fetch_failed", page=page, path=str(dropped_path))
            except Exception:
                pass
            raise
        if not (200 <= r.status_code < 300):
            try:
                cw_log("TRAKT", "common", "warn", "dropped_fetch_http", page=page, status=r.status_code, path=str(dropped_path))
            except Exception:
                pass
        rows = pager.read(r, page)
        if not rows:
            break
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            show = row.get("show") if isinstance(row.get("show"), Mapping) else row
            if not isinstance(show, Mapping):
                continue
            ids = dict(show.get("ids") or {})
            _fix_imdb(ids)
            if not ids:
                continue
            item = id_minimal(
                {
                    "type": "show",
                    "title": show.get("title"),
                    "year": show.get("year"),
                    "ids": scalar_ids(ids),
                }
            )
            tokens.update(_identity_tokens(item))
        page += 1

    doc = {
        "version": 2,
        "updated_at": str(remote_ts or ""),
        "fetched_at": _now_iso(),
        "tokens": sorted(tokens),
    }
    _write_json(dropped_path, doc)
    return tokens


def tag_dropped_shows(adapter: Any, items: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    shows: list[dict[str, Any]] = []
    skipped = 0
    for item in items:
        ids = ids_for_trakt({"type": "show", "ids": dict(item.get("ids") or {})})
        if ids:
            shows.append({"ids": ids})
        else:
            skipped += 1
    confirmed = 0
    not_found = 0
    errors = 0
    for start in range(0, len(shows), 500):
        if cancel_requested():
            break
        part = shows[start:start + 500]
        try:
            r = adapter.client.post("https://api.trakt.tv/users/hidden/dropped", json={"shows": part})
        except Exception as e:
            cw_log("TRAKT", "history", "warn", "dropped_tag_failed", count=len(part), error=str(e))
            errors += len(part)
            continue
        if not (200 <= r.status_code < 300):
            cw_log("TRAKT", "history", "warn", "dropped_tag_http", count=len(part), status=r.status_code)
            errors += len(part)
            continue
        try:
            body = r.json() if (r.text or "").strip() else {}
        except Exception:
            body = {}
        added = body.get("added") if isinstance(body, Mapping) else None
        missing = body.get("not_found") if isinstance(body, Mapping) else None
        confirmed += int((added or {}).get("shows") or 0) if isinstance(added, Mapping) else 0
        not_found += len((missing or {}).get("shows") or []) if isinstance(missing, Mapping) else 0
    cw_log("TRAKT", "history", "info", "dropped_tagged", attempted=len(shows), confirmed=confirmed,
           skipped=skipped, not_found=not_found, errors=errors)
    return {"attempted": len(shows), "confirmed": confirmed, "skipped": skipped, "not_found": not_found, "errors": errors}


def build_headers(arg1: Any, access_token: str | None = None) -> dict[str, str]:
    client_id = ""
    token = ""
    if isinstance(arg1, Mapping) and access_token is None:
        t = arg1.get("trakt") or arg1
        client_id = str(t.get("client_id") or "").strip()
        token = str(t.get("access_token") or "").strip()
    else:
        client_id = str(arg1 or "").strip()
        token = str(access_token or "").strip()
    headers: dict[str, str] = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "trakt-api-version": "2",
        "trakt-api-key": client_id,
        "User-Agent": _user_agent(),
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


# ids / keys
_ALLOWED_ID_KEYS = ("tmdb", "imdb", "tvdb", "trakt")


def scalar_ids(ids: Any) -> dict[str, str]:
    if not isinstance(ids, Mapping):
        return {}
    return {str(k): str(v) for k, v in ids.items()
            if isinstance(v, (str, int)) and not isinstance(v, bool) and str(v).strip()}


def _fix_imdb(ids: dict[str, Any]) -> None:
    v = str(ids.get("imdb") or "").strip()
    if not v:
        return
    if not v.startswith("tt"):
        digits = "".join(ch for ch in v if ch.isdigit())
        if digits:
            ids["imdb"] = f"tt{digits}"


def normalize_watchlist_row(row: Mapping[str, Any]) -> dict[str, Any]:
    t = str(row.get("type") or "movie").lower()

    if t == "movie":
        payload = row.get("movie") or {}
        ids = dict(payload.get("ids") or {})
        _fix_imdb(ids)
        return id_minimal(
            {
                "type": "movie",
                "title": payload.get("title"),
                "year": payload.get("year"),
                "ids": scalar_ids(ids),
            }
        )

    if t == "show":
        payload = row.get("show") or {}
        ids = dict(payload.get("ids") or {})
        _fix_imdb(ids)
        return id_minimal(
            {
                "type": "show",
                "title": payload.get("title"),
                "year": payload.get("year"),
                "ids": scalar_ids(ids),
            }
        )

    if t == "season":
        season = row.get("season") or {}
        show = row.get("show") or {}
        ids = dict(season.get("ids") or {})
        show_ids = dict(show.get("ids") or {})
        _fix_imdb(ids)
        _fix_imdb(show_ids)
        number = season.get("number")
        m = {
            "type": "season",
            "title": show.get("title"),
            "series_title": show.get("title"),
            "year": show.get("year"),
            "season": number,
            "ids": scalar_ids(ids),
        }
        if show_ids:
            m["show_ids"] = scalar_ids(show_ids)
        return id_minimal(m)

    if t == "episode":
        episode = row.get("episode") or {}
        show = row.get("show") or {}
        ids = dict(episode.get("ids") or {})
        show_ids = dict(show.get("ids") or {})
        _fix_imdb(ids)
        _fix_imdb(show_ids)
        season_no = episode.get("season")
        episode_no = episode.get("number")
        m = {
            "type": "episode",
            "title": episode.get("title") or show.get("title"),
            "series_title": show.get("title"),
            "year": show.get("year"),
            "season": season_no,
            "episode": episode_no,
            "ids": scalar_ids(ids),
        }
        if show_ids:
            m["show_ids"] = scalar_ids(show_ids)
        return id_minimal(m)

    return id_minimal(row)


def normalize(obj: Mapping[str, Any]) -> dict[str, Any]:
    if "ids" in obj and "type" in obj:
        return id_minimal(obj)
    if "type" in obj and any(k in obj for k in ("movie", "show", "season", "episode")):
        return normalize_watchlist_row(obj)
    return id_minimal(obj)


def key_of(item: Mapping[str, Any]) -> str:
    return canonical_key(item)


def ids_for_trakt(item: Mapping[str, Any]) -> dict[str, Any]:
    ids = dict(item.get("ids") or {})
    _fix_imdb(ids)

    def _coerce(key: str, value: Any) -> Any:
        if value is None:
            return None
        if key in ("trakt", "tvdb", "tmdb"):
            # Trakt expects numeric IDs as integers in the sync endpoints.
            try:
                return int(value)
            except Exception:
                s = str(value).strip()
                return int(s) if s.isdigit() else None
        if key == "imdb":
            s = str(value).strip()
            return s or None
        # slug or any other string-ish id
        s = str(value).strip()
        return s or None

    t = str(item.get("type") or "").lower()
    
    if t in ("episode", "season"):
        has_ep_scope = item.get("season") is not None and item.get("episode") is not None
        if t == "episode" and has_ep_scope and not item.get("show_ids"):
            server_hint = any(ids.get(k) for k in ("plex", "jellyfin", "emby"))
            if not server_hint:
                return {}

        show_ids = dict(item.get("show_ids") or {})
        for key in list(ids.keys()):
            if key in show_ids and str(ids.get(key)) == str(show_ids.get(key)):
                ids.pop(key, None)

        out: dict[str, Any] = {}
        for key in ("tmdb", "imdb", "tvdb", "trakt"):
            v = _coerce(key, ids.get(key))
            if v is not None:
                out[key] = v
        return out

    out2: dict[str, Any] = {}
    for k in _ALLOWED_ID_KEYS:
        v = _coerce(k, ids.get(k))
        if v is not None:
            out2[k] = v
    return out2


def pick_trakt_kind(item: Mapping[str, Any]) -> str:
    t = str(item.get("type") or "movie").strip().lower()
    if t == "episode":
        return "episodes"
    if t == "season":
        return "seasons"
    media_type = mapped_or_default_media_type(item)
    if media_type == "show":
        return "shows"
    return "movies"


def build_watchlist_body(items: Iterable[Mapping[str, Any]], *, date_field: str | None = None, item_fields: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {}
    nested_shows: dict[str, dict[str, Any]] = {}

    def push(bucket: str, obj: dict[str, Any]) -> None:
        body.setdefault(bucket, []).append(obj)

    def show_scope_ids(it: Mapping[str, Any]) -> dict[str, Any]:
        return {
            k: str(v)
            for k, v in dict(it.get("show_ids") or {}).items()
            if k in ("trakt", "slug", "tmdb", "imdb", "tvdb") and v
        }

    def show_key(ids: Mapping[str, Any]) -> str:
        return json.dumps(
            {k: ids.get(k) for k in ("trakt", "slug", "tmdb", "imdb", "tvdb") if ids.get(k)},
            sort_keys=True,
        )

    def with_date(obj: dict[str, Any], it: Mapping[str, Any]) -> dict[str, Any]:
        if date_field:
            value = it.get(date_field)
            if value:
                obj[date_field] = str(value)
        return obj

    def with_fields(obj: dict[str, Any], it: Mapping[str, Any]) -> dict[str, Any]:
        if item_fields:
            obj.update(item_fields(it))
        return with_date(obj, it)

    def nested_show_obj(entry: Mapping[str, Any]) -> dict[str, Any]:
        obj: dict[str, Any] = {"ids": entry["ids"]}
        if entry.get("seasons"):
            obj["seasons"] = list(entry["seasons"].values())
        if date_field and entry.get(date_field):
            obj[date_field] = entry[date_field]
        return obj

    for it in items or []:
        kind = pick_trakt_kind(it)
        ids = ids_for_trakt(it)
        if kind == "movies":
            if ids:
                push("movies", with_fields({"ids": ids}, it))
            continue

        if kind == "shows":
            if ids:
                skey = show_key(ids)
                entry = nested_shows.setdefault(skey, {"ids": ids, "seasons": {}})
                with_date(entry, it)
            continue

        if kind == "seasons":
            season_no = it.get("season")
            if season_no is None:
                season_no = it.get("number")
            if ids:
                push("seasons", with_date({"ids": ids}, it))
                continue
            show_ids = show_scope_ids(it)
            if show_ids and season_no is not None:
                skey = show_key(show_ids)
                entry = nested_shows.setdefault(skey, {"ids": show_ids, "seasons": {}})
                try:
                    season_i = int(str(season_no))
                except Exception:
                    continue
                season_entry = entry["seasons"].setdefault(season_i, {"number": season_i})
                with_date(season_entry, it)
            continue

        if kind == "episodes":
            season_no = it.get("season")
            if season_no is None:
                season_no = it.get("season_number")
            episode_no = it.get("episode")
            if episode_no is None:
                episode_no = it.get("episode_number")

            show_ids = show_scope_ids(it)
            show_scope_ok = bool(show_ids and season_no is not None and episode_no is not None)
            strong_ids = bool(ids and ("trakt" in ids or "tvdb" in ids))
            use_ids = bool(ids) and (strong_ids or not show_scope_ok)

            # Prefer show-scoped season/episode when weak episode IDs.
            if use_ids:
                push("episodes", with_fields({"ids": ids}, it))
                continue

            if show_scope_ok:
                skey = show_key(show_ids)
                entry = nested_shows.setdefault(skey, {"ids": show_ids, "seasons": {}})
                try:
                    season_i = int(str(season_no))
                    episode_i = int(str(episode_no))
                except Exception:
                    continue
                season_entry = entry["seasons"].setdefault(season_i, {"number": season_i, "episodes": []})
                season_entry.setdefault("episodes", []).append(with_fields({"number": episode_i}, it))
    if nested_shows:
        body.setdefault("shows", []).extend(
            nested_show_obj(v)
            for v in nested_shows.values()
            if v.get("ids")
        )
    return body
