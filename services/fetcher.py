# services/fetcher.py
# CrossWatch - Streaming history from CrossWatch Fetcher
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
import hashlib
import hmac
import json
import secrets
import sqlite3
import threading
import time
from typing import Any

from cw_platform.config_base import update_config
from cw_platform.history_events import history_sync_key, minimal_history_item
from cw_platform.id_map import REVIEW_FIELD, canonical_key
from cw_platform.provider_instances import ensure_instance_block, get_instance_block, list_instance_ids, normalize_instance_id

from . import fetcher_store as store
from .artwork_choices import revision

try:
    from _logging import log as BASE_LOG
except Exception:
    BASE_LOG = None

KEY = "fetcher"
PROVIDER = "FETCHER"
FORMAT = 1
MIN_VERSION = "0.1.0"
CHECK_SECONDS = 6 * 3600
OVERLAP_SECONDS = 7 * 86400
DETAIL_SETTLE_SECONDS = 12 * 3600
DETAIL_RETRY_SECONDS = 5400
LIVE_OPEN_SECONDS = 900
LIVE_MARGIN_SECONDS = 1800
LIVE_LATE_SECONDS = 300
LIVE_MIN_PERCENT = 3.0
WANTS_LIMIT = 2000
SHOWN_ROWS = 200
SHOWN_TITLES = 8
MAX_ITEMS = 1000
CONNECT_SECONDS = 600
MAX_PENDING = 20
MAX_BROWSERS = 10


def _service(label: str, *, history: bool, live: bool, tested: bool = False, details: bool = False, url: str = "") -> dict[str, Any]:
    return {"label": label, "history": history, "live": live, "tested": tested, "details": details, "url": url}


SERVICES: dict[str, dict[str, Any]] = {
    "netflix": _service("Netflix", history=True, live=True, tested=True, details=True, url="https://www.netflix.com/"),
    "amazon-prime": _service("Prime Video", history=True, live=True, url="https://www.primevideo.com/"),
    "hbo-max": _service("HBO Max", history=True, live=True, url="https://www.hbomax.com/"),
    "discoveryplus": _service("discovery+", history=True, live=True, url="https://www.discoveryplus.com/"),
    "viaplay": _service("Viaplay", history=True, live=True, url="https://viaplay.com/"),
    "mubi": _service("MUBI", history=True, live=True, url="https://mubi.com/"),
    "crave": _service("Crave", history=True, live=True, url="https://www.crave.ca/"),
    "adn": _service("ADN", history=True, live=True, url="https://animationdigitalnetwork.com/"),
    "nrk": _service("NRK", history=True, live=True, url="https://tv.nrk.no/"),
    "tv2-play": _service("TV 2 Play", history=True, live=True, url="https://play.tv2.no/"),
    "crunchyroll": _service("Crunchyroll", history=True, live=False, url="https://www.crunchyroll.com/"),
    "disneyplus": _service("Disney+", history=False, live=True, url="https://www.disneyplus.com/"),
    "apple-tv": _service("Apple TV", history=False, live=True, url="https://tv.apple.com/"),
    "skyshowtime": _service("SkyShowtime", history=False, live=True, url="https://www.skyshowtime.com/"),
    "amc-plus": _service("AMC+", history=False, live=True, url="https://www.amcplus.com/"),
    "hotstar": _service("Hotstar", history=False, live=True, url="https://www.hotstar.com/"),
    "kijk-nl": _service("Kijk", history=False, live=True, url="https://www.kijk.nl/"),
    "vrtnu-be": _service("VRT MAX", history=False, live=True, url="https://www.vrt.be/vrtmax/"),
    "vtmgo-be": _service("VTM GO", history=False, live=True, url="https://www.vtmgo.be/"),
    "goplay-be": _service("GoPlay", history=False, live=True, url="https://www.goplay.be/"),
    "streamz-be": _service("Streamz", history=False, live=True, url="https://www.streamz.be/"),
    "go3": _service("Go3", history=False, live=True, url="https://go3.lv/"),
    "tet-plus": _service("Tet TV+", history=False, live=True, url="https://tet.plus/"),
    "player-pl": _service("Player.pl", history=False, live=True, url="https://player.pl/"),
    "polsatboxgo-pl": _service("Polsat Box Go", history=False, live=True, url="https://polsatboxgo.pl/"),
    "vidio": _service("Vidio", history=False, live=True, url="https://www.vidio.com/"),
}
PROBLEMS = {"login", "refused", "changed", "failed", "profile"}
LIVE_STATES = {"playing", "paused", "stopped"}

_PENDING: dict[str, dict[str, Any]] = {}
_PENDING_LOCK = threading.Lock()


class FetcherError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def log(message: str, level: str = "INFO") -> None:
    if BASE_LOG is not None:
        BASE_LOG(str(message), level=level, module="FETCHER")


def _text(value: Any, limit: int = 200) -> str:
    if value is None or isinstance(value, (Mapping, list, tuple, set, bool)):
        return ""
    return " ".join("".join(ch for ch in str(value)[: limit * 4] if ch.isprintable() or ch.isspace()).split())[:limit]


def _int(value: Any, low: int, high: int) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = int(float(value))
    except (TypeError, ValueError, OverflowError):
        return None
    return number if low <= number <= high else None


def _float(value: Any, low: float, high: float) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if low <= number <= high else None


def _moment(value: Any) -> int | None:
    number = _int(value, 1, 10**14)
    if number is None:
        return None
    seconds = number // 1000 if number > 10**11 else number
    return seconds if 946684800 <= seconds <= time.time() + 86400 else None


def _year(value: Any) -> int | None:
    return _int(value, 1870, 2200)


def block_of(cfg: Mapping[str, Any], instance: Any) -> dict[str, Any]:
    return get_instance_block(cfg, KEY, normalize_instance_id(instance))


def is_configured(block: Mapping[str, Any] | None) -> bool:
    return any(isinstance(row, Mapping) and row.get("token_hash") for row in (block or {}).get("browsers") or [])


def service_settings(block: Mapping[str, Any], service: str) -> dict[str, Any]:
    services = block.get("services")
    settings = services.get(service) if isinstance(services, Mapping) else None
    return dict(settings) if isinstance(settings, Mapping) else {}


def _change(instance: str, mutate: Any) -> dict[str, Any]:
    def apply(cfg: dict[str, Any]) -> dict[str, Any]:
        block = ensure_instance_block(cfg, KEY, instance)
        mutate(block)
        return dict(block)

    return update_config(apply)[1]


def _set_service(instance: str, service: str, **values: Any) -> dict[str, Any]:
    def mutate(block: dict[str, Any]) -> None:
        services = block.get("services")
        if not isinstance(services, dict):
            services = block["services"] = {}
        settings = {**(services.get(service) or {}), **values}
        services[service] = {key: value for key, value in settings.items() if value is not None}

    return _change(instance, mutate)


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def browser_for_token(cfg: Mapping[str, Any], token: Any) -> tuple[str, str] | None:
    got = _text(token, 200)
    if len(got) < 32:
        return None
    digest, found = _hash(got), None
    for instance in list_instance_ids(cfg, KEY):
        for row in block_of(cfg, instance).get("browsers") or []:
            if isinstance(row, Mapping) and hmac.compare_digest(str(row.get("token_hash") or ""), digest):
                found = (normalize_instance_id(instance), str(row.get("id") or ""))
    return found


def _prune_pending() -> None:
    limit = time.time() - CONNECT_SECONDS
    for key in [key for key, row in _PENDING.items() if row["created"] < limit]:
        del _PENDING[key]


def connect_start(name: Any, version: Any) -> dict[str, Any]:
    with _PENDING_LOCK:
        _prune_pending()
        if len(_PENDING) >= MAX_PENDING:
            raise FetcherError(429, "too_many_requests", "Too many open connection requests. Try again in a few minutes.")
        request_id, secret = secrets.token_urlsafe(18), secrets.token_urlsafe(32)
        alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        code = "".join(secrets.choice(alphabet) for _ in range(6))
        _PENDING[request_id] = {"created": time.time(), "secret": _hash(secret), "code": code, "state": "waiting",
                                "name": _text(name, 60) or "Browser", "version": _text(version, 20)}
    return {"id": request_id, "secret": secret, "code": code, "expires_in": CONNECT_SECONDS}


def _pending(request_id: Any) -> dict[str, Any]:
    _prune_pending()
    row = _PENDING.get(str(request_id or ""))
    if row is None:
        raise FetcherError(404, "request_expired", "This connection request has expired. Start again in the extension.")
    return row


def connect_info(request_id: Any) -> dict[str, Any]:
    with _PENDING_LOCK:
        row = _pending(request_id)
        return {key: row[key] for key in ("name", "code", "state")}


def connect_decide(request_id: Any, approve: bool, instance: Any = "default") -> dict[str, Any]:
    with _PENDING_LOCK:
        row = _pending(request_id)
        if row["state"] != "waiting":
            raise FetcherError(409, "request_handled", "This connection request was already answered.")
        if not approve:
            row["state"] = "denied"
            return {"state": "denied"}
        inst = normalize_instance_id(instance)
        token, browser = secrets.token_urlsafe(32), secrets.token_hex(6)

        def mutate(block: dict[str, Any]) -> None:
            browsers = [entry for entry in block.get("browsers") or [] if isinstance(entry, dict)]
            if len(browsers) >= MAX_BROWSERS:
                raise FetcherError(409, "too_many_browsers", "Remove a browser from this connection first.")
            block["browsers"] = [*browsers, {"id": browser, "name": row["name"], "token_hash": _hash(token), "created_at": store.now()}]
            block["instance_id"] = inst

        _change(inst, mutate)
        row.update(state="approved", token=token, instance=inst)
    log(f"browser connected inst={inst}")
    return {"state": "approved", "instance": inst}


def connect_poll(request_id: Any, secret: Any) -> dict[str, Any]:
    with _PENDING_LOCK:
        row = _pending(request_id)
        if not hmac.compare_digest(row["secret"], _hash(_text(secret, 200))):
            raise FetcherError(403, "wrong_secret", "This connection request belongs to another browser.")
        if row["state"] == "waiting":
            return {"state": "waiting"}
        del _PENDING[str(request_id)]
        return {"state": row["state"], **({"token": row["token"], "instance": row["instance"]} if row["state"] == "approved" else {})}


def remove_browser(instance: Any, browser: Any = "") -> bool:
    inst, removed = normalize_instance_id(instance), []

    def mutate(block: dict[str, Any]) -> None:
        keep = [row for row in block.get("browsers") or [] if isinstance(row, dict) and browser and row.get("id") != browser]
        removed.append(len(block.get("browsers") or []) - len(keep))
        block["browsers"] = keep

    _change(inst, mutate)
    return bool(removed[0])


def plan(cfg: Mapping[str, Any], instance: str) -> dict[str, Any]:
    block, now = block_of(cfg, instance), store.now()
    services: dict[str, Any] = {}
    with store.reading() as conn:
        for service, about in SERVICES.items():
            settings = service_settings(block, service)
            if not settings.get("enabled"):
                continue
            info = store.service_info(conn, instance, service)
            row: dict[str, Any] = {"profile": settings.get("profile") or None, "live": about["live"], "history": None, "wants": {}}
            if about["history"]:
                full = info.get("full_done")
                row["history"] = {"mode": "recent" if full else "full", "page": 0 if full else int(info.get("page") or 0),
                                  "until": max(0, int(info.get("top_at") or 0) - OVERLAP_SECONDS) * 1000 if full else 0,
                                  "checked_at": info.get("checked_at"), "asked_at": info.get("asked_at")}
            if about["details"]:
                row["wants"] = _wants(conn, instance, service, now)
            services[service] = row
        shown = {"playing": _cards(conn, instance, "status='playing'", SHOWN_TITLES), "recent": _cards(conn, instance, "status='ready'", SHOWN_TITLES)}
    return {"instance": instance, "format": FORMAT, "every": CHECK_SECONDS, "services": services, "shown": shown}


def _art(row: Mapping[str, Any]) -> str:
    tmdb = str((store.match_of(row).get("ids") or {}).get("tmdb") or "")
    if row["match_state"] != "certain" or not tmdb.isdigit():
        return ""
    kind = "movie" if row["kind"] == "movie" else "tv"
    chosen = revision(kind, tmdb)
    return f"{kind}/{tmdb}?ov={chosen}" if chosen else f"{kind}/{tmdb}"


def _cards(conn: sqlite3.Connection, instance: str, where: str, limit: int) -> list[dict[str, Any]]:
    cards: dict[tuple[str, str], dict[str, Any]] = {}
    for row in conn.execute(f"SELECT * FROM rows WHERE instance=? AND {where} ORDER BY watched_at DESC, id DESC LIMIT ?", (instance, SHOWN_ROWS)):
        key = (row["service"], row["title_id"])
        if key in cards:
            continue
        movie, match = row["kind"] == "movie", store.match_of(row)
        cards[key] = {"service": row["service"], "id": row["video_id"], "kind": row["kind"], "title": match.get("title") or row["t_title"],
                      "year": match.get("year") or row["t_year"],
                      "season": None if movie else row["m_season"], "episode": None if movie else row["m_episode"],
                      "episode_title": "" if movie else row["m_title"] or row["title"], "watched_at": row["watched_at"], "art": _art(row)}
        if len(cards) == limit:
            break
    return list(cards.values())


def _wants(conn: sqlite3.Connection, instance: str, service: str, now: int) -> dict[str, list[str]]:
    wants: dict[str, list[str]] = {}
    for title_id, video_id in conn.execute(
            "SELECT title_id, video_id FROM entries e WHERE instance=? AND service=? AND source='history' "
            "AND (detail_at=0 OR ((progress IS NULL OR progress<watched_percent(instance)) AND detail_at<started_at+? AND detail_at<? "
            "AND NOT EXISTS (SELECT 1 FROM entries n WHERE n.instance=e.instance AND n.service=e.service AND n.profile=e.profile "
            "AND n.video_id=e.video_id AND n.started_at>e.started_at))) ORDER BY started_at DESC LIMIT ?",
            (instance, service, DETAIL_SETTLE_SECONDS, now - DETAIL_RETRY_SECONDS, WANTS_LIMIT)):
        wants.setdefault(title_id, []).append(video_id)
    return wants


def _known_service(service: Any) -> str:
    name = _text(service, 40)
    if name not in SERVICES:
        raise FetcherError(400, "unknown_service", "This service is not supported.")
    return name


def _profile(value: Any) -> dict[str, str]:
    raw = value if isinstance(value, Mapping) else {}
    profile_id = _text(raw.get("id"), 120)
    return {"id": profile_id, "name": _text(raw.get("name"), 60)} if profile_id else {}


def _confirmed(cfg: Mapping[str, Any], instance: str, payload: Mapping[str, Any]) -> tuple[str, str]:
    service = _known_service(payload.get("service"))
    settings = service_settings(block_of(cfg, instance), service)
    if not settings.get("enabled"):
        raise FetcherError(409, "service_off", "This service is turned off.")
    profile = _profile(payload.get("profile")).get("id")
    if not profile or profile != (settings.get("profile") or {}).get("id"):
        raise FetcherError(409, "profile_changed", "Another profile is open than the one you confirmed.")
    return service, profile


def set_service(cfg: Mapping[str, Any], instance: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    service = _known_service(payload.get("service"))
    settings = service_settings(block_of(cfg, instance), service)
    if payload.get("enabled") is False:
        return _set_service(instance, service, enabled=False)
    profile = _profile(payload.get("profile"))
    if not profile:
        raise FetcherError(400, "profile_required", "Confirm the profile first.")
    if payload.get("accepted") is not True and not settings.get("accepted_at"):
        raise FetcherError(400, "warning_required", "Accept the warning first.")
    before = (settings.get("profile") or {}).get("id")
    if before and before != profile["id"]:
        with store.writing() as conn:
            conn.execute("DELETE FROM entries WHERE instance=? AND service=? AND profile=?", (instance, service, before))
            store.save_service_info(conn, instance, service, page=None, full_done=None, top_at=None, total=None, reading=None, problem=None)
    _set_service(instance, service, enabled=True, profile=profile, accepted_at=settings.get("accepted_at") or store.now())
    log(f"service on inst={instance} service={service}")
    return {}


def _clean_entry(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    video, kind = _text(raw.get("id"), 200), _text(raw.get("kind"), 10)
    started = _moment(raw.get("started_at"))
    if not video or kind not in ("movie", "episode") or started is None:
        return None
    title, show = _text(raw.get("title"), 300), _text(raw.get("show_title"), 300)
    name = title if kind == "movie" else show
    title_id = _text(raw.get("title_id"), 200) or (f"t:{name.casefold()}" if name else "")
    if not title_id or not name:
        return None
    watched = _moment(raw.get("watched_at")) or started
    return {"video_id": video, "kind": kind, "started_at": started, "watched_at": max(watched, started), "title_id": title_id,
            "title": title, "show_title": show if kind == "episode" else "", "season_label": _text(raw.get("season_label"), 80),
            "season": _int(raw.get("season"), 0, 9999), "number": _int(raw.get("number"), 1, 99999),
            "progress": _float(raw.get("progress"), 0, 100), "year": _year(raw.get("year"))}


def _entry_kind(conn: sqlite3.Connection, instance: str, service: str, item: Mapping[str, Any]) -> str:
    row = conn.execute("SELECT kind FROM titles WHERE instance=? AND service=? AND title_id=?", (instance, service, item["title_id"])).fetchone()
    return "movie" if row["kind"] == "movie" else "episode"


def _finished(conn: sqlite3.Connection, instance: str, row: Mapping[str, Any]) -> bool:
    return (row["progress"] or 0) >= store.watched_percent(conn, instance)


def _drop_replaced(conn: sqlite3.Connection, key: tuple[str, str, str, str], started: int, progress: float | None) -> None:
    conn.execute(
        "DELETE FROM entries WHERE instance=? AND service=? AND profile=? AND video_id=? AND started_at<? "
        "AND (detail_at=0 OR (? AND progress<watched_percent(instance)))", (*key, started, (progress or 0) >= store.RESUME_FROM_PERCENT))


def _resume(percent: float | None, at: int, now: int) -> float | None:
    return percent if (percent or 0) >= store.RESUME_FROM_PERCENT and at >= now - store.RESUME_SECONDS else None


def _put_history(conn: sqlite3.Connection, instance: str, service: str, profile: str, item: dict[str, Any], details: bool, now: int) -> bool:
    key, started = (instance, service, profile, item["video_id"]), item["started_at"]
    known = conn.execute("SELECT id, source, started_at, watched_at, history_at, progress, open_until FROM entries "
                         "WHERE instance=? AND service=? AND profile=? AND video_id=?", key).fetchall()
    for row in known:
        if started in (row["started_at"], row["history_at"]):
            better = item["progress"] is not None and item["progress"] > (row["progress"] or 0)
            if better and not details and not _finished(conn, instance, row):
                conn.execute("UPDATE entries SET progress=?, resume=?, watched_at=MAX(watched_at, ?) WHERE id=?",
                             (item["progress"], _resume(item["progress"], item["watched_at"], now), item["watched_at"], row["id"]))
                _drop_replaced(conn, key, row["started_at"], item["progress"])
            return False
        if row["source"] == "live" and row["started_at"] - LIVE_MARGIN_SECONDS <= started <= row["watched_at"] + LIVE_MARGIN_SECONDS:
            open_row = _finished(conn, instance, row) or row["open_until"] > now
            if open_row or not (details or (item["progress"] or 0) > (row["progress"] or 0)):
                conn.execute("UPDATE entries SET history_at=? WHERE id=?", (started, row["id"]))
            else:
                conn.execute("UPDATE entries SET source='history', history_at=NULL, started_at=?, watched_at=?, progress=?, resume=COALESCE(?, resume), detail_at=? WHERE id=?",
                             (started, item["watched_at"], None if details else item["progress"],
                              None if details else _resume(item["progress"], item["watched_at"], now), 0 if details else now, row["id"]))
            return False
    _drop_replaced(conn, key, started, None if details else item["progress"])
    store.put_title(conn, instance, service, item["title_id"], "movie" if item["kind"] == "movie" else "show",
                    item["title"] if item["kind"] == "movie" else item["show_title"], None if details else item["year"])
    conn.execute(
        "INSERT INTO entries (instance, service, profile, video_id, title_id, kind, started_at, watched_at, progress, resume, season, number, title, "
        "show_title, season_label, detail_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (*key, item["title_id"], _entry_kind(conn, instance, service, item), started, item["watched_at"], None if details else item["progress"],
         None if details else _resume(item["progress"], item["watched_at"], now), item["season"], item["number"],
         item["title"], item["show_title"], item["season_label"], 0 if details else now))
    return True


def _batch(payload: Mapping[str, Any], name: str) -> list[Any]:
    rows = payload.get(name)
    if not isinstance(rows, list):
        raise FetcherError(400, "invalid_request", f"{name} must be a list.")
    if len(rows) > MAX_ITEMS:
        raise FetcherError(413, "too_many_items", f"Send at most {MAX_ITEMS} items at once.")
    return rows


def ingest_history(cfg: Mapping[str, Any], instance: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    service, profile = _confirmed(cfg, instance, payload)
    if not SERVICES[service]["history"]:
        raise FetcherError(400, "no_history", "This service has no history to read.")
    items, details, now = [_clean_entry(raw) for raw in _batch(payload, "items")], SERVICES[service]["details"], store.now()
    clean = [item for item in items if item]
    if items and not clean:
        raise FetcherError(400, "unreadable_items", "None of these entries could be read.")
    page, done, full = _int(payload.get("page"), 0, 10**6) or 0, payload.get("done") is True, payload.get("mode") == "full"
    with store.writing() as conn:
        added = sum(_put_history(conn, instance, service, profile, item, details, now) for item in clean)
        info = store.service_info(conn, instance, service)
        values: dict[str, Any] = {"problem": None, "read_at": now}
        if page == 0 and clean:
            values["next_top"] = max(item["started_at"] for item in clean)
        if (total := _int(payload.get("total"), 0, 10**7)) is not None:
            values["total"] = total
        if full and not info.get("full_done"):
            values["page"] = page + 1
        if done:
            store.match_again(conn, instance, service, "catalog_unavailable")
            values.update(checked_at=now, page=None, top_at=max(int(values.get("next_top") or info.get("next_top") or 0), int(info.get("top_at") or 0)), next_top=None)
            if full:
                values["full_done"] = now
        values["skipped"] = int(info.get("skipped") or 0) + len(items) - len(clean) if full else info.get("skipped")
        store.save_service_info(conn, instance, service, **values)
        wants = _wants(conn, instance, service, now) if done and details else {}
    wake()
    return {"added": added, "skipped": len(items) - len(clean), "wants": wants}


def _seen_before(conn: sqlite3.Connection, key: tuple[str, str, str, str], entry_id: int) -> bool:
    return conn.execute("SELECT 1 FROM entries WHERE instance=? AND service=? AND profile=? AND video_id=? AND id<>? "
                        "AND progress>=watched_percent(instance)", (*key, entry_id)).fetchone() is not None


def _detail_progress(row: sqlite3.Row, found: Mapping[str, Any], again: bool) -> tuple[float | None, int, float | None, float | None]:
    started, saved = row["started_at"], _moment(found.get("saved_at"))
    offset, runtime = _float(found.get("offset"), 0, 10**6), _float(found.get("runtime"), 1, 10**6)
    if saved is None or saved < started or offset is None or runtime is None:
        return None, started, None, None
    progress = position = min(100.0, offset / runtime * 100.0)
    if again and saved - started < runtime * 0.5:
        progress = min(progress, (saved - started) / runtime * 100.0)
    return progress, saved, position, runtime


def ingest_details(cfg: Mapping[str, Any], instance: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    service, profile = _confirmed(cfg, instance, payload)
    now, handled = store.now(), 0
    with store.writing() as conn:
        for raw in _batch(payload, "titles"):
            title_id = _text(raw.get("id"), 200) if isinstance(raw, Mapping) else ""
            title = conn.execute("SELECT * FROM titles WHERE instance=? AND service=? AND title_id=?", (instance, service, title_id)).fetchone()
            if title is None:
                continue
            _apply_details(conn, instance, service, profile, title, raw, now)
            handled += 1
        store.save_service_info(conn, instance, service, problem=None, read_at=now)
        wants = len(_wants(conn, instance, service, now))
    wake()
    return {"handled": handled, "left": wants}


def _apply_details(conn: sqlite3.Connection, instance: str, service: str, profile: str, title: sqlite3.Row, raw: Mapping[str, Any], now: int) -> None:
    key, state = (instance, service, title["title_id"]), _text(raw.get("state"), 10)
    state = state if state in ("ok", "extra") else "missing"
    name = _text(raw.get("title"), 300)
    videos = {_text(row.get("id"), 200): row for row in raw.get("videos") or [] if isinstance(row, Mapping)} if isinstance(raw.get("videos"), list) else {}
    if state != "missing":
        changed = bool(name) and name != title["title"]
        seasons = {str(number): count for row in raw.get("seasons") or [] if isinstance(row, Mapping)
                   for number in [_int(row.get("season"), 0, 9999)] for count in [_int(row.get("count"), 1, 99999)] if number is not None and count}
        reset = ", match_state='', tries=0" if changed and title["match_state"] == "unclear" else ""
        conn.execute(f"UPDATE titles SET state=?, title=?, year=COALESCE(?, year), seasons=?, other_title=?{reset} WHERE instance=? AND service=? AND title_id=?",
                     (state, name or title["title"], _year(raw.get("year")), json.dumps(seasons) if seasons else title["seasons"],
                      title["title"] if changed else title["other_title"], *key))
    else:
        conn.execute("UPDATE titles SET state=? WHERE instance=? AND service=? AND title_id=? AND state=''", (state, *key))
    rows = conn.execute("SELECT * FROM entries WHERE instance=? AND service=? AND title_id=? AND profile=? AND source='history' "
                        "ORDER BY started_at DESC", (*key, profile)).fetchall()
    played = dict(conn.execute("SELECT video_id, MAX(started_at) FROM entries WHERE instance=? AND service=? AND title_id=? AND profile=? AND source='live' "
                               "GROUP BY video_id", (*key, profile)).fetchall())
    seen: set[str] = set()
    for row in rows:
        found = videos.get(row["video_id"])
        if row["video_id"] in seen or (row["detail_at"] and found is None):
            continue
        seen.add(row["video_id"])
        later = played.get(row["video_id"], 0) > row["started_at"]
        if row["detail_at"] and (later or _finished(conn, instance, row)):
            continue
        if found is None:
            conn.execute("UPDATE entries SET detail_at=? WHERE id=?", (now, row["id"]))
            continue
        video = (instance, service, profile, row["video_id"])
        progress, watched, position, runtime = _detail_progress(row, {} if later else found, _seen_before(conn, video, row["id"]))
        if progress is None and row["resume"] is not None and row["resume"] < store.watched_percent(conn, instance):
            progress = row["resume"]
        season, number = _int(found.get("season"), 0, 9999), _int(found.get("number"), 1, 99999)
        fresh = (season, number) != (row["season"], row["number"])
        conn.execute(
            "UPDATE entries SET detail_at=?, progress=?, resume=COALESCE(?, resume), duration=COALESCE(?, duration), watched_at=?, season=?, number=?, title=?, "
            "m_state=? WHERE id=?",
            (now, progress, _resume(position, watched, now), runtime, watched, season, number, (_text(found.get("title"), 300) if row["kind"] == "episode" else "") or row["title"],
             "" if fresh else row["m_state"], row["id"]))
        _drop_replaced(conn, video, row["started_at"], progress)


def report(cfg: Mapping[str, Any], instance: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    service = _known_service(payload.get("service"))
    problem = _text(payload.get("problem"), 20)
    if problem and problem not in PROBLEMS:
        raise FetcherError(400, "invalid_request", "Unknown problem.")
    with store.writing() as conn:
        store.save_service_info(conn, instance, service, problem=problem or None, problem_at=store.now() if problem else None,
                                retry_at=_moment(payload.get("retry_at")) if problem else None)
    if problem:
        log(f"reading stopped inst={instance} service={service} reason={problem}", "WARN")
    return {}


def ask_check(instance: str, service: str) -> None:
    with store.writing() as conn:
        store.save_service_info(conn, instance, _known_service(service), asked_at=store.now())
        store.match_again(conn, instance, service)
    wake()


def last_asked(cfg: Mapping[str, Any], instance: str) -> int:
    block = block_of(cfg, instance)
    with store.reading() as conn:
        return max((int(store.service_info(conn, instance, service).get("asked_at") or 0)
                    for service in SERVICES if service_settings(block, service).get("enabled")), default=0)


def seen(instance: str, browser: str, version: Any) -> None:
    with store.reading() as conn:
        info = store.service_info(conn, instance, f"browser:{browser}")
    now, current = store.now(), _text(version, 20)
    if info.get("version") == current and now - int(info.get("seen_at") or 0) < 300:
        return
    with store.writing() as conn:
        store.save_service_info(conn, instance, f"browser:{browser}", seen_at=now, version=current)


def ingest_live(cfg: Mapping[str, Any], instance: str, payload: Mapping[str, Any]) -> dict[str, Any] | None:
    service, profile = _confirmed(cfg, instance, payload)
    if not SERVICES[service]["live"]:
        raise FetcherError(400, "no_live", "This service has no live playback.")
    state, item, now = _text(payload.get("state"), 10), _clean_entry({**payload, "watched_at": None}), store.now()
    position, duration = _float(payload.get("position"), 0, 10**6), _float(payload.get("duration"), 1, 10**6)
    if state not in LIVE_STATES or item is None:
        raise FetcherError(400, "invalid_request", "This playback could not be read.")
    progress = item["progress"] if item["progress"] is not None else min(100.0, position / duration * 100.0) if position is not None and duration else None
    reached = progress
    key, started = (instance, service, profile, item["video_id"]), item["started_at"]
    watched = max(min(_moment(payload.get("at")) or now, now), started)
    with store.writing() as conn:
        store.put_title(conn, instance, service, item["title_id"], "movie" if item["kind"] == "movie" else "show",
                        item["title"] if item["kind"] == "movie" else item["show_title"], item["year"])
        row = conn.execute("SELECT * FROM entries WHERE instance=? AND service=? AND profile=? AND video_id=? AND started_at=?", (*key, started)).fetchone()
        if row is None:
            row = conn.execute(
                "SELECT * FROM entries WHERE instance=? AND service=? AND profile=? AND video_id=? AND source='history' "
                "AND started_at BETWEEN ? AND ?", (*key, started - LIVE_MARGIN_SECONDS, watched + LIVE_MARGIN_SECONDS)).fetchone()
            if row is not None:
                conn.execute("UPDATE entries SET source='live', history_at=started_at, started_at=? WHERE id=?", (started, row["id"]))
        if progress is not None and duration and watched - started < duration * 0.5 and _seen_before(conn, key, row["id"] if row is not None else 0):
            progress = min(progress, (watched - started) / duration * 100.0)
        open_until = 0 if state == "stopped" else now + LIVE_OPEN_SECONDS
        if row is None:
            entry_id = conn.execute(
                "INSERT INTO entries (instance, service, profile, video_id, title_id, kind, started_at, watched_at, progress, resume, duration, season, number, title, "
                "show_title, season_label, source, detail_at, open_until) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'live',?,?)",
                (*key, item["title_id"], _entry_kind(conn, instance, service, item), started, watched, progress, _resume(reached, watched, now), duration, item["season"], item["number"],
                 item["title"], item["show_title"],
                 item["season_label"], now, open_until)).lastrowid
        else:
            entry_id = row["id"]
            if _finished(conn, instance, row) and row["open_until"] <= now:
                conn.execute("UPDATE entries SET open_until=? WHERE id=?", (open_until, entry_id))
            else:
                conn.execute("UPDATE entries SET source='live', progress=COALESCE(?, progress), resume=COALESCE(?, resume), duration=COALESCE(?, duration), "
                             "watched_at=?, detail_at=?, open_until=? WHERE id=?",
                             (progress, _resume(reached, watched, now), duration, watched, now, open_until, entry_id))
        _drop_replaced(conn, key, started, progress)
        if state == "stopped" and (progress or 0) < LIVE_MIN_PERCENT:
            conn.execute("DELETE FROM entries WHERE id=? AND source='live' AND history_at IS NULL", (entry_id,))
        full = conn.execute("SELECT * FROM rows WHERE id=?", (entry_id,)).fetchone()
        store.save_service_info(conn, instance, service, live_at=now)
    if full is not None and (full["match_state"] == "" or (full["kind"] == "episode" and full["m_state"] == "")):
        wake()
    if now - watched > LIVE_LATE_SECONDS:
        return None
    found = _identity(full) if full is not None else None
    return {"service": service, "state": state, "session": f"{service}:{item['video_id']}:{started}", "video_id": item["video_id"],
            "position_ms": int(position * 1000) if position is not None else None, "duration_ms": int(duration * 1000) if duration else None,
            "progress": progress, "item": found, "raw": item}


def _identity(row: Mapping[str, Any]) -> dict[str, Any] | None:
    if row["match_state"] != "certain":
        return None
    match = store.match_of(row)
    ids = match.get("ids") or {}
    if not ids:
        return None
    if row["kind"] == "movie":
        return {"type": "movie", "title": match.get("title") or row["t_title"], "year": match.get("year"), "ids": dict(ids)}
    if row["m_state"] != "ok":
        return None
    return {"type": "episode", "title": row["m_title"] or row["title"], "series_title": match.get("title") or row["t_title"], "year": match.get("year"),
            "season": row["m_season"], "episode": row["m_episode"], "ids": {}, "show_ids": dict(ids)}


def iso(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat().replace("+00:00", "Z")


def item_of(row: Mapping[str, Any]) -> dict[str, Any] | None:
    item = _identity(row)
    return {**item, "watched_at": iso(row["watched_at"])} if item else None


def _uncertain(row: Mapping[str, Any]) -> dict[str, Any]:
    at = iso(row["watched_at"])
    if row["kind"] == "movie":
        return {"type": "movie", "title": row["t_title"] or row["title"], "year": row["t_year"], "ids": {}, "watched_at": at}
    series, season, number = row["show_title"] or row["t_title"], row["season"], row["number"]
    place = f"S{season:02d}E{number:02d}" if season is not None and number is not None else row["season_label"]
    return {"type": "episode", "title": " · ".join(part for part in (series, place, row["title"]) if part), "series_title": series, "episode_title": row["title"],
            "season": season, "episode": number, "ids": {}, "watched_at": at}


def build_index(instance: str, *, events: bool, review: bool = False) -> dict[str, dict[str, Any]]:
    from cw_platform.run_control import raise_if_cancelled

    if not store.path().exists():
        return {}
    out: dict[str, dict[str, Any]] = {}
    statuses = ("ready", *store.UNCERTAIN) if review else ("ready",)
    with store.reading() as conn:
        for row in conn.execute(f"SELECT * FROM rows WHERE instance=? AND status IN ({','.join('?' * len(statuses))}) ORDER BY watched_at", (instance, *statuses)):
            raise_if_cancelled()
            item = item_of(row) or _uncertain(row)
            if row["status"] != "ready":
                item[REVIEW_FIELD] = "finish_unknown" if row["status"] == "no_progress" else "no_media_id"
            name = history_sync_key(item, event_mode=events)
            if name and not (REVIEW_FIELD in item and name in out):
                out[name] = minimal_history_item(item, name, event_mode=True) if events else item
    return out


def build_progress(instance: str) -> dict[str, dict[str, Any]]:
    from cw_platform.run_control import raise_if_cancelled

    if not store.path().exists():
        return {}
    out: dict[str, dict[str, Any]] = {}
    with store.reading() as conn:
        limit = store.watched_percent(conn, instance)
        for row in conn.execute("SELECT * FROM rows WHERE instance=? AND t_state<>'extra' AND (status='ready' OR progress>=? OR resume>=?) ORDER BY watched_at, id",
                                (instance, limit, store.RESUME_FROM_PERCENT)):
            raise_if_cancelled()
            item = _identity(row)
            if item is None:
                continue
            name = canonical_key(item)
            if row["status"] == "ready" or (row["progress"] or 0) >= limit:
                out.pop(name, None)
            elif row["resume"] < limit:
                item.update(progress_percent=round(row["resume"], 3), progress_at=iso(row["watched_at"]))
                if row["duration"]:
                    item.update(progress_ms=int(row["resume"] * row["duration"] * 10), duration_ms=int(row["duration"] * 1000))
                out[name] = item
    return out


def set_watched_percent(instance: str, value: Any) -> int:
    low, high = store.WATCHED_RANGE
    percent = _int(value, low, high)
    if percent is None:
        raise FetcherError(400, "invalid_request", f"Choose a percentage from {low} to {high}.")
    _change(instance, lambda block: block.__setitem__("watched_percent", percent))
    wake()
    return percent


def confirm(instance: str, items: Iterable[Mapping[str, Any]]) -> int:
    chosen = {(canonical_key(item), item.get("watched_at")) for item in items}
    with store.writing() as conn:
        found = [row["id"] for row in conn.execute("SELECT * FROM rows WHERE instance=? AND status='no_progress'", (instance,))
                 if (item := item_of(row)) and (canonical_key(item), item["watched_at"]) in chosen]
        conn.executemany("UPDATE entries SET progress=100 WHERE id=?", [(entry_id,) for entry_id in found])
    return len(found)


def wake() -> None:
    from .fetcher_match import kick

    kick()


def turn_off(instance: str, service: str) -> None:
    _set_service(instance, service, enabled=False)


def forget(instance: str, service: str = "") -> None:
    store.delete_instance(instance, service)
    if service:
        _set_service(instance, service, enabled=False, profile=None, accepted_at=None)
        return

    _change(instance, lambda block: block.__setitem__("services", {}))


__all__ = ["FORMAT", "FetcherError", "MIN_VERSION", "PROVIDER", "SERVICES", "ask_check", "block_of", "browser_for_token", "build_index", "build_progress", "confirm", "connect_decide",
           "connect_info", "connect_poll", "connect_start", "forget", "ingest_details", "ingest_history", "ingest_live", "is_configured", "item_of",
           "last_asked", "plan", "remove_browser", "report", "seen", "service_settings", "set_service",
           "set_watched_percent", "turn_off", "wake"]
