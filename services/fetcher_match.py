# services/fetcher_match.py
# CrossWatch - Title and episode matching for CrossWatch Fetcher
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping, Sequence
from difflib import SequenceMatcher
from email.utils import parsedate_to_datetime
import json
import re
import threading
import time
from typing import Any
import unicodedata

from fastapi import HTTPException
import requests

from cw_platform.access_policy import sole_instance_owner_profile_id
from cw_platform.config_base import load_config
from cw_platform.provider_instances import list_instance_ids

from . import catalog_lookup, fetcher_store as store
from .interactive_sync_catalogs import search_catalogs
from .interactive_sync_mapping import search_candidates

SIMILAR = 0.75
MAX_TRIES = 5
MAX_SHOWS = 6
MAX_NAMED = 3
SEARCH_INTERVAL = 0.3
RATE_LIMIT_WAIT = 60.0
FALLBACK_CATALOGS = ("TRAKT", "SIMKL", "MDBLIST")
REASONS = ("several_titles", "episodes_differ", "no_title")
ID_PATTERNS = {"tmdb": r"[1-9]\d*", "tvdb": r"[1-9]\d*", "imdb": r"tt\d+"}
_GENERIC = re.compile(r"(?:episode|ep|chapter|part|aflevering|deel|folge|teil|episodio|capitulo|epizod|odcinek|avsnitt|afsnit|jakso|bolum|epizoda|tap|cast)?\s*#?\s*\d+")

_WAKE = threading.Event()
_LOCK = threading.Lock()
_THREAD: threading.Thread | None = None


class CatalogBusy(RuntimeError):
    pass


def norm(value: Any) -> str:
    text = unicodedata.normalize("NFKD", str(value or "")).casefold().replace("&", " and ")
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return " ".join(re.sub(r"[\W_]+", " ", text).split())


def generic(value: Any) -> bool:
    text = norm(value)
    return not text or _GENERIC.fullmatch(text) is not None


def alike(left: Any, right: Any) -> float:
    a, b = norm(left), norm(right)
    if not a or not b:
        return 0.0
    return 1.0 if a == b else SequenceMatcher(None, a, b).ratio()


def _named(title: str, layout: Mapping[int, Sequence[Mapping[str, Any]]]) -> list[tuple[int, Mapping[str, Any]]]:
    if generic(title):
        return []
    wanted = norm(title)
    exact = [(season, ep) for season, eps in layout.items() for ep in eps if norm(ep.get("title")) == wanted]
    if exact:
        return exact
    scored = sorted(((alike(title, ep.get("title")), season, index) for season, eps in layout.items() for index, ep in enumerate(eps)
                     if not generic(ep.get("title"))), reverse=True)
    if not scored or scored[0][0] < 0.85 or (len(scored) > 1 and scored[0][0] - scored[1][0] < 0.1):
        return []
    _, season, index = scored[0]
    return [(season, layout[season][index])]


def map_episode(entry: Mapping[str, Any], shape: Mapping[str, Any], *, counts: Mapping[int, int] | None = None) -> dict[str, Any] | None:
    layout = shape.get("seasons") or {}
    season, number, title = entry["season"], entry["number"], str(entry["title"] or "")
    at = None
    if season is not None and number is not None:
        at = next((ep for ep in layout.get(season) or [] if ep.get("episode") == number), None)
        if at is None and not layout and number <= int((shape.get("counts") or {}).get(season) or 0):
            at = {"episode": number, "title": ""}
    if at is not None and (generic(title) or generic(at.get("title")) or alike(title, at.get("title")) >= SIMILAR):
        return {"season": season, "episode": number, "title": str(at.get("title") or "")}
    named = _named(title, layout)
    if len(named) == 1:
        found, ep = named[0]
        return {"season": found, "episode": ep["episode"], "title": str(ep.get("title") or "")}
    if at is not None and not named and season is not None:
        total = int((shape.get("counts") or {}).get(season) or 0)
        if total and total == int((counts or {}).get(season) or 0):
            return {"season": season, "episode": number, "title": str(at.get("title") or "")}
    return None


def clean_ids(ids: Mapping[str, Any] | None) -> dict[str, str]:
    return {key: str(ids[key]) for key, pattern in ID_PATTERNS.items() if ids and re.fullmatch(pattern, str(ids.get(key) or ""))}


def catalogs(cfg: Mapping[str, Any], instance: str) -> list[dict[str, Any]]:
    if (cfg.get("tmdb") or {}).get("api_key"):
        return [{"provider": "TMDB", "instance": "default", "metadata_only": True, "catalog": "tmdb"}]
    owner = sole_instance_owner_profile_id(cfg, "FETCHER", instance)
    out = []
    for provider in FALLBACK_CATALOGS:
        for inst in list_instance_ids(cfg, provider.lower()):
            if sole_instance_owner_profile_id(cfg, provider, inst) not in ("", owner):
                continue
            route = {"provider": provider, "instance": inst}
            if any(option["id"] == "destination" for option in search_catalogs(cfg, route)["catalogs"]):
                out.append({**route, "catalog": "destination"})
    return out


def _retry_after(headers: Mapping[str, Any] | None) -> float:
    value = (headers or {}).get("Retry-After", "")
    try:
        return max(1.0, float(value))
    except (TypeError, ValueError):
        try:
            return max(1.0, parsedate_to_datetime(value).timestamp() - time.time())
        except (TypeError, ValueError, OverflowError):
            return RATE_LIMIT_WAIT


def _search(cfg: Mapping[str, Any], route: Mapping[str, Any], kind: str, title: str) -> list[dict[str, Any]]:
    row = {**route, "item": {"type": kind, "title": title}, "metadata_language": "en-US"}
    try:
        found = search_candidates(cfg, row, title, catalog=route["catalog"])["results"]
    except HTTPException as error:
        if error.status_code == 429:
            _pause(_retry_after(error.headers))
        raise CatalogBusy(str(error.detail)) from error
    out = []
    for item in found:
        ids = clean_ids(item.get("ids"))
        if ids:
            out.append({"title": item["title"], "year": item.get("year"), "ids": ids, "exact": bool(item.get("exact_title"))})
    return out


_PAUSED_UNTIL = 0.0


def _pause(seconds: float) -> None:
    global _PAUSED_UNTIL
    _PAUSED_UNTIL = max(_PAUSED_UNTIL, time.time() + min(seconds, 3600.0))


def _enrich(cfg: Mapping[str, Any], kind: str, ids: dict[str, str]) -> dict[str, str]:
    if not ids.get("tmdb") or not (cfg.get("tmdb") or {}).get("api_key"):
        return ids
    from providers.metadata._meta_TMDB import TmdbProvider

    try:
        found = TmdbProvider(lambda: cfg, lambda _: None).fetch(entity="movie" if kind == "movie" else "tv", ids={"tmdb": ids["tmdb"]}, need={"ids": True})
    except Exception:
        return ids
    extra = clean_ids((found or {}).get("ids") if isinstance(found, Mapping) else {})
    return {**extra, **ids}


def _catalog_names(cfg: Mapping[str, Any], kind: str, tmdb_id: str) -> list[str]:
    from providers.metadata._meta_TMDB import TmdbProvider

    movie = kind == "movie"
    url = f"https://api.themoviedb.org/3/{'movie' if movie else 'tv'}/{tmdb_id}"
    try:
        body = TmdbProvider(lambda: cfg, lambda _: None).get_response(url, {"append_to_response": "alternative_titles,translations"}, timeout=10, max_retries=0).data
    except requests.HTTPError as error:
        if error.response is not None and error.response.status_code == 429:
            _pause(_retry_after(error.response.headers))
        raise CatalogBusy("The title names could not be read.") from error
    except requests.RequestException as error:
        raise CatalogBusy("The title names could not be read.") from error
    other, translated = body.get("alternative_titles") or {}, body.get("translations") or {}
    names = [row.get("title") for row in other.get("titles" if movie else "results") or []]
    names += [(row.get("data") or {}).get("title" if movie else "name") for row in translated.get("translations") or []]
    return [str(name) for name in names if name]


def _same_name(wanted: str, name: str) -> bool:
    return bool(norm(wanted)) and norm(wanted) in (norm(name), *(norm(part) for part in re.split(r":| [-–—] ", name)[1:] if len(norm(part).split()) > 1))


def _translated(cfg: Mapping[str, Any], route: Mapping[str, Any], kind: str, title: str, year: int | None, found: list[dict[str, Any]]) -> None:
    if route["provider"] != "TMDB" or any(item["exact"] for item in found):
        return
    near = [item for item in found if not year or not item["year"] or (abs(int(item["year"]) - year) <= 1 if kind == "movie" else int(item["year"]) <= year + 1)]
    for item in near[:MAX_NAMED]:
        item["exact"] = any(_same_name(title, name) for name in _catalog_names(cfg, kind, item["ids"]["tmdb"]))


def _pick_movie(found: list[dict[str, Any]], year: int | None) -> dict[str, Any] | None:
    exact = [item for item in found if item["exact"]]
    if year:
        for distance in (0, 1):
            near = [item for item in exact if item["year"] and abs(int(item["year"]) - year) <= distance]
            if near:
                return near[0] if len(near) == 1 else None
        exact = [item for item in exact if not item["year"]]
    return exact[0] if len(exact) == 1 else None


def _layout(cfg: Mapping[str, Any], route: Mapping[str, Any], ids: Mapping[str, str], seasons: set[int]) -> dict[str, Any]:
    wanted = sorted(seasons)
    shape: dict[str, Any] | None = None
    for start in range(0, max(1, len(wanted)), catalog_lookup.MAX_SEASONS):
        part = wanted[start:start + catalog_lookup.MAX_SEASONS]
        found = catalog_lookup.show_layout(cfg, route["provider"], route["instance"], ids, part)
        if found is None or (found["seasons"] and any(found["counts"].get(season) and season not in found["seasons"] for season in part)):
            raise CatalogBusy("The episode list could not be read.")
        if shape is None:
            shape = found
        else:
            shape["seasons"].update(found["seasons"])
    assert shape is not None
    return shape


def _loads(value: Any) -> dict[int, int]:
    try:
        return {int(key): int(number) for key, number in json.loads(value or "{}").items()}
    except (ValueError, TypeError, AttributeError):
        return {}


def _map_all(entries: Sequence[Mapping[str, Any]], shape: Mapping[str, Any], title: Mapping[str, Any]) -> dict[int, dict[str, Any] | None]:
    counts = _loads(title["seasons"])
    return {entry["id"]: map_episode(entry, shape, counts=counts) for entry in entries}


def _named_alike(entries: Sequence[Mapping[str, Any]], mapped: Mapping[int, dict[str, Any] | None]) -> int:
    return sum(not generic(entry["title"]) and alike(entry["title"], (mapped.get(entry["id"]) or {}).get("title")) >= 0.85 for entry in entries)


def _season_names(title: Mapping[str, Any], entries: Sequence[Mapping[str, Any]]) -> list[str]:
    labels = dict.fromkeys(str(entry["season_label"] or "") for entry in entries)
    return [f"{title['title']}: {label}" for label in labels if len(norm(label).split()) > 2 and norm(label) != norm(title["title"])][:MAX_NAMED]


def _pick_show(cfg: Mapping[str, Any], route: Mapping[str, Any], found: list[dict[str, Any]], title: Mapping[str, Any],
               entries: Sequence[Mapping[str, Any]]) -> tuple[dict[str, Any] | None, dict[int, dict[str, Any] | None], str]:
    year = title["year"]
    exact = [item for item in found if item["exact"] and not (year and item["year"] and int(item["year"]) > year + 1)]
    if not exact:
        return None, {}, "no_title"
    seasons = {entry["season"] for entry in entries if entry["season"] is not None}
    fits = []
    for item in exact[:MAX_SHOWS]:
        mapped = _map_all(entries, _layout(cfg, route, item["ids"], seasons), title)
        good = sum(value is not None for value in mapped.values())
        if good and (good == len(mapped) or (len(exact) == 1 and good * 2 >= len(mapped))):
            fits.append((item, mapped))
    if len(fits) == 1 and len(exact) <= MAX_SHOWS:
        return (*fits[0], "")
    scores = [_named_alike(entries, mapped) for _, mapped in fits]
    if scores and max(scores) and scores.count(max(scores)) == 1:
        return (*fits[scores.index(max(scores))], "")
    return None, {}, "several_titles" if len(exact) > 1 else "episodes_differ"


def _save_mapping(conn: Any, mapped: Mapping[int, dict[str, Any] | None]) -> None:
    for entry_id, found in mapped.items():
        if found:
            conn.execute("UPDATE entries SET m_season=?, m_episode=?, m_title=?, m_state='ok' WHERE id=?",
                         (found["season"], found["episode"], found["title"], entry_id))
        else:
            conn.execute("UPDATE entries SET m_state='unclear' WHERE id=?", (entry_id,))


_PENDING_ENTRIES = ("SELECT id, season, number, title, show_title, season_label, m_state FROM rows WHERE instance=? AND service=? AND title_id=? "
                    "AND detail_at>0 AND status<>'extra' AND (status<>'unfinished' OR resume>=?)")


def match_title(cfg: Mapping[str, Any], instance: str, service: str, title_id: str) -> None:
    key = (instance, service, title_id)
    with store.reading() as conn:
        title = conn.execute("SELECT * FROM titles WHERE instance=? AND service=? AND title_id=?", key).fetchone()
        entries = conn.execute(_PENDING_ENTRIES, (*key, store.RESUME_FROM_PERCENT)).fetchall()
    if title is None or not entries:
        return
    kind = title["kind"]
    state, mapped, reason, chosen = title["match_state"], {}, "", store.match_of(title)
    routes = catalogs(cfg, instance)
    if not routes:
        state, reason = (state, title["reason"]) if state == "certain" else ("unclear", "no_catalog")
    elif state == "certain":
        todo = [entry for entry in entries if entry["m_state"] == ""]
        if kind != "movie" and todo:
            seasons = {entry["season"] for entry in todo if entry["season"] is not None}
            mapped = _map_all(todo, _layout(cfg, routes[0], chosen.get("ids") or {}, seasons), title)
    else:
        names = list(dict.fromkeys(name for name in (title["title"], title["other_title"]) if name))
        names += _season_names(title, entries) if kind != "movie" else []
        found: list[dict[str, Any]] = []
        chosen, reasons = {}, {"no_title"}
        for route in routes[:2]:
            for name in names:
                found = _search(cfg, route, "movie" if kind == "movie" else "show", name)
                time.sleep(SEARCH_INTERVAL)
                _translated(cfg, route, "movie" if kind == "movie" else "show", name, title["year"], found)
                if kind == "movie":
                    pick = _pick_movie(found, title["year"])
                    why = "several_titles" if any(item["exact"] for item in found) else "no_title"
                else:
                    pick, mapped, why = _pick_show(cfg, route, found, title, entries)
                reasons.add(why)
                if pick:
                    chosen = {"title": pick["title"], "year": pick["year"], "ids": _enrich(cfg, kind, pick["ids"])}
                    break
            if chosen:
                break
        state = "certain" if chosen else "unclear"
        reason = "" if chosen else next(why for why in REASONS if why in reasons)
    with store.writing() as conn:
        current = conn.execute("SELECT match_state, match, title FROM titles WHERE instance=? AND service=? AND title_id=?", key).fetchone()
        if current is None or tuple(current) != (title["match_state"], title["match"], title["title"]):
            return
        conn.execute("UPDATE titles SET match_state=?, match=?, reason=?, tries=0 WHERE instance=? AND service=? AND title_id=?",
                     (state, json.dumps(chosen, ensure_ascii=False) if chosen else "", reason, *key))
        _save_mapping(conn, mapped)


def _next(skip: set[tuple[str, str, str]]) -> tuple[str, str, str] | None:
    with store.reading() as conn:
        rows = conn.execute("SELECT DISTINCT instance, service, title_id FROM rows WHERE status='matching' OR ((status='playing' OR (status='unfinished' AND resume>=?)) AND "
                            "(match_state='' OR (kind='episode' AND m_state='' AND match_state<>'unclear'))) ORDER BY open_until DESC, watched_at DESC",
                            (store.RESUME_FROM_PERCENT,))
        return next((tuple(row) for row in rows if tuple(row) not in skip), None)


def _failed(key: tuple[str, str, str], message: str) -> None:
    from .fetcher import log

    log(f"matching postponed service={key[1]} reason={message[:160]}", "WARN")
    with store.writing() as conn:
        conn.execute("UPDATE titles SET tries=tries+1 WHERE instance=? AND service=? AND title_id=?", key)
        conn.execute("UPDATE titles SET match_state='unclear', reason='catalog_unavailable' WHERE instance=? AND service=? AND title_id=? "
                     "AND tries>=? AND match_state=''", (*key, MAX_TRIES))
        conn.execute("UPDATE entries SET m_state='unclear' WHERE instance=? AND service=? AND title_id=? AND m_state='' AND kind='episode' "
                     "AND EXISTS (SELECT 1 FROM titles t WHERE t.instance=entries.instance AND t.service=entries.service "
                     "AND t.title_id=entries.title_id AND t.tries>=? AND t.match_state<>'')", (*key, MAX_TRIES))


def _new_catalogs(cfg: Mapping[str, Any]) -> None:
    with store.reading() as conn:
        waiting = [row[0] for row in conn.execute("SELECT DISTINCT instance FROM titles WHERE match_state='unclear' AND reason='no_catalog'")]
    for instance in waiting:
        if catalogs(cfg, instance):
            with store.writing() as conn:
                store.match_again(conn, instance, reason="no_catalog")


def run_once() -> int:
    _new_catalogs(load_config() or {})
    done, skip = 0, set()
    while (key := _next(skip)) is not None:
        delay = _PAUSED_UNTIL - time.time()
        if delay > 0:
            time.sleep(min(delay, 5.0))
            continue
        try:
            match_title(load_config() or {}, *key)
        except CatalogBusy as exc:
            if _PAUSED_UNTIL <= time.time():
                _failed(key, str(exc))
                skip.add(key)
            continue
        except store.StoreUnreadable:
            raise
        except Exception as exc:
            _failed(key, f"{type(exc).__name__}: {exc}")
        skip.add(key)
        done += 1
    return done


def _worker() -> None:
    from .fetcher import log

    global _THREAD
    while True:
        _WAKE.clear()
        try:
            run_once()
        except Exception as exc:
            log(f"matching stopped error={type(exc).__name__}", "WARN")
        with _LOCK:
            if not _WAKE.is_set():
                _THREAD = None
                return


def kick() -> None:
    global _THREAD
    with _LOCK:
        _WAKE.set()
        if _THREAD is None:
            _THREAD = threading.Thread(target=_worker, name="fetcher-match", daemon=True)
            _THREAD.start()


def busy() -> bool:
    with _LOCK:
        return _THREAD is not None


__all__ = ["busy", "catalogs", "clean_ids", "generic", "kick", "map_episode", "match_title", "norm", "run_once"]
