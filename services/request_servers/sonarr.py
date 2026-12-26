# services/request_servers/sonarr.py
# CrossWatch - Sonarr request adapter
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Any

from services.request_servers.base import (
    ADDED,
    ALREADY_THERE,
    AVAILABLE,
    DOWNLOADING,
    FAILED,
    MISSING,
    NOT_MONITORED,
    NOT_REQUESTED,
    PARTLY_AVAILABLE,
    REQUESTED,
    UNCERTAIN_CODES,
    UPDATED,
    Choices,
    RequestServerError,
    Result,
    Title,
    as_int,
    as_rows,
    failure,
    unconfirmed,
)
from services.request_servers.servarr import API, ServarrClient, day, file_quality, rejected_placement

MONITOR_CHOICES = ("all", "future", "firstSeason", "latestSeason", "pilot", "none")
SERIES_TYPES = ("standard", "daily", "anime")
FEW = 5
EDIT_BATCH = 100


def _statistics(season: dict[str, Any]) -> dict[str, Any]:
    stats = season.get("statistics")
    return stats if isinstance(stats, dict) else {}


def _season_row(season: dict[str, Any]) -> dict[str, Any]:
    stats = _statistics(season)
    return {
        "number": as_int(season.get("seasonNumber")),
        "monitored": bool(season.get("monitored")),
        "episodes": as_int(stats.get("totalEpisodeCount")),
        "available": as_int(stats.get("episodeFileCount")),
        "wanted": as_int(stats.get("episodeCount")),
        "size": as_int(stats.get("sizeOnDisk")),
    }


def series_state(series: dict[str, Any], seasons: list[dict[str, Any]] | None = None) -> str:
    seasons = seasons if seasons is not None else [_season_row(row) for row in as_rows(series.get("seasons"))]
    stats = _statistics(series)
    files, wanted = as_int(stats.get("episodeFileCount")), as_int(stats.get("episodeCount"))
    if files:
        return AVAILABLE if files >= wanted else PARTLY_AVAILABLE
    if series.get("monitored") and (wanted or series.get("monitorNewItems") == "all" or any(row["monitored"] for row in seasons)):
        return REQUESTED
    return NOT_MONITORED


def _has_aired(row: dict[str, Any], now: datetime) -> bool:
    try:
        moment = datetime.fromisoformat(str(row.get("airDateUtc") or "").replace("Z", "+00:00"))
    except ValueError:
        day = str(row.get("airDate") or "")[:10]
        return bool(day) and day < now.date().isoformat()
    return (moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)) <= now


def _episode_state(row: dict[str, Any], monitored: bool, now: datetime) -> str:
    if row.get("hasFile"):
        return AVAILABLE
    if not (monitored and row.get("monitored")):
        return NOT_MONITORED
    return MISSING if _has_aired(row, now) else REQUESTED


class Sonarr(ServarrClient):
    kind = "sonarr"
    app_name = "Sonarr"
    item_param = "seriesId"
    queue_extra = {"includeEpisode": "true"}
    edit_path = "/series/editor"
    edit_ids = "seriesIds"

    @staticmethod
    def queue_episode(row: dict[str, Any]) -> dict[str, Any] | None:
        episode = row.get("episode")
        if not isinstance(episode, dict) or not as_int(episode.get("episodeNumber")):
            return None
        return {
            "season": as_int(episode.get("seasonNumber")),
            "number": as_int(episode.get("episodeNumber")),
            "title": str(episode.get("title") or ""),
            "date": day(episode.get("airDate") or episode.get("airDateUtc")),
        }

    def find(self, title: Title) -> dict[str, Any] | None:
        if not title.tvdb:
            raise RequestServerError("no_tvdb_id")
        return self.matches("/series", "tvdbId", title.tvdb)

    def match(self, titles: Sequence[Title]) -> list[dict[str, Any] | None]:
        if len(titles) <= FEW and all(title.tvdb for title in titles):
            return [self.find(title) for title in titles]
        out: list[dict[str, Any] | None] = [None] * len(titles)
        wanted: dict[tuple[str, int], list[int]] = {}
        for at, title in enumerate(titles):
            for name, value in (("tvdbId", title.tvdb), ("tmdbId", title.tmdb)):
                if value:
                    wanted.setdefault((name, value), []).append(at)
        if not wanted:
            return out
        for series in self.rows(f"{API}/series"):
            if not as_int(series.get("id")):
                continue
            for at in wanted.get(("tmdbId", as_int(series.get("tmdbId"))), ()):
                out[at] = out[at] or series
            for at in wanted.get(("tvdbId", as_int(series.get("tvdbId"))), ()):
                out[at] = series
        return out

    def set_series_monitored(self, ids: Sequence[int], monitored: bool) -> None:
        for at in range(0, len(ids), EDIT_BATCH):
            self.edit(ids[at:at + EDIT_BATCH], monitored=monitored)

    def set_monitored(self, title: Title, monitored: bool, seasons: Sequence[int] = (), episodes: Sequence[int] = ()) -> Result:
        try:
            series = self.existing(title)
            item_id = as_int(series.get("id"))
            if episodes:
                return self._set_episodes(series, set(episodes), monitored)
            if seasons:
                return self._set_seasons(series, set(seasons), monitored)
            self.set_series_monitored([item_id], monitored)
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, item_id=item_id)

    def _set_seasons(self, series: dict[str, Any], wanted: set[int], monitored: bool) -> Result:
        if monitored:
            return self._update(series, Choices(seasons=tuple(sorted(wanted)), search=False))
        item_id, rows = as_int(series.get("id")), as_rows(series.get("seasons"))
        chosen = [row for row in rows if as_int(row.get("seasonNumber")) in wanted]
        if not chosen:
            return Result(FAILED, reason="season_missing", item_id=item_id)
        for row in chosen:
            row["monitored"] = False
        self.call("PUT", f"{API}/series/{item_id}", json=series)
        on = [as_int(row.get("id")) for row in self._episodes(item_id) if row.get("monitored") and as_int(row.get("seasonNumber")) in wanted]
        if on:
            self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": on, "monitored": False})
        return Result(UPDATED, item_id=item_id)

    def _set_episodes(self, series: dict[str, Any], wanted: set[int], monitored: bool) -> Result:
        item_id = as_int(series.get("id"))
        listed = self._episodes(item_id)
        ids = sorted(wanted & {as_int(row.get("id")) for row in listed})
        if not ids:
            return Result(FAILED, reason="episode_missing", item_id=item_id)
        if monitored and not series.get("monitored"):
            for season in as_rows(series.get("seasons")):
                season["monitored"] = False
            self._activate(series)
            self._only_these(listed, set(ids))
        self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": ids, "monitored": monitored})
        return Result(UPDATED, item_id=item_id)

    def search_again(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int]) -> None:
        if len(episodes) > 1 and seasons:
            for number in seasons:
                self.command("SeasonSearch", seriesId=item_id, seasonNumber=number)
        elif episodes:
            self.command("EpisodeSearch", episodeIds=list(episodes))

    def releases(self, title: Title, season: int | None = None, episode: int = 0) -> list[dict[str, Any]]:
        if episode:
            return self._releases(episodeId=episode)
        if season is None:
            raise RequestServerError("season_required")
        return self._releases(seriesId=as_int(self.existing(title).get("id")), seasonNumber=season)

    def episodes(self, title: Title, season: int) -> list[dict[str, Any]]:
        series = self.existing(title)
        item_id = as_int(series.get("id"))
        params = {"seriesId": item_id, "seasonNumber": season, "includeEpisodeFile": "true"}
        rows = [row for row in as_rows(self.call("GET", f"{API}/episode", params=params)) if as_int(row.get("id")) and as_int(row.get("seasonNumber")) == season]
        held = {as_int(row.get("episodeFileId")): row["episodeFile"] for row in rows if isinstance(row.get("episodeFile"), dict)}
        if not held and any(row.get("hasFile") for row in rows):
            held = {as_int(row.get("id")): row for row in as_rows(self.call("GET", f"{API}/episodefile", params={"seriesId": item_id}))}
        now, out = datetime.now(timezone.utc), []
        for row in rows:
            file = held.get(as_int(row.get("episodeFileId"))) or {}
            out.append({
                "id": as_int(row.get("id")),
                "number": as_int(row.get("episodeNumber")),
                "title": str(row.get("title") or ""),
                "date": day(row.get("airDate") or row.get("airDateUtc")),
                "monitored": bool(row.get("monitored")),
                "state": _episode_state(row, bool(series.get("monitored")), now),
                "quality": file_quality(file),
                "size": as_int(file.get("size")),
            })
        return sorted(out, key=lambda row: row["number"])

    def lookup(self, title: Title) -> dict[str, Any]:
        rows = as_rows(self.call("GET", f"{API}/series/lookup", params={"term": f"tvdb:{title.tvdb}"}, timeout=30.0))
        match = next((row for row in rows if as_int(row.get("tvdbId")) == title.tvdb), None)
        if match is None:
            raise RequestServerError("title_not_found")
        return match

    def seasons(self, title: Title) -> list[dict[str, Any]]:
        series = self.find(title)
        on_server = series is not None
        rows = as_rows((series if series is not None else self.lookup(title)).get("seasons"))
        out = [{**_season_row(row), **({} if on_server else {"monitored": False})} for row in rows]
        return sorted(out, key=lambda row: (row["number"] == 0, row["number"]))

    def library(self) -> Iterator[tuple[int, int, int, str]]:
        for series in self.rows(f"{API}/series"):
            item_id = as_int(series.get("id"))
            if item_id:
                yield item_id, as_int(series.get("tmdbId")), as_int(series.get("tvdbId")), series_state(series)

    def status(self, title: Title, *, full: bool = False) -> dict[str, Any]:
        series = self.find(title)
        if series is None:
            return {"state": NOT_REQUESTED}
        item_id = as_int(series.get("id"))
        seasons = [_season_row(row) for row in as_rows(series.get("seasons"))]
        state = series_state(series, seasons)
        downloads = self.downloads(item_id) if full or state != AVAILABLE else []
        stats = _statistics(series)
        return {
            "state": DOWNLOADING if downloads and state != AVAILABLE else state,
            "item_id": item_id,
            "monitored": bool(series.get("monitored")),
            "seasons": seasons,
            "downloads": downloads,
            **({"added": day(series.get("added")), "size": as_int(stats.get("sizeOnDisk")), "profile_id": as_int(series.get("qualityProfileId"))} if full else {}),
        }

    def add(self, title: Title, choices: Choices) -> Result:
        try:
            series = self.find(title)
            if series is not None:
                if choices.seasons:
                    return self._update(series, choices)
                return self._existing(series)
            folder, profile, tags = self.placement(choices)
            series_type = str(self.block.get("series_type") or "")
            series_type = series_type if series_type in SERIES_TYPES else "standard"
            about = self.lookup(title) if choices.seasons or series_type == "standard" else {}
        except RequestServerError as exc:
            return failure(exc)
        if series_type == "standard" and "anime" in {str(genre).strip().lower() for genre in about.get("genres") or []}:
            series_type = "anime"
        seasons, missing = self._new_seasons(about, choices)
        if choices.seasons and not seasons:
            return Result(FAILED, reason="season_missing", missing_seasons=missing)
        search = self.wants_search(choices)
        monitor = str(self.block.get("monitor") or "")
        monitor = monitor if monitor in MONITOR_CHOICES else "all"
        payload: dict[str, Any] = {
            "tvdbId": title.tvdb,
            "title": title.title or str(title.tvdb),
            "year": title.year,
            "qualityProfileId": profile,
            "rootFolderPath": folder,
            "tags": tags,
            "monitored": bool(choices.seasons) or monitor != "none",
            "monitorNewItems": "all" if not choices.seasons and monitor in ("all", "future") else "none",
            "seasonFolder": self.block.get("season_folders") is not False,
            "seriesType": series_type,
            "addOptions": {"ignoreEpisodesWithFiles": True, "searchForMissingEpisodes": search},
        }
        if choices.seasons:
            payload["seasons"] = seasons
        else:
            payload["addOptions"]["monitor"] = monitor
        chosen = [row["seasonNumber"] for row in seasons if row["monitored"]] if choices.seasons else []
        try:
            created = self._create(payload)
        except RequestServerError as exc:
            if exc.status == 409 or "SeriesExistsValidator" in exc.details:
                return self._recheck(title, exc, None)
            if exc.code in UNCERTAIN_CODES:
                return self._recheck(title, exc, Result(ADDED, seasons=chosen, missing_seasons=missing, searching=search))
            return failure(rejected_placement(exc))
        item_id = as_int(created.get("id")) if isinstance(created, dict) else 0
        return Result(ADDED, item_id=item_id, seasons=chosen, missing_seasons=missing, searching=search)

    def monitor(self, title: Title, choices: Choices) -> Result:
        try:
            series = self.find(title)
            if series is None:
                return Result(FAILED, reason="not_on_server")
            if not choices.seasons:
                return self._search_series(series, choices)
            return self._update(series, choices)
        except RequestServerError as exc:
            return failure(exc)

    def _search_series(self, series: dict[str, Any], choices: Choices) -> Result:
        item_id = as_int(series.get("id"))
        if not series.get("monitored") or not self.wants_search(choices):
            return Result(FAILED, reason="season_required", item_id=item_id)
        if series_state(series) == AVAILABLE:
            return Result(ALREADY_THERE, reason="available", item_id=item_id)
        self.command("SeriesSearch", seriesId=item_id)
        return Result(UPDATED, item_id=item_id, searching=True)

    def calendar(self, start: date, end: date) -> list[dict[str, Any]]:
        params = {
            "start": (start - timedelta(days=1)).isoformat(),
            "end": (end + timedelta(days=2)).isoformat(),
            "unmonitored": "true",
            "includeSeries": "true",
        }
        now, out = datetime.now(timezone.utc), []
        for row in as_rows(self.call("GET", f"{API}/calendar", params=params, timeout=30.0)):
            raw = row.get("series")
            series: dict[str, Any] = raw if isinstance(raw, dict) else {}
            tmdb, item_id = as_int(series.get("tmdbId")), as_int(row.get("id"))
            if not tmdb or not item_id:
                continue
            out.append({
                "id": item_id,
                "tmdb": tmdb,
                "season": as_int(row.get("seasonNumber")),
                "episode": as_int(row.get("episodeNumber")),
                "date": str(row.get("airDate") or row.get("airDateUtc") or "")[:10],
                "state": _episode_state(row, bool(series.get("monitored")), now),
            })
        return out

    def monitor_episodes(self, ids: Sequence[int]) -> Result:
        try:
            rows = [row for row in as_rows(self.call("GET", f"{API}/episode", params={"episodeIds": list(ids)})) if as_int(row.get("id")) in ids]
            if not rows:
                return Result(FAILED, reason="episode_missing")
            rows = [row for row in rows if not row.get("hasFile")]
            if not rows:
                return Result(ALREADY_THERE, reason="available")
            wanted = {as_int(row.get("id")) for row in rows}
            changed = False
            for series_id in sorted({as_int(row.get("seriesId")) for row in rows}):
                series = self.call("GET", f"{API}/series/{series_id}")
                if not isinstance(series, dict):
                    raise RequestServerError("bad_response")
                if series.get("monitored"):
                    continue
                for season in as_rows(series.get("seasons")):
                    season["monitored"] = False
                self._activate(series)
                self._only_these(self._episodes(series_id), wanted)
                changed = True
            off = sorted(as_int(row.get("id")) for row in rows if not row.get("monitored"))
            if off or changed:
                self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": sorted(wanted), "monitored": True})
            now = datetime.now(timezone.utc)
            aired = sorted(as_int(row.get("id")) for row in rows if _has_aired(row, now))
            if aired:
                self.command("EpisodeSearch", episodeIds=aired)
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED if off or changed or aired else ALREADY_THERE, searching=bool(aired))

    def _episodes(self, series_id: int) -> list[dict[str, Any]]:
        return as_rows(self.call("GET", f"{API}/episode", params={"seriesId": series_id}))

    def _activate(self, series: dict[str, Any]) -> None:
        series["monitored"] = True
        series["monitorNewItems"] = "none"
        self.call("PUT", f"{API}/series/{as_int(series.get('id'))}", json=series)

    def _only_these(self, episodes: list[dict[str, Any]], wanted: set[int]) -> None:
        stray = sorted(as_int(row.get("id")) for row in episodes if row.get("monitored") and as_int(row.get("id")) not in wanted)
        if stray:
            self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": stray, "monitored": False})

    def _create(self, payload: dict[str, Any]) -> Any:
        try:
            return self.call("POST", f"{API}/series", json=payload)
        except RequestServerError as exc:
            if not any(detail.lower() == "languageprofileid" for detail in exc.details):
                raise
        languages = as_rows(self.call("GET", f"{API}/languageprofile"))
        if not languages:
            raise RequestServerError("language_profile_missing")
        return self.call("POST", f"{API}/series", json={**payload, "languageProfileId": as_int(languages[0].get("id"))})

    @staticmethod
    def _new_seasons(about: dict[str, Any], choices: Choices) -> tuple[list[dict[str, Any]], list[int]]:
        if not choices.seasons:
            return [], []
        known = [as_int(row.get("seasonNumber")) for row in as_rows(about.get("seasons"))]
        wanted = set(choices.seasons)
        missing = sorted(wanted - set(known))
        if not wanted & set(known):
            return [], missing
        return [{"seasonNumber": number, "monitored": number in wanted} for number in known], missing

    def _update(self, series: dict[str, Any], choices: Choices) -> Result:
        item_id = as_int(series.get("id"))
        rows = as_rows(series.get("seasons"))
        known = {as_int(row.get("seasonNumber")) for row in rows}
        wanted = set(choices.seasons or ())
        chosen, missing = sorted(wanted & known), sorted(wanted - known)
        if not chosen:
            return Result(FAILED, reason="season_missing", item_id=item_id, missing_seasons=missing)
        active = bool(series.get("monitored"))
        changed = not active
        for row in rows:
            on = as_int(row.get("seasonNumber")) in wanted
            before = bool(row.get("monitored"))
            row["monitored"] = on or (before and active)
            changed = changed or row["monitored"] != before
        if not active:
            self._activate(series)
        elif changed:
            self.call("PUT", f"{API}/series/{item_id}", json=series)
        listed = self._episodes(item_id)
        episodes = [row for row in listed if as_int(row.get("seasonNumber")) in wanted]
        if not active:
            self._only_these(listed, {as_int(row.get("id")) for row in episodes})
        off = [as_int(row.get("id")) for row in episodes if not row.get("monitored") and as_int(row.get("id"))]
        if off:
            self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": off, "monitored": True})
        open_seasons = {as_int(row.get("seasonNumber")) for row in episodes if not row.get("hasFile")}
        searched = [number for number in chosen if number in open_seasons] if self.wants_search(choices) else []
        for number in searched:
            self.command("SeasonSearch", seriesId=item_id, seasonNumber=number)
        if not changed and not off and not searched:
            reason = "" if open_seasons or not episodes else "available"
            return Result(ALREADY_THERE, reason=reason, item_id=item_id, seasons=chosen, missing_seasons=missing)
        return Result(UPDATED, item_id=item_id, seasons=chosen, missing_seasons=missing, searching=bool(searched))

    @staticmethod
    def _existing(series: dict[str, Any]) -> Result:
        return Result(ALREADY_THERE, reason="" if series.get("monitored") else "not_monitored", item_id=as_int(series.get("id")))

    def _recheck(self, title: Title, exc: RequestServerError, added: Result | None) -> Result:
        try:
            series = self.find(title)
        except RequestServerError:
            return unconfirmed(exc, checked=False)
        if series is None:
            return unconfirmed(exc, checked=True)
        if added is None:
            return self._existing(series)
        added.item_id = as_int(series.get("id"))
        return added
