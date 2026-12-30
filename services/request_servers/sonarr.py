# services/request_servers/sonarr.py
# CrossWatch - Sonarr request adapter
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from typing import Any

from cw_platform.local_db.request_titles import Entry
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
    WAITING,
    Choices,
    RequestServerError,
    Result,
    Search,
    Title,
    Wiped,
    as_int,
    as_rows,
    failure,
    unconfirmed,
)
from services.request_servers.servarr import API, DELETE_TIMEOUT, ServarrClient, day, file_quality, moment, rejected_placement, shared_fields

SEASON_FROM = 3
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


def aired_episodes(series: dict[str, Any]) -> int:
    seasons = sorted((row for row in as_rows(series.get("seasons")) if as_int(row.get("seasonNumber")) > 0), key=lambda row: as_int(row.get("seasonNumber")))
    running, count = not (series.get("ended") or series.get("status") == "ended"), 0
    for row in seasons:
        stats = _statistics(row)
        open_season = running and row.get("monitored") and (stats.get("nextAiring") or row is seasons[-1])
        count += as_int(stats.get("episodeCount" if open_season else "totalEpisodeCount"))
    return count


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
    history_item = "episodeId"
    queue_extra = {"includeEpisode": "true"}
    edit_path = "/series/editor"
    edit_ids = "seriesIds"
    item_path = "/series"
    block_field = "addImportListExclusion"
    exclusion_path = "/importlistexclusion"
    exclusion_id = "tvdbId"
    include = {"includeSeries": "true", "includeEpisode": "true"}
    unknown_items = "includeUnknownSeriesItems"
    missing_sort = "episodes.airDateUtc"
    title_sort = "series.sortTitle"
    searched_sort = "episodes.lastSearchTime"

    def media(self, row: dict[str, Any]) -> dict[str, Any]:
        raw, part = row.get("series"), row.get("episode")
        series: dict[str, Any] = raw if isinstance(raw, dict) else {}
        episode: dict[str, Any] = part if isinstance(part, dict) else row if "episodeNumber" in row else {}
        return {
            "type": "show",
            "item_id": as_int(series.get("id") or row.get("seriesId")),
            "tmdb": as_int(series.get("tmdbId")),
            "tvdb": as_int(series.get("tvdbId")),
            "title": str(series.get("title") or ""),
            "year": as_int(series.get("year")),
            "season": as_int(episode.get("seasonNumber") if episode else row.get("seasonNumber")),
            "episode": as_int(episode.get("episodeNumber")),
            "episode_id": as_int(episode.get("id")),
            "episode_title": str(episode.get("title") or ""),
            "date": day(episode.get("airDate") or episode.get("airDateUtc")),
        }

    def upcoming(self, start: date, end: date) -> list[dict[str, Any]]:
        params = {"start": (start - timedelta(days=1)).isoformat(), "end": (end + timedelta(days=2)).isoformat(), "unmonitored": "false", "includeSeries": "true"}
        out: list[dict[str, Any]] = []
        for row in as_rows(self.call("GET", f"{API}/calendar", params=params, timeout=30.0)):
            media = self.media(row)
            if media["episode"] and media["title"]:
                out.append({"id": as_int(row.get("id")), "at": str(row.get("airDateUtc") or media["date"]), "step": "episode", "have": bool(row.get("hasFile")), "media": media})
        return out

    def search_ids(self, ids: Sequence[int]) -> Search | None:
        single, sent = list(ids), []
        if len(single) >= SEASON_FROM:
            seasons: dict[tuple[int, int], list[int]] = {}
            for row in as_rows(self.call("GET", f"{API}/episode", params={"episodeIds": single})):
                if as_int(row.get("id")) in ids and as_int(row.get("seasonNumber")):
                    seasons.setdefault((as_int(row.get("seriesId")), as_int(row.get("seasonNumber"))), []).append(as_int(row.get("id")))
            for (series_id, number), found in seasons.items():
                if series_id and len(found) >= SEASON_FROM and self._season_missing(series_id, number) <= set(found):
                    sent.append(self.command("SeasonSearch", seriesId=series_id, seasonNumber=number))
                    single = [episode for episode in single if episode not in found]
        if single:
            sent.append(self.command("EpisodeSearch", episodeIds=single))
        return self.started(sent, ids)

    def _season_missing(self, series_id: int, season: int) -> set[int]:
        now = datetime.now(timezone.utc)
        rows = as_rows(self.call("GET", f"{API}/episode", params={"seriesId": series_id, "seasonNumber": season}))
        return {as_int(row.get("id")) for row in rows if as_int(row.get("seasonNumber")) == season and row.get("monitored") and not row.get("hasFile") and _has_aired(row, now)}

    def after(self, item_id: int, season: int, episode: int, count: int, whole: bool = False) -> list[dict[str, Any]]:
        now, out = datetime.now(timezone.utc), []
        listed = sorted(self._episodes(item_id), key=lambda row: (as_int(row.get("seasonNumber")), as_int(row.get("episodeNumber"))))
        if not any((as_int(row.get("seasonNumber")), as_int(row.get("episodeNumber"))) == (season, episode) for row in listed):
            return []
        complete = {as_int(row.get("seasonNumber")) for row in listed} - {as_int(row.get("seasonNumber")) for row in listed if not _has_aired(row, now)} if whole else set()
        for row in listed:
            at = as_int(row.get("seasonNumber")), as_int(row.get("episodeNumber"))
            if at <= (season, episode) or not at[0]:
                continue
            entire = at[0] > season and at[0] in complete
            if not _has_aired(row, now) or (len(out) >= count and not (entire and out[-1]["season"] == at[0])):
                break
            out.append({
                "id": as_int(row.get("id")), "season": at[0], "episode": at[1], "title": str(row.get("title") or ""),
                "date": day(row.get("airDate") or row.get("airDateUtc")), "have": bool(row.get("hasFile")), "monitored": bool(row.get("monitored")),
                **({"whole": True} if entire else {}),
            })
        return out

    def series(self, item_id: int) -> dict[str, Any]:
        found = self.call("GET", f"{API}/series/{item_id}")
        if not isinstance(found, dict):
            raise RequestServerError("bad_response")
        return found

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

    def _files(self, item_id: int) -> dict[int, int]:
        return {as_int(row.get("id")): as_int(row.get("size")) for row in as_rows(self.call("GET", f"{API}/episodefile", params={"seriesId": item_id})) if as_int(row.get("id"))}

    def delete_files(self, item: dict[str, Any], seasons: Sequence[int] = (), episodes: Sequence[int] = ()) -> Wiped:
        item_id, some, error = as_int(item.get("id")), bool(seasons or episodes), None
        held = self._files(item_id)
        tied: dict[int, list[int]] = {}
        chosen: set[int] = set()
        for row in self._episodes(item_id) if held else []:
            number = as_int(row.get("episodeFileId"))
            tied.setdefault(number, []).append(as_int(row.get("id")))
            if as_int(row.get("seasonNumber")) in seasons or as_int(row.get("id")) in episodes:
                chosen.add(number)
        wanted = sorted(chosen & set(held) if some else held)
        if not wanted:
            return Wiped()
        try:
            self.call("DELETE", f"{API}/episodefile/bulk", json={"episodeFileIds": wanted}, timeout=DELETE_TIMEOUT)
        except RequestServerError as exc:
            left = self._files(item_id)
            error = failure(exc) if any(number in left for number in wanted) else None
            wanted = [number for number in wanted if number not in left]
        gone = tuple(sorted(episode for number in wanted for episode in tied.get(number, ()) if episode))
        found = Wiped(len(wanted), sum(held[number] for number in wanted), gone, error)
        try:
            if not some and not error:
                self.set_series_monitored([item_id], False)
                return found
            if gone:
                self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": list(gone), "monitored": False})
            off = self._set_seasons(item, set(seasons), False) if seasons and not error else None
        except RequestServerError as exc:
            return replace(found, error=error or Result(FAILED, reason="still_monitored", message=exc.message))
        return replace(found, error=off) if off is not None and off.outcome == FAILED else found

    def search_titles(self, ids: Sequence[int]) -> Result:
        sent: list[dict[str, Any]] = []
        try:
            for series_id in ids:
                sent.append(self.command("SeriesSearch", seriesId=series_id))
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, searching=True, search=self.started(sent, ids, whole=True), looked=True)

    def search_again(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int]) -> Search | None:
        sent = []
        if len(episodes) > 1 and seasons:
            for number in seasons:
                sent.append(self.command("SeasonSearch", seriesId=item_id, seasonNumber=number))
        elif episodes:
            sent.append(self.command("EpisodeSearch", episodeIds=list(episodes)))
        return self.started(sent, episodes)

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
                "file": as_int(row.get("episodeFileId")),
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

    def catalog(self) -> Iterator[Entry]:
        for series in self.rows(f"{API}/series"):
            item_id, stats, aired = as_int(series.get("id")), _statistics(series), aired_episodes(series)
            if not item_id:
                continue
            have, wanted = as_int(stats.get("episodeFileCount")), as_int(stats.get("episodeCount"))
            yield Entry(
                item_id, as_int(series.get("tmdbId")), as_int(series.get("tvdbId")), series_state(series), **shared_fields(series),
                released=int(bool(have or wanted or (aired and series.get("status") != "upcoming"))), have=have, total=max(have, wanted), aired=aired,
                size=as_int(stats.get("sizeOnDisk")), ended=int(bool(series.get("ended") or series.get("status") == "ended")), new_seasons=int(series.get("monitorNewItems") != "none"),
            )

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

    def progress(self, title: Title, seasons: Sequence[int] = (), episodes: Sequence[tuple[int, int]] = ()) -> dict[str, Any]:
        series = self.find(title)
        if series is None:
            return {"state": NOT_REQUESTED}
        on, now = bool(series.get("monitored")), datetime.now(timezone.utc)
        have = wanted = every = 0
        days: list[str] = []
        if seasons or episodes:
            active = False
            for season in as_rows(series.get("seasons")):
                if as_int(season.get("seasonNumber")) not in seasons:
                    continue
                row = _season_row(season)
                have, wanted, every = have + row["available"], wanted + row["wanted"], every + row["episodes"]
                active = active or row["monitored"]
                days.append(moment(_statistics(season).get("nextAiring")))
            single = set(episodes)
            for part in self._episodes(as_int(series.get("id"))) if single else []:
                if (as_int(part.get("seasonNumber")), as_int(part.get("episodeNumber"))) not in single:
                    continue
                held, aired = bool(part.get("hasFile")), _has_aired(part, now)
                have, wanted, every = have + held, wanted + (held or aired), every + 1
                active = active or bool(part.get("monitored"))
                if not held and not aired:
                    days.append(moment(part.get("airDateUtc")) or day(part.get("airDate")))
            on, more = on and active, every > wanted
        else:
            stats = _statistics(series)
            have, wanted = as_int(stats.get("episodeFileCount")), as_int(stats.get("episodeCount"))
            days.append(moment(series.get("nextAiring")))
            more = bool(days[0]) or (series.get("status") in ("continuing", "upcoming") and series.get("monitorNewItems") != "none")
        if have and have >= wanted:
            state = AVAILABLE
        elif not on:
            state = PARTLY_AVAILABLE if have else NOT_MONITORED
        else:
            state = PARTLY_AVAILABLE if have else REQUESTED if wanted else WAITING
        return {
            "item_id": as_int(series.get("id")), "title": str(series.get("title") or ""), "year": as_int(series.get("year")), "state": state,
            "have": have, "total": max(have, wanted), "more": on and more, "day": min((at for at in days if at), default=""),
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
        return Result(ADDED, item_id=item_id, seasons=chosen, missing_seasons=missing, searching=search, search=self.on_add(created) if search else None)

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
        wanted = [as_int(row.get("id")) for row in self._episodes(item_id) if row.get("monitored") and not row.get("hasFile") and as_int(row.get("id"))]
        search = self.started([self.command("SeriesSearch", seriesId=item_id)], wanted)
        return Result(UPDATED, item_id=item_id, searching=True, search=search, looked=True)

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

    def monitor_episodes(self, ids: Sequence[int], series_id: int = 0, seasons: Sequence[int] = ()) -> Result:
        changed, asked = False, []
        try:
            listed = self._episodes(series_id) if series_id else as_rows(self.call("GET", f"{API}/episode", params={"episodeIds": list(ids)}))
            rows = [row for row in listed if as_int(row.get("id")) in ids]
            if not rows:
                return Result(FAILED, reason="episode_missing")
            rows = [row for row in rows if not row.get("hasFile")]
            if not rows:
                return Result(ALREADY_THERE, reason="available")
            wanted = {as_int(row.get("id")) for row in rows}
            for number in sorted({as_int(row.get("seriesId")) for row in rows}):
                series = self.call("GET", f"{API}/series/{number}")
                if not isinstance(series, dict):
                    raise RequestServerError("bad_response")
                about = Title("show", title=str(series.get("title") or ""), year=as_int(series.get("year")), tmdb=as_int(series.get("tmdbId")), tvdb=as_int(series.get("tvdbId")))
                asked.append((about, [(as_int(row.get("seasonNumber")), as_int(row.get("episodeNumber"))) for row in rows if as_int(row.get("seriesId")) == number]))
                if series.get("monitored"):
                    continue
                for season in as_rows(series.get("seasons")):
                    season["monitored"] = False
                self._activate(series)
                self._only_these(self._episodes(number), wanted)
                changed = True
            off = sorted(as_int(row.get("id")) for row in rows if not row.get("monitored"))
            if off or changed:
                self.call("PUT", f"{API}/episode/monitor", json={"episodeIds": sorted(wanted), "monitored": True})
            now = datetime.now(timezone.utc)
            out = {as_int(row.get("id")): as_int(row.get("seasonNumber")) for row in rows if _has_aired(row, now)}
            aired, single = sorted(out), sorted(number for number, season in out.items() if season not in seasons)
            sent = [self.command("SeasonSearch", seriesId=series_id, seasonNumber=season) for season in sorted(set(out.values()) & set(seasons))]
            if single:
                sent.append(self.command("EpisodeSearch", episodeIds=single))
            search = self.started(sent, aired)
        except RequestServerError as exc:
            return replace(failure(exc), asked=asked)
        return Result(UPDATED if off or changed or aired else ALREADY_THERE, searching=bool(aired), asked=asked, search=search, looked=not (off or changed))

    def got(self, item_id: int, seasons: Sequence[int], episodes: Sequence[tuple[int, int]]) -> dict[int, list[int]]:
        out: dict[int, list[int]] = {}
        for row in self._episodes(item_id):
            season, number = as_int(row.get("seasonNumber")), as_int(row.get("episodeNumber"))
            if row.get("hasFile") and (not (seasons or episodes) or season in seasons or (season, number) in episodes):
                out.setdefault(season, []).append(number)
        return {season: sorted(numbers) for season, numbers in sorted(out.items())}

    def episode_ids(self, title: Title, parts: Sequence[tuple[int, int]]) -> list[int]:
        wanted = set(parts)
        rows = self._episodes(as_int(self.existing(title).get("id")))
        return [as_int(row.get("id")) for row in rows if (as_int(row.get("seasonNumber")), as_int(row.get("episodeNumber"))) in wanted]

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
        sent = [self.command("SeasonSearch", seriesId=item_id, seasonNumber=number) for number in searched]
        search = self.started(sent, [as_int(row.get("id")) for row in episodes if not row.get("hasFile") and as_int(row.get("id"))])
        if not changed and not off and not searched:
            reason = "" if open_seasons or not episodes else "available"
            return Result(ALREADY_THERE, reason=reason, item_id=item_id, seasons=chosen, missing_seasons=missing)
        return Result(UPDATED, item_id=item_id, seasons=chosen, missing_seasons=missing, searching=bool(searched), search=search, looked=not (changed or off))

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
