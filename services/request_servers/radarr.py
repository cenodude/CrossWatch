# services/request_servers/radarr.py
# CrossWatch - Radarr request adapter
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date, timedelta
from typing import Any

from cw_platform.local_db.request_titles import Entry
from services.request_servers.base import (
    ADDED,
    ALREADY_THERE,
    AVAILABLE,
    DOWNLOADING,
    FAILED,
    NOT_MONITORED,
    NOT_REQUESTED,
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

MONITOR_CHOICES = ("movieOnly", "movieAndCollection", "none")
AVAILABILITY_CHOICES = ("announced", "inCinemas", "released")


class Radarr(ServarrClient):
    kind = "radarr"
    app_name = "Radarr"
    item_param = "movieId"
    history_item = "movieId"
    edit_path = "/movie/editor"
    edit_ids = "movieIds"
    item_path = "/movie"
    block_field = "addImportExclusion"
    exclusion_path = "/exclusions"
    exclusion_id = "tmdbId"
    include = {"includeMovie": "true"}
    unknown_items = "includeUnknownMovieItems"
    missing_sort = "movieMetadata.digitalRelease"
    title_sort = "movieMetadata.sortTitle"
    searched_sort = "movies.lastSearchTime"

    def media(self, row: dict[str, Any]) -> dict[str, Any]:
        raw = row.get("movie")
        movie: dict[str, Any] = raw if isinstance(raw, dict) else row if as_int(row.get("tmdbId")) else {}
        return {
            "type": "movie",
            "item_id": as_int(movie.get("id") or row.get("movieId")),
            "tmdb": as_int(movie.get("tmdbId")),
            "tvdb": 0,
            "title": str(movie.get("title") or ""),
            "year": as_int(movie.get("year")),
            "date": day(movie.get("digitalRelease") or movie.get("physicalRelease") or movie.get("inCinemas")),
        }

    def upcoming(self, start: date, end: date) -> list[dict[str, Any]]:
        rows = as_rows(self.call("GET", f"{API}/calendar", params={"start": start.isoformat(), "end": (end + timedelta(days=1)).isoformat(), "unmonitored": "false"}, timeout=30.0))
        out: list[dict[str, Any]] = []
        for row in rows:
            days = {name: day(row.get(field)) for name, field in (("cinema", "inCinemas"), ("digital", "digitalRelease"), ("disc", "physicalRelease"))}
            for name, at in days.items():
                if start.isoformat() <= at <= end.isoformat():
                    out.append({"id": as_int(row.get("id")), "at": at, "step": name, "have": bool(row.get("hasFile")), "media": self.media(row)})
        return out

    def search_ids(self, ids: Sequence[int]) -> Search | None:
        return self.started([self.command("MoviesSearch", movieIds=list(ids))], ids)

    def find(self, title: Title) -> dict[str, Any] | None:
        if not title.tmdb:
            raise RequestServerError("no_tmdb_id")
        return self.matches("/movie", "tmdbId", title.tmdb)

    def catalog(self) -> Iterator[Entry]:
        for movie in self.rows(f"{API}/movie", params={"excludeLocalCovers": "true"}):
            item_id = as_int(movie.get("id"))
            if not item_id:
                continue
            if movie.get("hasFile"):
                state = AVAILABLE
            elif not movie.get("monitored"):
                state = NOT_MONITORED
            else:
                state = REQUESTED if movie.get("isAvailable") else WAITING
            have = int(bool(movie.get("hasFile")))
            yield Entry(
                item_id, as_int(movie.get("tmdbId")), 0, state, **shared_fields(movie), released=int(bool(have or movie.get("isAvailable"))), have=have, total=1,
                size=as_int(movie.get("sizeOnDisk")), quality=file_quality(movie.get("movieFile")),
            )

    def status(self, title: Title, *, full: bool = False) -> dict[str, Any]:
        movie = self.find(title)
        if movie is None:
            return {"state": NOT_REQUESTED}
        item_id = as_int(movie.get("id"))
        downloads = self.downloads(item_id) if full or not movie.get("hasFile") else []
        if movie.get("hasFile"):
            state = AVAILABLE
        elif downloads:
            state = DOWNLOADING
        elif movie.get("monitored"):
            state = REQUESTED
        else:
            state = NOT_MONITORED
        return {
            "state": state,
            "item_id": item_id,
            "monitored": bool(movie.get("monitored")),
            "released": bool(movie.get("isAvailable")),
            "downloads": downloads,
            **(self._details(movie) if full else {}),
        }

    @staticmethod
    def _details(movie: dict[str, Any]) -> dict[str, Any]:
        raw = movie.get("movieFile")
        held: dict[str, Any] = raw if isinstance(raw, dict) else {}
        return {
            "added": day(movie.get("added")),
            "size": as_int(held.get("size") or movie.get("sizeOnDisk")),
            "quality": file_quality(held),
            "downloaded": day(held.get("dateAdded")),
            "cinema": day(movie.get("inCinemas")),
            "digital": day(movie.get("digitalRelease")),
            "physical": day(movie.get("physicalRelease")),
            "profile_id": as_int(movie.get("qualityProfileId")),
        }

    def set_monitored(self, title: Title, monitored: bool, seasons: Sequence[int] = (), episodes: Sequence[int] = ()) -> Result:
        try:
            item_id = as_int(self.existing(title).get("id"))
            self.edit([item_id], monitored=monitored)
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, item_id=item_id)

    def delete_files(self, item: dict[str, Any], seasons: Sequence[int] = (), episodes: Sequence[int] = ()) -> Wiped:
        item_id, size = as_int(item.get("id")), self.size_of(item)
        held = item.get("movieFile")
        number = as_int(held.get("id") if isinstance(held, dict) else item.get("movieFileId"))
        if not item.get("hasFile") or not number:
            return Wiped()
        try:
            self.call("DELETE", f"{API}/moviefile/{number}", timeout=DELETE_TIMEOUT)
        except RequestServerError as exc:
            now = self.item(item_id)
            if now is None or now.get("hasFile"):
                return Wiped(error=failure(exc))
        try:
            self.edit([item_id], monitored=False)
        except RequestServerError as exc:
            return Wiped(1, size, error=Result(FAILED, reason="still_monitored", message=exc.message))
        return Wiped(1, size)

    def search_again(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int]) -> Search | None:
        return self.search_ids([item_id])

    def releases(self, title: Title, season: int | None = None, episode: int = 0) -> list[dict[str, Any]]:
        return self._releases(movieId=as_int(self.existing(title).get("id")))

    def progress(self, title: Title, seasons: Sequence[int] = (), episodes: Sequence[tuple[int, int]] = ()) -> dict[str, Any]:
        movie = self.find(title)
        if movie is None:
            return {"state": NOT_REQUESTED}
        about = {"title": str(movie.get("title") or ""), "year": as_int(movie.get("year")), "total": 1}
        if movie.get("hasFile"):
            held = movie.get("movieFile")
            return {**about, "state": AVAILABLE, "have": 1, "done": moment(held.get("dateAdded")) if isinstance(held, dict) else ""}
        if not movie.get("monitored"):
            return {**about, "state": NOT_MONITORED}
        if movie.get("isAvailable"):
            return {**about, "state": REQUESTED}
        today = date.today().isoformat()
        home = sorted(at for name in ("digitalRelease", "physicalRelease") if (at := day(movie.get(name))) >= today)
        return {**about, "state": WAITING, "day": home[0] if home else ""}

    def add(self, title: Title, choices: Choices) -> Result:
        try:
            movie = self.find(title)
            if movie is not None:
                return self._existing(movie)
            folder, profile, tags = self.placement(choices)
        except RequestServerError as exc:
            return failure(exc)
        search = self.wants_search(choices)
        monitor = str(self.block.get("monitor") or "")
        monitor = monitor if monitor in MONITOR_CHOICES else "movieOnly"
        availability = str(self.block.get("minimum_availability") or "")
        payload = {
            "tmdbId": title.tmdb,
            "title": title.title or str(title.tmdb),
            "year": title.year,
            "qualityProfileId": profile,
            "rootFolderPath": folder,
            "tags": tags,
            "monitored": monitor != "none",
            "minimumAvailability": availability if availability in AVAILABILITY_CHOICES else "released",
            "addOptions": {"monitor": monitor, "searchForMovie": search},
        }
        try:
            created = self.call("POST", f"{API}/movie", json=payload)
        except RequestServerError as exc:
            if exc.status == 409 or "MovieExistsValidator" in exc.details:
                return self._recheck(title, exc, ALREADY_THERE)
            if exc.code in UNCERTAIN_CODES:
                return self._recheck(title, exc, ADDED, searching=search)
            return failure(rejected_placement(exc))
        return Result(ADDED, item_id=as_int(created.get("id")) if isinstance(created, dict) else 0, searching=search, search=self.on_add(created) if search else None)

    def monitor(self, title: Title, choices: Choices) -> Result:
        try:
            movie = self.find(title)
            if movie is None:
                return Result(FAILED, reason="not_on_server")
            item_id = as_int(movie.get("id"))
            changed = not movie.get("monitored")
            if changed:
                self.edit([item_id], monitored=True)
            search = self.wants_search(choices) and not movie.get("hasFile") and bool(movie.get("isAvailable"))
            running = self.search_ids([item_id]) if search else None
        except RequestServerError as exc:
            return failure(exc)
        if not changed and not search:
            reason = "available" if movie.get("hasFile") else "" if movie.get("isAvailable") else "not_released"
            return Result(ALREADY_THERE, reason=reason, item_id=item_id)
        return Result(UPDATED, reason="" if search or movie.get("isAvailable") else "not_released", item_id=item_id, searching=search, search=running, looked=not changed)

    @staticmethod
    def _existing(movie: dict[str, Any]) -> Result:
        reason = "available" if movie.get("hasFile") else "" if movie.get("monitored") else "not_monitored"
        return Result(ALREADY_THERE, reason=reason, item_id=as_int(movie.get("id")))

    def _recheck(self, title: Title, exc: RequestServerError, outcome: str, *, searching: bool = False) -> Result:
        try:
            movie = self.find(title)
        except RequestServerError:
            return unconfirmed(exc, checked=False)
        if movie is None:
            return unconfirmed(exc, checked=True)
        if outcome == ALREADY_THERE:
            return self._existing(movie)
        return Result(ADDED, item_id=as_int(movie.get("id")), searching=searching)
