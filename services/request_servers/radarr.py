# services/request_servers/radarr.py
# CrossWatch - Radarr request adapter
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Any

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
    Title,
    as_int,
    failure,
    unconfirmed,
)
from services.request_servers.servarr import API, ServarrClient, day, file_quality, rejected_placement

MONITOR_CHOICES = ("movieOnly", "movieAndCollection", "none")
AVAILABILITY_CHOICES = ("announced", "inCinemas", "released")


class Radarr(ServarrClient):
    kind = "radarr"
    app_name = "Radarr"
    item_param = "movieId"
    edit_path = "/movie/editor"
    edit_ids = "movieIds"

    def find(self, title: Title) -> dict[str, Any] | None:
        if not title.tmdb:
            raise RequestServerError("no_tmdb_id")
        return self.matches("/movie", "tmdbId", title.tmdb)

    def library(self) -> Iterator[tuple[int, int, int, str]]:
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
            yield item_id, as_int(movie.get("tmdbId")), 0, state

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

    def search_again(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int]) -> None:
        self.command("MoviesSearch", movieIds=[item_id])

    def releases(self, title: Title, season: int | None = None, episode: int = 0) -> list[dict[str, Any]]:
        return self._releases(movieId=as_int(self.existing(title).get("id")))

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
        return Result(ADDED, item_id=as_int(created.get("id")) if isinstance(created, dict) else 0, searching=search)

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
            if search:
                self.command("MoviesSearch", movieIds=[item_id])
        except RequestServerError as exc:
            return failure(exc)
        if not changed and not search:
            reason = "available" if movie.get("hasFile") else "" if movie.get("isAvailable") else "not_released"
            return Result(ALREADY_THERE, reason=reason, item_id=item_id)
        return Result(UPDATED, reason="" if search or movie.get("isAvailable") else "not_released", item_id=item_id, searching=search)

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
