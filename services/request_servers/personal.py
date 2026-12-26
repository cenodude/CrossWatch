# services/request_servers/personal.py
# CrossWatch - What a profile watched, follows and wants, for the Downloads and My requests pages
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from collections.abc import Iterator, Mapping
from typing import Any

from cw_platform import config_base
from cw_platform.orchestrator._dropped import show_level_tokens
from services import profile_history
from services.request_servers.base import as_int

RECENT_DAYS = 60
WATCHING = "watching"
WATCHLIST = "watchlist"


def _ids(row: Mapping[str, Any]) -> dict[str, Any]:
    raw = row.get("ids")
    ids: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
    nested = ids.get("show_ids") or row.get("show_ids")
    if row.get("_type") in ("season", "episode"):
        out = dict(nested) if isinstance(nested, Mapping) else {}
        out["tmdb"] = out.get("tmdb") or ids.get("tmdb_show") or row.get("tmdb")
        return out
    return {**ids, "tmdb": ids.get("tmdb") or row.get("tmdb")}


class Viewer:
    def __init__(self, cfg: dict[str, Any], profile: str = "") -> None:
        self.cfg = cfg
        self.profile = profile
        self.found: dict[str, tuple[dict[str, Any], str] | None] = {}
        self.episodes: dict[int, set[tuple[int, int]]] = {}
        self.following: set[int] | None = None

    def index(self, source: str) -> dict[str, Any] | None:
        if source not in self.found:
            from api.profileAPI import _profile_history_index

            try:
                self.found[source] = _profile_history_index(self.cfg, self.profile, source)
            except Exception:
                self.found[source] = None
        entry = self.found[source]
        return entry[0] if entry else None

    def current(self, source: str) -> bool:
        ready = self.index(source) is not None
        entry = self.found.get(source)
        return ready and entry is not None and bool(entry[1]) and not entry[1].startswith("settling:")

    def _history(self) -> list[dict[str, Any]]:
        return [index for source in ("synced", "scrobble") if (index := self.index(source)) is not None]

    def watched(self, media: Mapping[str, Any]) -> bool:
        tmdb = as_int(media.get("tmdb"))
        if not tmdb:
            return False
        if media.get("type") == "movie":
            return any(profile_history.rows_for_tmdb(index, "movie", tmdb) for index in self._history())
        return (as_int(media.get("season")), as_int(media.get("episode"))) in self.seen(tmdb)

    def seen(self, tmdb: int) -> set[tuple[int, int]]:
        if tmdb not in self.episodes:
            self.episodes[tmdb] = {
                (as_int(row.get("season")), as_int(row.get("episode")))
                for index in self._history() for row in profile_history.rows_for_tmdb(index, "show", tmdb) if row.get("_type") == "episode"
            }
        return self.episodes[tmdb]

    def recent(self, limit: int) -> list[dict[str, Any]]:
        since, shows = int(time.time()) - RECENT_DAYS * 86400, {}
        for index in self._history():
            for row in profile_history.recent_shows(index, since, limit):
                ids = _ids(row)
                tmdb, tvdb, at = as_int(ids.get("tmdb")), as_int(ids.get("tvdb")), as_int(row.get("sort_epoch"))
                key = tmdb or -tvdb
                if key and (key not in shows or at > shows[key]["at"]):
                    shows[key] = {
                        "type": "show", "tmdb": tmdb, "tvdb": tvdb, "title": str(row.get("series_title") or row.get("title") or ""), "year": as_int(row.get("year")),
                        "season": as_int(row.get("season")), "episode": as_int(row.get("episode")), "at": at, "ids": ids,
                    }
        dropped = self._dropped(list(shows.values()))
        kept = [show for show in shows.values() if not dropped(show)]
        return sorted(kept, key=lambda show: -show["at"])[:limit]

    def _dropped(self, shows: list[dict[str, Any]]) -> Any:
        from services import hub_accounts, hub_tracker
        from services.hub_airing import pair_dropped_tokens

        if not shows:
            return lambda _show: False
        try:
            from api.profileAPI import _history_user_filter

            tokens = pair_dropped_tokens(self.cfg, config_base.CONFIG, hub_accounts.scope(self.cfg, _history_user_filter(self.cfg, self.profile), "history"))
        except Exception:
            tokens = set()
        noted = [{"type": "show", "key": f"tmdb:{show['tmdb']}", "ids": show["ids"], "tmdb": show["tmdb"], "title": show["title"]} for show in shows]
        try:
            hub_tracker.attach_notes(self.cfg, None, noted, self.profile)
        except Exception:
            noted = []
        gone = {row["tmdb"] for row in noted if str((row.get("cw_note") or {}).get("status") or "") == "dropped"}
        return lambda show: show["tmdb"] in gone or bool(tokens and show_level_tokens({"ids": show["ids"]}) & tokens)

    def why(self, media: Mapping[str, Any]) -> str:
        tmdb = as_int(media.get("tmdb"))
        if not tmdb:
            return ""
        if media.get("type") == "show":
            if self.following is None:
                self.following = {show["tmdb"] for show in self.recent(200)}
            if tmdb in self.following:
                return WATCHING
        index = self.index("watchlist")
        return WATCHLIST if index is not None and profile_history.rows_for_tmdb(index, str(media.get("type")), tmdb) else ""

    def wanted(self) -> Iterator[dict[str, Any]]:
        index = self.index("watchlist")
        for row in profile_history.iter_rows(index, ("movie", "show")) if index is not None else ():
            kind, ids = str(row.get("_type") or ""), _ids(row)
            if kind in ("movie", "show") and as_int(ids.get("tmdb")):
                yield {
                    "type": kind, "tmdb": as_int(ids.get("tmdb")), "tvdb": as_int(ids.get("tvdb")) if kind == "show" else 0,
                    "title": str(row.get("title") or ""), "year": as_int(row.get("year")),
                }
