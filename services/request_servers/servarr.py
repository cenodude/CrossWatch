# services/request_servers/servarr.py
# CrossWatch - Shared Radarr and Sonarr client
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
import unicodedata
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from typing import Any

from cw_platform.local_db.request_titles import Entry
from services.request_servers import problems
from services.request_servers.base import (
    FAILED,
    NOT_SEARCHED,
    UPDATED,
    Asked,
    Choices,
    Client,
    RequestServerError,
    Result,
    Search,
    Title,
    Wiped,
    as_float,
    as_int,
    as_rows,
    failure,
)

API = "/api/v3"
RELEASE_TIMEOUT = 120.0
MAX_RELEASES = 200
DELETE_TIMEOUT = 300.0
MAX_QUEUE = 500
IMPORTED = 3
TROUBLED = ("failed", "warning", "downloadclientunavailable")
MAGNET_WAIT = timedelta(minutes=30)
EVENTS = {
    "grabbed": "grabbed",
    "downloadFolderImported": "imported",
    "movieFolderImported": "imported",
    "seriesFolderImported": "imported",
    "downloadFailed": "failed",
    "downloadIgnored": "ignored",
    "episodeFileDeleted": "deleted",
    "movieFileDeleted": "deleted",
}
WIKI = "https://wiki.servarr.com/"
GRABBED = 1
WORKING = ("queued", "started")
STARTS_WITHIN = 120
BROKEN = ("failed", "aborted", "cancelled", "orphaned")


def file_quality(row: Any) -> str:
    quality = row.get("quality") if isinstance(row, dict) else None
    inner = quality.get("quality") if isinstance(quality, dict) else None
    return str(inner.get("name") or "") if isinstance(inner, dict) else ""


def day(value: Any) -> str:
    text = str(value or "")[:10]
    return "" if text.startswith("0001") else text


def epoch(value: Any) -> int:
    try:
        at = datetime.fromisoformat(str(value or "").replace("Z", "+00:00"))
    except ValueError:
        return 0
    return max(0, int((at if at.tzinfo else at.replace(tzinfo=timezone.utc)).timestamp())) if at.year > 1970 else 0


def folded(value: Any) -> str:
    text = unicodedata.normalize("NFKD", str(value or "")).lower()
    return " ".join("".join(char for char in text if not unicodedata.combining(char)).split())


def shared_fields(item: dict[str, Any]) -> dict[str, Any]:
    title = str(item.get("title") or "")
    return {
        "title": title,
        "sort_title": folded(item.get("sortTitle") or title),
        "find": folded(title),
        "year": as_int(item.get("year")),
        "imdb": str(item.get("imdbId") or ""),
        "monitored": int(bool(item.get("monitored"))),
        "added": epoch(item.get("added")),
        "quality_id": as_int(item.get("qualityProfileId")),
        "tags": f" {''.join(f'{as_int(tag)} ' for tag in item.get('tags') or [])}",
        "folder": str(item.get("rootFolderPath") or ""),
    }


def moment(value: Any) -> str:
    text = str(value or "")
    return "" if text.startswith("0001") else text


def seconds(value: Any) -> int:
    text = str(value or "").split(".")
    clock = next((part for part in text if part.count(":") == 2), "")
    if not clock:
        return 0
    hours, minutes, rest = (as_int(part) for part in clock.split(":"))
    days = as_int(text[0]) if clock != text[0] else 0
    return days * 86400 + hours * 3600 + minutes * 60 + rest


def _status(row: dict[str, Any]) -> str:
    return str(row.get("status") or "").lower()


def _client_text(row: dict[str, Any]) -> str:
    return str(row.get("errorMessage") or "").strip()


def _import_text(row: dict[str, Any]) -> str:
    found = [
        str(text).strip()
        for message in as_rows(row.get("statusMessages"))
        for text in (message.get("messages") or [])
        if str(text).strip()
    ]
    return " ".join(dict.fromkeys(found))[:400]


def magnet_stuck(row: dict[str, Any]) -> bool:
    if _status(row) != "queued" or not _client_text(row) or _import_text(row):
        return False
    try:
        added = datetime.fromisoformat(str(row.get("added") or "").replace("Z", "+00:00"))
    except ValueError:
        return False
    return datetime.now(timezone.utc) - (added if added.tzinfo else added.replace(tzinfo=timezone.utc)) > MAGNET_WAIT


def problem_text(row: dict[str, Any]) -> str:
    own = _client_text(row) if _status(row) in TROUBLED or magnet_stuck(row) else ""
    return own or _import_text(row)


def transfer_state(row: dict[str, Any]) -> str:
    status, tracked = _status(row), str(row.get("trackedDownloadState") or "").lower()
    if problem_text(row) or status in TROUBLED or tracked in ("failed", "failedpending", "importblocked"):
        return "problem"
    if status == "delay":
        return "delayed"
    if status == "completed" or tracked in ("importing", "importpending", "imported"):
        return "importing"
    return status if status in ("queued", "paused") else "downloading"


def problem_of(row: dict[str, Any]) -> dict[str, str] | None:
    if transfer_state(row) != "problem":
        return None
    text = problem_text(row)
    code, fix = problems.NO_METADATA if magnet_stuck(row) else problems.explain(text, str(row.get("trackedDownloadState") or ""), _status(row))
    return {"code": code, "fix": fix, "text": text}


class ServarrClient(Client):
    features = ("queue", "arrivals", "activity", "upcoming", "missing", "upgrades", "health", "storage")
    include: dict[str, str] = {}
    unknown_items = ""
    missing_sort = ""
    title_sort = ""
    searched_sort = ""
    app_name = ""
    item_param = ""
    history_item = ""
    queue_extra: dict[str, str] = {}
    edit_path = ""
    edit_ids = ""
    item_path = ""
    block_field = ""
    exclusion_path = ""
    exclusion_id = ""

    def find(self, title: Title) -> dict[str, Any] | None:
        raise NotImplementedError

    def search_again(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int]) -> Search | None:
        raise NotImplementedError

    def catalog(self) -> Iterator[Entry]:
        raise NotImplementedError

    def library(self) -> Iterator[tuple[int, int, int, str]]:
        for row in self.catalog():
            yield row[:4]

    def info(self) -> dict[str, Any]:
        data = self.call("GET", f"{API}/system/status")
        if not isinstance(data, dict) or not data.get("version"):
            raise RequestServerError("bad_response")
        if str(data.get("appName") or "").strip().lower() != self.app_name.lower():
            raise RequestServerError("wrong_server", str(data.get("appName") or ""))
        return {"version": str(data["version"])}

    def options(self) -> dict[str, Any]:
        folders = as_rows(self.call("GET", f"{API}/rootfolder"))
        profiles = as_rows(self.call("GET", f"{API}/qualityprofile"))
        tags = as_rows(self.call("GET", f"{API}/tag"))
        return {
            "root_folders": [
                {"path": str(row.get("path") or ""), "free_space": as_int(row.get("freeSpace")), "accessible": row.get("accessible") is not False}
                for row in folders
                if row.get("path")
            ],
            "quality_profiles": [{"id": as_int(row.get("id")), "name": str(row.get("name") or "")} for row in profiles if as_int(row.get("id"))],
            "tags": [{"id": as_int(row.get("id")), "name": str(row.get("label") or "")} for row in tags if as_int(row.get("id"))],
        }

    def matches(self, path: str, field: str, value: int) -> dict[str, Any] | None:
        rows = self.call("GET", f"{API}{path}", params={field: value})
        if not isinstance(rows, list):
            raise RequestServerError("bad_response")
        return next((row for row in as_rows(rows) if as_int(row.get(field)) == value and as_int(row.get("id"))), None)

    def placement(self, choices: Choices) -> tuple[str, int, list[int]]:
        folder = choices.root_folder or str(self.block.get("root_folder") or "").strip()
        profile = choices.quality_profile_id or as_int(self.block.get("quality_profile_id"))
        raw_tags = choices.tags if choices.tags is not None else (self.block.get("tags") or [])
        tags = sorted({as_int(tag) for tag in raw_tags if as_int(tag)})
        if not folder:
            raise RequestServerError("root_folder_required")
        if not profile:
            raise RequestServerError("quality_profile_required")
        if tags:
            known = {as_int(row.get("id")) for row in as_rows(self.call("GET", f"{API}/tag"))}
            if set(tags) - known:
                raise RequestServerError("tag_missing")
        return folder, profile, tags

    def wants_search(self, choices: Choices) -> bool:
        return choices.search if choices.search is not None else self.block.get("search_on_add") is not False

    def command(self, name: str, **fields: Any) -> dict[str, Any]:
        sent = self.call("POST", f"{API}/command", json={"name": name, **fields})
        return sent if isinstance(sent, dict) else {}

    @staticmethod
    def started(sent: Sequence[dict[str, Any]], items: Sequence[int], *, whole: bool = False) -> Search | None:
        numbers = tuple(number for row in sent if (number := as_int(row.get("id"))))
        times = [at for row in sent if (at := moment(row.get("queued")))]
        return Search(numbers, tuple(items), min(times, default=""), whole) if numbers and items else None

    def grabbed(self, since: int) -> list[dict[str, Any]]:
        start = datetime.fromtimestamp(since, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        rows = as_rows(self.call("GET", f"{API}/history/since", params={"date": start, "eventType": GRABBED, **self.include}))
        return [{"id": as_int(row.get(self.history_item)), "item_id": as_int(row.get(self.item_param)), "at": epoch(row.get("date")), "media": self.media(row)} for row in rows]

    @staticmethod
    def on_add(created: Any) -> Search | None:
        number, since = (as_int(created.get("id")), moment(created.get("added"))) if isinstance(created, dict) else (0, "")
        return Search((), (number,), since, True) if number and since else None

    def _is_about(self, command: dict[str, Any], items: Sequence[int]) -> bool:
        body = command.get("body")
        if not isinstance(body, dict):
            return False
        several = body.get(f"{self.item_param}s")
        return any(as_int(value) in items for value in (body.get(self.item_param), *(several if isinstance(several, list) else ())))

    def _search_states(self, commands: Sequence[int], items: Sequence[int], since: str) -> tuple[list[str], bool]:
        rows = as_rows(self.call("GET", f"{API}/command"))
        if commands:
            return [str(row.get("status") or "").lower() for row in rows if as_int(row.get("id")) in commands], False
        about = [(str(row.get("name") or ""), str(row.get("status") or "").lower()) for row in rows if self._is_about(row, items)]
        searches = [state for name, state in about if "search" in name.lower()]
        starting = not searches and (any(state in WORKING for _name, state in about) or time.time() - epoch(since) < STARTS_WITHIN)
        return searches, starting

    def search_result(self, commands: Sequence[int], items: Sequence[int], since: str, *, whole: bool = False) -> dict[str, Any]:
        states, starting = self._search_states(commands, items, since)
        found: dict[int, str] = {}
        if since:
            for row in as_rows(self.call("GET", f"{API}/history/since", params={"date": since, "eventType": GRABBED})):
                number = as_int(row.get(self.item_param if whole else self.history_item))
                if number in items and moment(row.get("date"))[:19] >= since[:19]:
                    found.setdefault(number, file_quality(row))
        return {
            "done": not starting and not any(state in WORKING for state in states),
            "broken": any(state in BROKEN for state in states),
            "found": [{"id": number, "quality": quality} for number, quality in found.items()],
        }

    @staticmethod
    def queue_episode(row: dict[str, Any]) -> dict[str, Any] | None:
        return None

    def existing(self, title: Title) -> dict[str, Any]:
        item = self.find(title)
        if item is None:
            raise RequestServerError("not_on_server")
        return item

    def item(self, item_id: int) -> dict[str, Any] | None:
        try:
            found = self.call("GET", f"{API}{self.item_path}/{item_id}")
        except RequestServerError as exc:
            if exc.code == "not_found":
                return None
            raise
        if not isinstance(found, dict) or as_int(found.get("id")) != item_id:
            raise RequestServerError("bad_response")
        return found

    @staticmethod
    def size_of(item: dict[str, Any]) -> int:
        stats = item.get("statistics")
        return as_int(item.get("sizeOnDisk") or (stats.get("sizeOnDisk") if isinstance(stats, dict) else 0))

    def excluded(self) -> set[int]:
        return {number for row in self.rows(f"{API}{self.exclusion_path}") if (number := as_int(row.get(self.exclusion_id))) > 0}

    def remove_item(self, item_id: int, *, files: bool, block: bool) -> None:
        params = {"deleteFiles": "true" if files else "false", self.block_field: "true" if block else "false"}
        self.call("DELETE", f"{API}{self.item_path}/{item_id}", params=params, timeout=DELETE_TIMEOUT)

    def delete_files(self, item: dict[str, Any], seasons: Sequence[int] = (), episodes: Sequence[int] = ()) -> Wiped:
        raise NotImplementedError

    def edit(self, ids: Sequence[int], **fields: Any) -> None:
        self.call("PUT", f"{API}{self.edit_path}", json={self.edit_ids: list(ids), **fields})

    def set_quality(self, title: Title, profile: int) -> Result:
        try:
            item_id = as_int(self.existing(title).get("id"))
            return self.set_profile([item_id], profile)
        except RequestServerError as exc:
            return failure(exc)

    def set_profile(self, ids: Sequence[int], profile: int) -> Result:
        try:
            if profile not in {as_int(row.get("id")) for row in as_rows(self.call("GET", f"{API}/qualityprofile"))}:
                return Result(FAILED, reason="quality_profile_missing")
            self.edit(ids, qualityProfileId=profile)
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, item_id=ids[0])

    def tag_id(self, name: str, *, create: bool) -> int:
        known = next((as_int(row.get("id")) for row in as_rows(self.call("GET", f"{API}/tag")) if str(row.get("label") or "").lower() == name.lower()), 0)
        if known or not create:
            return known
        made = self.call("POST", f"{API}/tag", json={"label": name})
        return as_int(made.get("id")) if isinstance(made, dict) else 0

    @staticmethod
    def about(item: Mapping[str, Any], title: Title) -> Title:
        return replace(title, title=str(item.get("title") or "") or title.title, year=as_int(item.get("year")) or title.year)

    def cancel(self, title: Title, queue_id: int, *, again: bool) -> Result:
        asked: list[Asked] = []
        try:
            item = self.existing(title)
            item_id = as_int(item.get("id"))
            row = next((row for row in self.downloads(item_id) if row["id"] == queue_id), None)
            if row is None:
                return Result(FAILED, reason="download_gone", item_id=item_id)
            asked.append((self.about(item, title), row["parts"]))
            params = {"removeFromClient": "true", "blocklist": "true" if again else "false", "skipRedownload": "true"}
            self.call("DELETE", f"{API}/queue/{queue_id}", params=params)
        except RequestServerError as exc:
            return replace(failure(exc), asked=asked)
        return replace(self.removed(item_id, row["episodes"], row["seasons"], again=again), asked=asked)

    def removed(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int], *, again: bool) -> Result:
        try:
            search = self.search_again(item_id, episodes, seasons) if again else None
        except RequestServerError as exc:
            return Result(FAILED, reason=NOT_SEARCHED, message=exc.message, item_id=item_id)
        return Result(UPDATED, item_id=item_id, searching=again, search=search)

    def _releases(self, **params: Any) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for row in as_rows(self.call("GET", f"{API}/release", params=params, timeout=RELEASE_TIMEOUT)):
            if not row.get("guid") or not as_int(row.get("indexerId")):
                continue
            out.append({
                "guid": str(row["guid"]),
                "indexer_id": as_int(row.get("indexerId")),
                "indexer": str(row.get("indexer") or ""),
                "title": str(row.get("title") or ""),
                "quality": file_quality(row),
                "size": as_int(row.get("size")),
                "age_days": as_int(row.get("age")),
                "seeders": as_int(row.get("seeders")) if row.get("protocol") == "torrent" else None,
                "rejected": bool(row.get("rejected")),
                "reasons": [str(text) for text in row.get("rejections") or []][:5] if isinstance(row.get("rejections"), list) else [],
            })
        return sorted(out, key=lambda row: row["rejected"])[:MAX_RELEASES]

    def grab(self, title: Title, guid: str, indexer_id: int, parts: Sequence[tuple[int, int]] = ()) -> Result:
        asked: list[Asked] = []
        try:
            asked.append((self.about(self.existing(title), title), list(parts)))
            self.call("POST", f"{API}/release", json={"guid": guid, "indexerId": indexer_id})
        except RequestServerError as exc:
            return replace(Result(FAILED, reason="release_gone", message=exc.message) if exc.code == "not_found" else failure(exc), asked=asked)
        return Result(UPDATED, asked=asked)

    def downloads(self, item_id: int) -> list[dict[str, Any]]:
        rows = as_rows(self.call("GET", f"{API}/queue/details", params={self.item_param: item_id, **self.queue_extra}))
        out: list[dict[str, Any]] = []
        seen: dict[str, dict[str, Any]] = {}
        for row in rows:
            download_id = str(row.get("downloadId") or "")
            episode, season, part = as_int(row.get("episodeId")), row.get("seasonNumber"), self.queue_episode(row)
            if download_id and download_id in seen:
                first = seen[download_id]
                if episode and episode not in first["episodes"]:
                    first["episodes"].append(episode)
                    first["parts"].extend([(part["season"], part["number"])] if part else [])
                if season is not None and as_int(season) not in first["seasons"]:
                    first["seasons"].append(as_int(season))
                continue
            size, left = as_float(row.get("size")), as_float(row.get("sizeleft"))
            entry = {
                "id": as_int(row.get("id")),
                "episodes": [episode] if episode else [],
                "seasons": [as_int(season)] if season is not None else [],
                "episode": part,
                "parts": [(part["season"], part["number"])] if part else [],
                "name": str(row.get("title") or ""),
                "percent": max(0, min(100, round((size - left) * 100 / size))) if size > 0 else 0,
                "time_left": str(row.get("timeleft") or ""),
                "state": str(row.get("trackedDownloadState") or row.get("status") or ""),
                "problem": problem_of(row),
                "client": str(row.get("downloadClient") or ""),
                "download_id": download_id,
            }
            seen[download_id] = entry
            out.append(entry)
        return out

    def media(self, row: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def upcoming(self, start: date, end: date) -> list[dict[str, Any]]:
        raise NotImplementedError

    def search_ids(self, ids: Sequence[int]) -> Search | None:
        raise NotImplementedError

    def page(self, path: str, number: int, size: int, **params: Any) -> tuple[list[dict[str, Any]], int]:
        data = self.call("GET", f"{API}{path}", params={"page": number, "pageSize": size, **self.include, **params}, timeout=30.0)
        if not isinstance(data, dict) or not isinstance(data.get("records"), list):
            raise RequestServerError("bad_response")
        return as_rows(data["records"]), as_int(data.get("totalRecords"))

    def _queue_groups(self) -> tuple[list[list[dict[str, Any]]], int]:
        rows, total = self.page("/queue", 1, MAX_QUEUE, sortKey="timeleft", sortDirection="ascending", **{self.unknown_items: "true"})
        groups: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            groups.setdefault(str(row.get("downloadId") or f"#{as_int(row.get('id'))}"), []).append(row)
        return list(groups.values()), max(0, total - len(rows))

    def queue(self) -> dict[str, Any]:
        groups, more = self._queue_groups()
        return {"transfers": [self._transfer(group) for group in groups], "more": more}

    def _transfer(self, group: list[dict[str, Any]]) -> dict[str, Any]:
        row = group[0]
        size, left = as_float(row.get("size")), as_float(row.get("sizeleft"))
        state, wait = transfer_state(row), seconds(row.get("timeleft"))
        parts = [self.media(entry) for entry in group]
        return {
            "id": as_int(row.get("id")),
            "key": str(row.get("downloadId") or as_int(row.get("id"))),
            "media": parts[0],
            "items": [item for part in parts if (item := part.get("episode_id") or part["item_id"])],
            "episodes": [
                {"season": part["season"], "episode": part["episode"], "title": part["episode_title"], "date": part["date"]}
                for part in parts if part.get("episode")
            ],
            "name": str(row.get("title") or ""),
            "quality": file_quality(row),
            "size": int(size),
            "left": int(left),
            "percent": max(0, min(100, round((size - left) * 100 / size))) if size > 0 else 0,
            "seconds": wait if state == "downloading" else 0,
            "speed": int(left / wait) if state == "downloading" and wait and left > 0 else 0,
            "state": state,
            "problem": problem_of(row),
            "client": str(row.get("downloadClient") or ""),
            "indexer": str(row.get("indexer") or ""),
            "protocol": str(row.get("protocol") or ""),
            "added": moment(row.get("added")),
        }

    def settle(self, queue_id: int, *, again: bool, block: bool) -> Result:
        asked: list[Asked] = []
        try:
            groups, _more = self._queue_groups()
            group = next((group for group in groups if any(as_int(row.get("id")) == queue_id for row in group)), None)
            if group is None:
                return Result(FAILED, reason="download_gone")
            parts = [self.media(row) for row in group]
            about = Title(parts[0]["type"], title=parts[0]["title"] or str(group[0].get("title") or ""), year=parts[0]["year"], tmdb=parts[0]["tmdb"], tvdb=parts[0]["tvdb"])
            asked.append((about, sorted({(part["season"], part["episode"]) for part in parts if part.get("episode")})))
            params = {"removeFromClient": "true", "blocklist": "true" if block else "false", "skipRedownload": "true"}
            self.call("DELETE", f"{API}/queue/{queue_id}", params=params)
        except RequestServerError as exc:
            return replace(failure(exc), asked=asked)
        item_id, known = parts[0]["item_id"], [part for part in parts if part.get("episode_id")]
        return replace(self.removed(item_id, sorted({part["episode_id"] for part in known}), sorted({part["season"] for part in known}), again=bool(again and item_id)), asked=asked)

    def grab_now(self, queue_id: int) -> Result:
        try:
            self.call("POST", f"{API}/queue/grab/{queue_id}")
        except RequestServerError as exc:
            return Result(FAILED, reason="download_gone", message=exc.message) if exc.code == "not_found" else failure(exc)
        return Result(UPDATED)

    def find_items(self, ids: Sequence[int]) -> Result:
        try:
            search = self.search_ids(ids)
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, searching=True, search=search, looked=True)

    def search_titles(self, ids: Sequence[int]) -> Result:
        return self.find_items(ids)

    def arrivals(self, limit: int) -> list[dict[str, Any]]:
        rows, _total = self.page("/history", 1, limit, sortKey="date", sortDirection="descending", eventType=IMPORTED)
        return [entry for row in rows if (entry := self._event(row)) is not None and entry["media"]["title"]]

    def activity(self, number: int, size: int) -> dict[str, Any]:
        rows, total = self.page("/history", number, size, sortKey="date", sortDirection="descending")
        return {"total": total, "read": len(rows), "events": [entry for row in rows if (entry := self._event(row)) is not None]}

    def _event(self, row: dict[str, Any]) -> dict[str, Any] | None:
        event = EVENTS.get(str(row.get("eventType") or ""))
        if event is None:
            return None
        raw = row.get("data")
        data: dict[str, Any] = raw if isinstance(raw, dict) else {}
        return {
            "id": as_int(row.get("id")),
            "at": moment(row.get("date")),
            "event": event,
            "media": self.media(row),
            "name": str(row.get("sourceTitle") or ""),
            "quality": file_quality(row),
            "reason": str(data.get("message") or data.get("reason") or "")[:400],
            "indexer": str(data.get("indexer") or ""),
        }

    def missing(self, number: int, size: int, *, upgrades: bool = False, order: str = "newest") -> dict[str, Any]:
        path = "/wanted/cutoff" if upgrades else "/wanted/missing"
        key, direction = {
            "oldest": (self.missing_sort, "ascending"), "title": (self.title_sort, "ascending"), "waiting": (self.searched_sort, "ascending"),
        }.get(order, (self.missing_sort, "descending"))
        rows, total = self.page(path, number, size, sortKey=key, sortDirection=direction, monitored="true")
        return {"total": total, "read": len(rows), "items": [{"id": as_int(row.get("id")), "released": row.get("isAvailable") is not False, "media": self.media(row)} for row in rows if as_int(row.get("id"))]}

    def health(self) -> list[dict[str, Any]]:
        return [
            {
                "level": "error" if str(row.get("type") or "").lower() == "error" else "warning",
                "text": str(row.get("message") or "")[:400],
                "help": str(row.get("wikiUrl")) if str(row.get("wikiUrl") or "").startswith(WIKI) else "",
            }
            for row in as_rows(self.call("GET", f"{API}/health"))
            if str(row.get("type") or "").lower() in ("warning", "error") and row.get("message")
        ]

    def storage(self) -> list[dict[str, Any]]:
        folders = [row for row in as_rows(self.call("GET", f"{API}/rootfolder")) if row.get("path")]
        disks = [row for row in as_rows(self.call("GET", f"{API}/diskspace")) if row.get("path")]
        out: dict[str, dict[str, Any]] = {}
        for folder in folders:
            path = str(folder["path"])
            holders = [disk for disk in disks if self._inside(path, str(disk["path"]))]
            disk = max(holders, key=lambda row: len(str(row["path"])), default=None)
            name = str(disk["path"]) if disk else path
            entry = out.setdefault(name, {"path": name, "folders": [], "free": as_int((disk or folder).get("freeSpace")), "total": as_int((disk or {}).get("totalSpace")), "reachable": True})
            entry["folders"].append(path)
            entry["reachable"] = entry["reachable"] and folder.get("accessible") is not False
        return list(out.values())

    @staticmethod
    def _inside(path: str, disk: str) -> bool:
        whole, root = path.replace("\\", "/").rstrip("/") + "/", disk.replace("\\", "/").rstrip("/") + "/"
        return whole.lower().startswith(root.lower()) if ":" in root else whole.startswith(root)


def rejected_placement(exc: RequestServerError) -> RequestServerError:
    fields = {detail.lower() for detail in exc.details}
    if "rootfolderpath" in fields:
        return RequestServerError("root_folder_missing", exc.message, exc.status)
    if "qualityprofileid" in fields:
        return RequestServerError("quality_profile_missing", exc.message, exc.status)
    return exc
