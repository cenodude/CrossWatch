# services/request_servers/servarr.py
# CrossWatch - Shared Radarr and Sonarr client
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from services.request_servers.base import (
    FAILED,
    UPDATED,
    Choices,
    Client,
    RequestServerError,
    Result,
    Title,
    as_float,
    as_int,
    as_rows,
    failure,
)

API = "/api/v3"
RELEASE_TIMEOUT = 120.0
MAX_RELEASES = 200


def file_quality(row: Any) -> str:
    quality = row.get("quality") if isinstance(row, dict) else None
    inner = quality.get("quality") if isinstance(quality, dict) else None
    return str(inner.get("name") or "") if isinstance(inner, dict) else ""


def day(value: Any) -> str:
    text = str(value or "")[:10]
    return "" if text.startswith("0001") else text


class ServarrClient(Client):
    app_name = ""
    item_param = ""
    queue_extra: dict[str, str] = {}
    edit_path = ""
    edit_ids = ""

    def find(self, title: Title) -> dict[str, Any] | None:
        raise NotImplementedError

    def search_again(self, item_id: int, episodes: Sequence[int], seasons: Sequence[int]) -> None:
        raise NotImplementedError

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

    def command(self, name: str, **fields: Any) -> None:
        self.call("POST", f"{API}/command", json={"name": name, **fields})

    @staticmethod
    def queue_episode(row: dict[str, Any]) -> dict[str, Any] | None:
        return None

    def existing(self, title: Title) -> dict[str, Any]:
        item = self.find(title)
        if item is None:
            raise RequestServerError("not_on_server")
        return item

    def edit(self, ids: Sequence[int], **fields: Any) -> None:
        self.call("PUT", f"{API}{self.edit_path}", json={self.edit_ids: list(ids), **fields})

    def set_quality(self, title: Title, profile: int) -> Result:
        try:
            item_id = as_int(self.existing(title).get("id"))
            if profile not in {as_int(row.get("id")) for row in as_rows(self.call("GET", f"{API}/qualityprofile"))}:
                return Result(FAILED, reason="quality_profile_missing")
            self.edit([item_id], qualityProfileId=profile)
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, item_id=item_id)

    def cancel(self, title: Title, queue_id: int, *, again: bool) -> Result:
        try:
            item_id = as_int(self.existing(title).get("id"))
            row = next((row for row in self.downloads(item_id) if row["id"] == queue_id), None)
            if row is None:
                return Result(FAILED, reason="download_gone", item_id=item_id)
            params = {"removeFromClient": "true", "blocklist": "true" if again else "false", "skipRedownload": "true"}
            self.call("DELETE", f"{API}/queue/{queue_id}", params=params)
            if again:
                self.search_again(item_id, row["episodes"], row["seasons"])
        except RequestServerError as exc:
            return failure(exc)
        return Result(UPDATED, item_id=item_id, searching=again)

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

    def grab(self, guid: str, indexer_id: int) -> Result:
        try:
            self.call("POST", f"{API}/release", json={"guid": guid, "indexerId": indexer_id})
        except RequestServerError as exc:
            return Result(FAILED, reason="release_gone", message=exc.message) if exc.code == "not_found" else failure(exc)
        return Result(UPDATED)

    def downloads(self, item_id: int) -> list[dict[str, Any]]:
        rows = as_rows(self.call("GET", f"{API}/queue/details", params={self.item_param: item_id, **self.queue_extra}))
        out: list[dict[str, Any]] = []
        seen: dict[str, dict[str, Any]] = {}
        for row in rows:
            download_id = str(row.get("downloadId") or "")
            episode, season = as_int(row.get("episodeId")), row.get("seasonNumber")
            if download_id and download_id in seen:
                first = seen[download_id]
                if episode and episode not in first["episodes"]:
                    first["episodes"].append(episode)
                if season is not None and as_int(season) not in first["seasons"]:
                    first["seasons"].append(as_int(season))
                continue
            size, left = as_float(row.get("size")), as_float(row.get("sizeleft"))
            problems = [
                str(text).strip()
                for message in as_rows(row.get("statusMessages"))
                for text in (message.get("messages") or [])
                if str(text).strip()
            ]
            entry = {
                "id": as_int(row.get("id")),
                "episodes": [episode] if episode else [],
                "seasons": [as_int(season)] if season is not None else [],
                "episode": self.queue_episode(row),
                "name": str(row.get("title") or ""),
                "percent": max(0, min(100, round((size - left) * 100 / size))) if size > 0 else 0,
                "time_left": str(row.get("timeleft") or ""),
                "state": str(row.get("trackedDownloadState") or row.get("status") or ""),
                "problem": str(row.get("errorMessage") or "").strip() or " ".join(problems)[:400],
                "client": str(row.get("downloadClient") or ""),
                "download_id": download_id,
            }
            seen[download_id] = entry
            out.append(entry)
        return out


def rejected_placement(exc: RequestServerError) -> RequestServerError:
    fields = {detail.lower() for detail in exc.details}
    if "rootfolderpath" in fields:
        return RequestServerError("root_folder_missing", exc.message, exc.status)
    if "qualityprofileid" in fields:
        return RequestServerError("quality_profile_missing", exc.message, exc.status)
    return exc
