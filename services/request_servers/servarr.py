# services/request_servers/servarr.py
# CrossWatch - Shared Radarr and Sonarr client
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from typing import Any

from services.request_servers.base import Choices, Client, RequestServerError, as_float, as_int, as_rows

API = "/api/v3"


class ServarrClient(Client):
    app_name = ""
    item_param = ""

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

    def downloads(self, item_id: int) -> list[dict[str, Any]]:
        rows = as_rows(self.call("GET", f"{API}/queue/details", params={self.item_param: item_id}))
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in rows:
            download_id = str(row.get("downloadId") or "")
            if download_id and download_id in seen:
                continue
            seen.add(download_id)
            size, left = as_float(row.get("size")), as_float(row.get("sizeleft"))
            problems = [
                str(text).strip()
                for message in as_rows(row.get("statusMessages"))
                for text in (message.get("messages") or [])
                if str(text).strip()
            ]
            out.append({
                "name": str(row.get("title") or ""),
                "percent": max(0, min(100, round((size - left) * 100 / size))) if size > 0 else 0,
                "time_left": str(row.get("timeleft") or ""),
                "state": str(row.get("trackedDownloadState") or row.get("status") or ""),
                "problem": str(row.get("errorMessage") or "").strip() or " ".join(problems)[:400],
                "client": str(row.get("downloadClient") or ""),
                "download_id": download_id,
            })
        return out


def rejected_placement(exc: RequestServerError) -> RequestServerError:
    fields = {detail.lower() for detail in exc.details}
    if "rootfolderpath" in fields:
        return RequestServerError("root_folder_missing", exc.message, exc.status)
    if "qualityprofileid" in fields:
        return RequestServerError("quality_profile_missing", exc.message, exc.status)
    return exc
