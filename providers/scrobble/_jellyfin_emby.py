# providers/scrobble/_jellyfin_emby.py
# CrossWatch - Jellyfin and Emby Scrobble Delivery
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from datetime import datetime, timezone
from importlib import import_module
from typing import Any
from urllib.parse import quote

from cw_platform.played_writes import note_write
from providers.scrobble._media_server import DeliveryError, MediaServerSink, PUBLIC_IDS, combine_results, identical_copies, ids_match
from providers.scrobble.scrobble import _log
from providers.sync.jellyfin import _routes as jf_routes
from providers.sync.jellyfin import _id_lookup as jf_id_lookup
from providers.sync.jellyfin._common import _ids_from_provider_ids, _merged_guid_priority, all_ext_pairs, drop_history_gate
from providers.sync.emby import _libraries as emby_libraries
from providers.sync.jellyfin._libraries import LibraryLookupError, adapter_library_of

_FIELDS = "ProviderIds,ParentId"


def _epoch(value: Any) -> int | None:
    try:
        return int(datetime.strptime(str(value or "")[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
    except ValueError:
        return None


def _ids(row: dict) -> dict[str, str]:
    return {key: str(value) for key, value in _ids_from_provider_ids(row.get("ProviderIds")).items()
            if key in PUBLIC_IDS and value}


class JellyfinEmbySink(MediaServerSink):
    def _new_adapter(self, cfg: dict[str, Any]) -> Any:
        module = import_module(f"providers.sync._mod_{self.name.upper()}")
        cfg = {**cfg, "auth": {k: v for k, v in (cfg.get("auth") or {}).items() if k != self.name}}
        adapter = getattr(module, f"{self.name.upper()}Module")(cfg)
        if self.name == "jellyfin":
            adapter.config = {"_cw_pair_scope": f"scrobble-sink-{self._instance_id}"}
        return adapter

    def _path(self, adapter: Any, item_id: str = "", operation: str = "items") -> tuple[str, dict]:
        uid = str(adapter.cfg.user_id)
        iid = quote(str(item_id), safe="")
        if self.name == "jellyfin":
            path = {"items": jf_routes.items, "played": jf_routes.played, "data": jf_routes.user_data}[operation](iid or None)
            return path, jf_routes.user_params(uid)
        suffix = {"items": f"/Items{('/' + iid) if iid else ''}", "played": f"/PlayedItems/{iid}", "data": f"/Items/{iid}/UserData"}[operation]
        return f"/Users/{quote(uid, safe='')}{suffix}", {}

    def _body(self, response: Any, *, read: bool = True) -> Any:
        status = int(getattr(response, "status_code", 0) or 0)
        if status not in (200, 204):
            raise DeliveryError(f"{self.name}_http_{status}")
        return response.json() if read and status != 204 else None

    def _fields(self) -> str:
        return _FIELDS + ",Path"

    def _fetch(self, adapter: Any, iid: str) -> dict:
        path, params = self._path(adapter, iid)
        row = self._body(adapter.client.get(path, params={**params, "Fields": self._fields(), "EnableUserData": True}))
        if not isinstance(row, dict) or str(row.get("Id") or "") != str(iid):
            raise DeliveryError("invalid_destination_item")
        return row

    def _query(self, adapter: Any, params: dict, *, catalog: bool = False) -> list[dict]:
        path, user = self._path(adapter)
        out = []
        seen: set[str] = set()
        limit = 500 if catalog else 100
        for start in range(0, 100_000 if catalog else 100, limit):
            body = self._body(adapter.client.get(path, params={**user, "Recursive": True,
                "CollapseBoxSetItems": False, "Fields": self._fields(),
                "EnableUserData": not catalog, "EnableImages": False,
                **params, "StartIndex": start, "Limit": limit, "EnableTotalRecordCount": True}))
            if not isinstance(body, dict) or not isinstance(body.get("Items"), list):
                raise DeliveryError("invalid_destination_catalog")
            rows = body["Items"]
            total = int(body.get("TotalRecordCount") or 0)
            if not catalog and (total > limit or (not total and len(rows) >= limit)):
                return []
            page_ids = {str(row["Id"]) for row in rows if isinstance(row, dict) and row.get("Id")}
            if rows and not page_ids - seen:
                raise DeliveryError("destination_catalog_pagination_failed")
            seen.update(page_ids)
            out.extend(row for row in rows if isinstance(row, dict) and row.get("Id"))
            if not rows or (total and start + len(rows) >= total) or (not total and len(rows) < limit):
                return out
        if catalog:
            raise DeliveryError("destination_catalog_limit")
        return out

    def _in_scope(self, adapter: Any, row: dict, allowed: set[str]) -> bool:
        if not allowed:
            return True
        libraries = {str(row[k]) for k in ("LibraryId", "CollectionFolderId") if row.get(k)}
        libraries.update(str(x) for x in row.get("AncestorIds") or [])
        if libraries:
            return bool(libraries & allowed)
        if self.name == "jellyfin":
            try:
                return adapter_library_of(adapter, row) in allowed
            except LibraryLookupError as exc:
                raise DeliveryError("invalid_destination_ancestors") from exc
        try:
            return emby_libraries.adapter_library_of(adapter, row) in allowed
        except emby_libraries.LibraryLookupError as exc:
            raise DeliveryError("invalid_destination_ancestors") from exc

    def _matches(self, adapter: Any, row: dict, item: dict, allowed: set[str]) -> bool:
        if str(row.get("Type") or "").lower() != item["type"] or not self._in_scope(adapter, row, allowed):
            return False
        own, wanted = _ids(row), item.get("ids") or {}
        if ids_match(wanted, own, movie=item["type"] == "movie"):
            return True
        show_ids = item.get("show_ids") or {}
        if (item["type"] != "episode" or not show_ids or item.get("season") is None or item.get("episode") is None
                or row.get("ParentIndexNumber") != item["season"] or row.get("IndexNumber") != item["episode"] or not row.get("SeriesId")):
            return False
        show = self._fetch(adapter, str(row["SeriesId"]))
        return show.get("Type") == "Series" and ids_match(show_ids, _ids(show))

    def _id_list_rows(self, adapter: Any, item: dict) -> list[dict]:
        catalogue = jf_id_lookup._catalogue(adapter, "scrobble_sink")
        if catalogue is None:
            raise DeliveryError("destination_id_list_unavailable")
        episode = item["type"] == "episode"
        ids, kind = (item.get("show_ids") or {}, "Series") if episode else (item.get("ids") or {}, "Movie")
        wanted = {str(row["Id"]) for pair in all_ext_pairs(ids, _merged_guid_priority(adapter))
                  for row in catalogue["index"].get(pair, []) if row.get("Type") == kind}
        if not wanted:
            return []
        return self._query(adapter, {"Ids": ",".join(sorted(wanted)), "IncludeItemTypes": kind})

    def _resolve(self, adapter: Any, item: dict, allowed: set[str], all_copies: bool) -> list[dict]:
        candidates: dict[str, dict] = {}
        groups = [(item.get("ids") or {}, "Episode" if item["type"] == "episode" else "Movie")]
        if item["type"] == "episode":
            groups.append((item.get("show_ids") or {}, "Series"))
        if self.name == "emby":
            for ids, kind in groups:
                for key, value in ids.items():
                    for row in self._query(adapter, {"IncludeItemTypes": kind, "AnyProviderIdEquals": f"{key}.{value}"}):
                        candidates[str(row["Id"])] = row
        title = item.get("series_title") or item.get("title")
        if not candidates and title:
            for row in self._query(adapter, {"IncludeItemTypes": "Series" if item["type"] == "episode" else "Movie", "SearchTerm": title}):
                candidates[str(row["Id"])] = row

        tried: set[str] = set()

        def matches(rows: list[dict]) -> dict[str, dict]:
            result = {}
            for row in rows:
                if str(row["Id"]) in tried:
                    continue
                tried.add(str(row["Id"]))
                if row.get("Type") == "Series":
                    if not ids_match(item.get("show_ids") or {}, _ids(row)) or item.get("season") is None or item.get("episode") is None:
                        continue
                    episodes = self._query(adapter, {"ParentId": str(row["Id"]), "IncludeItemTypes": "Episode",
                                                    "ParentIndexNumber": item["season"], "IndexNumber": item["episode"]})
                    hits = {str(e["Id"]): e for e in episodes if self._matches(adapter, e, item, allowed)}
                    if not hits and self.name == "jellyfin" and item.get("ids"):
                        series_episodes = self._query(adapter, {"ParentId": str(row["Id"]), "IncludeItemTypes": "Episode"}, catalog=True)
                        hits = {str(e["Id"]): e for e in series_episodes
                                if ids_match(item["ids"], _ids(e)) and self._matches(adapter, e, item, allowed)}
                    result.update(hits)
                elif self._matches(adapter, row, item, allowed):
                    result[str(row["Id"])] = row
            return result

        found = matches(list(candidates.values()))
        if not found and self.name == "jellyfin":
            found = matches(self._id_list_rows(adapter, item))
        if not found:
            raise DeliveryError(f"unmatched_in_{self.name}")
        if len(found) > 1 and not (all_copies and identical_copies(item.get("ids") or {}, [_ids(r) for r in found.values()],
                                                                movie=item["type"] == "movie")):
            raise DeliveryError("ambiguous_ids")
        rows = [self._fetch(adapter, iid) for iid in found]
        if not all(self._matches(adapter, row, item, allowed) for row in rows):
            raise DeliveryError(f"unmatched_in_{self.name}")
        return rows

    def _deliver(self, adapter: Any, item: dict[str, Any], complete: bool, progress: float, destination: dict[str, Any], played_at: int) -> dict[str, Any]:
        helpers = import_module(f"providers.sync.{self.name}._common")
        scope = getattr(helpers, "jf_selected_library_ids" if self.name == "jellyfin" else "emby_selected_library_ids")
        allowed = set(destination["libraries"]) or scope(adapter.cfg, "history" if complete else "progress")
        all_copies = destination["all_copies"]
        rows = self._cached_targets(item, [sorted(allowed), all_copies], fetch=lambda iid: self._fetch(adapter, iid),
                                    matches=lambda r: self._matches(adapter, r, item, allowed),
                                    resolve=lambda: self._resolve(adapter, item, allowed, all_copies), key_of=lambda r: r["Id"])
        sessions = self._body(adapter.client.get("/Sessions"))
        if not isinstance(sessions, list):
            raise DeliveryError("invalid_destination_sessions")
        playing = {str((s.get("NowPlayingItem") or {}).get("Id") or "") for s in sessions
                   if isinstance(s, dict) and str(s.get("UserId") or "") == str(adapter.cfg.user_id)}
        if any(str(row["Id"]) in playing for row in rows):
            return {"ok": False, "retryable": True, "error": "active_destination_session"}
        return combine_results([self._deliver_row(adapter, row, complete, progress, played_at) for row in rows])

    def _deliver_row(self, adapter: Any, row: dict, complete: bool, progress: float, played_at: int) -> dict[str, Any]:
        data = row.get("UserData")
        if not isinstance(data, dict):
            raise DeliveryError("missing_destination_user_data")
        watched = bool(data.get("Played") or data.get("IsPlayed"))
        moment = datetime.fromtimestamp(played_at, timezone.utc)
        marked = False
        if complete and not watched:
            path, params = self._path(adapter, row["Id"], "played")
            date_played = moment.strftime("%Y%m%d%H%M%S") if self.name == "emby" else moment.strftime("%Y-%m-%dT%H:%M:%SZ")
            note_write(self.name, adapter.cfg.user_id, row["Id"])
            if self.name == "jellyfin":
                drop_history_gate(adapter.cfg.user_id)
            self._body(adapter.client.post(path, params={**params, "DatePlayed": date_played}), read=False)
            data = self._fetch(adapter, row["Id"]).get("UserData") or {}
            marked = True
            _log(f"{self.name} marked watched id={row['Id']} date={date_played}", "DEBUG")
        elif not complete and watched:
            return {"ok": True, "skipped": True, "reason": "destination_already_watched"}
        if complete:
            ticks = 0
        else:
            duration = int(row.get("RunTimeTicks") or 0)
            if duration <= 0:
                raise DeliveryError("missing_destination_duration")
            ticks = round(duration * progress / 100.0)
            if ticks <= 0:
                return {"ok": True, "skipped": True, "reason": "no_progress"}
        ticks_changed = int(data.get("PlaybackPositionTicks") or 0) != ticks
        last_played = _epoch(data.get("LastPlayedDate"))
        date_stale = (marked and last_played != played_at) or (not complete and (last_played is None or last_played < played_at))
        if ticks_changed or date_stale:
            if self.name == "jellyfin" and (ticks_changed or not complete) and not adapter.client.progress_write_supported()[0]:
                raise DeliveryError("jellyfin_progress_write_unsupported")
            payload: dict[str, Any] = {"PlaybackPositionTicks": ticks}
            if date_stale:
                payload["LastPlayedDate"] = moment.strftime("%Y-%m-%dT%H:%M:%S.0000000Z")
            if self.name == "emby":
                payload = {**{k: data[k] for k in ("Played", "PlayCount", "IsFavorite", "LastPlayedDate", "Rating") if k in data}, **payload}
            path, params = self._path(adapter, row["Id"], "data")
            if self.name == "jellyfin":
                drop_history_gate(adapter.cfg.user_id)
            self._body(adapter.client.post(path, params=params, json=payload), read=False)
            _log(f"{self.name} resume written id={row['Id']} ticks={ticks} previous_ticks={int(data.get('PlaybackPositionTicks') or 0)}", "DEBUG")
        else:
            _log(f"{self.name} resume unchanged id={row['Id']} ticks={ticks}", "DEBUG")
        return {"ok": True}
