# providers/sync/myanimelist/_status.py
# CrossWatch - MyAnimeList native title status reads and partial writes.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.run_control import SyncCancelled
from cw_platform.status_mapping import Observation, ReadState, Status
from providers.sync._status_mapping import ANIME_CAPS, NativeStatusAdapter, Record, StatusWriteNotSent, complete_fields, observation


PRESERVED_FIELDS = {"is_rewatching": (bool,), "tags": (list,), "comments": (str,),
                    **{field: (int,) for field in ("score", "num_episodes_watched", "num_times_rewatched", "priority", "rewatch_value")}}


def complete(entry):
    return (complete_fields(entry, PRESERVED_FIELDS) and entry["num_episodes_watched"] >= 0 and entry["num_times_rewatched"] >= 0
            and 0 <= entry["score"] <= 10 and 0 <= entry["priority"] <= 2 and 0 <= entry["rewatch_value"] <= 5
            and all(isinstance(tag, str) for tag in entry["tags"])
            and all(field not in entry or isinstance(entry[field], str) for field in ("start_date", "finish_date")))


def rejected(exc):
    from providers.auth._auth_MYANIMELIST import MyAnimeListAuthError
    code = getattr(exc, "status_code", 0)
    return isinstance(exc, MyAnimeListAuthError) or 300 <= code < 500 and code != 408


class StatusAdapter(NativeStatusAdapter):
    capabilities = ANIME_CAPS
    effects = {"completed": "Completed is unavailable because history reads expand watched totals."}
    statuses = {s.value: s for s in Status} | {"plan_to_watch": Status.PLANNED}

    def client(self):
        from providers.sync._mod_MYANIMELIST import MyAnimeListClient, current_instance
        return MyAnimeListClient(self.cfg, current_instance(self.cfg))

    def observe(self, entry):
        if not complete(entry):
            return Observation(ReadState.UNKNOWN)
        native = str(entry.get("status") or "")
        protected = {k: v for k, v in entry.items() if k not in {"status", "updated_at"}}
        return observation(native, self.statuses, protected, watchlisted=native == "plan_to_watch", rewatching=entry["is_rewatching"])

    def read(self):
        from ._common import media_item
        from types import SimpleNamespace
        client = self.client()
        client._shared = None
        rows = {}
        for entry, media in client.entries():
            item = media_item(SimpleNamespace(raw_cfg=self.cfg), media)
            ident = str(media["id"])
            rows[ident] = Record(ident, "movies" if item["type"] == "movie" else "shows", item, self.observe(entry), {"entry": entry, "native_ids": {"mal": ident}})
        return rows

    def write(self, record, desired):
        try:
            self.send(record, desired)
        except SyncCancelled as exc:
            raise StatusWriteNotSent("myanimelist_status_stopped") from exc

    def send(self, record, desired):
        client = self.client()
        try:
            entry = client.media(record.native_id).get("my_list_status")
        except (RuntimeError, ValueError, OSError) as exc:
            raise StatusWriteNotSent("myanimelist_status_not_sent") from exc
        if self.observe(entry) != record.observation:
            raise StatusWriteNotSent("myanimelist_status_changed")
        try:
            client.save(record.native_id, entry, {"status": desired.value})
        except RuntimeError as exc:
            if rejected(exc):
                raise StatusWriteNotSent("myanimelist_status_rejected") from exc
            raise
