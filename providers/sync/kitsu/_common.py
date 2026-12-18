# providers/sync/kitsu/_common.py
# CrossWatch - Kitsu library and anime mapping helpers
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from contextlib import nullcontext
from typing import Any

from cw_platform.anime_mapping import AnimeMappingService
from cw_platform.anime_mapping.coordinates import translate
from cw_platform.anime_mapping.episodes import resolve_absolute, resolve_axis_coordinate_map
from cw_platform.anime_mapping.overrides import find_episode_overrides, find_source_identity_overrides, find_source_overrides, overrides_for_item
from cw_platform.anime_mapping.storage import normalize_release_tag, query_edges, query_identity_natives, query_native_identity
from cw_platform.id_map import canonical_key, minimal
from providers.sync._mod_common import build_op_result
from providers.sync._log import log


def number(value: Any) -> int:
    try:
        return int(value) if not isinstance(value, bool) else 0
    except (ValueError, TypeError):
        return 0


def release_tag(cfg: Mapping[str, Any]) -> str:
    return normalize_release_tag((cfg.get("anime_mapping") or {}).get("release_tag") or "v3")


def mapping_enabled(cfg: Mapping[str, Any]) -> bool:
    return bool((cfg.get("anime_mapping") or {}).get("enabled"))


def native_target(tag: str, namespace: str, ident: str, episode: int) -> tuple[str, int] | None:
    if namespace == "kitsu":
        return (str(ident), episode) if number(ident) > 0 and episode > 0 else None
    direct = query_native_identity(tag, namespace, ident).get("kitsu")
    if direct:
        return str(direct), episode
    hits = set()
    for row in query_edges(tag, namespace, ident):
        target_provider = str(row.get("target_provider") or "")
        target_id = str(row.get("target_id") or "")
        if target_provider not in ("kitsu", "anilist", "mal", "anidb"):
            continue
        if namespace == "anidb" and str(row.get("source_scope") or "").upper() != "R":
            continue
        mapped = translate(row.get("source_range"), row.get("target_range"), episode)
        if target_provider == "anidb" and str(row.get("target_scope") or "").upper() != "R":
            continue
        kitsu = target_id if target_provider == "kitsu" else query_native_identity(tag, target_provider, target_id).get("kitsu")
        if mapped and kitsu:
            hits.add((str(kitsu), int(mapped)))
    return hits.pop() if len(hits) == 1 else None


def ruled_target(tag: str, rules: Any) -> tuple[str, int] | None:
    for rule in rules:
        hit = native_target(tag, rule.namespace, rule.target_id, rule.absolute)
        if hit:
            return hit
    return None


def resolve_target(cfg: Mapping[str, Any], item: Mapping[str, Any]) -> tuple[str, int] | None:
    kind = item.get("type")
    if kind in ("movie", "show"):
        ids = dict(item.get("ids") or {})
        if mapping_enabled(cfg):
            service = AnimeMappingService(cfg)
            ids = service.enrich_ids(ids, media_type=str(kind)).get("ids") or ids
            if not ids.get("kitsu"):
                ids = service.enrich_ids(ids, media_type=str(kind)).get("ids") or ids
        ident = str(ids.get("kitsu") or "")
        return (ident, 1) if number(ident) > 0 else None
    if kind != "episode" or not mapping_enabled(cfg):
        return None
    tag = release_tag(cfg)
    ids = dict(item.get("show_ids") or {})
    resolved = resolve_absolute(item, release_tag=tag)
    if resolved and resolved.basis == "user_override":
        return ruled_target(tag, overrides_for_item(item, prefer="kitsu") or [resolved])
    season, episode = number(item.get("season")), number(item.get("episode"))
    if season <= 0 or episode <= 0:
        return None
    for provider in ("tvdb", "tmdb"):
        if not ids.get(provider):
            continue
        hits = set()
        for row in query_edges(tag, provider, str(ids[provider]), scope=f"s{season}"):
            if row.get("source_kind") != "show" or row.get("target_provider") != "kitsu":
                continue
            mapped = translate(row.get("source_range"), row.get("target_range"), episode)
            if mapped and number(row.get("target_id")) > 0:
                hits.add((str(row["target_id"]), int(mapped)))
        if len(hits) == 1:
            hit = hits.pop()
            return hit if not ids.get("kitsu") or str(ids["kitsu"]) == hit[0] else None
        if hits:
            return None
    if resolved:
        return native_target(tag, resolved.namespace, resolved.target_id, resolved.absolute)
    if ids.get("kitsu") and season == 1 and not any(ids.get(p) for p in ("tvdb", "tmdb")):
        return native_target(tag, "kitsu", str(ids["kitsu"]), episode)
    return None


def media_item(adapter: Any, media: Mapping[str, Any]) -> dict[str, Any]:
    attr = media.get("attributes") or {}
    kind = "movie" if str(attr.get("subtype") or "").lower() == "movie" else "show"
    item = {"type": kind, "ids": {"kitsu": str(media["id"])}, "title": attr.get("canonicalTitle") or "",
            "year": number(str(attr.get("startDate") or "")[:4])}
    if mapping_enabled(adapter.raw_cfg):
        item = AnimeMappingService(adapter.raw_cfg).enrich_item(item)
        item["ids"].update(find_source_identity_overrides(item["ids"], media_type=kind))
    return item


def keep_entry(adapter: Any, out: dict[str, Any], key: str, item: dict[str, Any]) -> None:
    prev = out.get(key)
    if prev is not None and mapping_enabled(adapter.raw_cfg) and AnimeMappingService(adapter.raw_cfg).outranks(prev, item):
        return
    out[key] = item


def episode_items(cfg: Mapping[str, Any], ident: str, count: int, title: str) -> list[dict[str, Any]]:
    if not mapping_enabled(cfg):
        return []
    tag = release_tag(cfg)
    native_ids = query_identity_natives(tag, "kitsu", ident)
    out = []
    for episode in range(1, count + 1):
        natives = [("kitsu", ident, episode)]
        natives.extend((ns, str(native_id), episode) for ns, native_id in native_ids.items())
        coords = []
        for ns, native_id, absolute in natives:
            coords.extend((hit.provider, hit.ident, hit.season, hit.episode)
                          for hit in find_source_overrides(ns, native_id, absolute))
        if not coords:
            coords = [(p, i, s, e) for (p, i), (s, e) in resolve_axis_coordinate_map(
                {"kitsu": ident, **native_ids}, episode, release_tag=tag).items()]
        for provider, show_id, season, ep in sorted(set(coords)):
            ruled = find_episode_overrides({provider: show_id}, season, ep, prefer="kitsu")
            if ruled:
                hit = ruled_target(tag, ruled)
                if hit != (ident, episode):
                    continue
            out.append({"type": "episode", "ids": {}, "show_ids": {provider: show_id},
                        "season": season, "episode": ep, "title": title, "series_title": title})
    return out


def apply_items(adapter: Any, feature: str, items: Any, writer: Any, flush: Any = None) -> dict[str, Any]:
    confirmed, unresolved = [], []
    resolved = []
    written = []

    def failed(item: Any, exc: Exception) -> None:
        reason = str(exc) if isinstance(exc, ValueError) else f"request_failed:{type(exc).__name__}"
        unresolved.append({**minimal(item), "reason": reason})

    for item in items:
        try:
            target = resolve_target(adapter.raw_cfg, item)
            if target is None:
                raise ValueError("not_anime_or_no_mapping")
            resolved.append((item, *target))
        except Exception as exc:
            failed(item, exc)
    try:
        batch = adapter.client.library_batch(ident for _, ident, _ in resolved) if feature in ("watchlist", "ratings") else nullcontext()
        with batch:
            for item, ident, episode in resolved:
                try:
                    writer(adapter, item, ident, episode)
                    written.append(item)
                except Exception as exc:
                    failed(item, exc)
            flush_failed = flush() if flush is not None else []
        rejected = {id(item) for item, _ in flush_failed}
        for item, exc in flush_failed:
            failed(item, exc)
        for item in written:
            key = canonical_key(item)
            if id(item) not in rejected and key and key not in confirmed:
                confirmed.append(key)
    except Exception as exc:
        for item, _, _ in resolved:
            failed(item, exc)
    log("KITSU", feature, "info", "write_done", applied=len(confirmed), unresolved=len(unresolved))
    return build_op_result(count=len(confirmed), confirmed_keys=confirmed, unresolved=unresolved,
                           unresolved_keys=[canonical_key(item) for item in unresolved])
