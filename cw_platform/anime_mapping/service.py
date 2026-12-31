# /cw_platform/anime_mapping/service.py
# CrossWatch - Anime Mapping Service
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from cw_platform.history_events import split_history_event_key
from cw_platform.id_map import canonical_key, ids_from, merge_ids, minimal

from .coordinates import translate
from .descriptors import descriptor_candidates_for_id, parse_descriptor
from .overrides import EpisodeOverride, find_episode_overrides, find_identity_overrides, load_overrides
from .storage import index_ready, pinned_reader, query_edges, query_identity_natives, query_native_identity

ANIME_NATIVE_PROVIDERS = {"kitsu", "myanimelist", "anilist", "simkl", "crosswatch", "wetrakr"}
DEFAULT_FEATURES = {"watchlist", "ratings"}
OPT_IN_FEATURES = {"history", "progress"}
ANY_PAIR = "*"
OUTPUT_KEYS = ("anilist", "mal", "anidb", "tmdb", "tvdb", "imdb")
SEED_KEYS = frozenset(OUTPUT_KEYS)
IDENTITY_SEED_KEYS = ("simkl", "kitsu")
IDENTITY_SEED_EXCLUDED_TYPES = frozenset({"episode", "season"})
PAIR_FEATURE_OPTIONS_KEY = "_cw_pair_feature_options"
_MEDIA_KIND_KEYS: dict[str, str] = {
    "tmdb_movie": "movie",
    "tvdb_movie": "movie",
    "imdb_movie": "movie",
    "tmdb_show": "show",
    "tvdb_show": "show",
    "imdb_show": "show",
}


def _norm_provider(value: Any) -> str:
    out = str(value or "").strip().lower()
    for sep in ("#", ".", ":"):
        if sep in out:
            out = out.split(sep, 1)[0].strip()
    return out


def mapping_enabled_for_pair(cfg: Mapping[str, Any], *providers: Any) -> bool:
    block = cfg.get("anime_mapping") if isinstance(cfg, Mapping) else {}
    block = block if isinstance(block, Mapping) else {}
    if not bool(block.get("enabled", False)):
        return False
    use_for = block.get("use_for_pairs")
    if isinstance(use_for, (list, tuple, set)):
        allowed = {str(x or "").strip().lower() for x in use_for if str(x or "").strip()}
    else:
        allowed = set(ANIME_NATIVE_PROVIDERS)
    if ANY_PAIR in allowed:
        return True
    names = {_norm_provider(p) for p in providers if _norm_provider(p)}
    return bool(names & {_norm_provider(x) for x in allowed if _norm_provider(x)})


def mapping_enabled_for_feature(cfg: Mapping[str, Any], feature: Any) -> bool:
    block = cfg.get("anime_mapping") if isinstance(cfg, Mapping) else {}
    block = block if isinstance(block, Mapping) else {}
    if not bool(block.get("enabled", False)):
        return False
    raw = block.get("features")
    if isinstance(raw, str):
        enabled = {x.strip().lower() for x in raw.replace(",", " ").split() if x.strip()}
    elif isinstance(raw, (list, tuple, set)):
        enabled = {str(x or "").strip().lower() for x in raw if str(x or "").strip()}
    else:
        enabled = set(DEFAULT_FEATURES)
    return str(feature or "").strip().lower() in enabled


def _pair_feature_options(raw: Mapping[str, Any] | None) -> dict[str, Any]:
    out = dict(raw or {}) if isinstance(raw, Mapping) else {}
    use_map = bool(out.get("use_anime_mapping", False))
    out["use_anime_mapping"] = use_map
    out["anime_only_sync"] = bool(out.get("anime_only_sync", False)) if use_map else False
    return out


def anime_mapping_pair_feature_options(
    cfg: Mapping[str, Any],
    feature_cfg: Mapping[str, Any] | None,
    feature: Any,
    *providers: Any,
    anime_only_default: bool = False,
) -> dict[str, Any]:
    feature_name = str(feature or "").strip().lower()
    pair_enabled = mapping_enabled_for_pair(cfg, *providers)
    base_enabled = mapping_enabled_for_feature(cfg, feature_name) and pair_enabled
    opts = _pair_feature_options(feature_cfg)

    if "use_anime_mapping" not in dict(feature_cfg or {}):
        opts["use_anime_mapping"] = bool(base_enabled) and feature_name not in OPT_IN_FEATURES
    else:
        opts["use_anime_mapping"] = bool(pair_enabled and opts.get("use_anime_mapping"))

    if not opts["use_anime_mapping"]:
        opts["anime_only_sync"] = False
    elif "anime_only_sync" not in dict(feature_cfg or {}):
        opts["anime_only_sync"] = bool(anime_only_default)

    opts["feature"] = feature_name
    return opts


def config_with_pair_feature_options(
    cfg: Mapping[str, Any],
    options: Mapping[str, Any] | None,
) -> dict[str, Any]:
    out = dict(cfg or {})
    out[PAIR_FEATURE_OPTIONS_KEY] = _pair_feature_options(options)
    return out


def runtime_pair_feature_options(cfg: Mapping[str, Any], feature: Any = "watchlist") -> dict[str, Any]:
    raw = cfg.get(PAIR_FEATURE_OPTIONS_KEY) if isinstance(cfg, Mapping) else {}
    opts = _pair_feature_options(raw if isinstance(raw, Mapping) else {})
    if opts.get("feature") and str(opts.get("feature") or "").strip().lower() != str(feature or "").strip().lower():
        return {"use_anime_mapping": False, "anime_only_sync": False, "feature": str(feature or "").strip().lower()}
    opts["feature"] = str(feature or "").strip().lower()
    return opts


ANIME_ONLY_TARGET_KEYS = {"anilist": ("anilist", "mal"), "kitsu": ("kitsu",), "myanimelist": ("mal",)}


ANIME_ONLY_AIRED_KEYS = ("tvdb", "tmdb")


def _clean_id_map(raw: Any) -> dict[str, str]:
    return {
        str(k).strip().lower(): str(v).strip()
        for k, v in dict(raw if isinstance(raw, Mapping) else {}).items()
        if str(v or "").strip()
    }


def _anime_target_id(release_tag: str, namespace: str, ident: str, target: str) -> str:
    if target == "myanimelist" and namespace == "mal":
        return ident
    if namespace == target:
        return ident
    if target == "kitsu" and namespace in ("anilist", "mal", "anidb"):
        return str(query_native_identity(release_tag, namespace, ident).get(target) or "")
    return ""


def _show_has_anime_entry(release_tag: str, show_ids: Mapping[str, str], cache: dict[tuple[str, str], bool], target: str) -> bool:
    if any(show_ids.get(key) for key in ANIME_ONLY_TARGET_KEYS[target]):
        return True
    if target == "kitsu" and any(_anime_target_id(release_tag, key, ident, target) for key, ident in show_ids.items()):
        return True
    for provider in ANIME_ONLY_AIRED_KEYS:
        ident = show_ids.get(provider)
        if not ident:
            continue
        hit = cache.get((provider, ident))
        if hit is None:
            try:
                rows = query_edges(release_tag, provider, ident)
            except Exception:
                rows = []
            hit = any(
                str(row.get("source_kind") or "").strip().lower() == "show"
                and _anime_target_id(release_tag, str(row.get("target_provider") or "").strip().lower(),
                                     str(row.get("target_id") or "").strip(), target)
                for row in rows
            )
            cache[(provider, ident)] = hit
        if hit:
            return True
    return False


def show_is_anime(release_tag: str, show_ids: Mapping[str, Any]) -> bool:
    ids = _clean_id_map(show_ids)
    return any(_show_has_anime_entry(release_tag, ids, {}, target) for target in ANIME_ONLY_TARGET_KEYS)


def _override_reaches_anime_target(release_tag: str, ruled: EpisodeOverride, target: str) -> bool:
    namespace = str(ruled.namespace or "").strip().lower()
    if _anime_target_id(release_tag, namespace, str(ruled.target_id or "").strip(), target):
        return True
    if namespace not in ("mal", "anidb", "anilist"):
        return False
    try:
        rows = query_edges(release_tag, namespace, str(ruled.target_id))
    except Exception:
        return False
    hits: set[tuple[str, int]] = set()
    for row in rows:
        target_id = _anime_target_id(release_tag, str(row.get("target_provider") or "").strip().lower(),
                                    str(row.get("target_id") or "").strip(), target)
        if not target_id:
            continue
        if namespace == "anidb" and str(row.get("source_scope") or "").strip().upper() != "R":
            continue
        mapped = translate(row.get("source_range"), row.get("target_range"), ruled.absolute)
        if mapped and target_id:
            hits.add((target_id, int(mapped)))
    return len(hits) == 1


def _anime_only_keep(svc: "AnimeMappingService", row: Mapping[str, Any], history: bool,
                     cache: dict[tuple[str, str], bool], target: str) -> bool:
    media_type = str(row.get("type") or "").strip().lower()
    mapping_enabled = bool((svc.cfg.get("anime_mapping") or {}).get("enabled", False))
    if target in {"kitsu", "myanimelist"} and media_type not in ({"movie", "episode"} if history else {"movie", "show"}):
        return False
    anime_type = str(row.get("anime_type") or "movie").strip().lower()
    if target in {"kitsu", "myanimelist"} and history and media_type == "movie" and anime_type != "movie":
        return False
    if not history or media_type not in ("episode", "season"):
        ids = ids_from(row)
        if (history and target == "anilist") or (target in {"kitsu", "myanimelist"} and mapping_enabled):
            try:
                ids = svc.enrich_ids(ids, media_type=media_type or "movie").get("ids") or ids
                if target == "kitsu" and not ids.get(target):
                    ids = svc.enrich_ids(ids, media_type=media_type or "movie").get("ids") or ids
            except Exception:
                pass
        return any(str(ids.get(key) or "").strip() for key in ANIME_ONLY_TARGET_KEYS[target])
    if target in {"kitsu", "myanimelist"} and not mapping_enabled:
        return False
    try:
        if int(str(row.get("season")).strip()) == 0:
            return False
    except Exception:
        pass
    show_ids = _clean_id_map(row.get("show_ids")) or _clean_id_map(row.get("ids"))
    try:
        ruled = find_episode_overrides(show_ids, row.get("season"), row.get("episode"))
    except Exception:
        ruled = []
    if ruled:
        return any(_override_reaches_anime_target(svc.release_tag, rule, target) for rule in ruled)
    return _show_has_anime_entry(svc.release_tag, show_ids, cache, target)


def anime_only_adds(
    items: Any,
    cfg: Mapping[str, Any] | None,
    options: Mapping[str, Any] | None,
    feature: Any = None,
    *,
    target: str = "anilist",
) -> tuple[list[Any], int]:
    rows = list(items or [])
    target = _norm_provider(target)
    history = str(feature or "").strip().lower() == "history"
    if not rows or not (history or target in ANIME_ONLY_TARGET_KEYS or bool((options or {}).get("anime_only_sync"))):
        return rows, 0
    unavailable: tuple[list[Any], int] = ([], len(rows)) if history else (rows, 0)
    block = cfg.get("anime_mapping") if isinstance(cfg, Mapping) else None
    if target not in {"kitsu", "myanimelist"} and history and not bool((block if isinstance(block, Mapping) else {}).get("enabled", False)):
        return unavailable
    try:
        svc = AnimeMappingService(cfg)
        if target not in {"kitsu", "myanimelist"} and history and not svc.ready():
            return unavailable
    except Exception:
        return unavailable
    cache: dict[tuple[str, str], bool] = {}
    kept = [row for row in rows if not isinstance(row, Mapping) or _anime_only_keep(svc, row, history, cache, target)]
    return kept, len(rows) - len(kept)


def mapped_media_type(item: Mapping[str, Any]) -> str | None:
    detail = item.get("detail") if isinstance(item.get("detail"), Mapping) else {}
    amap = detail.get("anime_mapping") if isinstance(detail, Mapping) else {}
    if not isinstance(amap, Mapping):
        return None

    has_movie = False
    has_show = False
    for key, value in amap.items():
        kind = _MEDIA_KIND_KEYS.get(str(key or "").strip().lower())
        if not kind:
            continue
        present = False
        if isinstance(value, list):
            present = bool(value)
        elif isinstance(value, Mapping):
            present = bool(value)
        elif value not in (None, "", False):
            present = True
        if not present:
            continue
        if kind == "movie":
            has_movie = True
        elif kind == "show":
            has_show = True

    if has_movie and not has_show:
        return "movie"
    if has_show:
        return "show"
    return None


def mapped_or_default_media_type(item: Mapping[str, Any]) -> str:
    current = str(item.get("type") or item.get("entity") or "").strip().lower()
    if current in {"movie", "movies", "film"}:
        return "movie"
    if current in {"show", "shows", "series", "tv", "tv_shows", "tvshows"}:
        return "show"
    if current == "anime":
        return mapped_media_type(item) or "show"
    return current or "movie"


_SIDE_ENTRY_SCOPES = {"s0", "s", "o"}


def _lookup_kind(media_type: Any) -> str:
    kind = str(media_type or "").strip().lower()
    if kind in ("movie", "movies", "film"):
        return "movie"
    if kind in ("show", "shows", "series", "tv", "episode", "season"):
        return "show"
    return ""


def _is_side_entry(row: Mapping[str, Any]) -> bool:
    scope = str(row.get("source_scope") or "").strip().lower()
    return scope in _SIDE_ENTRY_SCOPES


def _unambiguous_target(found: list[tuple[int, int, str]]) -> str:
    if not found:
        return ""
    best_depth = min(depth for depth, _side, _tid in found)
    tier = [(side, tid) for depth, side, tid in found if depth == best_depth]
    main = {tid for side, tid in tier if not side}
    chosen = main or {tid for _side, tid in tier}
    return next(iter(chosen)) if len(chosen) == 1 else ""


class AnimeMappingService:
    def __init__(self, cfg: Mapping[str, Any] | None = None, *, override_rows: list[dict[str, Any]] | None = None):
        self.cfg = cfg if isinstance(cfg, Mapping) else {}
        self._override_rows = override_rows
        block = self.cfg.get("anime_mapping") if isinstance(self.cfg, Mapping) else {}
        block = block if isinstance(block, Mapping) else {}
        self.release_tag = str(block.get("release_tag") or "v3").strip() or "v3"
        self._ready: bool | None = None

    def ready(self) -> bool:
        if self._ready is None:
            self._ready = index_ready(self.release_tag)
        return self._ready

    def _identity_seed_ids(self, ids: Mapping[str, Any], media_type: str | None = None) -> dict[str, str]:
        if str(media_type or "").strip().lower() in IDENTITY_SEED_EXCLUDED_TYPES:
            return {}
        if any(key in SEED_KEYS for key in ids):
            return {}
        for key in IDENTITY_SEED_KEYS:
            value = str(ids.get(key) or "").strip()
            if not value:
                continue
            try:
                found = query_identity_natives(self.release_tag, key, value)
            except Exception:
                continue
            natives = {k: str(v) for k, v in (found or {}).items() if str(v or "").strip()}
            if natives:
                return natives
        return {}

    def _identity_target_ids(self, ids: Mapping[str, Any], media_type: str | None = None) -> dict[str, str]:
        if str(media_type or "").strip().lower() in IDENTITY_SEED_EXCLUDED_TYPES:
            return {}
        found: dict[str, str] = {}
        conflicts: set[str] = set()
        for key in ("anidb", "mal", "anilist"):
            value = str(ids.get(key) or "").strip()
            if not value:
                continue
            try:
                targets = query_native_identity(self.release_tag, key, value)
            except Exception:
                continue
            for target_key in IDENTITY_SEED_KEYS:
                target_value = str(targets.get(target_key) or "").strip()
                if not target_value:
                    continue
                current = found.get(target_key)
                if current is None:
                    found[target_key] = target_value
                elif current != target_value:
                    conflicts.add(target_key)
        for key in conflicts:
            found.pop(key, None)
        return found

    def enrich_ids(self, ids: Mapping[str, Any] | None, *, media_type: str | None = None) -> dict[str, Any]:
        ids0 = {str(k).lower(): v for k, v in dict(ids or {}).items() if v not in (None, "")}
        if not ids0:
            return {"ids": dict(ids0), "detail": {}, "changed": False}

        try:
            ruled = find_identity_overrides({k: str(v) for k, v in ids0.items()}, media_type=media_type, rows=self._override_rows)
        except Exception:
            ruled = {}

        if not self.ready():
            if not ruled:
                return {"ids": dict(ids0), "detail": {}, "changed": False}
            merged = merge_ids(ruled, ids0)
            return {
                "ids": merged,
                "detail": {"anime_mapping": {"provider": "user_override", "overrides": dict(ruled)}},
                "changed": merged != {k: str(v) for k, v in ids0.items() if v not in (None, "")},
            }

        identity_seeds = self._identity_seed_ids(ids0, media_type)
        identity_targets = self._identity_target_ids(ids0, media_type)
        seed_ids: dict[str, Any] = {**identity_seeds, **identity_targets, **ids0, **ruled}

        seen_sources: set[tuple[str, str, str]] = set()
        rows: list[dict[str, Any]] = []
        source_descriptors: list[str] = []
        queue: list[tuple[int, str]] = []
        item_kind = _lookup_kind(media_type)

        for key, value in seed_ids.items():
            for raw_desc in descriptor_candidates_for_id(key, value, media_type=media_type):
                queue.append((0, raw_desc))

        max_depth = 2
        max_queries = 40
        while queue and len(seen_sources) < max_queries:
            depth, raw_desc = queue.pop(0)
            desc = parse_descriptor(raw_desc)
            if desc is None:
                continue
            if depth == 0 and item_kind and desc.media_kind and desc.media_kind != item_kind:
                continue
            source_descriptors.append(raw_desc)
            skey = (desc.provider, desc.id, desc.media_kind)
            if skey in seen_sources:
                continue
            seen_sources.add(skey)
            try:
                next_rows = query_edges(self.release_tag, desc.provider, desc.id)
            except Exception:
                continue
            if desc.media_kind:
                next_rows = [row for row in next_rows
                             if str(row.get("source_kind") or "").strip().lower() in ("", desc.media_kind)]
            for row in next_rows:
                row["_depth"] = depth
            rows.extend(next_rows)
            if depth >= max_depth:
                continue
            for row in next_rows:
                tp = str(row.get("target_provider") or "").strip().lower()
                tid = str(row.get("target_id") or "").strip()
                if tp not in OUTPUT_KEYS or not tid:
                    continue
                kind = str(row.get("target_kind") or "").strip().lower()
                scope = str(row.get("target_scope") or "").strip()
                prefix = f"{tp}_{kind}" if kind else tp
                next_desc = f"{prefix}:{tid}:{scope}" if scope else f"{prefix}:{tid}"
                queue.append((depth + 1, next_desc))

        if not rows and not ruled and not identity_seeds:
            return {"ids": dict(ids0), "detail": {}, "changed": False}

        out_ids: dict[str, Any] = dict(seed_ids)
        details: dict[str, list[dict[str, Any]]] = {}
        seen_details: set[tuple[str, str, str, str, str]] = set()

        def add_detail(row: Mapping[str, Any]) -> None:
            tp = str(row.get("target_provider") or "").strip()
            tid = str(row.get("target_id") or "").strip()
            if not tp or not tid:
                return
            kind = str(row.get("target_kind") or "").strip()
            scope = str(row.get("target_scope") or "").strip()
            key = f"{tp}_{kind}" if kind else tp
            source_range = str(row.get("source_range") or "")
            target_range = str(row.get("target_range") or "")
            marker = (key, tid, scope, source_range, target_range)
            if marker in seen_details:
                return
            seen_details.add(marker)
            details.setdefault(key, []).append(
                {"id": tid, "scope": scope, "source_range": source_range, "target_range": target_range}
            )

        candidates: dict[str, list[tuple[int, int, str]]] = {}
        for row in rows:
            add_detail(row)
            tp = str(row.get("target_provider") or "").strip().lower()
            tid = str(row.get("target_id") or "").strip()
            if tp not in OUTPUT_KEYS or not tid:
                continue
            if out_ids.get(tp) not in (None, ""):
                continue
            candidates.setdefault(tp, []).append(
                (int(row.get("_depth") or 0), 1 if _is_side_entry(row) else 0, tid)
            )

        ambiguous: list[str] = []
        for tp, found in candidates.items():
            picked = _unambiguous_target(found)
            if picked:
                out_ids[tp] = picked
            else:
                ambiguous.append(tp)

        merged = merge_ids(ruled, merge_ids(ids0, out_ids)) if ruled else merge_ids(ids0, out_ids)
        changed = merged != {k: str(v) for k, v in ids0.items() if v not in (None, "")}
        detail = {
            "anime_mapping": {
                "provider": "anibridge",
                "release_tag": self.release_tag,
                "source_descriptors": sorted(set(source_descriptors)),
                **({"overrides": dict(ruled)} if ruled else {}),
                **({"identity_seeds": dict(identity_seeds)} if identity_seeds else {}),
                **({"identity_targets": dict(identity_targets)} if identity_targets else {}),
                **({"ambiguous": sorted(ambiguous)} if ambiguous else {}),
                **details,
            }
        } if (details or ruled or identity_seeds or identity_targets) else {}
        return {"ids": merged or dict(ids0), "detail": detail, "changed": bool(changed)}

    def enrich_item(self, item: Mapping[str, Any]) -> dict[str, Any]:
        out = dict(item or {})
        media_type = str(out.get("type") or out.get("entity") or "").strip().lower()
        ids = ids_from(out)
        res = self.enrich_ids(ids, media_type=media_type)
        if not res.get("changed") and not res.get("detail"):
            return out
        if res.get("ids"):
            out["ids"] = res["ids"]
        detail = out.get("detail")
        if not isinstance(detail, dict):
            detail = {}
        for k, v in (res.get("detail") or {}).items():
            detail[k] = v
        if detail:
            out["detail"] = detail
        mapped_type = mapped_or_default_media_type(out)
        current_type = str(out.get("type") or "").strip().lower()
        if current_type == "anime" and mapped_type in {"movie", "show"}:
            out["_cw_original_type"] = out.get("type")
            out["type"] = mapped_type
        return out

    def entry_rank(self, item: Mapping[str, Any], provider: str) -> tuple[int, int] | None:
        show = str(ids_from(item).get(provider) or "").strip()
        if not show:
            return None
        best: tuple[int, int] | None = None
        via: list[tuple[str, str]] = []
        for key in ("anilist", "mal"):
            native = str(ids_from(item).get(key) or "").strip()
            if not native:
                continue
            for row in query_edges(self.release_tag, key, native):
                if str(row.get("target_provider") or "").strip().lower() == "anidb":
                    via.append((str(row.get("target_id") or "").strip(), str(row.get("target_scope") or "").strip()))
                    continue
                best = _better_rank(best, _edge_rank(row, provider, show))
        if best is None:
            for anidb, scope in dict.fromkeys(via):
                if not anidb:
                    continue
                for row in query_edges(self.release_tag, "anidb", anidb, scope=scope or None):
                    best = _better_rank(best, _edge_rank(row, provider, show))
        return best

    def outranks(self, item: Mapping[str, Any], other: Mapping[str, Any]) -> bool:
        first = canonical_key(item).split(":", 1)[0]
        providers = (first, "tvdb" if first == "tmdb" else "tmdb") if first in ("tmdb", "tvdb") else ("tmdb", "tvdb")
        mine_ids, their_ids = ids_from(item), ids_from(other)
        ranks = [(self.entry_rank(item, p), self.entry_rank(other, p)) for p in providers
                 if str(mine_ids.get(p) or "").strip() and str(mine_ids.get(p)).strip() == str(their_ids.get(p) or "").strip()]
        for mine, theirs in ranks:
            if mine is not None and theirs is not None:
                return mine < theirs
        for mine, theirs in ranks:
            if mine is not None or theirs is not None:
                return mine is not None
        return False


def _edge_rank(row: Mapping[str, Any], provider: str, show: str) -> tuple[int, int] | None:
    if str(row.get("target_provider") or "").strip().lower() != provider or str(row.get("target_id") or "").strip() != show:
        return None
    scope = str(row.get("target_scope") or "").strip().lower()
    if len(scope) < 2 or scope[0] != "s" or not scope[1:].isdigit() or int(scope[1:]) < 1:
        return None
    start = str(row.get("target_range") or "").strip().split(",", 1)[0].split("-", 1)[0].strip()
    return int(scope[1:]), int(start) if start.isdigit() else 1


def _better_rank(best: tuple[int, int] | None, rank: tuple[int, int] | None) -> tuple[int, int] | None:
    if rank is None:
        return best
    return rank if best is None or rank < best else best


def enrich_item(item: Mapping[str, Any], cfg: Mapping[str, Any] | None = None) -> dict[str, Any]:
    return AnimeMappingService(cfg).enrich_item(item)


ART_ID_KEYS = ("tmdb", "tvdb", "imdb")
ART_SEED_KEYS = ("anidb", "mal", "anilist", "simkl", "kitsu")


def artwork_ids(cfg: Mapping[str, Any] | None, ids: Mapping[str, Any] | None, *, media_type: str | None = None) -> dict[str, str]:
    block = (cfg or {}).get("anime_mapping") if isinstance(cfg, Mapping) else {}
    if not (isinstance(block, Mapping) and block.get("enabled")):
        return {}
    clean = {str(k).strip().lower(): str(v).strip() for k, v in dict(ids or {}).items() if str(v or "").strip()}
    if clean.get("tmdb") or not any(clean.get(k) for k in ART_SEED_KEYS):
        return {}
    kind = "movie" if str(media_type or "").strip().lower() == "movie" else "show"
    try:
        svc = AnimeMappingService(cfg)
        if not svc.ready():
            return {}
        found = svc.enrich_ids({k: clean[k] for k in ART_SEED_KEYS if clean.get(k)}, media_type=kind).get("ids") or {}
    except Exception:
        return {}
    return {k: str(found[k]) for k in ART_ID_KEYS if str(found.get(k) or "").strip() and not clean.get(k)}


def new_enrich_stats() -> dict[str, int]:
    return {"items": 0, "seeded": 0, "enriched": 0, "dead_end": 0, "rekeyed": 0, "merged": 0, "failed": 0}


def _seed_status(item: Mapping[str, Any], enriched: Mapping[str, Any]) -> tuple[bool, bool]:
    detail = enriched.get("detail") if isinstance(enriched.get("detail"), Mapping) else {}
    amap = detail.get("anime_mapping") if isinstance(detail, Mapping) else {}
    amap = amap if isinstance(amap, Mapping) else {}
    seeded = bool(amap.get("identity_seeds"))
    if seeded:
        return True, False
    media_type = str(item.get("type") or item.get("entity") or "").strip().lower()
    if media_type in IDENTITY_SEED_EXCLUDED_TYPES:
        return False, False
    return False, not any(key in SEED_KEYS for key in ids_from(item))


def enrich_index_for_pair(
    index: Mapping[str, Any],
    cfg: Mapping[str, Any],
    *providers: Any,
    stats: dict[str, int] | None = None,
) -> dict[str, Any]:
    if not index or not mapping_enabled_for_pair(cfg, *providers):
        return dict(index or {})
    try:
        override_rows = load_overrides()
    except Exception:
        override_rows = None
    svc = AnimeMappingService(cfg, override_rows=override_rows)
    if not svc.ready():
        return dict(index or {})
    counts = stats if isinstance(stats, dict) else None
    if counts is not None:
        counts.update(new_enrich_stats())
    out: dict[str, Any] = {}
    with pinned_reader(svc.release_tag):
        for key, value in (index or {}).items():
            if not isinstance(value, Mapping):
                out[str(key)] = value
                continue
            if counts is not None:
                counts["items"] += 1
            try:
                enriched = svc.enrich_item(value)
                mini = minimal(enriched)
                if value.get("added_at"):
                    mini["added_at"] = value["added_at"]
                new_key = canonical_key(mini) or str(key)
                event = split_history_event_key(key)
                if event and new_key != str(key):
                    new_key = f"{new_key}@{event[1]}"
                if counts is not None:
                    seeded, dead_end = _seed_status(value, enriched)
                    if seeded:
                        counts["seeded"] += 1
                    if dead_end:
                        counts["dead_end"] += 1
                    if ids_from(enriched) != ids_from(value):
                        counts["enriched"] += 1
                    if new_key != str(key):
                        counts["rekeyed"] += 1
                existing = out.get(new_key)
                if isinstance(existing, Mapping):
                    if counts is not None:
                        counts["merged"] += 1
                    merged = dict(existing)
                    merged["ids"] = merge_ids(existing.get("ids") if isinstance(existing.get("ids"), Mapping) else {}, mini.get("ids") if isinstance(mini.get("ids"), Mapping) else {})
                    if mini.get("added_at"):
                        merged.setdefault("added_at", mini["added_at"])
                    out[new_key] = merged
                else:
                    out[new_key] = mini
            except Exception:
                if counts is not None:
                    counts["failed"] += 1
                out[str(key)] = value
    return out
