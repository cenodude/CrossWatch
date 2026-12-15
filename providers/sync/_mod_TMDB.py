# providers/sync/_mod_TMDB.py
# CrossWatch -  TMDb sync module
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from cw_platform.app_version import user_agent as http_user_agent
import hashlib
import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping, Sequence

from ._log import log as cw_log
from ._mod_common import build_session, make_snapshot_progress, parse_rate_limit, request_with_retries

try:  # type: ignore[name-defined]
    ctx  # type: ignore[misc]
except Exception:
    ctx = None  # type: ignore[assignment]

__VERSION__ = "1.5"
_MANUAL_RATING_SCALE = {"step": 0.5}
os.environ.setdefault("CW_TMDB_UA", http_user_agent("TMDB", override_env="CW_TMDB_UA"))
__all__ = ["get_manifest", "TMDBModule", "OPS"]


def _health(status: str, ok: bool, latency_ms: int, *, rate_limit: Mapping[str, Any] | None = None) -> None:
    cw_log("TMDB", "health", "info", "health", latency_ms=latency_ms, ok=ok, status=status, rate_limit=rate_limit or {})


def _dbg(msg: str, **fields: Any) -> None:
    if "feature" in fields:
        fields = {**fields, "sync_feature": fields.get("feature")}
        fields.pop("feature", None)
    cw_log("TMDB", "module", "debug", msg, **fields)


def _info(msg: str, **fields: Any) -> None:
    if "feature" in fields:
        fields = {**fields, "sync_feature": fields.get("feature")}
        fields.pop("feature", None)
    cw_log("TMDB", "module", "info", msg, **fields)


def _warn(msg: str, **fields: Any) -> None:
    if "feature" in fields:
        fields = {**fields, "sync_feature": fields.get("feature")}
        fields.pop("feature", None)
    cw_log("TMDB", "module", "warn", msg, **fields)


def _error(msg: str, **fields: Any) -> None:
    if "feature" in fields:
        fields = {**fields, "sync_feature": fields.get("feature")}
        fields.pop("feature", None)
    cw_log("TMDB", "module", "error", msg, **fields)


def _label_tmdb(*_args: Any, **_kwargs: Any) -> str:
    return "TMDB"


try:
    from .tmdb import _watchlist as feat_watchlist
except Exception as e:
    _warn("feature_import_failed", import_feature="watchlist", error=f"{type(e).__name__}: {e}")
    feat_watchlist = None

try:
    from .tmdb import _ratings as feat_ratings
except Exception as e:
    _warn("feature_import_failed", import_feature="ratings", error=f"{type(e).__name__}: {e}")
    feat_ratings = None

try:
    from .tmdb import _playlists as feat_playlists
except Exception as e:
    _warn("feature_import_failed", import_feature="playlists", error=f"{type(e).__name__}: {e}")
    feat_playlists = None

try:
    from .tmdb._common import key_of as _tmdb_key_of_impl
except Exception:
    _tmdb_key_of_impl = None


def _tmdb_key_of(_obj: Any) -> str:
    if _tmdb_key_of_impl is None:
        return ""
    if isinstance(_obj, Mapping):
        try:
            return str(_tmdb_key_of_impl(_obj) or "").strip()
        except Exception:
            return ""
    return ""


def _features_flags() -> dict[str, bool]:
    return {
        "watchlist": bool(feat_watchlist),
        "ratings": bool(feat_ratings),
        "history": False,
        "playlists": bool(feat_playlists),
    }


def get_manifest() -> Mapping[str, Any]:
    return {
        "name": "TMDB",
        "label": "TMDb",
        "version": __VERSION__,
        "type": "sync",
        "bidirectional": True,
        "features": _features_flags(),
        "requires": ["api_key", "session_id"],
        "capabilities": {
            "bidirectional": True,
            "provides_ids": True,
            "index_semantics": "present",
            "watchlist": {
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "cleared_by": {"ratings": {"movies": True, "shows": False}},
                "add": True,
                "remove": True,
            },
            "ratings": {
                "manual_scale": _MANUAL_RATING_SCALE,
                "step": 0.5,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": True},
                "add": True,
                "remove": True,
            },
            "playlists": {
                "read": True,
                "write": True,
                "create": True,
                "remove": True,
                "reorder": False,
                "resolve": True,
                "link_example": "https://www.themoviedb.org/list/1-the-marvel-universe",
                "requires_v4": True,
                "types": {"movies": True, "shows": True, "seasons": False, "episodes": False},
                "accepted_ids": ["tmdb", "imdb", "tvdb"],
                "batch_size": 100,
                "create_privacy": {"values": ["private", "public"], "default": "private", "editable": True},
            },
        },
        "auth": {
            "config_key": "tmdb_sync",
            "fields": [
                {"key": "tmdb_sync.api_key", "label": "API Key", "type": "secret"},
                {"key": "tmdb_sync.session_id", "label": "Session ID", "type": "secret"},
                {"key": "tmdb_sync.account_id", "label": "Account ID", "type": "text", "optional": True},
                {"key": "tmdb_sync.read_token", "label": "API Read Access Token", "type": "secret", "optional": True},
            ],
        },
    }


@dataclass
class TMDBConfig:
    api_key: str
    session_id: str
    account_id: str
    timeout: float = 15.0
    max_retries: int = 3
    access_token: str = ""
    account_object_id: str = ""


class TMDBError(RuntimeError):
    pass


class TMDBAuthError(TMDBError):
    pass


class TMDBListsAuthError(TMDBAuthError):
    pass


LISTS_RECONNECT_MESSAGE = "TMDb lists need the v4 login. Add your API Read Access Token and reconnect TMDb in Connections."


def session_ref(session_id: Any) -> str:
    sess = str(session_id or "").strip()
    if not sess:
        return ""
    return hashlib.sha256(f"tmdb-v4:{sess}".encode("utf-8")).hexdigest()[:32]


def lists_ready(block: Mapping[str, Any] | None) -> bool:
    m: Mapping[str, Any] = block if isinstance(block, Mapping) else {}
    ref = session_ref(m.get("session_id"))
    return bool(
        str(m.get("access_token") or "").strip()
        and str(m.get("account_object_id") or "").strip()
        and ref
        and str(m.get("v4_session_ref") or "").strip() == ref
    )


class TMDBClient:
    BASE = "https://api.themoviedb.org/3"
    BASE_V4 = "https://api.themoviedb.org/4"

    def __init__(self, cfg: TMDBConfig) -> None:
        self.cfg = cfg
        self.session = build_session("TMDB", ctx, feature_label=_label_tmdb)

    def connect(self) -> TMDBClient:
        if not self.cfg.api_key or not self.cfg.session_id:
            raise TMDBAuthError("Missing TMDb api_key/session_id")
        try:
            self.session.trust_env = False
        except Exception:
            pass
        try:
            self.session.headers.setdefault("Accept", "application/json")
            self.session.headers["User-Agent"] = os.environ.get("CW_TMDB_UA") or http_user_agent("TMDB", override_env="CW_TMDB_UA")
        except Exception:
            pass
        return self

    def _abs_url(self, url_or_path: str) -> str:
        u = str(url_or_path or "")
        if u.startswith("http://") or u.startswith("https://"):
            return u
        if not u.startswith("/"):
            u = "/" + u
        return self.BASE + u

    def _params(self, extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
        p: dict[str, Any] = {"api_key": self.cfg.api_key}
        if extra:
            p.update(dict(extra))
        return p

    def _user_params(self, extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
        p = self._params(extra)
        p.setdefault("session_id", self.cfg.session_id)
        return p

    def get(self, url_or_path: str, *, timeout: float | None = None, max_retries: int | None = None, **kw: Any):
        return request_with_retries(
            self.session,
            "GET",
            self._abs_url(url_or_path),
            timeout=float(timeout if timeout is not None else self.cfg.timeout),
            max_retries=int(max_retries if max_retries is not None else self.cfg.max_retries),
            **kw,
        )

    def post(self, url_or_path: str, *, timeout: float | None = None, max_retries: int | None = None, **kw: Any):
        return request_with_retries(
            self.session,
            "POST",
            self._abs_url(url_or_path),
            timeout=float(timeout if timeout is not None else self.cfg.timeout),
            max_retries=int(max_retries if max_retries is not None else self.cfg.max_retries),
            **kw,
        )

    def delete(self, url_or_path: str, *, timeout: float | None = None, max_retries: int | None = None, **kw: Any):
        return request_with_retries(
            self.session,
            "DELETE",
            self._abs_url(url_or_path),
            timeout=float(timeout if timeout is not None else self.cfg.timeout),
            max_retries=int(max_retries if max_retries is not None else self.cfg.max_retries),
            **kw,
        )

    def get_json(self, path: str, *, params: Mapping[str, Any] | None = None, user: bool = True) -> Mapping[str, Any]:
        p = self._user_params(params) if user else self._params(params)
        r = self.get(path, params=p)
        return r.json() if (r.content or b"") else {}

    def post_json(self, path: str, *, params: Mapping[str, Any] | None = None, json_body: Any | None = None, user: bool = True) -> Mapping[str, Any]:
        p = self._user_params(params) if user else self._params(params)
        r = self.post(path, params=p, json=json_body)
        return r.json() if (r.content or b"") else {}

    def delete_json(self, path: str, *, params: Mapping[str, Any] | None = None, user: bool = True) -> Mapping[str, Any]:
        p = self._user_params(params) if user else self._params(params)
        r = self.delete(path, params=p)
        return r.json() if (r.content or b"") else {}

    def ensure_account_id(self) -> str:
        if self.cfg.account_id:
            return self.cfg.account_id
        data = self.get_json("/account", user=True)
        aid = data.get("id")
        if aid is None:
            raise TMDBAuthError("TMDb account id missing (invalid session_id?)")
        self.cfg.account_id = str(aid)
        return self.cfg.account_id

    def account_id(self) -> str:
        return self.ensure_account_id()

    def find_by_external(self, external_id: str, external_source: str) -> Mapping[str, Any]:
        return self.get_json(f"/find/{external_id}", params={"external_source": external_source}, user=False)

    def account_object_id(self) -> str:
        if not self.cfg.access_token or not self.cfg.account_object_id:
            raise TMDBListsAuthError(LISTS_RECONNECT_MESSAGE)
        return self.cfg.account_object_id

    def v4(self, method: str, path: str, *, params: Mapping[str, Any] | None = None, json_body: Any | None = None, timeout: float | None = None):
        if not self.cfg.access_token:
            raise TMDBListsAuthError(LISTS_RECONNECT_MESSAGE)
        p = str(path or "")
        if not p.startswith("/"):
            p = "/" + p
        kw: dict[str, Any] = {
            "headers": {"Authorization": f"Bearer {self.cfg.access_token}", "Content-Type": "application/json;charset=utf-8"},
        }
        if params:
            kw["params"] = dict(params)
        if json_body is not None:
            kw["json"] = json_body
        return request_with_retries(
            self.session,
            str(method).upper(),
            self.BASE_V4 + p,
            timeout=float(timeout if timeout is not None else self.cfg.timeout),
            max_retries=int(self.cfg.max_retries),
            **kw,
        )


_FEATURES: dict[str, Any] = {}
if feat_watchlist:
    _FEATURES["watchlist"] = feat_watchlist
if feat_ratings:
    _FEATURES["ratings"] = feat_ratings


def _confirmed_keys(key_of, items: Iterable[Mapping[str, Any]], unresolved: Any) -> list[str]:
    unresolved_keys: set[str] = set()
    if unresolved:
        for u in unresolved:
            if isinstance(u, Mapping):
                k = u.get("key")
                if k:
                    unresolved_keys.add(str(k))
            elif isinstance(u, str):
                unresolved_keys.add(u)

    seen: set[str] = set()
    out: list[str] = []
    for it in items:
        k = str(key_of(it) or "")
        if not k or k in seen or k in unresolved_keys:
            continue
        seen.add(k)
        out.append(k)
    return out


def _confirmed_items(
    key_of,
    items: Iterable[Mapping[str, Any]],
    confirmed_keys: Iterable[str],
) -> list[dict[str, Any]]:
    keep = set(str(k) for k in (confirmed_keys or []))
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in items or []:
        if not isinstance(item, Mapping):
            continue
        k = str(key_of(item) or "").strip()
        if not k or k not in keep or k in seen:
            continue
        out.append(dict(item))
        seen.add(k)
    return out


class TMDBModule:
    def __init__(self, cfg: Mapping[str, Any], *, instance_id: str | None = None) -> None:
        self.instance_id = str(instance_id or "default")
        self.raw_cfg = dict(cfg or {})
        raw = (cfg or {}).get("tmdb_sync")
        m: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}

        api_key = str(m.get("api_key") or "").strip()
        session_id = str(m.get("session_id") or "").strip()
        account_id = str(m.get("account_id") or "").strip()
        timeout = float(m.get("timeout", 15.0) or 15.0)
        max_retries = int(m.get("max_retries", 3) or 3)

        self.cfg = TMDBConfig(
            api_key=api_key,
            session_id=session_id,
            account_id=account_id,
            timeout=timeout,
            max_retries=max_retries,
            access_token=str(m.get("access_token") or "").strip() if lists_ready(m) else "",
            account_object_id=str(m.get("account_object_id") or "").strip() if lists_ready(m) else "",
        )

        if m.get("debug") in (True, "1", 1):
            os.environ.setdefault("CW_TMDB_DEBUG", "1")

        if not self.cfg.api_key or not self.cfg.session_id:
            raise TMDBAuthError("TMDb not configured (api_key + session_id required)")

        self.client = TMDBClient(self.cfg).connect()

        def _mk_prog(feature: str):
            try:
                return make_snapshot_progress(ctx, dst="TMDB", feature=feature)
            except Exception:
                class _Noop:
                    def tick(self, *_a: Any, **_kw: Any) -> None:
                        pass

                    def done(self, *_a: Any, **_kw: Any) -> None:
                        pass

                return _Noop()

        self.progress_factory: Callable[[str], Any] = _mk_prog

    @staticmethod
    def supported_features() -> dict[str, bool]:
        return _features_flags()

    def manifest(self) -> Mapping[str, Any]:
        return get_manifest()

    def build_index(self, feature: str, **kwargs: Any) -> dict[str, dict[str, Any]]:
        mod = _FEATURES.get(feature)
        if not mod:
            _info("index_skipped", sync_feature=feature, reason="disabled_or_missing")
            return {}
        try:
            return mod.build_index(self, **kwargs)
        except Exception as e:
            _error("http_failed", sync_feature=feature, op="build_index", error=f"{type(e).__name__}: {e}")
            raise

    def add(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        mod = _FEATURES.get(feature)
        if not mod:
            _info("write_skipped", sync_feature=feature, op="add", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        try:
            cnt, unresolved = mod.add(self, lst)
            confirmed_keys = _confirmed_keys(_tmdb_key_of, lst, unresolved)
            return {
                "ok": True,
                "count": int(cnt),
                "unresolved": unresolved,
                "confirmed_keys": confirmed_keys,
                "confirmed_items": [],
            }
        except Exception as e:
            _error("write_failed", sync_feature=feature, op="add", error=f"{type(e).__name__}: {e}")
            return {"ok": False, "error": str(e)}

    def remove(self, feature: str, items: Iterable[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        lst = list(items)
        if not lst:
            return {"ok": True, "count": 0}
        mod = _FEATURES.get(feature)
        if not mod:
            _info("write_skipped", sync_feature=feature, op="remove", reason="disabled_or_missing")
            return {"ok": True, "count": 0, "unresolved": []}
        if dry_run:
            return {"ok": True, "count": len(lst), "dry_run": True}
        try:
            cnt, unresolved = mod.remove(self, lst)
            confirmed_keys = _confirmed_keys(_tmdb_key_of, lst, unresolved)
            return {
                "ok": True,
                "count": int(cnt),
                "unresolved": unresolved,
                "confirmed_keys": confirmed_keys,
                "confirmed_items": [],
            }
        except Exception as e:
            _error("write_failed", sync_feature=feature, op="remove", error=f"{type(e).__name__}: {e}")
            return {"ok": False, "error": str(e)}

    def health(self) -> Mapping[str, Any]:
        start = time.perf_counter()
        try:
            r = self.client.get("/account", params=self.client._user_params(), timeout=max(2.0, min(self.cfg.timeout, 8.0)))
            ok = 200 <= r.status_code < 300
            status = "ok" if ok else f"http_{r.status_code}"
            rl = parse_rate_limit(r.headers)
            latency_ms = int((time.perf_counter() - start) * 1000)
            _health(status, ok, latency_ms, rate_limit=rl)
            return {"ok": ok, "status": status, "latency_ms": latency_ms, "rate_limit": rl}
        except Exception as e:
            latency_ms = int((time.perf_counter() - start) * 1000)
            _health("error", False, latency_ms, rate_limit={})
            return {"ok": False, "status": "error", "latency_ms": latency_ms, "error": str(e)}

    def _playlists(self) -> Any:
        if feat_playlists is None:
            raise TMDBError("TMDb playlists unavailable")
        return feat_playlists

    def list_playlist_resources(self) -> Sequence[Any]:
        return self._playlists().list_resources(self)

    def get_playlist_snapshot(self, playlist_id: str) -> Any:
        return self._playlists().get_snapshot(self, playlist_id)

    def resolve_playlist(self, ref: str) -> Any:
        return self._playlists().resolve(self, ref)

    def create_playlist(self, name: str, *, media_type: str | None = None, items: Sequence[Mapping[str, Any]] | None = None, privacy: str | None = None, dry_run: bool = False) -> Any:
        return self._playlists().create(self, name, media_type=media_type, items=items, privacy=privacy, dry_run=dry_run)

    def add_playlist_items(self, playlist_id: str, items: Sequence[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        if dry_run:
            return {"ok": True, "count": len(list(items or [])), "dry_run": True}
        return self._playlists().add(self, playlist_id, items)

    def remove_playlist_items(self, playlist_id: str, items: Sequence[Mapping[str, Any]], *, dry_run: bool = False) -> dict[str, Any]:
        if dry_run:
            return {"ok": True, "count": len(list(items or [])), "dry_run": True}
        return self._playlists().remove(self, playlist_id, items)

    def reorder_playlist_items(self, playlist_id: str, ordered_keys: Sequence[str], *, dry_run: bool = False) -> dict[str, Any]:
        return self._playlists().reorder(self, playlist_id, ordered_keys)


class _TMDBOPS:
    def name(self) -> str:
        return "TMDB"

    def label(self) -> str:
        return "TMDb"

    def features(self) -> Mapping[str, bool]:
        return TMDBModule.supported_features()

    def capabilities(self) -> Mapping[str, Any]:
        return get_manifest().get("capabilities") or {}

    def activities(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return {}

    def is_configured(self, cfg: Mapping[str, Any]) -> bool:
        raw = (cfg or {}).get("tmdb_sync")
        m: Mapping[str, Any] = raw if isinstance(raw, Mapping) else {}
        api_key = str(m.get("api_key") or "").strip()
        session_id = str(m.get("session_id") or "").strip()
        return bool(api_key and session_id)

    def playlists_configured(self, cfg: Mapping[str, Any]) -> bool:
        return self.is_configured(cfg) and lists_ready((cfg or {}).get("tmdb_sync"))

    def _adapter(self, cfg: Mapping[str, Any], instance: str | None = None) -> TMDBModule:
        return TMDBModule(cfg, instance_id=instance)

    def build_index(self, cfg: Mapping[str, Any], *, feature: str) -> Mapping[str, dict[str, Any]]:
        return self._adapter(cfg).build_index(feature)

    def add(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return self._adapter(cfg).add(feature, items, dry_run=dry_run)

    def remove(self, cfg: Mapping[str, Any], items: Iterable[Mapping[str, Any]], *, feature: str, dry_run: bool = False) -> dict[str, Any]:
        return self._adapter(cfg).remove(feature, items, dry_run=dry_run)

    def health(self, cfg: Mapping[str, Any]) -> Mapping[str, Any]:
        return self._adapter(cfg).health()

    def list_playlist_resources(self, cfg: Mapping[str, Any], *, instance: str | None = None) -> Sequence[Any]:
        return self._adapter(cfg, instance).list_playlist_resources()

    def get_playlist_snapshot(self, cfg: Mapping[str, Any], playlist_id: str, *, instance: str | None = None) -> Any:
        return self._adapter(cfg, instance).get_playlist_snapshot(playlist_id)

    def resolve_playlist(self, cfg: Mapping[str, Any], ref: str, *, instance: str | None = None) -> Any:
        return self._adapter(cfg, instance).resolve_playlist(ref)

    def create_playlist(self, cfg: Mapping[str, Any], name: str, *, media_type: str | None = None, privacy: str | None = None, instance: str | None = None, dry_run: bool = False) -> Any:
        return self._adapter(cfg, instance).create_playlist(name, media_type=media_type, privacy=privacy, dry_run=dry_run)

    def update_playlist_privacy(self, cfg: Mapping[str, Any], playlist_id: str, privacy: str, *, instance: str | None = None, dry_run: bool = False) -> Any:
        adapter = self._adapter(cfg, instance)
        return adapter._playlists().set_privacy(adapter, playlist_id, privacy, dry_run=dry_run)

    def add_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, items: Sequence[Mapping[str, Any]], *, instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        return self._adapter(cfg, instance).add_playlist_items(playlist_id, items, dry_run=dry_run)

    def remove_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, items: Sequence[Mapping[str, Any]], *, instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        return self._adapter(cfg, instance).remove_playlist_items(playlist_id, items, dry_run=dry_run)

    def reorder_playlist_items(self, cfg: Mapping[str, Any], playlist_id: str, ordered_keys: Sequence[str], *, instance: str | None = None, dry_run: bool = False) -> dict[str, Any]:
        return self._adapter(cfg, instance).reorder_playlist_items(playlist_id, ordered_keys, dry_run=dry_run)


OPS = _TMDBOPS()
