# cw_platform/orchestrator/_pair_skips.py
# Items a pair leaves out on purpose: dropped shows in Ignore mode, watches before a rewatch reset and provider skips.
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any

from ..history_events import history_sync_key
from ..id_map import canonical_key
from ..ignored_items import REASON as IGNORED
from ..local_db import pair_skips as store
from ..provider_instances import normalize_instance_id
from ._dropped import matches_dropped_show
from ._history_resets import ResetPlan, reset_before

Endpoint = tuple[str, str]
Skip = tuple[str, str]
LIBRARY_FIELD = "not_in_library"
_PROGRESS_TIMES = ("progress_at", "progressAt", "last_played", "lastViewedAt", "updated_at")
_FIXED_REASONS = frozenset({"movieparadise_cleared", "movieparadise_before_connect"})
_NAMED_REASONS = frozenset({"already_completed", "already_watched", "rewatch_window"})


def endpoint_token(provider: Any, instance: Any = None) -> str:
    name = str(provider or "").strip().upper()
    inst = normalize_instance_id(instance)
    return name if inst == "default" else f"{name}@{inst}"


def progress_mark(item: Mapping[str, Any]) -> str:
    when = next((str(item[name]) for name in _PROGRESS_TIMES if item.get(name)), "")
    amount = next((str(item[name]) for name in ("progress_ms", "progress_percent") if item.get(name) is not None), "")
    return f"{when}|{amount}"


def _marks(found: Any) -> dict[str, list[str]]:
    if not isinstance(found, Mapping):
        return {}
    return {str(key): [str(value[0]), str(value[1] or "")] for key, value in found.items()
            if str(key or "").strip() and isinstance(value, (list, tuple)) and len(value) == 2}


def skip_state(endpoints: tuple[Endpoint, Endpoint], *, dropped: Iterable[str] = (),
               resets: Mapping[str, int] | None = None,
               skipped: Mapping[Endpoint, Iterable[str] | Mapping[str, Skip]] | None = None,
               absent: Mapping[Endpoint, Iterable[str]] | None = None) -> dict[str, Any]:
    tokens = sorted({str(token) for token in dropped if str(token or "").strip()})
    dates = {str(token): int(when) for token, when in (resets or {}).items() if token and when is not None}
    keys = {endpoint_token(*endpoint): sorted({str(key) for key in found if str(key or "").strip()})
            for endpoint, found in (skipped or {}).items()}
    keys = {token: found for token, found in keys.items() if token and found}
    marks = {endpoint_token(*endpoint): _marks(found) for endpoint, found in (skipped or {}).items()}
    marks = {token: found for token, found in marks.items() if token in keys and found}
    library = {endpoint_token(*endpoint): sorted({str(key) for key in found or () if str(key or "").strip()})
               for endpoint, found in (absent or {}).items()}
    library = {token: found for token, found in library.items() if token and found}
    if not tokens and not dates and not keys and not library:
        return {}
    state: dict[str, Any] = {
        "endpoints": [[str(provider).upper(), str(instance or "default")] for provider, instance in endpoints],
        "dropped": tokens,
        "resets": dates,
    }
    if keys:
        state["skipped"] = keys
    if marks:
        state["skipped_marks"] = marks
    if library:
        state[LIBRARY_FIELD] = library
    return state


def _stored(state_store: Any, feature: str) -> dict[str, Any]:
    scope = getattr(state_store, "pair_scope", None)
    if not scope:
        return {}
    try:
        return store.load(state_store.base_path, {str(scope)}).get((str(scope), str(feature or "").lower())) or {}
    except Exception:
        return {}


def previous_skips(state_store: Any, feature: str, endpoint: Endpoint) -> dict[str, Skip]:
    found = _marks((_stored(state_store, feature).get("skipped_marks") or {}).get(endpoint_token(*endpoint)))
    return {key: (value[0], value[1]) for key, value in found.items()}


def _kept_absent(state_store: Any, feature: str,
                 absent: Mapping[Endpoint, Iterable[str] | None] | None) -> dict[Endpoint, Iterable[str]]:
    wanted = dict(absent or {})
    if all(found is not None for found in wanted.values()):
        return {endpoint: found for endpoint, found in wanted.items() if found is not None}
    stored = _stored(state_store, feature).get(LIBRARY_FIELD)
    previous = stored if isinstance(stored, Mapping) else {}
    return {endpoint: found if found is not None else previous.get(endpoint_token(*endpoint)) or ()
            for endpoint, found in wanted.items()}


def hold_previous_skips(items: Iterable[Mapping[str, Any]], previous: Mapping[str, Skip],
                        key: Callable[[Mapping[str, Any]], Any]) -> tuple[list[Any], dict[str, tuple[Any, Skip]]]:
    kept: list[Any] = []
    held: dict[str, tuple[Any, Skip]] = {}
    for item in items:
        k = str(key(item) or "")
        hit = previous.get(k) if k else None
        if hit and hit[1] in _FIXED_REASONS and hit[0] == progress_mark(item):
            held[k] = (item, hit)
        else:
            kept.append(item)
    return kept, held


def record_pair_skips(
    state_store: Any,
    feature: str,
    endpoints: tuple[Endpoint, Endpoint],
    *,
    dropped: Iterable[str] = (),
    reset_plan: ResetPlan | None = None,
    skipped: Mapping[Endpoint, Iterable[str] | Mapping[str, Skip]] | None = None,
    absent: Mapping[Endpoint, Iterable[str] | None] | None = None,
    emit: Callable[..., Any],
) -> None:
    scope = getattr(state_store, "pair_scope", None)
    if not scope:
        return
    state = skip_state(endpoints, dropped=dropped, resets=reset_plan.reset_at if reset_plan else None, skipped=skipped,
                       absent=_kept_absent(state_store, feature, absent))
    try:
        store.save(state_store.base_path, scope, str(feature or "").lower(), state)
    except Exception as exc:
        emit("debug", msg="pair_skips.save_failed", feature=feature, error=str(exc)[:200])


Rule = tuple[set[str], dict[str, int], dict[str, set[str]], dict[str, dict[str, str]]]
Route = tuple[str, str]


def _rule(state: Mapping[str, Any] | None) -> Rule | None:
    if not isinstance(state, Mapping):
        return None
    dropped = {str(t) for t in state.get("dropped") or [] if str(t or "").strip()}
    resets: dict[str, int] = {}
    for show, when in (state.get("resets") or {}).items():
        try:
            resets[str(show)] = int(when)
        except (TypeError, ValueError):
            continue
    raw = state.get("skipped")
    marks = state.get("skipped_marks")
    own = {str(token): {key for key, value in found.items() if isinstance(value, list) and value[1:] == [IGNORED]}
           for token, found in marks.items() if isinstance(found, Mapping)} if isinstance(marks, Mapping) else {}
    skipped = {str(token): {str(key) for key in keys if key} - own.get(str(token), set()) for token, keys in raw.items()
               if isinstance(keys, list)} if isinstance(raw, Mapping) else {}
    skipped = {token: keys for token, keys in skipped.items() if keys}
    named = {str(token): {str(key): str(value[1]) for key, value in found.items()
                          if isinstance(value, list) and len(value) == 2 and value[1] in _NAMED_REASONS}
             for token, found in marks.items() if isinstance(found, Mapping)} if isinstance(marks, Mapping) else {}
    named = {token: found for token, found in named.items() if found}
    return (dropped, resets, skipped, named) if dropped or resets or skipped else None


def _item_key(item: Mapping[str, Any]) -> str:
    try:
        return str(item.get("_key") or canonical_key(item) or "")
    except Exception:
        return ""


def _item_keys(item: Mapping[str, Any]) -> list[str]:
    try:
        event = str(history_sync_key(item, event_mode=True) or "")
    except Exception:
        event = ""
    return [key for key in (_item_key(item), event) if key]


def _rule_reason(rule: Rule | None, item: Mapping[str, Any], dst: str = "") -> str:
    if rule is None:
        return ""
    dropped, resets, skipped, named = rule
    if dropped and matches_dropped_show(item, dropped):
        return "dropped"
    if reset_before(resets, item):
        return "rewatch_reset"
    found = skipped.get(dst)
    hit = next((key for key in _item_keys(item) if key in found), "") if found else ""
    if hit:
        return named.get(dst, {}).get(hit) or "provider_skipped"
    return ""


class PairSkips:
    def __init__(self, entries: Iterable[tuple[str, Iterable[Route], Mapping[str, Any] | None]]) -> None:
        self.routes: dict[tuple[str, str, str], list[Rule | None]] = {}
        for feature, routes, state in entries:
            rule = _rule(state)
            for src, dst in routes:
                self.routes.setdefault((str(feature or "").lower(), src, dst), []).append(rule)

    def __bool__(self) -> bool:
        return any(rule is not None for rules in self.routes.values() for rule in rules)

    def reason(self, feature: str, src: str, dst: str, item: Mapping[str, Any]) -> str:
        rules = self.routes.get((str(feature or "").lower(), src, dst))
        if not rules or not isinstance(item, Mapping):
            return ""
        reasons = [_rule_reason(rule, item, dst) for rule in rules]
        return reasons[0] if all(reasons) else ""

    def skipped(self, feature: str, src: str, dst: str, item: Mapping[str, Any]) -> bool:
        return bool(self.reason(feature, src, dst, item))


def load_library_absent(base: Any, scopes: Iterable[tuple[str, str]]) -> dict[str, set[str]]:
    wanted = {(str(scope), str(feature or "").lower()) for scope, feature in scopes if scope}
    if not wanted:
        return {}
    rows = store.load(base, {scope for scope, _ in wanted})
    out: dict[str, set[str]] = {}
    for key in wanted:
        found = (rows.get(key) or {}).get(LIBRARY_FIELD)
        for token, values in found.items() if isinstance(found, Mapping) else ():
            if isinstance(values, list):
                out.setdefault(str(token), set()).update(str(value) for value in values)
    return out


def load_pair_skips(base: Any, pairs: Iterable[tuple[str, str, Iterable[Route]]]) -> PairSkips:
    wanted = [(str(scope), str(feature).lower(), list(routes)) for scope, feature, routes in pairs if scope]
    if not wanted:
        return PairSkips(())
    rows = store.load(base, {scope for scope, _, _ in wanted})
    return PairSkips((feature, routes, rows.get((scope, feature))) for scope, feature, routes in wanted)
