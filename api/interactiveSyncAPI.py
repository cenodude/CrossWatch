# api/interactiveSyncAPI.py
# CrossWatch - Interactive Sync API
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from copy import deepcopy
import threading
import time
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from cw_platform.access_policy import request_user, user_can_access_pair, pair_profile_id, profile_allows_pair, profile_instances_map
from cw_platform.provider_instances import DEFAULT_OVERVIEW_SCOPE, instance_display_label, normalize_overview_scope
from cw_platform.config_base import load_config
from cw_platform.id_map import canonical_key, coalesce_ids, typed_keys_for_item, ID_KEYS, REVIEW_FIELD
from cw_platform.value_coercion import coerce_bool
from services import interactive_sync as svc
from services.ignored_access import require_rules

router = APIRouter(prefix="/api/interactive-sync", tags=["synchronization"])


class Start(BaseModel):
    pair_id: str = Field(min_length=1, max_length=256)


class Revision(BaseModel):
    revision: int = Field(ge=0)


class Refresh(Revision):
    choices: dict[str, str] = Field(default_factory=dict)
    reread: bool = True


class Apply(Revision):
    model_config = {"extra": "forbid"}
    selection_version: int = Field(ge=0)
    confirm_dry_run: bool = Field(default=False, strict=True)


class Selection(Revision):
    selection_version: int = Field(ge=0)
    selected: bool
    ids: list[str] | None = Field(default=None, min_length=1, max_length=200)
    feature: str = Field(default="", max_length=32)
    result: str = Field(default="", max_length=32)
    q: str = Field(default="", max_length=256)
    reason: str = Field(default="", max_length=80)


class Ignore(Revision):
    selection_version: int = Field(ge=0)
    what: Literal["here", "item", "show"] = "here"
    where: Literal["pair", "source", "target"] = "pair"
    ids: list[str] | None = Field(default=None, min_length=1, max_length=200)
    feature: str = Field(default="", max_length=32)
    result: str = Field(default="", max_length=32)
    q: str = Field(default="", max_length=256)
    reason: str = Field(default="", max_length=80)


class IgnoreUndo(Revision):
    selection_version: int = Field(ge=0)
    batch: str = Field(default="", max_length=32)
    ids: list[int] = Field(default_factory=list, max_length=500)
    rows: list[str] = Field(default_factory=list, max_length=200)


class MappingChange(BaseModel):
    row_id: str = Field(min_length=1, max_length=128)
    item: dict[str, Any]
    selected: bool = True


class MappingEdit(Revision, MappingChange):
    scope: Literal["pair", "shared"] = "pair"


class MappingBatch(Revision):
    scope: Literal["pair", "shared"] = "pair"
    selection_version: int = Field(ge=0)
    edits: list[MappingChange] = Field(min_length=1, max_length=200)


def owner(request):
    user = request_user(request)
    if user and not user.get("is_admin") and not (user.get("permissions") or {}).get("write"):
        raise HTTPException(403, "Write permission required")
    return str((user or {}).get("id") or (user or {}).get("username") or "local")


def is_admin(request):
    user = request_user(request)
    return not user or bool(user.get("is_admin"))


def pair_for(cfg, request, pair_id):
    pair = next((p for p in cfg.get("pairs", []) if str(p.get("id")) == pair_id), None)
    if not pair or not user_can_access_pair(cfg, request_user(request), pair):
        raise HTTPException(404, "Sync pair not found")
    if not coerce_bool(pair.get("enabled", True), True):
        raise HTTPException(409, "Enable this sync pair before running it")
    return pair


def public(session, cfg=None):
    cfg = load_config() if cfg is None else cfg
    return {**session.public(), "dry_run": coerce_bool((cfg.get("sync") or {}).get("dry_run", False))}


def get_session(sid, request, cfg):
    svc.prune()
    session = svc.SESSIONS.get(sid)
    if session is None or session.owner != owner(request):
        raise HTTPException(404, "Review expired or not found. Run the pair again.")
    session_pair(session, cfg, request)
    session.touched = time.monotonic()
    return session


def session_pair(session, cfg, request):
    if session.import_pair is None:
        return pair_for(cfg, request, session.pair_id)
    from cw_platform.access_policy import user_can_access_instance
    from cw_platform.provider_instances import list_instance_ids

    pair = session.import_pair
    for side in ("source", "target"):
        provider, instance = pair[side], pair[f"{side}_instance"]
        if side == "target" and session.new_tracker is not None:
            user = request_user(request)
            if user and not user.get("is_admin"):
                raise HTTPException(403, "Administrator access required to create a Tracker")
            continue
        if instance not in list_instance_ids(cfg, provider) or not user_can_access_instance(cfg, request_user(request), provider, instance):
            raise HTTPException(403, "Import source or tracker is no longer available to this user")
    return pair


def check_revision(session, revision):
    if session.status in ("reading", "applying"):
        raise HTTPException(409, "This review is busy")
    if session.status == "complete":
        raise HTTPException(409, "This operation has finished. Run the pair again for a new review.")
    if session.revision != revision:
        raise HTTPException(409, "The plan changed. Reload this review.")


def check_selection(session, version):
    if session.selection_version != version:
        raise HTTPException(409, "The selection changed. Reload this review.")


def launch(session, task, *args, applying=False, prepare=None):
    from . import syncAPI

    rt = syncAPI._rt()
    with rt[2]:
        if syncAPI._is_sync_running():
            raise HTTPException(409, "Another sync is running. Try again when it finishes.")
        if prepare is not None:
            prepare()
        session.status = "applying" if applying else "reading"
        session.message = "Checking selections locally before applying…" if applying else "Preparing the sync plan…"
        thread = threading.Thread(target=svc.worker, args=(session, task, *args), daemon=True)
        syncAPI._start_run_thread(thread, "interactive-" + session.id, rt[1],
                                  preview_pair_id=session.pair_id)


def _friendly_name(cfg, pair, side):
    instance = str(pair.get(f"{side}_instance") or "default")
    label = instance_display_label(cfg, str(pair.get(side) or ""), instance)
    return "" if label.rpartition(" · ")[2] == instance.rpartition("~")[2] else label


@router.get("")
def reviews(request: Request, user_profile: str = Query(default="", max_length=64)):
    cfg = load_config()
    user_id = owner(request)
    profile = normalize_overview_scope(user_profile)
    if user_profile.strip() and not profile:
        raise HTTPException(400, "Invalid profile")
    instances = profile_instances_map(cfg, profile) if profile else {}
    with svc.LOCK:
        svc.prune()
        available = []
        for session in sorted(svc.SESSIONS.values(), key=lambda s: (s.status in ("reading", "applying"), s.touched), reverse=True):
            if session.owner != user_id:
                continue
            try:
                pair = session_pair(session, cfg, request)
            except HTTPException:
                continue
            if profile:
                assigned = pair_profile_id(pair)
                matches = assigned == profile if assigned and profile != DEFAULT_OVERVIEW_SCOPE else profile_allows_pair(instances, pair)
                if not matches:
                    continue
            labels = {f"{side}_label": _friendly_name(cfg, pair, side) for side in ("source", "target")}
            if session.new_tracker is not None:
                labels["target_label"] = session.pair.get("target_label") or labels["target_label"]
            available.append(dict(
                id=session.id, pair_id=session.pair_id, status=session.status,
                pair={**{k: pair.get(k) for k in ("source", "target", "source_instance", "target_instance", "mode", "name")}, **labels},
                planned_at=session.planned_at,
            ))
        # Listing must not extend the lifetime of unattended reviews.
        return dict(ok=True, sessions=available)


@router.post("")
def start(payload: Start, request: Request):
    cfg = load_config()
    user_id = owner(request)
    pair = pair_for(cfg, request, payload.pair_id)
    with svc.LOCK:
        svc.prune()
        if len(svc.SESSIONS) >= svc.MAX_SESSIONS:
            raise HTTPException(429, "Close an existing review before starting another")
        session = svc.Session(pair_id=payload.pair_id, owner=user_id)
        session.pair = {k: pair.get(k) for k in ("source", "target", "source_instance", "target_instance", "mode", "name")}
        launch(session, svc.refresh, cfg, {})
        svc.SESSIONS[session.id] = session
        return public(session, cfg)


@router.get("/{sid}")
def get(sid: str, request: Request):
    with svc.LOCK:
        cfg = load_config()
        return public(get_session(sid, request, cfg), cfg)


@router.post("/{sid}/refresh")
def refresh(sid: str, payload: Refresh, request: Request):
    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, payload.revision)
        choices = dict(session.plan.choices)
        for cid, winner in payload.choices.items():
            conflict = session.plan.conflicts.get(cid)
            if conflict and winner == "" and (conflict.get("left") or {}).get("_cw_status_mapping") and (conflict.get("right") or {}).get("_cw_status_mapping"):
                choices.pop(cid, None)
                continue
            if not conflict or winner not in (conflict["source"], conflict["target"]):
                raise HTTPException(400, "Invalid conflict choice")
            choices[cid] = winner
        launch(session, svc.recalculate if payload.choices or not payload.reread else svc.refresh, cfg, choices)
        return public(session, cfg)


@router.get("/{sid}/report-issues")
def report_issues(sid: str, request: Request, offset: int = Query(default=0, ge=0),
                  limit: int = Query(default=75, ge=1, le=200), feature: str = Query(default="", max_length=32),
                  result: str = Query(default="", max_length=32), q: str = Query(default="", max_length=256)):
    with svc.LOCK:
        session = get_session(sid, request, load_config())
        if session.report is None or session.store is None:
            raise HTTPException(409, "The sync report is not available yet")
        return dict(ok=True, **session.store.report_page(offset=offset, limit=limit, feature=feature, result=result, q=q))


@router.get("/{sid}/rows")
def rows(sid: str, request: Request, revision: int = Query(ge=0), offset: int = Query(default=0, ge=0),
         limit: int = Query(default=75, ge=1, le=200), feature: str = Query(default="", max_length=32),
         result: str = Query(default="", max_length=32), q: str = Query(default="", max_length=256),
         reason: str = Query(default="", max_length=80), selected_only: bool = False, editable_only: bool = False):
    from services.interactive_sync_ignore import describe

    with svc.LOCK:
        session = get_session(sid, request, load_config())
        if revision != session.revision:
            raise HTTPException(409, "The plan changed. Reload this review.")
        if session.store is None:
            raise HTTPException(409, "Wait for the plan to finish")
        page = session.store.page(offset=offset, limit=limit, feature=feature, result=result, q=q, reason=reason,
                                  selected_only=selected_only, editable_only=editable_only)
        page["items"] = describe(page["items"])
        return dict(ok=True, revision=session.revision, selection_version=session.selection_version, counts=dict(session.store.counts), **page)


@router.get("/{sid}/export")
def export_review(sid: str, request: Request, revision: int = Query(ge=0),
                  selection_version: int = Query(ge=0), format: Literal["csv", "json"] = "csv",
                  scope: Literal["all", "filtered"] = "all", feature: str = Query(default="", max_length=32),
                  result: str = Query(default="", max_length=32), q: str = Query(default="", max_length=256),
                  reason: str = Query(default="", max_length=80)):
    from services.interactive_sync_export import build_export, capture_export, export_chunks

    with svc.LOCK:
        session = get_session(sid, request, load_config())
        check_revision(session, revision)
        check_selection(session, selection_version)
        if session.status != "review" or session.store is None:
            raise HTTPException(409, "Build a complete plan before downloading")
        filename = f"crosswatch-review-{session.id}-r{session.revision}-{scope}.{format}"
        snapshot = capture_export(session, scope=scope, feature=feature, result=result, q=q, reason=reason)
    try:
        output = build_export(snapshot, format=format)
    finally:
        snapshot.store.close()
    return StreamingResponse(export_chunks(output), media_type="text/csv" if format == "csv" else "application/json",
                             headers={"Content-Disposition": f'attachment; filename="{filename}"', "Cache-Control": "no-store"},
                             background=BackgroundTask(output.close))


@router.post("/{sid}/selection")
def selection(sid: str, payload: Selection, request: Request):
    with svc.LOCK:
        session = get_session(sid, request, load_config())
        check_revision(session, payload.revision)
        check_selection(session, payload.selection_version)
        if session.status != "review" or session.store is None:
            raise HTTPException(409, "Build a complete plan before selecting changes")
        try:
            session.store.select(payload.selected, ids=payload.ids, feature=payload.feature, result=payload.result, q=payload.q, reason=payload.reason)
        except ValueError as error:
            raise HTTPException(400, str(error)) from error
        session.selection_version += 1
        return public(session)


def _ignore_session(sid, payload, request, cfg):
    from . import syncAPI

    session = get_session(sid, request, cfg)
    check_revision(session, payload.revision)
    check_selection(session, payload.selection_version)
    if session.status != "review" or session.store is None:
        raise HTTPException(409, "Build a complete plan first")
    if syncAPI._is_sync_running():
        raise HTTPException(409, "Another sync is running. Try again when it finishes.")
    return session


@router.post("/{sid}/ignore")
def ignore(sid: str, payload: Ignore, request: Request):
    from services.interactive_sync_ignore import ignore_rows

    cfg = load_config()
    with svc.LOCK:
        session = _ignore_session(sid, payload, request, cfg)
        if payload.where == "pair" and session.import_pair is not None:
            raise HTTPException(400, "An import has no sync pair. Choose an account.")
        if payload.where == "target" and session.new_tracker is not None:
            raise HTTPException(400, "This Tracker does not exist yet")
        try:
            rows = list(session.store.chosen_rows(ids=payload.ids, feature=payload.feature, result=payload.result, q=payload.q, reason=payload.reason))
        except ValueError as error:
            raise HTTPException(400, str(error)) from error
        if any(row["feature"] == "playlists" for row in rows) and not is_admin(request):
            raise HTTPException(403, "Only an administrator can ignore titles in lists")
        found = ignore_rows(session, cfg, rows, payload.what, payload.where)
        if not found["ignored"]:
            raise HTTPException(400, "These items have nothing to recognise them by")
        if found.pop("replan"):
            launch(session, svc.recalculate, cfg, dict(session.plan.choices))
        return {**public(session, cfg), "ignored": found}


@router.post("/{sid}/ignore/undo")
def undo_ignore(sid: str, payload: IgnoreUndo, request: Request):
    from services.interactive_sync_ignore import undo_rows

    cfg = load_config()
    with svc.LOCK:
        session = _ignore_session(sid, payload, request, cfg)
        require_rules(cfg, request, ids=payload.ids, batch=payload.batch)
        found = undo_rows(session, cfg, ids=payload.ids, batch=payload.batch, rows=payload.rows)
        if found["replan"]:
            launch(session, svc.recalculate, cfg, dict(session.plan.choices))
        return {**public(session, cfg), "undone": found["undone"]}


@router.post("/{sid}/apply")
def apply(sid: str, payload: Apply, request: Request):
    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, payload.revision)
        check_selection(session, payload.selection_version)
        if session.status != "review":
            raise HTTPException(409, "Build a complete plan before applying")
        dry_run = coerce_bool((cfg.get("sync") or {}).get("dry_run", False))
        if dry_run and not payload.confirm_dry_run:
            raise HTTPException(409, "Global dry run is on. Confirm applying these selected changes once.")
        selected = session.store.selected_ids() if session.store else set()
        if not selected:
            raise HTTPException(400, "Select valid changes from this review")
        launch(session, svc.apply, cfg, selected, dry_run and payload.confirm_dry_run, applying=True)
        return public(session, cfg)


def mapping_row(session, row_id):
    row = session.plan.rows.get(row_id)
    if not row or row["operation"] not in ("add", "update") or row["feature"] == "playlists" or row["item"].get("_cw_status_mapping"):
        raise HTTPException(400, "This change cannot be remapped")
    if row["item"].get("_cw_episode_group"):
        raise HTTPException(409, "Edit this episode group under Tools → Title mappings → Episode groups.")
    return row


def prepare_mapping(row, corrected):
    item = deepcopy(row["item"])
    for key in (*ID_KEYS, REVIEW_FIELD, "_trakt_history_id", "history_id", "_simkl_history_id", "_plex_history_id", "_wetrakr_history_id", "watched_id", "play_id", "provider_item_id", "provider_event_id"):
        item.pop(key, None)
    for key in ("type", "title", "year", "season", "episode", "series_title", "series_year", "show_ids", "part"):
        item.pop(key, None)
        if key in corrected:
            item[key] = corrected[key]
    for key in ("simkl_bucket", "anime_type"):
        if key in corrected:
            item[key] = corrected[key]
    ids = corrected.get("ids")
    if not isinstance(ids, dict) or any(k not in ID_KEYS for k in ids):
        raise HTTPException(400, "Supply supported media identifiers")
    item["ids"] = coalesce_ids(ids)
    if "show_ids" in item:
        if not isinstance(item["show_ids"], dict) or any(k not in ID_KEYS for k in item["show_ids"]):
            raise HTTPException(400, "Supply supported show identifiers")
        item["show_ids"] = coalesce_ids(item["show_ids"])
    if item.get("type") not in ("movie", "show", "anime", "season", "episode"):
        raise HTTPException(400, "Invalid media type")
    if "part" in item:
        part = item["part"]
        if item["type"] != "movie" or isinstance(part, bool) or not isinstance(part, int) or part < 1:
            raise HTTPException(400, "Supply a valid part number")
    if item.get("simkl_bucket", "anime") not in ("movies", "shows", "anime"):
        raise HTTPException(400, "Invalid SIMKL bucket")
    if not isinstance(item.get("anime_type", ""), str) or len(item.get("anime_type", "")) > 32:
        raise HTTPException(400, "Invalid anime type")
    if item["type"] in ("season", "episode"):
        for field in (("season", "episode") if item["type"] == "episode" else ("season",)):
            number = item.get(field)
            if isinstance(number, bool) or not isinstance(number, int) or number < (1 if field == "episode" else 0):
                raise HTTPException(400, f"Supply a valid {field} number")
        original_item = row["item"]
        original_ids = original_item.get("ids") or {}
        if (item["ids"].get("wetrakr") == str(original_ids.get("wetrakr"))
                and any(item.get(field) != original_item.get(field) for field in ("season", "episode", "show_ids"))):
            item["ids"].pop("wetrakr", None)
    key = canonical_key(item)
    if key == "unknown:" or not (item["ids"] or item.get("show_ids")):
        raise HTTPException(400, "A media identifier is required")
    original = row["key"]
    blocks = [original] if original and key != original and original not in typed_keys_for_item(item) else []
    return key, item, blocks


def save_mappings(session, cfg, request, changes, scope="pair"):
    from .editorAPI import _require_instance_scope, _save_policy_manual_batch
    from services.saved_mappings import mapping_details

    if scope == "pair" and session.import_pair is not None:
        raise HTTPException(400, "An import has no sync pair. Save the correction for the provider instance.")
    prepared, corrections, seen, targets = [], [], set(), set()
    mappings = {}
    for edit in changes:
        if edit.row_id in seen:
            raise HTTPException(400, "An item can only be corrected once per batch")
        seen.add(edit.row_id)
        row = mapping_row(session, edit.row_id)
        _require_instance_scope(cfg, request, row["source"], row["source_instance"])
        try:
            key, item, blocks = prepare_mapping(row, edit.item)
        except HTTPException as error:
            label = str(row["item"].get("series_title") or row["item"].get("title") or row["key"])
            raise HTTPException(error.status_code, f"{label} ({row['key']}): {error.detail}") from error
        target = (row["feature"], row["source"], row["source_instance"], key)
        if target in targets:
            raise HTTPException(400, "Two corrections point to the same item. Check the destination episode numbers.")
        targets.add(target)
        mappings.setdefault(target[:3], {})[key] = dict(
            original_key=row["key"], original=mapping_details(row["item"]),
            saved_at=int(time.time()), origin="interactive_sync",
        )
        prepared.append((row["feature"], row["source"], {key: item}, blocks, row["source_instance"]))
        corrections.append(dict(identity=(row["feature"], key, row["source"], row["source_instance"], row["provider"], row["instance"]),
                                selected=edit.selected))
    launch(session, svc.refresh_mappings, cfg, dict(session.plan.choices), corrections,
           prepare=lambda: _save_policy_manual_batch(prepared, mappings=mappings, pair_id=session.pair_id if scope == "pair" else ""))
    return public(session, cfg)


@router.post("/{sid}/mapping")
def mapping(sid: str, payload: MappingEdit, request: Request):
    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, payload.revision)
        return save_mappings(session, cfg, request, [payload], payload.scope)


@router.post("/{sid}/mappings")
def mappings(sid: str, payload: MappingBatch, request: Request):
    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, payload.revision)
        check_selection(session, payload.selection_version)
        return save_mappings(session, cfg, request, payload.edits, payload.scope)


@router.get("/{sid}/mapping-catalogs")
def mapping_catalogs(sid: str, request: Request, revision: int = Query(ge=0),
                     row_id: str = Query(min_length=1, max_length=128)):
    from services.interactive_sync_catalogs import search_catalogs

    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, revision)
        row = deepcopy(mapping_row(session, row_id))
    from services.interactive_sync_episodes import metadata_key
    return {**search_catalogs(cfg, row), "episode_matching": bool(metadata_key(cfg, row))}


@router.post("/{sid}/mapping-episodes")
def mapping_episodes(sid: str, payload: MappingBatch, request: Request):
    from services.interactive_sync_episodes import suggest_episodes

    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, payload.revision)
        check_selection(session, payload.selection_version)
        edits = [(deepcopy(mapping_row(session, edit.row_id)), edit.item) for edit in payload.edits]
    return suggest_episodes(cfg, edits)


@router.get("/{sid}/mapping-search")
def mapping_search(sid: str, request: Request, revision: int = Query(ge=0),
                   row_id: str = Query(min_length=1, max_length=128), q: str = Query(min_length=2, max_length=200),
                   catalog: str = Query(default="destination", pattern="^(destination|tmdb|plex_library)$")):
    from services.interactive_sync_mapping import search_candidates

    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, revision)
        row = deepcopy(mapping_row(session, row_id))
    return search_candidates(cfg, {**row, "pair_id": session.pair_id}, q, catalog=catalog)


@router.get("/{sid}/mapping-parts")
def mapping_parts(sid: str, request: Request, revision: int = Query(ge=0),
                  row_id: str = Query(min_length=1, max_length=128), simkl_id: str = Query(min_length=1, max_length=32)):
    from services.interactive_sync_mapping import anime_parts

    cfg = load_config()
    with svc.LOCK:
        session = get_session(sid, request, cfg)
        check_revision(session, revision)
        row = deepcopy(mapping_row(session, row_id))
    return anime_parts(cfg, row, simkl_id)


@router.delete("/{sid}")
def discard(sid: str, request: Request):
    with svc.LOCK:
        session = get_session(sid, request, load_config())
        if session.status in ("reading", "applying"):
            raise HTTPException(409, "Wait for the current operation to finish")
        session.close()
        del svc.SESSIONS[sid]
        return {"ok": True}
