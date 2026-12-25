# services/plex_cloud_worker.py
# CrossWatch - Background writer for queued Plex cloud history
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
import logging
import sqlite3
import threading
import time
from types import SimpleNamespace
from typing import Any

from cw_platform.pair_scope import pair_feature_scope
from cw_platform.provider_instances import build_provider_config_view, instance_exists, normalize_instance_id
from cw_platform.value_coercion import coerce_bool
from providers.sync.plex import _cloud_queue, _discover_history as cloud

_LOG = logging.getLogger("crosswatch.plex_cloud")

IDLE = 15.0
BUSY_WAIT = 5.0
FAILURE_WAIT = 60.0
ACCOUNT_WAIT = 900.0
SLICE = 10
WRITER_TITLES = 50
MAX_ATTEMPTS = 5

ConfigLoader = Callable[[], Mapping[str, Any]]

_LOCK = threading.Lock()
_STOP = threading.Event()
_THREAD: threading.Thread | None = None


def _pairs_by_scope(cfg: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    from services.pair_state import _scope_pairs

    return {pair_feature_scope(cfg, pair, "history", index): pair for index, pair in _scope_pairs(cfg)}


def _source(pair: Mapping[str, Any], instance: str) -> tuple[str, str]:
    ends = [(str(pair.get(side) or "").strip().upper(), normalize_instance_id(pair.get(f"{side}_instance"))) for side in ("source", "target")]
    others = [end for end in ends if end != ("PLEX", instance)]
    return others[0] if others else ("PLEX", instance)


def _adapter(cfg: Mapping[str, Any], instance: str) -> SimpleNamespace:
    plex = dict(build_provider_config_view(dict(cfg), "PLEX", instance).get("plex") or {})
    plex["history"] = {**(plex.get("history") or {}), "discover_fallback": True}
    return SimpleNamespace(config={"plex": plex}, client=SimpleNamespace())


def _waiting(queue: _cloud_queue.CloudQueue) -> int:
    try:
        return queue.count()
    except (OSError, sqlite3.Error) as exc:
        _LOG.warning("Plex cloud queue could not be read: %s", type(exc).__name__)
        return 0


class Worker:
    def __init__(self, load_config: ConfigLoader):
        self.load_config = load_config
        self.writers: dict[str, tuple[cloud.Writer, str]] = {}
        self.waits: dict[str, float] = {}
        self.titles: dict[str, int] = {}
        self.last = ""
        self.deferred: dict[str, float] = {}

    def close(self) -> None:
        for account in list(self.writers):
            self._drop_writer(account)

    def _drop_writer(self, account: str) -> None:
        held = self.writers.pop(account, None)
        self.titles.pop(account, None)
        if held:
            held[0].close()

    def _writer(self, account: str, cfg: Mapping[str, Any], instance: str) -> cloud.Writer:
        adapter = _adapter(cfg, instance)
        token = str(adapter.config["plex"].get("account_token") or "")
        held = self.writers.get(account)
        if held and held[1] == token and self.titles.get(account, 0) < WRITER_TITLES:
            return held[0]
        self._drop_writer(account)
        writer = cloud.Writer(adapter)
        writer.cancel = lambda: None
        self.writers[account] = (writer, token)
        return writer

    def run_once(self) -> float:
        queues = [queue for queue in _cloud_queue.stored() if _waiting(queue)]
        if not queues:
            self.close()
            return IDLE
        cfg = self.load_config()
        pairs = _pairs_by_scope(cfg)
        queues.sort(key=lambda queue: (queue.path.name <= self.last, queue.path.name))
        now = time.time()
        waits = [IDLE]
        for queue in queues:
            try:
                meta = queue.meta()
                manual = meta.get("scope") == _cloud_queue.MANUAL
                pair = {} if manual else pairs.get(meta.get("scope", ""))
                if pair is None or manual and not instance_exists(cfg, "PLEX", meta.get("instance")):
                    queue.discard()
                    continue
                if not coerce_bool(pair.get("enabled", True), True):
                    continue
                account = meta["account"]
                blocked = self.waits.get(account, 0.0) - now
                if blocked > 0:
                    waits.append(blocked)
                    continue
                self.last = queue.path.name
                wait = self._drain(queue, cfg, pair, account, normalize_instance_id(meta.get("instance")))
            except (OSError, sqlite3.Error, KeyError, ValueError) as exc:
                _LOG.warning("Plex cloud queue could not be processed: %s", type(exc).__name__)
                continue
            if wait <= 0:
                return 0.0
            self.waits[account] = time.time() + wait
            waits.append(wait)
        return min(waits)

    def _drain(self, queue: _cloud_queue.CloudQueue, cfg: Mapping[str, Any], pair: Mapping[str, Any], account: str, instance: str) -> float:
        writer = self._writer(account, cfg, instance)
        try:
            uuid = writer._account()
        except cloud.CloudError:
            self._drop_writer(account)
            return ACCOUNT_WAIT if not writer.token or writer.account_error == "plex_discover_account_token_required" else FAILURE_WAIT
        if uuid != account:
            self._drop_writer(account)
            queue.discard()
            return 0.0
        if account not in self.titles:
            writer.repair_pending()
            writer.account_error = ""
        for _ in range(SLICE):
            if _STOP.is_set():
                return IDLE
            row = queue.next()
            if row is None:
                break
            signature = row["signature"]
            again = self.deferred.get(signature, 0.0) - time.time()
            if again > 0:
                return again
            self.deferred.pop(signature, None)
            self.titles[account] = self.titles.get(account, 0) + 1
            writer.history_rows = None
            writer.history_pages = 0
            if writer.blocked_until <= time.time():
                writer.blocked_until = 0.0
            outcome = writer.add(row["item"], row["epoch"])
            if outcome in {"dated", "present", "cached"}:
                queue.finish(signature)
                self._record(row, pair, instance)
            elif outcome in {"plex_discover_busy", "plex_discover_disabled"}:
                return BUSY_WAIT
            elif outcome == "plex_discover_rate_limited":
                return max(1.0, writer.blocked_until - time.time())
            elif outcome == "plex_discover_account_token_required":
                if not self._login_works(writer, account):
                    self._drop_writer(account)
                    return ACCOUNT_WAIT
                self._retry_later(queue, row, outcome, pair, instance)
                return FAILURE_WAIT
            elif outcome == "plex_discover_date_pending":
                queue.postpone(signature, attempt=False)
                self.deferred[signature] = time.time() + FAILURE_WAIT
            elif outcome in cloud.DEFERRED_REASONS or outcome == "plex_discover_endpoint_unavailable":
                if self._retry_later(queue, row, outcome, pair, instance):
                    return max(FAILURE_WAIT, writer.blocked_until - time.time())
            else:
                self._give_up(queue, row, outcome, pair, instance)
        if queue.count() == 0:
            _LOG.info("Plex cloud history queue finished")
            self._changed(instance)
            return IDLE
        return 0.0

    def _login_works(self, writer: cloud.Writer, account: str) -> bool:
        writer.account_error = ""
        writer.uuid = ""
        try:
            return writer._account() == account
        except cloud.CloudError:
            return False

    def _retry_later(self, queue: _cloud_queue.CloudQueue, row: Mapping[str, Any], outcome: str, pair: Mapping[str, Any], instance: str) -> bool:
        if row["attempts"] + 1 >= MAX_ATTEMPTS:
            self._give_up(queue, row, outcome, pair, instance)
            return False
        queue.postpone(row["signature"])
        return True

    def _give_up(self, queue: _cloud_queue.CloudQueue, row: Mapping[str, Any], outcome: str, pair: Mapping[str, Any], instance: str) -> None:
        if pair:
            queue.finish(row["signature"], outcome)
            return
        queue.finish(row["signature"])
        self._record_failure(row, outcome, instance)

    def _record_failure(self, row: Mapping[str, Any], outcome: str, instance: str) -> None:
        try:
            from cw_platform.event_archive.recorder import _item_fields, compact_ids, make_event, record_events

            item = row["item"]
            record_events([make_event(
                event_type="write_failed", operation="add", severity="error", feature="history", source_kind="editor",
                destination_provider="PLEX", destination_instance=instance, item_key=item.get("_cw_queue_key"),
                reason_code=outcome, reason=outcome, detail={"ids": compact_ids(item)}, hash_extra=time.time_ns(), **_item_fields(item),
            )])
        except Exception as exc:
            _LOG.warning("Plex cloud history failure could not be recorded: %s", type(exc).__name__)

    def _record(self, row: Mapping[str, Any], pair: Mapping[str, Any], instance: str) -> None:
        try:
            from cw_platform.event_archive.recorder import _item_fields, compact_ids
            from cw_platform.event_archive.titles import record_successes

            item = row["item"]
            record_successes(None, run_id=row["run_id"], feature="history", op="add", source=_source(pair, instance),
                             destination=("PLEX", instance),
                             items=[{**_item_fields(item), "key": item.get("_cw_queue_key"), "ids": compact_ids(item)}])
        except Exception as exc:
            _LOG.warning("Plex cloud history event could not be recorded: %s", type(exc).__name__)

    def _changed(self, instance: str) -> None:
        try:
            from services.playback_progress import get_service

            get_service().mark_stale("PLEX", instance)
        except Exception as exc:
            _LOG.warning("Plex change could not be announced: %s", type(exc).__name__)


def _loop(load_config: ConfigLoader) -> None:
    worker = Worker(load_config)
    delay = IDLE
    while not _STOP.wait(delay):
        try:
            delay = min(IDLE, worker.run_once())
        except Exception:
            _LOG.exception("Plex cloud worker failed")
            delay = FAILURE_WAIT
    worker.close()


def start(load_config: ConfigLoader) -> bool:
    global _THREAD
    with _LOCK:
        if _THREAD is not None and _THREAD.is_alive():
            return False
        _STOP.clear()
        _THREAD = threading.Thread(target=_loop, args=(load_config,), name="plex-cloud-history", daemon=True)
        _THREAD.start()
        return True


def stop() -> None:
    _STOP.set()
    if _THREAD is not None:
        _THREAD.join(timeout=2)


def _counted() -> Iterator[tuple[dict[str, str], int]]:
    for queue in _cloud_queue.stored():
        try:
            meta, count = queue.meta(), queue.count()
        except (OSError, sqlite3.Error):
            continue
        if count:
            yield meta, count


def status(cfg: Mapping[str, Any]) -> dict[str, dict[str, int]]:
    queues = list(_counted())
    if not queues:
        return {}
    pairs = _pairs_by_scope(cfg)
    counts: dict[str, int] = {}
    accounts: dict[str, set[str]] = {}
    totals: dict[str, int] = {}
    for meta, count in queues:
        account = meta.get("account", "")
        pair_id = str((pairs.get(meta.get("scope", "")) or {}).get("id") or "")
        if not pair_id and meta.get("scope") != _cloud_queue.MANUAL:
            continue
        totals[account] = totals.get(account, 0) + count
        if pair_id:
            counts[pair_id] = counts.get(pair_id, 0) + count
            accounts.setdefault(pair_id, set()).add(account)
    return {pair_id: {"count": count, "seconds": eta(max(totals[account] for account in accounts[pair_id]))}
            for pair_id, count in counts.items()}


def manual_status(instance: str) -> dict[str, int]:
    queues = list(_counted())
    held = next(((meta, count) for meta, count in queues if meta.get("scope") == _cloud_queue.MANUAL and meta.get("instance") == instance), None)
    if held is None:
        return {}
    total = sum(count for meta, count in queues if meta.get("account") == held[0].get("account"))
    return {"count": held[1], "seconds": eta(total)}


def cancel_manual(instance: str) -> int:
    queue = _cloud_queue.CloudQueue(_cloud_queue.queue_path(_cloud_queue.MANUAL, instance))
    try:
        removed = queue.count()
    except sqlite3.DatabaseError as exc:
        if type(exc) is not sqlite3.DatabaseError:
            raise
        return 0
    queue.discard()
    return removed


def eta(count: int) -> int:
    return -(-int(count) // cloud.EDITS_PER_WINDOW) * cloud.EDIT_WINDOW


def cancel(cfg: Mapping[str, Any], pair_id: str) -> int:
    pairs = _pairs_by_scope(cfg)
    removed = 0
    for queue in _cloud_queue.stored():
        try:
            pair = pairs.get(queue.meta().get("scope", "")) or {}
            if str(pair.get("id") or "") != str(pair_id):
                continue
            removed += queue.count()
        except sqlite3.DatabaseError as exc:
            if type(exc) is not sqlite3.DatabaseError:
                raise
            continue
        queue.discard()
    return removed
