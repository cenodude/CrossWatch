# services/sync_supervisor.py
# CrossWatch - Supervise one sync worker and route its events
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from typing import TYPE_CHECKING

from cw_platform import change_signal, config_base, connection_status
from cw_platform.log_context import log_pair_id
from cw_platform.run_control import SYNC_MEMORY_ERROR, SyncCancelled, cancel_requested, raise_if_cancelled
from services.sync_execution import update_review

if TYPE_CHECKING:
    from cw_platform.orchestrator._interactive import InteractivePlan

_ROOT = Path(__file__).resolve().parents[1]
_STOPPING = threading.Event()
_EXIT_TIMEOUT = 10


def startup():
    _STOPPING.clear()


def shutdown(thread, timeout=8):
    _STOPPING.set()
    if thread is not None and thread.is_alive():
        thread.join(timeout)


def _watch(run_id, send, done):
    while not done.wait(0.1):
        if _STOPPING.is_set() or cancel_requested(run_id):
            try:
                send("cancel", None)
            except (OSError, ValueError):
                return
            return


def _launch():
    env = dict(os.environ, CONFIG_BASE=str(config_base.CONFIG_BASE().resolve()), PYTHONUNBUFFERED="1",
               CW_SYNC_BOOT_ID=connection_status._BOOT_ID)
    for key in ("CW_RUN_ID", "CW_PAIR_KEY", "CW_PAIR_SCOPE", "CW_SYNC_PAIR", "CW_PAIR", "CW_PAIR_SRC",
                "CW_PAIR_DST", "CW_PAIR_MODE", "CW_PAIR_FEATURE"):
        env.pop(key, None)
    if env.get("CROSSWATCH_DB"):
        env["CROSSWATCH_DB"] = str(Path(env["CROSSWATCH_DB"]).resolve())
    return subprocess.Popen([sys.executable, "-m", "cw_platform.sync_worker"], cwd=_ROOT, env=env,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))


class Pacing:
    def __init__(self):
        self.simkl = ExitStack()
        self.movieparadise_slots = []

    def close(self):
        from cw_platform import movieparadise_http

        self.simkl.close()
        while self.movieparadise_slots:
            movieparadise_http._account(self.movieparadise_slots.pop()).write_lock.release()

    def handle(self, kind, args):
        from cw_platform import bingebase_http, movieparadise_http, simkl_http, trakt_http

        if kind == "bingebase_block":
            return bingebase_http.current_waits(*args)
        if kind == "bingebase_quota":
            bingebase_http.record_response(*args)
            return True
        if kind == "movieparadise_waits":
            return movieparadise_http.current_waits(*args)
        if kind == "movieparadise_response":
            movieparadise_http.record_response(*args)
            return True
        if kind == "movieparadise_capabilities":
            movieparadise_http.record_capabilities(*args)
            return True
        if kind == "movieparadise_write":
            key, acquire = args
            lock = movieparadise_http._account(key).write_lock
            if acquire:
                if not lock.acquire(blocking=False):
                    return False
                self.movieparadise_slots.append(key)
            elif key in self.movieparadise_slots:
                self.movieparadise_slots.remove(key)
                lock.release()
            return True
        if kind == "trakt":
            return trakt_http.reserve_request(*args)
        if kind == "trakt_block":
            trakt_http.block_request(*args)
            return True
        if kind == "mdblist_daily":
            from providers.sync.mdblist._auth import daily_blocked_until

            return daily_blocked_until(*args)
        if kind == "mdblist_quota":
            from providers.sync.mdblist._auth import observe_quota

            observe_quota(*args)
            return True
        if kind == "wetrakr_quota":
            from providers.auth._auth_WETRAKR import observe_quota

            observe_quota(*args)
            return True
        if kind == "wetrakr_block":
            from providers.sync.wetrakr._common import blocked_until

            return blocked_until(*args)
        if kind == "simkl_quota":
            from providers.sync.simkl._common import observe_quota

            observe_quota(args[0], tuple(args[1]))
            return True
        if kind == "simkl":
            from providers.sync.simkl._common import SIMKLQuotaError

            try:
                self.simkl.enter_context(simkl_http.request_gate(*args))
            except SIMKLQuotaError as exc:
                return exc.until
            return 0
        if kind == "simkl_done":
            from providers.sync.simkl._common import block_quota

            token, until = args
            if until > time.time():
                block_quota(simkl_http.token_key(token), until - time.time())
            simkl_http.invalidate_outcome(token)
            self.simkl.close()
            return True
        raise RuntimeError("Unknown worker message")


def _with_pair(pair, call, *args):
    token = log_pair_id.set(str(pair or ""))
    try:
        call(*args)
    finally:
        log_pair_id.reset(token)


def supervise(job, progress, log, interactive: InteractivePlan | None = None):
    run_id = job["run_id"]
    raise_if_cancelled(run_id)
    if _STOPPING.is_set():
        raise SyncCancelled()
    done = threading.Event()
    writes = threading.Lock()
    pacing = Pacing()
    ready = False
    terminal = None
    exited_slowly = False
    proc = _launch()

    try:
        stdin, stdout = proc.stdin, proc.stdout
        if stdin is None or stdout is None:
            raise RuntimeError("Sync worker communication pipes unavailable")

        def send(kind, value):
            with writes:
                stdin.write(json.dumps([run_id, kind, value]).encode() + b"\n")
                stdin.flush()

        stdin.write(json.dumps(job, separators=(",", ":")).encode() + b"\n")
        stdin.flush()
        monitor = threading.Thread(target=_watch, args=(run_id, send, done), name="sync-cancel", daemon=True)
        monitor.start()
        for line in stdout:
            received, kind, value = json.loads(line)
            if received != run_id:
                raise RuntimeError("Unexpected sync worker message")
            if kind == "ready":
                if ready or not isinstance(value, list) or len(value) != 1 or not isinstance(value[0], int):
                    raise RuntimeError("Invalid worker startup")
                ready = True
                send("reply", not (_STOPPING.is_set() or cancel_requested(run_id)))
            elif not ready and kind not in ("error", "memory_error"):
                raise RuntimeError("Worker did not acquire the run lock")
            elif kind == "progress":
                line, pair = value if isinstance(value, list) else (value, "")
                _with_pair(pair, progress, line)
            elif kind == "log":
                tag, line, *pair = value
                _with_pair(pair[0] if pair else "", log, tag, line)
            elif kind == "change":
                if value == "tracker":
                    from services.tracker_inventory import wake

                    wake()
                change_signal.notify(value)
            elif kind == "review":
                if interactive is None or interactive.on_progress is None:
                    raise RuntimeError("Unexpected sync worker review progress")
                interactive.on_progress(value)
            elif kind == "feature":
                if interactive is None or interactive.on_result is None:
                    raise RuntimeError("Unexpected sync worker feature result")
                interactive.on_result(*value)
            elif kind == "review_state":
                if interactive is None or interactive.preview:
                    raise RuntimeError("Unexpected sync worker review state")
                update_review(interactive, value)
            elif kind in ("result", "error", "memory_error", "cancelled"):
                terminal = kind, value
                done.set()
                break
            else:
                send("reply", pacing.handle(kind, value))
        try:
            code = proc.wait(timeout=_EXIT_TIMEOUT)
        except subprocess.TimeoutExpired as exc:
            proc.kill()
            proc.wait()
            if not terminal:
                raise RuntimeError("Sync worker did not exit after its final message. Check Events before retrying.") from exc
            code = 0
            exited_slowly = True
        if terminal and terminal[0] == "memory_error":
            raise MemoryError(SYNC_MEMORY_ERROR)
        if terminal and terminal[0] == "error":
            raise RuntimeError(terminal[1])
        if code or not terminal:
            raise RuntimeError(f"Sync worker interrupted (exit {code}). Check Events before retrying.")
        if terminal[0] == "cancelled":
            raise SyncCancelled()
        result, review = terminal[1]
        if review is not None:
            update_review(interactive, review)
        return result
    finally:
        done.set()
        pacing.close()
        for stream in (proc.stdin, proc.stdout):
            if stream is None:
                continue
            try:
                stream.close()
            except OSError:
                pass
        try:
            proc.wait(timeout=16)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        if ready:
            connection_status.bust_status()
        if ready and ((proc.returncode and not exited_slowly) or not terminal or terminal[0] != "result") and not (interactive and interactive.preview):
            _finish_interrupted(run_id, bool(terminal and terminal[0] == "cancelled"))


def _finish_interrupted(run_id, cancelled):
    from cw_platform.event_archive.db import get_conn

    try:
        conn = get_conn()
        if conn is not None:
            with conn:
                conn.execute("UPDATE sync_runs SET status=?, finished_at=? WHERE run_id=? AND status='running'",
                             ("cancelled" if cancelled else "failed", int(time.time()), run_id))
    except Exception:
        logging.getLogger(__name__).exception("Failed to close interrupted sync %s", run_id)
