# cw_platform/sync_worker.py
# CrossWatch - Single-run sync subprocess and private control channel
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
import queue
import sys
import threading
import time
from contextlib import ExitStack

import urllib3

from cw_platform.run_control import SyncCancelled, request_cancel, raise_if_cancelled


class Channel:
    def __init__(self, source, output, run_id):
        self.source = source
        self.output = output
        self.run_id = run_id
        self.writes = threading.Lock()
        self.requests = threading.Lock()
        self.replies = queue.Queue()
        self.closed = threading.Event()
        self.finished = False

    def listen(self):
        try:
            for line in self.source:
                run_id, kind, value = json.loads(line)
                if run_id != self.run_id:
                    break
                if kind == "cancel":
                    request_cancel(self.run_id)
                elif kind == "reply":
                    self.replies.put(value)
                else:
                    break
        finally:
            self.closed.set()
            request_cancel(self.run_id, reason="parent_lost")
            self.replies.put(None)
            time.sleep(15)
            os._exit(1)

    def send(self, kind, value):
        data = json.dumps([self.run_id, kind, value], default=str, separators=(",", ":")).encode() + b"\n"
        with self.writes:
            if self.finished:
                return
            if self.closed.is_set():
                raise SyncCancelled()
            try:
                self.output.write(data)
                self.output.flush()
                if kind in ("result", "error", "cancelled", "memory_error"):
                    self.finished = True
                    self.replies.put(None)
            except OSError:
                raise SyncCancelled() from None

    def request(self, kind, *args):
        with self.requests:
            if self.finished:
                raise SyncCancelled()
            self.send(kind, args)
            value = self.replies.get()
            if value is None:
                raise SyncCancelled()
            return value


def run(job, channel):
    from _logging import log
    from cw_platform import change_signal, config_base, connection_status, simkl_http, trakt_http
    from cw_platform.event_archive.recorder import run_trigger
    from cw_platform.log_context import log_pair_id, log_run_id
    from cw_platform.memory_release import clear_caches
    from cw_platform.tracker_store import add_item_listener
    from providers.sync import _log
    from services.sync_execution import execute, open_review, review_result

    log_run_id.set(channel.run_id)
    run_trigger.set(job["trigger"])

    def forward(tag, line):
        channel.send("log", [tag, line, log_pair_id.get()])

    _log.worker_log = forward
    log.set_hook(lambda ctx, level, msg, line, extra: forward(ctx.get("module") or "SYNC", line))
    change_signal.subscribe(lambda kind: channel.send("change", kind))
    tracker_changed = threading.Event()
    add_item_listener(tracker_changed.set)
    trakt_http.worker_request = simkl_http.worker_request = channel.request
    connection_status.worker_request = channel.request
    with ExitStack() as stack:
        stack.callback(lambda: channel.send("change", "tracker") if tracker_changed.is_set() else None)
        stack.callback(clear_caches)
        cfg = job["config"]
        config_base.set_sync_config_snapshot(cfg)
        plan = open_review(job["review"], cfg, stack, channel.send) if job["review"] else None
        if plan is not None and not plan.preview:
            stack.callback(lambda: channel.send("review_state", review_result(plan)))

        def progress(line):
            channel.send("progress", [line, log_pair_id.get()])

        raise_if_cancelled(channel.run_id)
        if plan is not None and plan.preview:
            from cw_platform.orchestrator import Orchestrator

            manager = Orchestrator(cfg, on_progress=progress, interactive=plan)
            result = manager.run(dry_run=True, pair_scope_ids=job["pair_scope_ids"], write_state_json=False)
        else:
            result = execute(job, progress, plan)
        return result, review_result(plan) if plan is not None and plan.preview else None


def main():
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    output = os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)
    source = os.fdopen(os.dup(0), "rb")
    job = json.loads(source.readline())
    channel = Channel(source, output, job["run_id"])
    threading.Thread(target=channel.listen, name="sync-control", daemon=True).start()
    from cw_platform.local_db.operation_lock import exclusive_operation

    try:
        with exclusive_operation(kind="sync", grace=0.1):
            if not channel.request("ready", os.getpid()):
                raise SyncCancelled()
            result = run(job, channel)
            channel.send("result", result)
    except SyncCancelled:
        if not channel.closed.is_set():
            channel.send("cancelled", None)
    except MemoryError:
        channel.send("memory_error", None)
        return 1
    except Exception as exc:
        channel.send("error", str(exc))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
