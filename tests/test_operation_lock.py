# tests/test_operation_lock.py
# CrossWatch - Sync lock seen by background tracker writers in other processes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from cw_platform.local_db.operation_lock import exclusive_operation, operation_busy

pytestmark = pytest.mark.real_operation_lock

REPO = Path(__file__).resolve().parents[1]
HOLD = (
    "import sys\n"
    "from cw_platform.local_db.operation_lock import exclusive_operation\n"
    "with exclusive_operation(sys.argv[1]):\n"
    "    print('held', flush=True)\n"
    "    sys.stdin.readline()\n"
)


@pytest.fixture()
def other_process(config_base):
    proc = subprocess.Popen([sys.executable, "-c", HOLD, str(config_base)], cwd=REPO,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        assert proc.stdout is not None and proc.stdout.readline().strip() == "held"
        yield proc
    finally:
        if proc.stdin is not None:
            proc.stdin.write("\n")
            proc.stdin.close()
        proc.wait(10)


def test_a_free_lock_reads_idle_and_stays_free(config_base):
    assert not operation_busy(config_base)
    with exclusive_operation(config_base):
        pass


def test_a_sync_in_another_process_reads_busy(config_base, other_process):
    assert operation_busy(config_base)
    assert operation_busy()


def test_a_short_hold_does_not_fail_a_caller_that_does_not_wait(config_base):
    held, release = threading.Event(), threading.Event()

    def hold():
        with exclusive_operation(config_base, grace=0):
            held.set()
            release.wait(5)

    thread = threading.Thread(target=hold)
    thread.start()
    assert held.wait(5)
    threading.Timer(0.1, release.set).start()
    with exclusive_operation(config_base):
        pass
    thread.join(5)


def test_a_caller_that_does_not_wait_still_fails_on_a_running_sync(config_base, other_process):
    with pytest.raises(RuntimeError, match="database_operation_busy"):
        with exclusive_operation(config_base):
            pass


def test_tracker_automation_pauses_for_a_sync_in_another_process(config_base, other_process, monkeypatch):
    from api import syncAPI
    from services import tracker_automation, tracker_import

    monkeypatch.setattr(tracker_import, "busy", lambda: False)
    monkeypatch.setattr(syncAPI, "_is_sync_running", lambda: False)
    assert tracker_automation.busy()
