"""What the recorder tells systemd (`market_tape/recorder/notify.py`), heard by a
socket that stands for it: the real recorder in a process of its own against a
local venue, with its writer, its reader or the venue stopped in turn."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from market_tape import record
from tests.market_tape.fake_bybit import FakeBybit

#: Three of the reader's journal reports, the slowest thing a beat waits for: a recorder that lives is heard within it.
QUIET_SECONDS = 6.0
#: In the recorder's process: its writer stands still while `$HANG_WRITER` exists,
#: as one stuck in a write does, and its status write fails while `$FAIL_STATUS` does.
SITE = """
import os, time
import market_tape.storage as storage
import market_tape.recorder.core as core
_append, _status = storage.SegmentWriter.append, core.atomic_json
def append(self, row):
    while os.path.exists(os.environ["HANG_WRITER"]):
        time.sleep(0.05)
    return _append(self, row)
def status(path, payload):
    if os.path.exists(os.environ["FAIL_STATUS"]):
        raise OSError(28, "No space left on device")
    return _status(path, payload)
storage.SegmentWriter.append, core.atomic_json = append, status
"""


class Systemd:
    """The service manager's end of `NOTIFY_SOCKET`."""

    def __init__(self, path: Path) -> None:
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.socket.bind(str(path))

    def heard(self, seconds: float, until: str | None = None) -> list[str]:
        """What is said within `seconds`, or up to the first `until`."""

        said: list[str] = []
        deadline = time.monotonic() + seconds
        while (left := deadline - time.monotonic()) > 0:
            self.socket.settimeout(left)
            with contextlib.suppress(TimeoutError):
                said.append(self.socket.recv(4096).decode())
                if said[-1] == until:
                    break
        return said


@dataclass
class Running:
    process: subprocess.Popen[bytes]
    systemd: Systemd
    root: Path
    hang: Path
    full: Path
    log: Path

    def status(self) -> dict[str, Any]:
        return json.loads((self.root / "status.json").read_text())


@pytest.fixture
def venue() -> Iterator[FakeBybit]:
    with FakeBybit() as venue:
        yield venue


@pytest.fixture
def running(tmp_path: Path, venue: FakeBybit) -> Iterator[Running]:
    site = tmp_path / "site"
    site.mkdir()
    (site / "sitecustomize.py").write_text(SITE, encoding="utf-8")
    root, hang, full = tmp_path / "bybit-linear", tmp_path / "hang", tmp_path / "full"
    systemd = Systemd(tmp_path / "notify")
    repo = str(Path(record.__file__).resolve().parents[1])
    config = venue.config(tmp_path / "capture.toml")
    process = subprocess.Popen(
        [sys.executable, "-m", "market_tape", "record", "--config", str(config), "--root", str(root)],
        env={
            **os.environ,
            "PYTHONPATH": f"{site}{os.pathsep}{repo}",
            "NOTIFY_SOCKET": str(tmp_path / "notify"),
            "HANG_WRITER": str(hang),
            "FAIL_STATUS": str(full),
        },
        stdout=subprocess.DEVNULL,
        stderr=(tmp_path / "log").open("wb"),
        start_new_session=True,
    )
    try:
        yield Running(process, systemd, root, hang, full, tmp_path / "log")
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(10.0)


def beats(running: Running) -> bool:
    return running.systemd.heard(QUIET_SECONDS, until="WATCHDOG=1")[-1:] == ["WATCHDOG=1"]


def wait_until(ready: Callable[[], bool], seconds: float = 20.0) -> None:
    deadline = time.monotonic() + seconds
    while not ready():
        assert time.monotonic() < deadline, "what the test waits for never came"
        time.sleep(0.05)


def test_the_recorder_says_it_is_up_then_that_it_lives_then_that_it_stops(running: Running) -> None:
    said = running.systemd.heard(20.0, until="WATCHDOG=1")
    assert said == ["READY=1", "WATCHDOG=1"]
    wait_until(lambda: running.status()["written_rows"] > 0)
    assert beats(running)
    running.process.send_signal(signal.SIGTERM)
    assert running.systemd.heard(20.0, until="STOPPING=1")[-1] == "STOPPING=1"
    assert running.process.wait(30.0) == 0
    assert "WATCHDOG=1" not in running.systemd.heard(0.5), "a recorder that stops has nothing to promise"


def test_a_recorder_started_with_no_stderr_records(tmp_path: Path, venue: FakeBybit) -> None:
    root = tmp_path / "bybit-linear"
    command = [sys.executable, "-m", "market_tape", "record", "--config", str(venue.config(tmp_path / "c.toml")), "--root", str(root)]
    environment = {**os.environ, "PYTHONPATH": str(Path(record.__file__).resolve().parents[1])}
    process = subprocess.Popen(["sh", "-c", 'exec "$@" 2>&-', "sh", *command], env=environment, start_new_session=True)
    try:
        status = root / "status.json"
        wait_until(lambda: process.poll() is not None or status.exists() and json.loads(status.read_text())["written_rows"] > 0)
        process.terminate()
        assert process.wait(30.0) == 0
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)


def test_a_writer_that_hangs_is_not_vouched_for_and_one_that_goes_on_is(running: Running) -> None:
    assert beats(running)
    wait_until(lambda: running.status()["written_rows"] > 0)
    running.hang.touch()
    time.sleep(0.5)
    running.systemd.heard(0.3)  # what was on its way
    written = running.status()["written_rows"]
    assert running.systemd.heard(QUIET_SECONDS) == []
    # Nothing else shows it: the process is up and its heartbeat is fresh.
    assert running.process.poll() is None and time.time_ns() - running.status()["recorded_at_ns"] < 2 * 10**9
    assert running.status()["written_rows"] == written and running.status()["queued_frames"] > 0
    running.hang.unlink()
    assert beats(running)

    # What systemd does to one that stays silent, and what is left to say where it stood.
    running.hang.touch()
    time.sleep(0.5)
    running.process.send_signal(signal.SIGABRT)
    assert running.process.wait(10.0) == -signal.SIGABRT
    assert "in _write_loop" in running.log.read_text()


def test_a_reader_that_hangs_is_not_vouched_for(running: Running) -> None:
    assert beats(running)
    wait_until(lambda: running.status()["written_rows"] > 0)
    reader = running.status()["reader_pid"]
    os.kill(reader, signal.SIGSTOP)
    time.sleep(0.5)
    running.systemd.heard(0.3)
    assert running.systemd.heard(QUIET_SECONDS) == []
    os.kill(reader, signal.SIGCONT)
    assert beats(running)


def test_a_venue_outage_does_not_trip_the_watchdog(running: Running, venue: FakeBybit) -> None:
    assert beats(running)
    wait_until(lambda: running.status()["written_rows"] > 0)
    venue.down()
    wait_until(lambda: not any(shard["connected"] for shard in running.status()["shards"]))
    time.sleep(0.5)
    running.systemd.heard(0.3)
    for _ in range(3):
        assert beats(running), "a restart does not mend a venue"


def test_a_disk_that_refuses_the_status_does_not_trip_the_watchdog(running: Running) -> None:
    assert beats(running)
    running.full.touch()
    time.sleep(0.5)
    running.systemd.heard(0.3)
    for _ in range(3):
        assert beats(running), "a restart does not make room"
