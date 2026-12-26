"""The recorder repairing its own hours from the raw journal, off the hot path.

An hour that lost frames on the way to the tape (an overrun, a full disk) is
marked as it happens (`Repairs.mark`), one a killed recorder left unfinished as
the next one starts (`market_tape/recorder/journal.py::adopt_killed`,
`storage.Compressor`). The mark is a file in the hour's own directory
(`storage.mark_repair`), written by a thread that waits for nothing else, and an
hour that holds one does not pack. Once a
marked hour is over and nothing of it is still on its way to the disk, the
`tape-repair` thread has it rebuilt in a process of its own at the lowest
priority (`python -m market_tape.renormalize --build-only`), puts the rebuilt
hour in the old one's place, and takes the mark off. The writer, the reader and
their interpreters see nothing of it.

An hour whose journal has no more to give than the tape already holds stays as
it is, as does one that has shipped by then, and one that will not build in `ATTEMPTS`, or for want of room in
`PATIENCE_SECONDS`: its mark goes, its coverage record goes on saying what it
lost, and it ships. `status.json` `raw.repairs` counts each.
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

from market_tape import raw
from market_tape.renormalize import RESULT_NAME, finish_installs, install_built, stage_of, unmark
from market_tape.storage import META_DIRECTORY, REPAIR_MARK, Manifest, mark_repair, repair_marks, utc_day_hour

#: The thread's look at the marked hours, and the wait past an hour's end
#: before one of its own is looked at.
POLL_SECONDS = 15.0
SETTLE_SECONDS = 30.0
#: Past the hour's end this long, a journal file no compression has taken is no reason to wait.
JOURNAL_WAIT_SECONDS = 900.0
#: Builds of one hour that may fail, and how long one may wait for room, before it stays as it is.
ATTEMPTS = 3
PATIENCE_SECONDS = 7_200.0
#: Free space a build asks for above the recorder's floor: the rows of every
#: symbol that stand raw at once (`renormalize.SPILL_BYTES`), and the archives.
ROOM_BYTES = 3 * 1024**3


def build_beside(root: Path, hour: str) -> subprocess.Popen[bytes]:
    """`renormalize.build` in a process of its own."""

    from market_tape.recorder.intake import package_environment

    command = [sys.executable, "-m", "market_tape.renormalize", str(root), "--hours", hour, "--build-only"]
    return subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, env=package_environment())


class Repairs:
    """`settled(day, hour)` says nothing of a finished hour is still on its way
    to the tape; `room()` is the free space above the recorder's floor."""

    def __init__(
        self,
        root: Path,
        manifest: Manifest,
        *,
        settled: Callable[[str, str], bool],
        room: Callable[[], int],
        build: Callable[[Path, str], Any] = build_beside,
    ) -> None:
        self.root = root
        self.manifest = manifest
        self.settled = settled
        self.room = room
        self.build = build
        self.lock = threading.Lock()
        #: Under `lock`: hours to mark, and why.
        self.wanted: dict[tuple[str, str], str] = {}
        #: Every hour (`ns // HOUR_NS`) this recorder has asked to be marked: a
        #: full disk asks once a frame.
        self.asked: set[int] = set()
        self.wake = threading.Event()
        self.unwritten = threading.Event()
        self.stopping = False
        self.process: Any = None
        self.failures: dict[str, int] = {}
        self.waiting_since: dict[str, float] = {}
        self.running: str | None = None
        #: The hours marked, as the thread's last look found them: the status
        #: tick reads this and walks nothing.
        self.marked: list[str] = []
        self.repaired = 0
        self.kept = 0
        self.last: dict[str, Any] | None = None
        self.thread = threading.Thread(target=self._run, name="tape-repair", daemon=True)
        #: A build in hand holds `thread` for as long as it takes, and `pack` ships an hour with no mark.
        self.marker = threading.Thread(target=self._mark_down, name="tape-repair-marks", daemon=True)

    def start(self) -> None:
        self.marker.start()
        self.thread.start()

    def mark(self, received_ns: int, why: str, *, span_ns: int = 0) -> None:
        """The hour of `received_ns`, and of `span_ns` before it, lost frames on
        the way to the tape. Called from the hot threads: the file is the repair
        thread's to write."""

        news = {received_ns // raw.HOUR_NS, (received_ns - span_ns) // raw.HOUR_NS} - self.asked
        if not news:
            return
        with self.lock:
            self.asked |= news
            for hour in news:
                self.wanted[utc_day_hour(hour * raw.HOUR_NS)] = why
        self.unwritten.set()
        self.wake.set()

    def _mark_down(self) -> None:
        while not self.stopping:
            self.unwritten.wait(POLL_SECONDS)
            self.unwritten.clear()
            self.write_marks()

    def write_marks(self) -> None:
        """Put the hours asked for on disk; one the disk refuses is asked for again."""

        with self.lock:
            wanted, self.wanted = self.wanted, {}
        for (day, hour), why in wanted.items():
            try:
                mark_repair(self.root, day, hour, why)
            except OSError as exc:
                logging.warning("could not mark %sT%s for repair: %s", day, hour, exc)
                with self.lock:
                    self.wanted.setdefault((day, hour), why)

    def close(self) -> None:
        """Stop, and stop a build in hand: its hour keeps its mark for the next start."""

        self.stopping = True
        self.wake.set()
        self.unwritten.set()
        process = self.process
        if process is not None and process.poll() is None:
            process.terminate()
        if self.thread.ident is not None:
            self.thread.join(30.0)
            self.marker.join(30.0)
        self.write_marks()

    def status(self) -> dict[str, Any]:
        return {
            "marked": list(self.marked),
            "running": self.running,
            "repaired": self.repaired,
            "kept": self.kept,
            "last": self.last,
        }

    # ----------------------------------------------------------- the thread

    def _run(self) -> None:
        while not self.stopping:
            try:
                self.write_marks()
                for day, hour in self._look():
                    if self.stopping:
                        break
                    if self._due(day, hour):
                        self._repair(day, hour)
                        self._look()
            except Exception:  # the next look finds the same marks
                logging.exception("tape repair pass failed")
            self.wake.wait(POLL_SECONDS)
            self.wake.clear()

    def _look(self) -> list[tuple[str, str]]:
        marks = repair_marks(self.root)
        self.marked = [f"{day}T{hour}" for day, hour in marks]
        return marks

    def _due(self, day: str, hour: str) -> bool:
        ended_ns = raw.hour_span(f"{day}T{hour}")[1]
        over = (time.time_ns() - ended_ns) / 1e9
        if over < SETTLE_SECONDS or not self.settled(day, hour):
            return False
        directory = self.root / day / hour
        if any(path.is_file() and path.name != REPAIR_MARK and not path.name.endswith(".zst") for path in directory.rglob("*")):
            return False  # the compressor's yet
        if over >= JOURNAL_WAIT_SECONDS:
            return True
        journal = raw.hour_directory(self.root, ended_ns - 1)
        return all(path.name.endswith(".zst") for path in journal.iterdir()) if journal.is_dir() else True

    def _repair(self, day: str, hour: str) -> None:
        name = f"{day}T{hour}"
        since = self.waiting_since.setdefault(name, time.monotonic())
        if self.room() < ROOM_BYTES:
            if time.monotonic() - since >= PATIENCE_SECONDS:
                self._keep(day, hour, "there was no room to rebuild it in")
            return
        self.running = name
        started = time.monotonic()
        try:
            self.process = self.build(self.root, name)
            code = self.process.wait()
            if self.stopping:
                return
            if code != 0:
                raise RuntimeError(f"the rebuild exited {code}")
            result = json.loads((stage_of(self.root, name) / RESULT_NAME).read_bytes())
            if not install_built(self.root, self.manifest, result):
                self._keep(day, hour, result["refused"])
                return
            self.repaired += 1
            told = {key: result[key] for key in ("hour", "frames", "rows", "malformed_frames", "lost_frames", "missing")}
            self.last = {**told, "seconds": round(time.monotonic() - started, 1), "at_ns": time.time_ns()}
            logging.info("rebuilt %s from the raw journal: %s", name, json.dumps(self.last))
        except Exception as exc:  # one hour's failure is that hour's
            count = self.failures[name] = self.failures.get(name, 0) + 1
            logging.error("could not rebuild %s (%d of %d): %s", name, count, ATTEMPTS, exc)
            finish_installs(self.root, self.manifest)
            if count >= ATTEMPTS and (self.root / day / hour / META_DIRECTORY / REPAIR_MARK).exists():
                self._keep(day, hour, str(exc))
        finally:
            self.process = None
            self.running = None

    def _keep(self, day: str, hour: str, why: str) -> None:
        self.kept += 1
        self.last = {"hour": f"{day}T{hour}", "kept": why, "at_ns": time.time_ns()}
        logging.warning("%sT%s stays as it was recorded: %s", day, hour, why)
        unmark(self.root, day, hour)
