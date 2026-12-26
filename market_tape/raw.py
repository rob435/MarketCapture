"""The raw journal: a venue's exact frames on disk, before anything parses them.

```text
python -m market_tape raw SOURCE --hour YYYY-MM-DDTHH [--link N] [--events] [--limit N] [--strict]
```

The capture reader (`market_tape/reader.py`) writes every frame it reads here
as it reads it, with both receive stamps and the link that carried it, and the
link events a replay needs: each connection opened, with its URL, every
subscribe and unsubscribe text sent, every drop and every end. The recorder
writes beside it the rows its side lanes built from REST answers. Neither
waits on the recorder's writer: a full capture queue, a dead writer and a
frame no normalizer takes leave the journal whole. The normalized tape is
derived from the same frames, and `market_tape/renormalize.py` derives an hour
of it again from these files.

```text
<root>/_raw/<day>/<HH>/<stream>-<run>-<NNNNNN>.lmrj.partial   being written, by the process that holds its flock
<root>/_raw/<day>/<HH>/<stream>-<run>-<NNNNNN>.lmrj           closed
<root>/_raw/<day>/<HH>/<stream>-<run>-<NNNNNN>.lmrj.zst       compressed, verified and receipted (`raw_compressed`)
```

`<stream>` is `frames` (a reader's) or `rows` (the recorder's lanes). `<run>`
is `<started_ns>-<launch>`: the recorder's start in nanoseconds, and which of
its readers wrote the file, from 001; 000 is the recorder itself. A run's
files are numbered across its hours and roll at `FILE_BYTES` and on the UTC
hour. A frame read in the pass that crossed the hour may sit in the next
hour's first file; whoever reads an hour here looks there too.

A file is blocks, and a block is `HEAD`, its payload, and the CRC-32 of both:

| `HEAD` field | Is |
| --- | --- |
| magic, version | `LMRJ`, 1; a reader refuses a version it does not know |
| flags | `ABOUT_BLOCK`, a file's first block, outside the sequence; `LOST_BLOCK`, a statement of blocks not kept |
| length, records | the payload's bytes; the frames (or lane rows) in it |
| sequence | the block's number in its run: a hole in it is a block that is not there |
| position | the frames this run had handed the recorder before this block |
| first_ns, last_ns | the wall stamps the block's records span |

A payload is records in the reader's own event layout, `EVENT` then `length`
bytes of body, so the reader's events buffer is journalled as it stands:

| Kind | `link` | `a`, `b` | Body |
| --- | --- | --- | --- |
| `FRAME` | the connection | wall and monotonic receive stamps | the message, byte for byte, handed to the recorder in this order |
| `HELD` | the connection | the same | a message the recorder had no room for yet: journalled as it was read |
| `TAKEN` | 0 | 0 | `(link, count)` pairs: held messages handed over now, oldest first of each link |
| `DROPPED` | the connection | how many held messages were dropped, the newest one's wall stamp | |
| `OPENED` | the connection | wall and monotonic | the open as asked, JSON: `url`, `shard`, `ping` and whatever else the recorder named |
| `SENT` | the connection | wall and monotonic | the text sent |
| `FAILED`, `ENDED` | the connection | wall and monotonic | why |
| `STATS` | the connection | 0 | the link's account of itself (`market_tape/reader.py`) |
| `ROWS`, `REFUSED` | the launch whose frames they followed | wall stamp, position | an ordinal (`ORDINAL`), then the rows as JSON; refused ones the queue had no room for |
| `RESET` | the launch | wall stamp, position | an ordinal, then the topics whose book chains start again, as JSON |
| `TABLES` | the launch | wall stamp, position | an ordinal, then the venue's tables as JSON, for an adapter that reads frames by them; every file and every hour states the last ones again |
| `LINK` | the launch | wall stamp, position | an ordinal, then what became of a connection, as JSON, where a topic rides two (`market_tape/recorder/links.py`); every file and every hour states the open ones again |
| `ABOUT` | 0 | 0 | what the file is, JSON: format, version, stream, run, the block before it, the links open, the recorder's own account |
| `LOST` | 0 | 0 | what was not kept, JSON: `blocks`, `records`, `bytes`, `from_ns`, `to_ns`, `why` |
| `END` | 0 | wall and monotonic | why the run ended; a run without one was killed |

`replay` gives the writer's own order back: a `FRAME` where it stands, a
`HELD` where a `TAKEN` or a `DROPPED` releases it, a lane's rows after as many
frames as the queue had taken before them.

What it costs and what it can lose: `Journal.put` hands a block over and
returns; one thread checksums, writes and syncs it (`SYNC_SECONDS`). At most
`BUFFER_BYTES` wait for the disk. A block past that is refused, counted
(`status.json` `raw`), and stated by a `LOST` block ahead of the next one kept,
so a loss is never silent. A write the disk refuses, or the free-space floor
holds back, waits in that buffer and is tried again. A killed process loses the
blocks not yet written, about `BLOCK_SECONDS`; a power loss what was not synced.
Recovery cuts a file after its last whole block and keeps the file. A block that
fails its checksum costs itself: the reader of a file goes on at the next one.
"""

from __future__ import annotations

import base64
import contextlib
import errno
import fcntl
import heapq
import json
import logging
import os
import queue
import re
import shutil
import struct
import threading
import time
import zlib
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Iterable, Iterator, Mapping, NamedTuple, Sequence

if TYPE_CHECKING:
    from market_tape.load import Member, Source

__all__ = [
    "Block",
    "Damage",
    "Journal",
    "JournalError",
    "LinkEvent",
    "Loss",
    "RawFrame",
    "RecorderStart",
    "iter_blocks",
    "iter_events",
    "iter_frames",
    "replay",
]

logger = logging.getLogger(__name__)

FORMAT = "market-tape raw journal"
VERSION = 1
#: The journal's directory under a recorder root, beside the days.
DIRECTORY = "_raw"
SUFFIX = ".lmrj"
FRAMES_STREAM = "frames"
ROWS_STREAM = "rows"

#: One record: `(length, kind, link, a, b)`, then `length` bytes of body. The
#: reader's events to the recorder are this layout too (`market_tape/reader.py`).
EVENT = struct.Struct("<IBIqq")
FRAME, OPENED, FAILED, DROPPED, ENDED, STATS = range(6)
SENT, HELD, TAKEN, ABOUT, LOST, END, ROWS, REFUSED, RESET, TABLES, LINK = range(6, 17)
#: The reader's word to the recorder about its journal; on the events pipe only.
JOURNAL = 255
#: A `TAKEN` body's pairs, and the number a queued lane item carries ahead of its body.
PAIR = struct.Struct("<II")
ORDINAL = struct.Struct("<Q")

MAGIC = b"LMRJ"
#: magic, version, flags, length, records, sequence, position, first_ns, last_ns
HEAD = struct.Struct("<4sHHIIQQqq")
CRC = struct.Struct("<I")
HEAD_BYTES = HEAD.size + CRC.size
ABOUT_BLOCK = 1
LOST_BLOCK = 2

#: A producer hands its block over at either of these, whichever is first.
BLOCK_BYTES = 256 * 1024
BLOCK_SECONDS = 0.05
#: A file closes once it holds this much.
FILE_BYTES = 64 * 1024 * 1024
#: Blocks waiting for the disk: at a busy venue's 2 MB/s, half a minute.
BUFFER_BYTES = 64 * 1024 * 1024
#: How often what was written is made durable: a power loss costs at most this much.
SYNC_SECONDS = 2.0
#: How often the free-space floor is looked at, and a refused write tried again.
FLOOR_CHECK_SECONDS = 1.0
RETRY_SECONDS = 0.2
#: The writer thread's wait for a block, between looks at the clock.
IDLE_SECONDS = 0.25
#: A file is closed this long after its hour, once nothing more arrives for it.
HOUR_GRACE_SECONDS = 2.0
#: What a stop gives the blocks still waiting.
STOP_SECONDS = 10.0
READ_BYTES = 1024 * 1024
HOUR_NS = 3_600 * 1_000_000_000
#: A frame may sit this far past its hour in the next one's files: the longest
#: hold of a packet the reader stamps it back by (`reader.MAX_DWELL_NS`), and a pass.
STRAGGLE_NS = 15 * 1_000_000_000

NAME_RE = re.compile(r"^(frames|rows)-(\d{1,20})-(\d{3,})-(\d{6,})\.lmrj(\.partial|\.zst)?$")


class JournalError(ValueError):
    """A journal that cannot be read as one."""


class FileName(NamedTuple):
    """A journal file's name, read."""

    stream: str
    started_ns: int
    launch: int
    number: int
    #: "" closed, ".partial" being written, ".zst" compressed.
    state: str


def parse_name(name: str) -> FileName | None:
    match = NAME_RE.match(name)
    if match is None:
        return None
    stream, started, launch, number, state = match.groups()
    return FileName(stream, int(started), int(launch), int(number), state or "")


def run_name(started_ns: int, launch: int) -> str:
    return f"{started_ns}-{launch:03d}"


def event(kind: int, link: int = 0, a: int = 0, b: int = 0, body: bytes = b"") -> bytes:
    return EVENT.pack(len(body), kind, link, a, b) + body


def _json(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def hour_directory(root: Path, hour_ns: int) -> Path:
    """`<root>/_raw/<day>/<HH>` of the hour a wall stamp is in."""

    day, _, hour = hour_name(hour_ns).partition("T")
    return root / DIRECTORY / day / hour


def _checksum(head: bytes, payload: bytes) -> bytes:
    return CRC.pack(zlib.crc32(payload, zlib.crc32(head)))


def _drop_cached_pages(descriptor: int) -> None:
    """The pages just synced leave the page cache: systemd charges them to the unit."""

    advise = getattr(os, "posix_fadvise", None)
    if advise is None:
        return
    with contextlib.suppress(OSError):  # a hint; the sync is what counts
        advise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)


# ------------------------------------------------------------------- writing


class _Waiting(NamedTuple):
    """A block handed over and not yet on disk."""

    flags: int
    sequence: int
    #: Its records, in the pieces its owner had them in: put together on the writer's time.
    pieces: Sequence[bytes | bytearray]
    size: int
    records: int
    position: int
    first_ns: int
    last_ns: int


@dataclass(slots=True)
class _Open:
    """The file being written, the writer thread's alone."""

    path: Path
    descriptor: int
    hour: int
    number: int
    #: Bytes of whole blocks: where a refused write is cut back to.
    size: int = 0
    blocks: int = 0
    records: int = 0
    lost_records: int = 0
    #: The wall stamps its frames span, kept or stated lost; 0 before the first.
    first_ns: int = 0
    last_ns: int = 0


class Journal:
    """One stream of one run: blocks in from its owner, files out on a thread.

    `put` never waits on the disk or on the thread: past `buffer_bytes` waiting
    it refuses the block, counts it, and states it ahead of the next one taken.
    `closed` holds a line per file closed, for the owner to collect."""

    def __init__(
        self,
        root: Path,
        *,
        stream: str,
        run: str,
        about: Mapping[str, Any] | None = None,
        min_free_bytes: int = 0,
        buffer_bytes: int | None = None,
        file_bytes: int | None = None,
    ) -> None:
        self.root = Path(root)
        self.stream = stream
        self.run = run
        self.about = dict(about or {})
        self.min_free_bytes = min_free_bytes
        self.buffer_bytes = BUFFER_BYTES if buffer_bytes is None else buffer_bytes
        self.file_bytes = FILE_BYTES if file_bytes is None else file_bytes
        #: The connections open now, by link: when each opened, and the open as
        #: asked, JSON. The owner keeps it, and every file's first block repeats it.
        self.links: dict[int, tuple[int, str]] = {}
        #: Records every file's first block repeats too, whatever hour first said them.
        self.standing = b""
        self.waiting: queue.SimpleQueue[_Waiting | None] = queue.SimpleQueue()
        self.closed: deque[dict[str, Any]] = deque()
        # The owner's alone.
        self.sequence = 0
        self.handed_bytes = 0
        self.refused_records = 0
        self.refused_bytes = 0
        self.last_lost_ns = 0
        self._unstated: dict[str, Any] | None = None
        # The thread's alone; the owner reads them.
        self.done_bytes = 0
        self.written_records = 0
        self.written_bytes = 0
        self.unwritten_records = 0
        self.unwritten_bytes = 0
        self.files = 0
        self.error: str | None = None
        self.error_ns = 0
        self._failing = False
        self._file: _Open | None = None
        self._number = 0
        self._last: tuple[int, int] | None = None
        self._dirty = False
        self._synced_at = 0.0
        self._floor_at = 0.0
        self._under_floor = False
        self._deadline: float | None = None
        self.thread = threading.Thread(target=self._run, name=f"tape-journal-{stream}", daemon=True)

    def start(self) -> None:
        self.thread.start()

    # ------------------------------------------------------------ the owner

    def put(
        self, pieces: Sequence[bytes | bytearray], *, records: int, position: int, first_ns: int, last_ns: int
    ) -> bool:
        """Take one block, `pieces` its records end to end; False when there was
        no room and they are lost. The caller leaves the pieces as they are."""

        sequence = self.sequence
        self.sequence = sequence + 1
        size = sum(map(len, pieces))
        waiting = self.handed_bytes - self.done_bytes
        if waiting and waiting + size > self.buffer_bytes:
            self.refused_records += records
            self.refused_bytes += size
            self.last_lost_ns = last_ns
            lost = self._unstated
            if lost is None:
                lost = self._unstated = {"blocks": 0, "records": 0, "bytes": 0, "from_ns": first_ns, "position": position}
                logger.error("raw journal %s: the disk is %d bytes behind; frames are being lost", self.stream, waiting)
            lost["blocks"] += 1
            lost["records"] += records
            lost["bytes"] += size
            lost["to_ns"] = last_ns
            lost["sequence"] = sequence
            return False
        if self._unstated is not None:
            self._state_loss()
        self.handed_bytes += size
        self.waiting.put(_Waiting(0, sequence, pieces, size, records, position, first_ns, last_ns))
        return True

    def _state_loss(self) -> None:
        lost, self._unstated = self._unstated, None
        assert lost is not None
        sequence, position = lost.pop("sequence"), lost.pop("position")
        payload = event(LOST, body=_json({**lost, "why": "the disk fell behind"}))
        self.handed_bytes += len(payload)
        self.waiting.put(_Waiting(LOST_BLOCK, sequence, (payload,), len(payload), 0, position, lost["from_ns"], lost["to_ns"]))

    def close(self, why: str, *, position: int = 0, timeout: float = STOP_SECONDS) -> None:
        """Say the run is over, and wait for what is waiting; what the disk has
        not taken in `timeout` is counted lost."""

        if self._unstated is not None:
            self._state_loss()
        now_ns = time.time_ns()
        payload = event(END, a=now_ns, b=time.monotonic_ns(), body=why.encode())
        self.handed_bytes += len(payload)
        self.waiting.put(_Waiting(0, self.sequence, (payload,), len(payload), 0, position, now_ns, now_ns))
        self.sequence += 1
        self._deadline = time.monotonic() + timeout
        self.waiting.put(None)
        if self.thread.ident is not None:
            self.thread.join(timeout + STOP_SECONDS)

    def status(self) -> dict[str, Any]:
        return {
            "run": self.run,
            "records": self.written_records,
            "bytes": self.written_bytes,
            "files": self.files,
            "waiting_bytes": self.handed_bytes - self.done_bytes,
            "lost_records": self.refused_records + self.unwritten_records,
            "lost_bytes": self.refused_bytes + self.unwritten_bytes,
            "last_lost_ns": self.last_lost_ns or None,
            "alive": self.thread.is_alive(),
            "failing": self._failing,
            "error": self.error,
            "error_ns": self.error_ns or None,
        }

    # ----------------------------------------------------------- the thread

    def _run(self) -> None:
        while True:
            try:
                block = self.waiting.get(timeout=IDLE_SECONDS)
            except queue.Empty:
                self._housekeep()
                continue
            if block is None:
                break
            self._keep(block)
            self.done_bytes += block.size
        try:
            self._finish()
        except OSError as exc:
            self._fault(exc)

    def _keep(self, block: _Waiting) -> None:
        """Write one block, however often the disk refuses it, until a stop runs out of time."""

        payload = b"".join(block.pieces)
        while True:
            try:
                self._write(block, payload)
                break
            except OSError as exc:
                self._fault(exc)
            deadline = self._deadline
            if deadline is not None and time.monotonic() >= deadline:
                self.unwritten_records += block.records
                self.unwritten_bytes += block.size
                self.last_lost_ns = block.last_ns
                return
            time.sleep(RETRY_SECONDS)
        # Written, whatever a sync says of it: one the disk refuses is owed, and tried again.
        self._failing = False
        self._sync_when_due()

    def _fault(self, exc: OSError) -> None:
        if not self._failing:
            logger.error("raw journal %s cannot write: %s", self.stream, exc)
        self._failing = True
        self.error = str(exc)
        self.error_ns = time.time_ns()

    def _above_floor(self) -> bool:
        now = time.monotonic()
        if now >= self._floor_at:
            self._floor_at = now + FLOOR_CHECK_SECONDS
            self._under_floor = shutil.disk_usage(self.root).free < self.min_free_bytes
        return not self._under_floor

    def _write(self, block: _Waiting, payload: bytes) -> None:
        if self.min_free_bytes and not self._above_floor():
            raise OSError(errno.ENOSPC, "free space is under storage.min_free_disk_gb")
        hour = block.last_ns // HOUR_NS
        file = self._file
        if file is not None and (not block.records or 0 < file.hour * HOUR_NS - block.last_ns < STRAGGLE_NS):
            # A connection's word opens no hour of its own, and a frame read as
            # the hour turned, behind ones of the new hour, no old one again.
            hour = file.hour
        size = HEAD_BYTES + block.size
        if file is not None and (file.hour != hour or (file.blocks > 1 and file.size + size > self.file_bytes)):
            self._finish()
            file = None
        if file is None:
            file = self._open(hour)
        self._append(file, block, payload)
        self._last = (block.sequence, block.last_ns)
        file.records += block.records
        if block.flags & LOST_BLOCK:
            file.lost_records += int(json.loads(payload[EVENT.size :])["records"])
        if block.records or block.flags & LOST_BLOCK:
            file.first_ns = min(file.first_ns or block.first_ns, block.first_ns)
            file.last_ns = max(file.last_ns, block.last_ns)
        self.written_records += block.records
        self.written_bytes += size

    def _append(self, file: _Open, block: _Waiting, payload: bytes) -> None:
        head = HEAD.pack(
            MAGIC, VERSION, block.flags, len(payload), block.records, block.sequence, block.position, block.first_ns, block.last_ns
        )
        # The checksum and the write let go of the interpreter lock.
        parts: list[Any] = [head, payload, _checksum(head, payload)]
        left = HEAD_BYTES + len(payload)
        try:
            while left:
                wrote = os.writev(file.descriptor, parts)
                left -= wrote
                while parts and wrote >= len(parts[0]):
                    wrote -= len(parts.pop(0))
                if wrote:
                    parts[0] = memoryview(parts[0])[wrote:]
        except OSError:
            # Whole blocks only: what of this one landed is cut off again.
            try:
                os.ftruncate(file.descriptor, file.size)
                os.lseek(file.descriptor, file.size, os.SEEK_SET)
            except OSError:
                self._abandon(file)
            raise
        file.size += HEAD_BYTES + len(payload)
        file.blocks += 1
        self._dirty = True

    def _open(self, hour: int) -> _Open:
        directory = hour_directory(self.root, hour * HOUR_NS)
        path = directory / f"{self.stream}-{self.run}-{self._number:06d}{SUFFIX}.partial"
        descriptor = -1
        for attempt in range(3):
            directory.mkdir(parents=True, exist_ok=True)
            try:
                descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o640)
                break
            except FileNotFoundError:
                # A retention pass took the empty directory in between.
                if attempt == 2:
                    raise
        file = _Open(path=path, descriptor=descriptor, hour=hour, number=self._number)
        try:
            # Says this writer is alive: recovery leaves a file somebody holds.
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            stamp = hour * HOUR_NS
            about = {
                "format": FORMAT,
                "version": VERSION,
                "stream": self.stream,
                "run": self.run,
                "number": self._number,
                "after": None if self._last is None else {"sequence": self._last[0], "last_ns": self._last[1]},
                "links": {str(link): [opened_ns, json.loads(asked)] for link, (opened_ns, asked) in dict(self.links).items()},
                "about": self.about,
            }
            payload = event(ABOUT, body=_json(about)) + self.standing
            self._append(file, _Waiting(ABOUT_BLOCK, 0, (), len(payload), 0, 0, stamp, stamp), payload)
        except BaseException:
            if file.descriptor >= 0:
                os.close(file.descriptor)
            path.unlink(missing_ok=True)
            path.with_suffix("").unlink(missing_ok=True)
            raise
        self._file = file
        self._number += 1
        self._synced_at = time.monotonic()
        return file

    def _abandon(self, file: _Open) -> None:
        """A file that will not be cut back to whole blocks is written no more;
        its reader stops at the torn block, and the next file goes on."""

        with contextlib.suppress(OSError):
            os.close(file.descriptor)
        file.descriptor = -1
        with contextlib.suppress(OSError):
            os.rename(file.path, file.path.with_suffix(""))
            if self._file is file:
                self._told_closed(file)
        if self._file is file:
            self._file = None

    def _sync(self, file: _Open) -> None:
        if self._dirty:
            os.fsync(file.descriptor)
            _drop_cached_pages(file.descriptor)
            self._dirty = False
        self._synced_at = time.monotonic()

    def _housekeep(self) -> None:
        file = self._file
        if file is None:
            return
        try:
            if time.time_ns() >= (file.hour + 1) * HOUR_NS + int(HOUR_GRACE_SECONDS * 1e9):
                self._finish()
        except OSError as exc:
            self._fault(exc)
        self._sync_when_due()

    def _sync_when_due(self) -> None:
        file = self._file
        if file is None or not self._dirty or time.monotonic() - self._synced_at < SYNC_SECONDS:
            return
        try:
            self._sync(file)
        except OSError as exc:
            self._synced_at = time.monotonic()
            self._fault(exc)

    def _finish(self) -> None:
        """Close the open file; a close the disk refuses is tried again."""

        file = self._file
        if file is None:
            return
        self._sync(file)
        os.rename(file.path, file.path.with_suffix(""))
        os.close(file.descriptor)
        self._file = None
        self._told_closed(file)

    def _told_closed(self, file: _Open) -> None:
        self.files += 1
        self.closed.append(
            {
                "path": str(file.path.with_suffix("").relative_to(self.root)),
                "records": file.records,
                "blocks": file.blocks,
                "lost_records": file.lost_records,
                "first_receive_ns": file.first_ns,
                "last_receive_ns": file.last_ns,
                "bytes": file.size,
            }
        )


# ------------------------------------------------------------------ one file


class Block(NamedTuple):
    flags: int
    sequence: int
    records: int
    position: int
    first_ns: int
    last_ns: int
    payload: bytes
    #: Where in the file the block after it starts.
    end: int


class Damage(NamedTuple):
    """Bytes of a file that are no whole block, and why."""

    offset: int
    length: int
    why: str
    #: Nothing whole follows: a torn end, which recovery cuts.
    torn: bool


def iter_blocks(read: Callable[[int], bytes]) -> Iterator[Block | Damage]:
    """The blocks of one file, whatever is between them told as `Damage`: a
    block that fails its checksum costs itself, and the next is found by its magic."""

    data = b""
    at = 0
    base = 0  # the file offset of data[0]
    ended = False

    def fill(wanted: int) -> bool:
        """Whether `wanted` bytes stand at `at`, reading more as needed."""

        nonlocal data, at, base, ended
        if len(data) - at >= wanted:
            return True
        parts = [data[at:]]
        held = len(parts[0])
        base += at
        at = 0
        while held < wanted and not ended:
            more = read(max(READ_BYTES, wanted - held))
            if not more:
                ended = True
                break
            parts.append(more)
            held += len(more)
        data = b"".join(parts)
        return held >= wanted

    skipped_from: int | None = None
    why = ""
    while fill(1):
        problem = ""
        if not fill(HEAD_BYTES):
            problem = "the file ends inside a block's head"
        else:
            magic, version, flags, length, records, sequence, position, first_ns, last_ns = HEAD.unpack_from(data, at)
            if magic != MAGIC:
                problem = "no block where one should start"
            elif not fill(HEAD_BYTES + length):
                problem = "the file ends inside a block"
            else:
                end = at + HEAD_BYTES + length
                payload = data[at + HEAD.size : end - CRC.size]
                if _checksum(data[at : at + HEAD.size], payload) != data[end - CRC.size : end]:
                    problem = "a block fails its checksum"
        if not problem:
            if version != VERSION:
                raise JournalError(f"journal block version {version}; this reads version {VERSION}")
            if skipped_from is not None:
                yield Damage(skipped_from, base + at - skipped_from, why, False)
                skipped_from = None
            at = end
            yield Block(flags, sequence, records, position, first_ns, last_ns, payload, base + at)
            continue
        if skipped_from is None:
            skipped_from, why = base + at, problem
        # The next magic past this byte, wherever it is.
        at += 1
        while True:
            found = data.find(MAGIC, at)
            if found >= 0:
                at = found
                break
            at = max(at, len(data) - len(MAGIC) + 1)
            if not fill(len(data) - at + 1):
                at = len(data)
                break
    if skipped_from is not None:
        yield Damage(skipped_from, base + len(data) - skipped_from, why, True)


def iter_events(payload: bytes) -> Iterator[tuple[int, int, int, int, bytes]]:
    """A payload's records: `(kind, link, a, b, body)`."""

    at = 0
    size = len(payload)
    unpack = EVENT.unpack_from
    while at < size:
        length, kind, link, a, b = unpack(payload, at)
        start = at + EVENT.size
        at = start + length
        yield kind, link, a, b, payload[start:at]


def about_of(block: Block) -> dict[str, Any]:
    """An `ABOUT_BLOCK`'s account of its file."""

    for kind, _, _, _, body in iter_events(block.payload):
        if kind == ABOUT:
            about = json.loads(body)
            if isinstance(about, dict) and about.get("format") == FORMAT:
                return about
    raise JournalError("a journal file's first block does not say what the file is")


def summarize(blocks: Iterable[Block | Damage]) -> dict[str, Any]:
    """What a file's receipt states of it: the counts a live close states, read back."""

    totals = {"records": 0, "blocks": 0, "lost_records": 0, "first_receive_ns": 0, "last_receive_ns": 0, "bytes": 0}
    for found in blocks:
        if isinstance(found, Damage):
            totals["bytes"] += found.length
            continue
        totals["blocks"] += 1
        totals["bytes"] += HEAD_BYTES + len(found.payload)
        if found.flags & ABOUT_BLOCK:
            continue
        totals["records"] += found.records
        if found.flags & LOST_BLOCK:
            totals["lost_records"] += int(json.loads(found.payload[EVENT.size :])["records"])
        if found.records or found.flags & LOST_BLOCK:
            totals["first_receive_ns"] = min(totals["first_receive_ns"] or found.first_ns, found.first_ns)
            totals["last_receive_ns"] = max(totals["last_receive_ns"], found.last_ns)
    return totals


def finish_partial(path: Path) -> Path | None:
    """A file a killed writer left open, closed: cut after its last whole block
    and renamed. None when it holds no frame and is gone; `BlockingIOError` while
    its writer still holds it."""

    with path.open("rb+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        end = 0
        holds = False
        for found in iter_blocks(handle.read):
            if isinstance(found, Block):
                end = found.end
                holds = holds or not found.flags & ABOUT_BLOCK
        if holds:
            handle.truncate(end)
            handle.flush()
            os.fsync(handle.fileno())
            _drop_cached_pages(handle.fileno())
        final = path.with_suffix("")
        if not holds:
            path.unlink()
            return None
        os.rename(path, final)
        return final


# --------------------------------------------------------------- one hour


class RawFrame(NamedTuple):
    """One message as the venue sent it."""

    wall_ns: int
    mono_ns: int
    #: The connection that carried it, a number of the recorder's; and that recorder's start.
    link: int
    started_ns: int
    payload: bytes


class Loss(NamedTuple):
    """Frames a journal does not hold: how many where that is known."""

    from_ns: int
    to_ns: int
    frames: int | None
    why: str


class RecorderStart(NamedTuple):
    """What follows is another recorder's: `about` is what it said of itself."""

    started_ns: int
    about: dict[str, Any]


class LinkEvent(NamedTuple):
    """A connection's `OPENED`, `SENT`, `FAILED`, `DROPPED`, `ENDED` or `STATS`, in
    its place among the frames; or `ABOUT`, one a file's first block says was
    open: its `a` and body are its `OPENED`'s, which may stand in an earlier file."""

    kind: int
    link: int
    a: int
    b: int
    body: bytes


@dataclass(slots=True)
class JournalFile:
    """One journal file of a source, and the receive span its receipt states."""

    name: FileName
    member: Member
    #: The hour whose directory it is in.
    hour: str = ""
    first_ns: int | None = None
    last_ns: int | None = None

    def within(self, start_ns: int, end_ns: int) -> bool:
        """Whether the file can hold a frame stamped in `[start_ns, end_ns)`; one without a receipt can."""

        return (self.last_ns is None or self.last_ns >= start_ns) and (self.first_ns is None or self.first_ns < end_ns)

    def blocks(self) -> Iterator[Block | Damage]:
        from market_tape.load import SourceError, member_stream

        try:
            with member_stream(self.member) as stream:
                yield from iter_blocks(stream.read)
        except (OSError, SourceError) as exc:
            # The rest of the file is not there to read; the sequence says what that cost.
            yield Damage(0, 0, str(exc)[:200], True)


def journal_files(source: Source, hours: Iterable[str]) -> list[JournalFile]:
    """Every journal file under those hours, in the order it was written: each
    recorder's, each of its readers', by number."""

    found: dict[tuple[str, int, int, int], JournalFile] = {}
    for hour in hours:
        receipts = source.raw_manifest(hour)
        for member in source.raw_members(hour):
            name = parse_name(member.path.rsplit("/", 1)[-1])
            if name is None:
                continue
            receipt = receipts.get(member.path) or {}
            found[name[:4]] = JournalFile(
                name, member, hour, receipt.get("first_receive_ns") or None, receipt.get("last_receive_ns") or None
            )
    return sorted(found.values(), key=lambda file: (file.name.started_ns, file.name.launch, file.name.number, file.name.stream))


def _run_blocks(files: Sequence[JournalFile], start_ns: int, until_ns: int) -> Iterator[Block | Loss]:
    """One run's blocks in sequence, from the files that can hold a frame
    stamped in `[start_ns, until_ns)`, a `Loss` wherever the sequence has a
    hole. `until_ns` is `STRAGGLE_NS` past the last hour asked for, and the first
    block past it is the last given, unless the host's clock was set back after
    it and the run went back to a directory it had left."""

    asked = hour_name(until_ns - STRAGGLE_NS - 1)
    goes_back = max((at for at, file in enumerate(files) if file.hour <= asked), default=-1)
    last: tuple[int, int] | None = None  # the last block's sequence and stamp
    before: int | None = None  # the number of the file before this one, read or passed over
    for at, file in enumerate(files):
        number = file.name.number
        missing = before is None and number > 0 or before is not None and number != before + 1
        before = number
        if not file.within(start_ns, until_ns):
            last = None
            continue
        damage: Damage | None = None
        for found in file.blocks():
            if isinstance(found, Damage):
                if not (found.torn and file.name.state == ".partial"):  # else its writer is mid-block
                    damage = found
                    logger.warning("%s: %s at byte %d, %d bytes", file.member.path, found.why, found.offset, found.length)
                continue
            if found.flags & ABOUT_BLOCK:
                after = about_of(found)["after"]
                if after is not None:
                    if missing and after["last_ns"] >= start_ns:
                        yield Loss(last[1] if last else start_ns, after["last_ns"], None, f"files before {file.member.path} are missing")
                    elif last is not None and after["sequence"] > last[0]:
                        yield Loss(last[1], after["last_ns"], None, "the file before it ends early")
                    last = (after["sequence"], after["last_ns"])
                yield found
                continue
            stated = json.loads(found.payload[EVENT.size :]) if found.flags & LOST_BLOCK else None
            expected = found.sequence - (stated["blocks"] - 1 if stated else 0)
            if last is not None and expected > last[0] + 1:
                yield Loss(last[1], found.first_ns, None, damage.why if damage else "blocks are missing")
            if stated is not None:
                yield Loss(stated["from_ns"], stated["to_ns"], stated["records"], stated["why"])
            last = (found.sequence, found.last_ns)
            if stated is None:
                yield found
            if found.first_ns >= until_ns and at >= goes_back:
                return


class _Lanes:
    """One recorder's journalled lane items in the order its queue took them."""

    #: Lane threads journal beside each other: how far out of the queue's order an item can stand.
    WINDOW = 64

    def __init__(self, files: Sequence[JournalFile], start_ns: int, until_ns: int) -> None:
        self.losses: list[Loss] = []
        self._items = self._ordered(self._read(files, start_ns, until_ns))
        self.next: tuple[int, int, int, Any] | None = next(self._items, None)

    def _read(self, files: Sequence[JournalFile], start_ns: int, until_ns: int) -> Iterator[tuple[int, int, int, Any]]:
        for found in _run_blocks(files, start_ns, until_ns):
            if isinstance(found, Loss):
                self.losses.append(found)
                continue
            for kind, launch, wall_ns, position, body in iter_events(found.payload):
                if kind not in (ROWS, REFUSED, RESET, TABLES, LINK):
                    continue
                (ordinal,) = ORDINAL.unpack_from(body)
                yield launch, position, ordinal, (kind, wall_ns, body[ORDINAL.size :])

    def _ordered(self, items: Iterator[tuple[int, int, int, Any]]) -> Iterator[tuple[int, int, int, Any]]:
        window: list[tuple[int, int, int, Any]] = []
        for item in items:
            heapq.heappush(window, item)
            if len(window) > self.WINDOW:
                yield heapq.heappop(window)
        while window:
            yield heapq.heappop(window)

    def place(self, launch: int) -> float:
        """The number of the frame of reader `launch` the next item goes ahead of."""

        if self.next is None or self.next[0] > launch:
            return float("inf")
        return self.next[1] if self.next[0] == launch else -1

    def due(self, launch: int, position: int) -> list[Any]:
        """The items the queue took before frame number `position` of reader `launch`."""

        found = []
        while self.next is not None and self.next[:2] <= (launch, position):
            found.append(self.next[3])
            self.next = next(self._items, None)
        return found


@dataclass(slots=True)
class ReplayEnd:
    """What became of one reader's run, once `replay` has read it."""

    started_ns: int
    launch: int
    #: The wall stamp of the last block read.
    last_ns: int
    #: It said it ended, or its journal goes on past what was asked for: nothing
    #: of the span is missing off its end.
    whole: bool


def replay(source: Source, hours: Sequence[str], *, start_ns: int, end_ns: int) -> Iterator[Any]:
    """The journal of `hours` as the recorder's writer met it, from `start_ns`
    until `STRAGGLE_NS` past `end_ns`: a row of the next hour that the writer met
    ahead of the last of this one is why that one is stamped as it is.

    Yields `RecorderStart` where another recorder's journal begins; a list of
    items, each a frame's `EVENT` record or a lane's `(kind, wall_ns, body)`;
    `LinkEvent` and `Loss` in their places among them; and `ReplayEnd` after
    each reader's run. A frame the recorder never took (`DROPPED`, or held when
    the reader ended) is given where it was let go of."""

    files = journal_files(source, hours)
    until_ns = end_ns + STRAGGLE_NS
    starts = sorted({file.name.started_ns for file in files})
    for started_ns in starts:
        mine = [file for file in files if file.name.started_ns == started_ns]
        lanes = _Lanes([file for file in mine if file.name.stream == ROWS_STREAM], start_ns, until_ns)
        yield RecorderStart(started_ns, first_about(mine))
        for launch in sorted({file.name.launch for file in mine if file.name.stream == FRAMES_STREAM}):
            run = [file for file in mine if file.name.launch == launch and file.name.stream == FRAMES_STREAM]
            yield from _replay_run(run, lanes, started_ns, launch, start_ns, until_ns)
        rest = lanes.due(1 << 62, 0)
        if rest:
            yield rest
        yield from lanes.losses


def first_about(files: Iterable[JournalFile]) -> dict[str, Any]:
    """What the recorder that wrote them says of itself, from the first file that can be read."""

    for file in files:
        blocks = file.blocks()
        try:
            found = next(blocks, None)
            if isinstance(found, Block) and found.flags & ABOUT_BLOCK:
                return about_of(found)["about"]
        finally:
            blocks.close()  # type: ignore[attr-defined]  # a generator
    return {}


def _replay_run(
    files: Sequence[JournalFile], lanes: _Lanes, started_ns: int, launch: int, start_ns: int, until_ns: int
) -> Iterator[Any]:
    held: dict[int, deque[bytes]] = {}
    items: list[Any] = []
    position: int | None = None  # frames this run has handed over: unknown until a block says, and after a loss
    last_ns = 0
    ended = False
    lost: Loss | None = None
    unpack = EVENT.unpack_from
    head = EVENT.size

    def release(link: int, count: int) -> None:
        """Hand over the oldest `count` messages held for `link`."""

        nonlocal position
        assert position is not None
        waiting = held.get(link)
        for _ in range(count):
            items.extend(lanes.due(launch, position))
            if waiting:
                items.append(waiting.popleft())
            position += 1

    def release_all() -> None:
        """Everything still held, as the host received it."""

        items.extend(heapq.merge(*held.values(), key=lambda record: unpack(record)[:-3:-1]))
        held.clear()

    def take() -> list[Any]:
        nonlocal items
        taken, items = items, []
        return taken

    for found in _run_blocks(files, start_ns, until_ns):
        if isinstance(found, Loss):
            # What was held may have been handed over by a record that is gone.
            release_all()
            if items:
                yield take()
            if lost is not None:
                yield lost
            lost = found
            continue
        if found.flags & ABOUT_BLOCK:
            for link, (opened_ns, asked) in about_of(found)["links"].items():
                yield LinkEvent(ABOUT, int(link), opened_ns, 0, _json(asked))
            continue
        if lost is not None:
            if lost.frames is None and position is not None and found.position > position:
                # Frames handed over while the blocks are missing; a hole that
                # moved nothing may still have held some.
                lost = lost._replace(frames=found.position - position)
            yield lost
            lost = position = None
        if position is None:
            position = found.position
        payload = found.payload
        size = len(payload)
        at = 0
        place = lanes.place(launch)
        while at < size:
            length, kind, link, a, b = unpack(payload, at)
            end = at + head + length
            if kind == FRAME:
                if position >= place:
                    items.extend(lanes.due(launch, position))
                    place = lanes.place(launch)
                items.append(payload[at:end])
                position += 1
            elif kind == HELD:
                held.setdefault(link, deque()).append(payload[at:end])
            elif kind == TAKEN:
                for link, count in PAIR.iter_unpack(payload[at + head : end]):
                    release(link, count)
                place = lanes.place(launch)
            else:
                if kind == DROPPED:
                    release(link, a)
                    place = lanes.place(launch)
                if items:
                    yield take()
                if kind == END:
                    ended = True
                else:
                    yield LinkEvent(kind, link, a, b, payload[at + head : end])
            at = end
        if items:
            yield take()
        last_ns = max(last_ns, found.last_ns)
    if lost is not None:
        yield lost
    release_all()
    later = not files[-1].within(start_ns, until_ns) or files[-1].name.state == ".partial"
    whole = ended or later or last_ns >= until_ns - STRAGGLE_NS
    if items:
        yield take()
    yield ReplayEnd(started_ns, launch, last_ns, whole)


def hour_name(ns: int) -> str:
    """The hour a wall stamp is in, as `YYYY-MM-DDTHH`."""

    return time.strftime("%Y-%m-%dT%H", time.gmtime(ns // 1_000_000_000))


def neighbours(hour: str) -> list[str]:
    """An hour with the one before and the one after it: where its frames can be."""

    start_ns, end_ns = hour_span(hour)
    return [hour_name(start_ns - HOUR_NS), hour, hour_name(end_ns)]


def hour_span(hour: str) -> tuple[int, int]:
    """An hour's first nanosecond, and the next one's."""

    from market_tape.load import _hour_key

    start = _hour_key(hour) * HOUR_NS
    return start, start + HOUR_NS


def iter_frames(source: Source, hour: str, *, strict: bool = False) -> Iterator[RawFrame]:
    """Every frame a source's journal holds of one UTC hour, in the order the
    reader read them: its stamps, its link, its recorder and its exact bytes.
    What the journal does not hold is logged, or with `strict` refused."""

    start_ns, end_ns = hour_span(hour)
    for started_ns, launch, found in _hour_blocks(source, hour):
        if isinstance(found, Loss):
            if found.to_ns < start_ns or found.from_ns >= end_ns:
                continue
            if strict:
                raise JournalError(f"{hour}: frames are missing from the journal: {found.why}")
            logger.warning("%s: frames are missing from the journal between %d and %d: %s", hour, *found[:2], found.why)
            continue
        if found.last_ns < start_ns or found.first_ns >= end_ns:
            continue
        for kind, link, wall_ns, mono_ns, body in iter_events(found.payload):
            if (kind == FRAME or kind == HELD) and start_ns <= wall_ns < end_ns:
                yield RawFrame(wall_ns, mono_ns, link, started_ns, body)


def _hour_blocks(source: Source, hour: str) -> Iterator[tuple[int, int, Block | Loss]]:
    start_ns, end_ns = hour_span(hour)
    files = [file for file in journal_files(source, neighbours(hour)) if file.name.stream == FRAMES_STREAM]
    for run in sorted({file.name[1:3] for file in files}):
        for found in _run_blocks([file for file in files if file.name[1:3] == run], start_ns, end_ns + STRAGGLE_NS):
            yield run[0], run[1], found


_EVENT_NAMES = {OPENED: "opened", SENT: "sent", FAILED: "failed", DROPPED: "dropped", ENDED: "ended", STATS: "stats", END: "end"}


def _text(body: bytes) -> dict[str, str]:
    try:
        return {"payload": body.decode()}
    except UnicodeDecodeError:
        return {"payload_base64": base64.b64encode(body).decode()}


def main(argv: Sequence[str] | None = None) -> int:
    import argparse
    import sys

    from market_tape.load import SourceError, open_source

    parser = argparse.ArgumentParser(
        prog="market_tape raw", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("source")
    parser.add_argument("--cache", type=Path, default=None, help="local cache for archives read from rclone")
    parser.add_argument("--venue", default=None, help="the source's venue, when neither status.json nor the source name says")
    parser.add_argument("--hour", required=True, help="YYYY-MM-DDTHH")
    parser.add_argument("--link", type=int, default=None, help="only this connection's")
    parser.add_argument("--events", action="store_true", help="also the connections' own events: opened, sent, dropped, ended")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--strict", action="store_true", help="refuse an hour whose journal is missing frames")
    args = parser.parse_args(argv)
    count = 0

    def say(line: dict[str, Any]) -> bool:
        nonlocal count
        sys.stdout.write(json.dumps(line, separators=(",", ":")) + "\n")
        count += 1
        return args.limit is None or count < args.limit

    try:
        source = open_source(args.source, cache_dir=args.cache, venue=args.venue)
        if not any(file.name.stream == FRAMES_STREAM for file in journal_files(source, neighbours(args.hour))):
            parser.exit(2, f"market_tape raw: {args.source} holds no raw journal of {args.hour}\n")
        if not args.events:
            for frame in iter_frames(source, args.hour, strict=args.strict):
                if args.link is not None and frame.link != args.link:
                    continue
                line: dict[str, Any] = {"wall_ns": frame.wall_ns, "mono_ns": frame.mono_ns, "link": frame.link, "recorder": frame.started_ns}
                if not say({**line, **_text(frame.payload)}):
                    break
            return 0
        start_ns, end_ns = hour_span(args.hour)
        for started_ns, _launch, found in _hour_blocks(source, args.hour):
            if isinstance(found, Loss):
                if args.strict:
                    raise JournalError(f"{args.hour}: frames are missing from the journal: {found.why}")
                if not say({"event": "lost", "recorder": started_ns, **found._asdict()}):
                    return 0
                continue
            for kind, link, a, b, body in iter_events(found.payload):
                if args.link is not None and link != args.link:
                    continue
                if kind == FRAME or kind == HELD:
                    if not start_ns <= a < end_ns:
                        continue
                    line = {"wall_ns": a, "mono_ns": b, "link": link, "recorder": started_ns}
                elif kind == DROPPED:
                    line = {"event": "dropped", "link": link, "recorder": started_ns, "frames": a, "newest_ns": b}
                elif kind in _EVENT_NAMES:
                    line = {"event": _EVENT_NAMES[kind], "wall_ns": a, "mono_ns": b, "link": link, "recorder": started_ns}
                else:
                    continue
                if not say({**line, **_text(body)}):
                    return 0
    except (SourceError, JournalError, ValueError) as exc:
        parser.exit(2, f"market_tape raw: {exc}\n")
    except BrokenPipeError:
        # The reader of the lines has gone (`| head`).
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
