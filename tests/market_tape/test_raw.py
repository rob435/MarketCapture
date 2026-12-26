"""The raw journal (`market_tape.raw`): what the reader read, on disk, whatever else goes wrong.

The ways it can fail, and where each is held:

- a frame journalled other than as the venue sent it, or stamped other than as
  the recorder got it, or a connection's URL, subscription or end left out;
- a frame that waits on the recorder: held or dropped for a full queue, or read
  as the recorder died, and not in the journal;
- a disk that is slow, full or under its floor that delays the reader, tears a
  file, or costs frames nobody is told of;
- a killed writer that costs more than its last block, a recovery that takes a
  file from a writer still alive, a damaged block that costs the ones after it;
- an hour read back in another order than the recorder's queue had, or without
  the frames its neighbours' files hold.
"""

from __future__ import annotations

import errno
import json
import os
import shutil
import signal
import socket as sockets
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from market_tape import raw, reader, record, storage
from market_tape import __main__ as cli
from market_tape.load import ArchiveDir, HostRoot
from test_reader import Driver, _served

HOUR_NS = raw.HOUR_NS
HOUR = "2027-01-15T08"
START_NS = 1_800_000_000 * 1_000_000_000
ABOUT = {"venue": "bybit", "market": "linear"}


def block_of(*frames: tuple[int, int, bytes]) -> bytes:
    """`(link, wall, payload)` frames as the reader's events."""

    return b"".join(raw.event(raw.FRAME, link, wall, wall // 1000, payload) for link, wall, payload in frames)


def put(journal: raw.Journal, *frames: tuple[int, int, bytes]) -> bool:
    position = getattr(put, "position", {}).setdefault(id(journal), 0)
    put.position[id(journal)] = position + len(frames)  # type: ignore[attr-defined]
    walls = [wall for _, wall, _ in frames]
    return journal.put((block_of(*frames),), records=len(frames), position=position, first_ns=min(walls), last_ns=max(walls))


put.position = {}  # type: ignore[attr-defined]


def journal_at(root: Path, *, launch: int = 1, started_ns: int = START_NS, **settings: Any) -> raw.Journal:
    root.mkdir(parents=True, exist_ok=True)
    made = raw.Journal(root, stream="frames", run=raw.run_name(started_ns, launch), about=ABOUT, **settings)
    made.start()
    return made


def files(root: Path) -> list[Path]:
    return sorted(path for path in (root / raw.DIRECTORY).rglob("*") if path.is_file())


def frames_of(root: Path, hour: str = HOUR, **options: Any) -> list[tuple[int, int, bytes]]:
    return [(frame.link, frame.wall_ns, frame.payload) for frame in raw.iter_frames(HostRoot(root), hour, **options)]


# ------------------------------------------------------------------ the file


def test_what_is_put_is_read_back_and_a_file_says_what_it_is(tmp_path: Path) -> None:
    root = tmp_path / "tape"
    journal = journal_at(root)
    journal.links[7] = (START_NS - 5, '{"url":"wss://venue/v5","shard":3}')
    sent = [(7, START_NS + n, b'{"n":%d}' % n) for n in range(500)]
    for at in range(0, 500, 50):
        assert put(journal, *sent[at : at + 50])
    journal.close("stopped", position=500)

    (path,) = files(root)
    assert path == root / "_raw/2027-01-15/08" / f"frames-{START_NS}-001-000000.lmrj"
    assert HostRoot(root).venue == "bybit", "a root nothing else names is named by its journal"
    assert frames_of(root) == sent
    blocks = list(raw.iter_blocks(path.open("rb").read))
    about = raw.about_of(blocks[0])
    assert about["format"] == raw.FORMAT and about["about"] == ABOUT
    assert about["links"] == {"7": [START_NS - 5, {"shard": 3, "url": "wss://venue/v5"}]}
    assert [block.sequence for block in blocks[1:]] == list(range(11))
    (closed,) = journal.closed
    assert closed["path"] == str(path.relative_to(root)) and closed["records"] == 500 and closed["bytes"] == path.stat().st_size
    assert {name: closed[name] for name in closed if name != "path"} == raw.summarize(iter(blocks))
    assert journal.status()["records"] == 500 and journal.status()["lost_records"] == 0 and not journal.status()["waiting_bytes"]


def test_files_roll_on_size_and_on_the_hour_and_a_quiet_hour_closes_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "tape"
    clock = {"now": START_NS + HOUR_NS - 1_000_000_000}
    monkeypatch.setattr(raw.time, "time_ns", lambda: clock["now"])
    journal = journal_at(root, file_bytes=4_000)
    for n in range(8):
        put(journal, (1, START_NS + n, b"x" * 1_000))
    # Read as the hour turned: a frame of the new hour, and one stamped just before it behind it.
    put(journal, (1, START_NS + HOUR_NS + 5, b"new"))
    put(journal, (2, START_NS + HOUR_NS - 9, b"late"))
    deadline = time.monotonic() + 5.0
    while len(files(root)) < 4 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert [path.name.split("-", 3)[3] for path in files(root)] == [
        "000000.lmrj", "000001.lmrj", "000002.lmrj", "000003.lmrj.partial",
    ], files(root)
    # The late frame did not turn the journal back to an hour it had left; whoever reads that hour finds it.
    assert files(root)[3].parent.name == "09"
    assert frames_of(root)[-1] == (2, START_NS + HOUR_NS - 9, b"late") and len(frames_of(root)) == 9
    assert frames_of(root, "2027-01-15T09") == [(1, START_NS + HOUR_NS + 5, b"new")]

    clock["now"] = START_NS + 2 * HOUR_NS + 5_000_000_000
    while files(root)[3].name.endswith(".partial") and time.monotonic() < deadline:
        time.sleep(0.01)
    assert files(root)[3].name.endswith("000003.lmrj"), "the quiet hour's file stayed open past it"
    journal.close("stopped")


def test_a_damaged_block_costs_itself_and_a_torn_end_is_cut(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    root = tmp_path / "tape"
    journal = journal_at(root)
    for n in range(6):
        put(journal, (1, START_NS + n * 1000, b'{"n":%d}' % n), (1, START_NS + n * 1000 + 1, b"LMRJ is no block"))
    journal.close("stopped", position=12)
    (path,) = files(root)
    whole = path.read_bytes()
    blocks = [block for block in raw.iter_blocks(path.open("rb").read) if isinstance(block, raw.Block)]

    # A byte of the third block's payload, and a byte of the fourth's length.
    for spoil in (blocks[3].end - 9, blocks[3].end + 8):
        data = bytearray(whole)
        data[spoil] ^= 0x10
        path.write_bytes(data)
        kept = [n for n in range(6) if n != (2 if spoil < blocks[3].end else 3)]
        assert [json.loads(p)["n"] for _, _, p in frames_of(root) if p.startswith(b"{")] == kept
        assert "frames are missing from the journal" in caplog.text
        caplog.clear()
        with pytest.raises(raw.JournalError, match="missing"):
            frames_of(root, strict=True)

    # Killed in the middle of the last frames' block: that block goes, and the file is whole again.
    partial = path.with_name(path.name + ".partial")
    path.unlink()
    partial.write_bytes(whole[: blocks[6].end - 5])
    assert raw.finish_partial(partial) == path
    assert path.read_bytes() == whole[: blocks[5].end]
    assert len(frames_of(root)) == 10

    # One that never got past saying what it is holds nothing.
    path.rename(partial)
    partial.write_bytes(whole[: blocks[1].end - 5])
    assert raw.finish_partial(partial) is None and files(root) == []


def test_a_block_of_a_later_format_is_refused(tmp_path: Path) -> None:
    root = tmp_path / "bybit-linear"
    journal = journal_at(root)
    put(journal, (1, START_NS, b"x"))
    journal.close("stopped")
    (path,) = files(root)
    data = path.read_bytes()
    head = bytearray(data[: raw.HEAD.size])
    head[4] = 2
    length = raw.HEAD.unpack_from(data)[3]
    payload = data[raw.HEAD.size : raw.HEAD.size + length]
    path.write_bytes(bytes(head) + payload + raw._checksum(bytes(head), payload) + data[raw.HEAD_BYTES + length :])
    with pytest.raises(raw.JournalError, match="version 2"):
        frames_of(root)


# ------------------------------------------------------------------ the disk


def test_a_disk_that_falls_behind_never_holds_the_owner_and_every_loss_is_stated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    root = tmp_path / "tape"
    stalled = threading.Event()
    write = os.writev

    def slow(descriptor: int, parts: Any) -> int:
        stalled.wait(10.0)
        return write(descriptor, parts)

    monkeypatch.setattr(raw.os, "writev", slow)
    journal = journal_at(root, buffer_bytes=20_000)
    sent = [(1, START_NS + n, b"%06d" % n + b"x" * 994) for n in range(100)]
    took = []
    started = time.monotonic()
    for frame in sent:
        took.append(put(journal, frame))
    assert time.monotonic() - started < 1.0, "a put waited on the disk"
    kept = [frame for frame, taken in zip(sent, took) if taken]
    lost = [frame for frame, taken in zip(sent, took) if not taken]
    assert 10 <= len(kept) <= 25 and took == sorted(took, reverse=True)
    assert journal.status()["lost_records"] == len(lost) and journal.status()["waiting_bytes"] > 0

    stalled.set()
    deadline = time.monotonic() + 5.0
    while journal.status()["waiting_bytes"] and time.monotonic() < deadline:
        time.sleep(0.01)
    after = (1, START_NS + 100, b"after")
    assert put(journal, after)
    journal.close("stopped", position=101)

    assert frames_of(root) == kept + [after]
    with pytest.raises(raw.JournalError, match="the disk fell behind"):
        frames_of(root, strict=True)
    (path,) = files(root)
    (statement,) = [
        json.loads(block.payload[raw.EVENT.size :])
        for block in raw.iter_blocks(path.open("rb").read)
        if isinstance(block, raw.Block) and block.flags & raw.LOST_BLOCK
    ]
    assert statement["records"] == statement["blocks"] == len(lost)
    assert (statement["from_ns"], statement["to_ns"]) == (lost[0][1], lost[-1][1])
    assert journal.closed[0]["lost_records"] == len(lost)
    assert "frames are being lost" in caplog.text


def test_a_write_the_disk_refuses_leaves_whole_blocks_and_is_tried_again(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "tape"
    refusing = threading.Event()
    write = os.writev

    def refused(descriptor: int, parts: Any) -> int:
        if refusing.is_set():
            os.write(descriptor, bytes(parts[0]) + bytes(parts[1])[:3])  # torn, as a filling disk leaves it
            raise OSError(errno.ENOSPC, "No space left on device")
        return write(descriptor, parts)

    monkeypatch.setattr(raw.os, "writev", refused)
    journal = journal_at(root)
    put(journal, (1, START_NS, b"before"))
    while journal.status()["records"] < 1:
        time.sleep(0.01)
    refusing.set()
    put(journal, (1, START_NS + 1, b"meanwhile"))
    deadline = time.monotonic() + 5.0
    while not journal.status()["failing"] and time.monotonic() < deadline:
        time.sleep(0.01)
    assert journal.status()["error"] == "[Errno 28] No space left on device"
    assert frames_of(root) == [(1, START_NS, b"before")]
    refusing.clear()
    put(journal, (1, START_NS + 2, b"after"))
    journal.close("stopped")
    assert [payload for _, _, payload in frames_of(root, strict=True)] == [b"before", b"meanwhile", b"after"]
    assert journal.status()["lost_records"] == 0 and not journal.status()["failing"]


def test_a_disk_under_the_free_floor_takes_nothing_and_loses_nothing_that_fits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "tape"
    usage = shutil.disk_usage(tmp_path)
    free = {"bytes": 500}
    monkeypatch.setattr(raw.shutil, "disk_usage", lambda _path: usage._replace(free=free["bytes"]))
    monkeypatch.setattr(raw, "FLOOR_CHECK_SECONDS", 0.05)
    journal = journal_at(root, min_free_bytes=1_000)
    put(journal, (1, START_NS, b"held"))
    time.sleep(0.5)
    assert not (root / raw.DIRECTORY).exists() and journal.status()["failing"]
    free["bytes"] = 1_000
    journal.close("stopped")
    assert frames_of(root, strict=True) == [(1, START_NS, b"held")]


def test_a_stop_on_a_dead_disk_ends_and_counts_what_it_could_not_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_descriptor: int, _parts: Any) -> int:
        raise OSError(errno.EIO, "Input/output error")

    monkeypatch.setattr(raw.os, "writev", refuse)
    journal = journal_at(tmp_path / "tape")
    put(journal, (1, START_NS, b"a"), (1, START_NS + 1, b"b"))
    journal.close("stopped", timeout=0.3)
    assert not journal.thread.is_alive()
    assert journal.status()["lost_records"] == 2 and files(tmp_path / "tape") == []


# --------------------------------------------------------- the root's keepers


def test_the_compressor_receipts_what_a_run_left_and_leaves_a_living_writers_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(storage, "JOURNAL_WRITER_SECONDS", 0.5)
    root = tmp_path / "bybit-linear"
    dead = journal_at(root)
    put(dead, (1, START_NS + 5, b"one"), (1, START_NS + 6, b"two"))
    dead.close("stopped", position=2)
    (closed,) = files(root)
    left = closed.with_name(closed.name.replace("-001-000000", "-002-000000") + ".partial")
    left.write_bytes(closed.read_bytes()[:-20])  # another reader's, killed at its last block
    alive = journal_at(root, launch=3)
    put(alive, (1, START_NS + 9, b"three"))
    while alive.status()["records"] < 1:
        time.sleep(0.01)

    compressor = storage.Compressor(root, storage.Manifest(root))
    compressor.start()
    compressor.close()
    names = [path.name for path in files(root)]
    assert names == [
        f"frames-{START_NS}-001-000000.lmrj.zst",
        f"frames-{START_NS}-002-000000.lmrj.zst",
        f"frames-{START_NS}-003-000000.lmrj.partial",
    ]
    receipts = storage.read_receipts(root / "manifest.jsonl")
    for launch in ("001", "002"):
        receipt = receipts[f"_raw/2027-01-15/08/frames-{START_NS}-{launch}-000000.lmrj.zst"]
        assert receipt["kind"] == "raw_compressed" and receipt["records"] == 2 and receipt["run"] == f"{START_NS}-{launch}"
        assert (receipt["first_receive_ns"], receipt["day"], receipt["hour"]) == (START_NS + 5, "2027-01-15", "08")
    assert sorted(payload for _, _, payload in frames_of(root)) == [b"one", b"one", b"three", b"two", b"two"]
    alive.close("stopped")
    assert "segment-" not in "".join(names) and not HostRoot(root).hours(), "the journal reads as tape"


def test_a_killed_reader_costs_its_last_moment_and_its_file_recovers(tmp_path: Path) -> None:
    def venue(connection: Any) -> None:
        for n in range(3_000):
            connection.send(b'{"n":%d}' % n)
            if n % 100 == 99:
                time.sleep(0.005)
        connection.recv()

    root = tmp_path / "bybit-linear"
    root.mkdir()
    driver = Driver(record.spawn_reader)
    with _served(venue) as server:
        driver.command(op="journal", root=str(root), run=f"{time.time_ns()}-001", about=ABOUT)
        driver.command(op="open", link=1, url=f"ws://localhost:{server.socket.getsockname()[1]}", shard=0, ping=None)
        driver.read(lambda log: len(driver.of(reader.FRAME)) >= 2_000)
        time.sleep(3 * raw.BLOCK_SECONDS)
        os.kill(driver.process.pid, signal.SIGKILL)
        driver.process.wait(10.0)
    os.close(driver.commands)
    os.close(driver.events)
    (path,) = files(root)
    assert path.name.endswith(".partial")
    compressor = storage.Compressor(root, storage.Manifest(root))
    compressor.start()
    compressor.close()
    hours = sorted({path.parent.parent.name + "T" + path.parent.name for path in files(root)})
    numbers = [json.loads(frame.payload)["n"] for hour in hours for frame in raw.iter_frames(HostRoot(root), hour)]
    assert numbers == list(range(len(numbers))) and len(numbers) >= 2_000


# -------------------------------------------------------------- the reader's


def replayed(root: Path, hours: list[str]) -> tuple[list[bytes], list[raw.LinkEvent], list[Any]]:
    """A journal as `replay` gives it: the frames' events in order, the links' own, and everything else."""

    frames: list[bytes] = []
    links: list[raw.LinkEvent] = []
    rest: list[Any] = []
    start_ns, end_ns = raw.hour_span(hours[0])[0], raw.hour_span(hours[-1])[1]
    for found in raw.replay(HostRoot(root), hours, start_ns=start_ns, end_ns=end_ns):
        if type(found) is list:
            frames.extend(found)
        elif isinstance(found, raw.LinkEvent):
            links.append(found)
        else:
            rest.append(found)
    return frames, links, rest


def this_hour(*, before: int = 0) -> list[str]:
    now = time.time_ns()
    return sorted({raw.hour_name(now - before), raw.hour_name(now)})


def test_the_journal_is_the_frames_the_recorder_got_and_the_links_that_brought_them(tmp_path: Path, reader_in_thread: Any) -> None:
    large = b"l" * 300_000

    def venue(connection: Any) -> None:
        connection.send(b'{"subscribed":%d}' % len(connection.recv()))
        for n in range(500):
            connection.send(b'{"n":%d}' % n)
        connection.send(large)
        connection.send([b"frag", b"men", b"ted"])
        connection.send("d\u00e9j\u00e0 vu")
        connection.close(1012, "restarting")

    root = tmp_path / "bybit-linear"
    root.mkdir()
    run = f"{time.time_ns()}-001"
    driver = Driver(reader_in_thread)
    with _served(venue) as server:
        url = f"ws://localhost:{server.socket.getsockname()[1]}/v5"
        driver.command(op="journal", root=str(root), run=run, about=ABOUT)
        for link in (1, 2):
            driver.command(op="open", link=link, url=url, shard=link + 10, ping=None, tier="deep")
            driver.read(lambda log, link=link: bool(driver.of(reader.OPENED, link)))
            driver.command(op="send", link=link, text='{"op":"subscribe","args":["a"]}')
        driver.read(lambda log: bool(driver.of(reader.ENDED, 1) and driver.of(reader.ENDED, 2)))
        driver.stop()

    frames, links, rest = replayed(root, this_hour(before=60 * 10**9))
    given = [event for event in driver.log if event[0] == reader.FRAME]
    assert len(given) == 2 * 504 and large in driver.payloads(1) and b"fragmented" in driver.payloads(2)
    assert [(kind, link, a, b, body) for frame in frames for kind, link, a, b, body in raw.iter_events(frame)] == given
    for link in (1, 2):
        story = [event for event in links if event.link == link and event.kind not in (raw.STATS, raw.ABOUT)]
        assert [event.kind for event in story] == [raw.OPENED, raw.SENT, raw.ENDED]
        assert json.loads(story[0].body) == {
            "url": url, "shard": link + 10, "ping": None, "tier": "deep", "address": "127.0.0.1"
        }
        assert story[1].body == b'{"op":"subscribe","args":["a"]}'
        assert b"code 1012, reason 'restarting'" in story[2].body
        stamps = [event.a for event in story]
        assert stamps == sorted(stamps) and stamps[0] <= driver.of(reader.FRAME, link)[0][2] + 1_000_000_000
    assert [type(item).__name__ for item in rest] == ["RecorderStart", "ReplayEnd"] and rest[1].whole
    told = [json.loads(event[4]) for event in driver.log if event[0] == reader.JOURNAL]
    assert told[-1]["status"]["records"] == 2 * 504 and [closed["path"] for note in told for closed in note["closed"]]


def test_frames_the_recorder_has_no_room_for_are_journalled_as_they_are_read_and_replay_in_its_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reader_in_thread: Any
) -> None:
    """Two links flood a recorder that takes nothing for a while: what the reader
    holds for it is on disk before it has patience to lose, a held frame
    replays where it was handed over at last, and a dropped one where it was dropped."""

    monkeypatch.setattr(reader, "SOCKET_QUEUE_FRAMES", 64)
    monkeypatch.setattr(reader, "QUEUE_PUT_TIMEOUT_SECONDS", 1.5)
    monkeypatch.setattr(reader, "EVENTS_BUFFER_BYTES", 4096)
    pad = " " * 100

    def flood(connection: Any) -> None:
        name = connection.recv()
        try:
            for n in range(20_000):
                connection.send(json.dumps({"from": name, "n": n, "pad": pad}))
        except Exception:  # the reader closed it
            return

    root = tmp_path / "bybit-linear"
    root.mkdir()
    driver = Driver(reader_in_thread)
    with _served(flood) as server:
        url = f"ws://localhost:{server.socket.getsockname()[1]}"
        driver.command(op="journal", root=str(root), run=f"{time.time_ns()}-001", about=ABOUT)
        for link in (1, 2):
            driver.command(op="open", link=link, url=url, shard=link, ping=None)
            driver.command(op="send", link=link, text=f"link{link}")
            time.sleep(0.1)
            driver.command(op="send", link=link, text=f"link{link}")
        time.sleep(1.0)
        # Nothing has been read from the events pipe, and nothing dropped yet.
        waiting = {(frame.link, frame.payload) for hour in this_hour() for frame in raw.iter_frames(HostRoot(root), hour)}
        assert len(waiting) > 128
        # A moment's room: some of what was held goes over in its turn, then nothing again until both links overrun.
        driver.read(lambda log: len(driver.of(reader.FRAME)) > 300)
        time.sleep(2.5)
        driver.read(lambda log: bool(driver.of(reader.ENDED, 1) and driver.of(reader.ENDED, 2)), timeout=20.0)
        driver.stop()

    given = [event for event in driver.log if event[0] in (reader.FRAME, reader.DROPPED)]
    dropped = {event[1]: event[2] for event in given if event[0] == reader.DROPPED}
    assert set(dropped) == {1, 2}
    frames, links, rest = replayed(root, this_hour(before=60 * 10**9))
    read = [next(raw.iter_events(frame)) for frame in frames]
    # Take out of the replay, before each drop, the frames it dropped: what is left is what the recorder got.
    order: list[Any] = []
    replay = iter(read)
    for event in given:
        if event[0] == reader.FRAME:
            order.append(next(replay)[1:])
        else:
            lost = [next(replay) for _ in range(event[2])]
            assert {link for _, link, *_ in lost} == {event[1]} and lost[-1][2] == event[3]
    assert next(replay, None) is None
    assert order == [event[1:] for event in given if event[0] == reader.FRAME]
    for link in (1, 2):
        numbers = [json.loads(body)["n"] for _, owner, _, _, body in read if owner == link]
        assert numbers == list(range(len(numbers))), "a frame is missing, twice or out of order"
    assert rest[-1].whole


def test_a_links_frames_keep_their_order_however_its_clocks_jitter(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A frame's two stamps are two clock readings, and a read's monotonic one
    can land a moment behind the read before's. Held, handed over a few at a
    time and dropped, one link's frames stay in the order they were read."""

    root = tmp_path / "bybit-linear"
    root.mkdir()
    commands, commands_write = os.pipe()
    events_read, events = os.pipe()
    loop = reader.Reader(commands, events)
    ours, theirs = sockets.socketpair()
    links = [reader.Link(ident, ours) for ident in (1, 2)]
    loop.links = {link.ident: link for link in links}
    now_ns = time.time_ns()
    loop.command({"op": "journal", "root": str(root), "run": f"{now_ns}-001", "about": ABOUT})
    given: list[bytes] = []
    monos = [100, 90, 95, 80, 200, 150, 160, 155]
    try:
        for turn, room in enumerate((2, 0, 3, 1, 100)):
            monkeypatch.setattr(reader, "EVENTS_BUFFER_BYTES", room * (reader.EVENT.size + 4))
            for link in links:
                link.pending.extend((b"%d%03d" % (link.ident, turn * 8 + n), now_ns + turn, turn * 50 + mono) for n, mono in enumerate(monos))
            loop._deliver(0)
            given.extend(body for _, _, _, _, body in raw.iter_events(bytes(loop.out)))
            loop.out.clear()
        # And what is still held as the loop ends is journalled there.
        links[0].pending.append((b"last", now_ns + 9, 1))
        loop.orphaned = True
        loop._end_journal()
    finally:
        for sock in (ours, theirs):
            sock.close()
        for descriptor in (commands, commands_write, events_read, events):
            os.close(descriptor)
    frames, _links, _rest = replayed(root, this_hour(before=60 * 10**9))
    read = [body for frame in frames for *_, body in raw.iter_events(frame)]
    assert read == given + [b"last"] and len(given) == 80
    for link in (b"1", b"2"):
        mine = [body for body in read if body.startswith(link)]
        assert mine == sorted(mine) and len(mine) == 40


def test_what_a_reader_read_is_journalled_when_its_recorder_dies(tmp_path: Path) -> None:
    def venue(connection: Any) -> None:
        for n in range(5_000):
            connection.send(b'{"n":%d,"pad":"%s"}' % (n, b"x" * 500))
        sent.set()
        time.sleep(5.0)

    sent = threading.Event()
    root = tmp_path / "bybit-linear"
    root.mkdir()
    driver = Driver(record.spawn_reader)
    with _served(venue) as server:
        driver.command(op="journal", root=str(root), run=f"{time.time_ns()}-001", about=ABOUT)
        driver.command(op="open", link=1, url=f"ws://localhost:{server.socket.getsockname()[1]}", shard=0, ping=None)
        # The recorder takes nothing, and is gone: its ends of both pipes close.
        sent.wait(2.0)
        time.sleep(0.5)
        os.close(driver.commands)
        os.close(driver.events)
        driver.process.wait(20.0)
    frames, _links, rest = replayed(root, this_hour(before=60 * 10**9))
    numbers = [json.loads(body)["n"] for frame in frames for *_, body in raw.iter_events(frame)]
    assert numbers == list(range(len(numbers))) and len(numbers) > 2_000, len(numbers)
    assert rest[-1].whole, "the reader did not say it had ended"
    assert not [path for path in files(root) if path.name.endswith(".partial")]


# ------------------------------------------------------------------ the verb


def test_the_raw_verb_prints_an_hours_frames_and_its_links_from_a_root_or_an_archive(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "bybit-linear"
    journal = journal_at(root)
    payload = (
        raw.event(raw.OPENED, 1, START_NS, 10, b'{"url":"wss://venue"}')
        + block_of((1, START_NS + 1, b'{"topic":"x"}'), (2, START_NS + 2, b"\xff\x00"))
        + raw.event(raw.DROPPED, 2, 0, START_NS + 2)
    )
    journal.put((payload,), records=2, position=0, first_ns=START_NS, last_ns=START_NS + 2)
    journal.close("stopped", position=2)

    def said(*argv: str) -> list[dict[str, Any]]:
        assert cli.main(["raw", *argv]) == 0
        return [json.loads(line) for line in capsys.readouterr().out.splitlines()]

    first = {"wall_ns": START_NS + 1, "mono_ns": (START_NS + 1) // 1000, "link": 1, "recorder": START_NS, "payload": '{"topic":"x"}'}
    assert said(str(root), "--hour", HOUR, "--link", "1") == [first]
    lines = said(str(root), "--hour", HOUR)
    second = {"wall_ns": START_NS + 2, "mono_ns": (START_NS + 2) // 1000, "link": 2, "recorder": START_NS, "payload_base64": "/wA="}
    assert lines == [first, second]
    events = said(str(root), "--hour", HOUR, "--events")
    assert [line.get("event") for line in events[:4]] == ["opened", None, None, "dropped"]
    assert events[0]["payload"] == '{"url":"wss://venue"}'
    assert said(str(root), "--hour", HOUR, "--limit", "1") == [first]
    with pytest.raises(SystemExit) as none:
        cli.main(["raw", str(root), "--hour", "2027-01-15T05"])
    assert none.value.code == 2 and "holds no raw journal" in capsys.readouterr().err

    # The same hour from the archive `pack` writes of it.
    from market_tape import pack

    compressor = storage.Compressor(root, storage.Manifest(root))
    compressor.start()
    compressor.close()
    (root / "status.json").write_text(json.dumps({"venue": "bybit", "raw": {"ship": True}}), encoding="utf-8")
    (candidate,) = pack.journal_candidates(root, now=START_NS / 1e9 + 7_200, grace_seconds=300)
    archive, manifest = pack.build_archive(candidate, root, tmp_path / "staging", storage.read_receipts(root / "manifest.jsonl"))
    shelf = tmp_path / "box" / "bybit-linear"
    (shelf / "2027/01/15").mkdir(parents=True)
    archive.rename(shelf / candidate.remote_name)
    assert candidate.remote_name == "2027/01/15/2027-01-15T08Z.raw.tar" and manifest["kind"] == "market_tape_raw_hour"
    assert said(str(shelf), "--hour", HOUR) == lines
    assert ArchiveDir(shelf).hours() == [], "a raw archive reads as an hour of tape"

