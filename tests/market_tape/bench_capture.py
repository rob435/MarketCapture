"""What a frame costs the capture path, on synthetic Bybit-shaped frames: no network, under a minute.

```text
.venv/bin/python tests/market_tape/bench_capture.py [--frames N] [--rounds N] [--json]
```

| Measured | Is |
| --- | --- |
| `reader` | a websocket's bytes cut into messages, merged and encoded for the recorder: the reader's loop without its syscalls |
| `reader_journal` | the same with the raw journal on, its files written, checksummed and synced; `cpu` counts the journal's thread too |
| `normalize` | the adapter alone: a frame's JSON to tape rows |
| `normalize_append` | the adapter and `SegmentWriter.append`: rows on the disk |
| `writer` | the recorder's writer thread from the capture queue to the disk: the two above with the metering, clocks and book account |
| `merge` | the merge alone (`market_tape/merge.py`), a frame of either link, its rows built beforehand |
| `writer_two_links` | `writer` with every topic on two links: the cost of a venue message, both its copies read, metered, normalized and merged, and one written |

Each is nanoseconds a frame (of `writer_two_links`, a message), `wall` and `cpu` (every thread of the process),
the best of `--rounds`; `loop` is the reader's own thread alone, which is what
a frame's stamp and the next socket read wait on. The frames are the same for every run (a seeded mix of
400 symbols: 62 % book, 18 % trades, 20 % tickers, ~280 B each), so two
checkouts compare: copy this file beside the older one's tests and run it
there. A measurement the checkout has no code for is left out.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from market_tape import reader  # noqa: E402  # the checkout this file is in, installed or not
from market_tape.config import CaptureConfig, Feed, StorageSettings, Tier, Universe, VenueSettings  # noqa: E402
from market_tape.record import Recorder  # noqa: E402
from market_tape.storage import SegmentWriter  # noqa: E402
from market_tape.venues.bybit import BybitAdapter  # noqa: E402

START_NS = 1_800_000_000 * 1_000_000_000
SYMBOLS = 400
#: Messages one socket read completes.
FRAMES_A_READ = 8


def synthetic(count: int) -> list[bytes]:
    rng = random.Random(1)
    updates: dict[str, int] = {}
    frames = []
    for n in range(count):
        symbol, kind, ts = f"C{n % SYMBOLS}USDT", rng.random(), 1_800_000_000_000 + n // 10
        if kind < 0.62:
            first = symbol not in updates
            updates[symbol] = updates.get(symbol, 0) + 1
            depth = 50 if first else rng.randint(1, 8)

            def levels(base: float, depth: int = depth) -> list[list[str]]:
                return [[f"{base + level * 0.0001:.4f}", str(rng.randint(1, 9999))] for level in range(depth)]

            data: Any = {"s": symbol, "b": levels(1.0), "a": levels(1.1), "u": updates[symbol], "seq": 10**9 + n}
            message = {"topic": f"orderbook.50.{symbol}", "type": "snapshot" if first else "delta", "ts": ts, "data": data, "cts": ts - 3}
        elif kind < 0.8:
            trade = {"T": ts - 2, "s": symbol, "S": "Buy", "v": "12.3", "p": "1.0512", "L": "PlusTick", "i": f"{n:032x}", "BT": False}
            message = {"topic": f"publicTrade.{symbol}", "type": "snapshot", "ts": ts, "data": [trade]}
        else:
            data = {"symbol": symbol, "markPrice": "1.0512", "indexPrice": "1.0511", "bid1Price": "1.05", "openInterest": "123456"}
            message = {"topic": f"tickers.{symbol}", "type": "delta", "data": data, "cs": n, "ts": ts}
        frames.append(json.dumps(message, separators=(",", ":")).encode())
    return frames


def timed(run: Callable[[], None]) -> tuple[float, ...]:
    wall, cpu = time.perf_counter(), time.process_time()
    run()
    return time.perf_counter() - wall, time.process_time() - cpu


def bench_reader(frames: list[bytes], rounds: int, *, journal: bool) -> tuple[float, ...] | None:
    """The reader's own loop over whole reads, its events thrown away as a pipe would take them."""

    if journal and not hasattr(reader.Reader, "_start_journal"):
        return None
    reads = []
    for at in range(0, len(frames), FRAMES_A_READ):
        wire = b""
        for payload in frames[at : at + FRAMES_A_READ]:
            head = bytes([0x81, len(payload)]) if len(payload) < 126 else b"\x81\x7e" + len(payload).to_bytes(2, "big")
            wire += head + payload
        reads.append(wire)
    best: tuple[float, ...] = (float("inf"),)
    own = float("inf")
    with tempfile.TemporaryDirectory() as directory:
        commands, commands_write = os.pipe()
        events_read, events = os.pipe()
        loop = reader.Reader(commands, events)
        ours, theirs = socket.socketpair()
        link = reader.Link(1, ours)
        loop.links[1] = link
        if journal:
            loop._start_journal({"root": directory, "run": f"{START_NS}-001", "about": {}})
        clock = [0]

        def passes() -> None:
            nonlocal own
            base = clock[0]
            clock[0] += len(reads) * 100_000
            started = time.thread_time()
            for n, wire in enumerate(reads):
                now_ns = base + n * 100_000
                loop._frames(link, wire, START_NS + now_ns, now_ns)
                loop._deliver(now_ns)
                if journal:
                    loop._feed_journal(time.monotonic_ns())
                loop.out.clear()
            own = min(own, time.thread_time() - started)
            if journal:
                assert loop.journal is not None
                loop._hand_block()
                while loop.journal.status()["waiting_bytes"]:
                    time.sleep(0.0005)

        passes()
        for _ in range(rounds):
            best = min(best, timed(passes))
        if journal:
            loop._end_journal()
            assert loop.journal is not None and loop.journal.status()["lost_records"] == 0
        for sock in (ours, theirs):
            sock.close()
        for descriptor in (commands, commands_write, events_read, events):
            os.close(descriptor)
    return (*best, own)


def bench_normalize(frames: list[bytes], rounds: int) -> tuple[float, ...]:
    adapter = BybitAdapter(market="linear")

    def run() -> None:
        normalize = adapter.normalize
        for n, payload in enumerate(frames):
            normalize(payload, START_NS + n * 1_000, n + 1)

    return min(timed(run) for _ in range(rounds))


def bench_normalize_append(frames: list[bytes], rounds: int) -> tuple[float, ...]:
    adapter = BybitAdapter(market="linear")
    with tempfile.TemporaryDirectory() as directory:
        writer = SegmentWriter(Path(directory), 1 << 40, 20_000, 16 * 1024)
        clock = [START_NS]

        def run() -> None:
            normalize, append, base = adapter.normalize, writer.append, clock[0]
            clock[0] += len(frames) * 1_000
            for n, payload in enumerate(frames):
                for row in normalize(payload, base + n * 1_000, n + 1):
                    append(row)

        run()  # every segment opens once, here
        return min(timed(run) for _ in range(rounds))


def bench_writer(frames: list[bytes], rounds: int, *, links: int = 1) -> tuple[float, ...] | None:
    more = {} if links == 1 else {"redundancy": links}
    if not set(more) <= set(CaptureConfig.__dataclass_fields__):
        return None
    order = [(1, n) for n in range(len(frames))] if links == 1 else two_links(len(frames))
    with tempfile.TemporaryDirectory() as directory:
        config = CaptureConfig(
            venue=VenueSettings("bybit", "linear"),
            storage=StorageSettings(
                root=Path(directory), queue_frames=1 << 22, segment_max_mb=1 << 20, segment_buffer_kb=16, fsync_every_records=20_000
            ),
            tiers=(Tier("deep", (Feed("book", "50"),), Universe("symbols", symbols=("C0USDT",))),),
            **more,
        )
        recorder = Recorder(config, adapter=BybitAdapter(rest_url="http://unused"))
        for link in range(1, links + 1):
            recorder.reader.tiers[link] = "deep"
            if recorder.config.redundancy > 1:
                recorder.links.event({"event": "open", "link": link, "leg": link - 1, "mono_ns": 1}, START_NS)
        best: tuple[float, ...] = (float("inf"),)
        for turn in range(rounds + 1):
            base = START_NS + turn * len(frames) * 1_000
            mono_ns = time.monotonic_ns()
            recorder.frames.put_batch(
                [
                    reader.EVENT.pack(len(frames[n]), reader.FRAME, link, base + at * 1_000 // links, mono_ns) + frames[n]
                    for at, (link, n) in enumerate(order)
                ]
            )
            recorder.frames.put(None)
            # On a thread, as it runs; the first round opens the segments.
            took = timed(lambda: _on_a_thread(recorder._write_loop))
            best = min(best, took) if turn else best
        assert recorder.malformed_frames == 0 and recorder.written_rows == len(frames) * (rounds + 1)
        recorder.writer.close()
    return best


#: Frames one link is behind the other, by turns: about 20 ms of a busy venue.
LAG_FRAMES = 100


def two_links(count: int) -> list[tuple[int, int]]:
    """The order two links bring the same `count` frames in: `(link, frame)`,
    the first ahead for a while and then the second."""

    order = []
    for start in range(0, count, LAG_FRAMES):
        ahead, behind = (1, 2) if start // LAG_FRAMES // 10 % 2 else (2, 1)
        block = range(start, min(start + LAG_FRAMES, count))
        order += [(ahead, n) for n in block] + [(behind, n) for n in block]
    return order


def bench_merge(frames: list[bytes], rounds: int) -> tuple[float, ...] | None:
    try:
        from market_tape.recorder.links import Links
    except ImportError:
        return None
    order = two_links(len(frames))
    links = Links([BybitAdapter(market="linear"), BybitAdapter(market="linear")], hourly=True)
    for link in (1, 2):
        links.event({"event": "open", "link": link, "leg": link - 1, "mono_ns": 1}, START_NS)
    best: tuple[float, ...] = (float("inf"),)
    for turn in range(rounds + 1):
        base = 1 + turn * len(order) * 1_000
        said = [
            (link, links.adapters[link - 1].normalize(frames[n], START_NS + base + at * 1_000, base + at * 1_000), base + at * 1_000)
            for at, (link, n) in enumerate(order)
        ]
        written = 0

        def run() -> None:
            nonlocal written
            merge = links.merger.take
            for link, rows, mono_ns in said:
                written += len(merge(link, rows, mono_ns))

        took = timed(run)
        assert written == len(frames)
        best = min(best, took) if turn else best
    return tuple(clock / 2 for clock in best)  # `main` divides by the frames of one link


def _on_a_thread(run: Callable[[], None]) -> None:
    thread = threading.Thread(target=run)
    thread.start()
    thread.join()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--frames", type=int, default=60_000)
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    frames = synthetic(args.frames)
    measured = {
        "reader": bench_reader(frames, args.rounds, journal=False),
        "reader_journal": bench_reader(frames, args.rounds, journal=True),
        "normalize": bench_normalize(frames, args.rounds),
        "normalize_append": bench_normalize_append(frames, args.rounds),
        "writer": bench_writer(frames, args.rounds),
        "merge": bench_merge(frames, args.rounds),
        "writer_two_links": bench_writer(frames, args.rounds, links=2),
    }
    results = {
        name: {f"{clock}_ns": round(seconds / len(frames) * 1e9) for clock, seconds in zip(("wall", "cpu", "loop"), took)}
        for name, took in measured.items()
        if took is not None
    }
    if args.json:
        print(json.dumps({"frames": len(frames), "bytes_a_frame": sum(map(len, frames)) // len(frames), **results}))
        return 0
    print(f"{len(frames)} frames, {sum(map(len, frames)) / len(frames):.0f} B each, best of {args.rounds}")
    for name, took in results.items():
        figures = "  ".join(f"{took[clock]:>6} ns {clock.removesuffix('_ns'):<4}" for clock in took)
        print(f"{name:<18} {1e9 / took['wall_ns']:>10,.0f} frames/s  {figures}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
