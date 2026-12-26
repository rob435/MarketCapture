"""An hour of tape rebuilt from the raw journal (`market_tape.renormalize`), against the tape the recorder wrote.

The real `Recorder` records a scripted Bybit over real sockets, its reader
included, with a side lane handing it rows for the same symbols and the host's
clock crossing an hour while it runs. What it holds the rebuild to:

- an hour the recorder wrote whole comes back byte for byte: the same files of
  the same rows, lane rows and re-subscriptions among them, across a restart;
- an hour that lost frames comes back with every frame the reader read: to an
  overrun, to a frame no normalizer took, to a recorder killed with its queue
  full;
- the hour's coverage record says what is true of the rebuilt hour, and the
  ledger reads it so;
- the change is whole or not at all, whatever a crash cuts short; receipts,
  `verify` and `pack` agree with it; a shipped hour is refused;
- a running recorder rebuilds its own marked hours, and none of them packs before.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

import pytest
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import ServerConnection, serve

from market_tape import pack, raw, reader, record, renormalize, storage, verify
from market_tape.config import CaptureConfig, Feed, RawSettings, StorageSettings, Tier, Universe, VenueSettings
from market_tape.coverage import build_ledger
from market_tape.load import HostRoot, iter_coverage, iter_rows
from market_tape.record import Recorder, Shard
from market_tape.recorder import repair as repair_module
from market_tape.recorder import shard as shard_module
from market_tape.recorder.journal import adopt_killed
from market_tape.registry import VENUES, venue_spec
from market_tape.schema import funding_row
from market_tape.venues.bybit import BybitAdapter

FRAMES = Path(__file__).parent / "venue_frames"
HOUR_NS = raw.HOUR_NS
#: The hour that ends while a run is under way ends here, an hour or two ago:
#: the runs' clock is set back to it, and a rebuild in a process of its own finds both hours over.
BOUNDARY_NS = (time.time_ns() // HOUR_NS - 1) * HOUR_NS
BEFORE, AFTER = raw.hour_name(BOUNDARY_NS - 1), raw.hour_name(BOUNDARY_NS)
BOTH = f"{BEFORE}..{raw.hour_name(BOUNDARY_NS + HOUR_NS)}"
SYMBOLS = ("AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT")
FEEDS = (Feed("book", "50"), Feed("trades"), Feed("ticker"))
REAL_TIME_NS = time.time_ns


class Venue:
    """A Bybit that answers a book or ticker subscribe with a snapshot and then
    streams, every frame distinct; `n` numbers them."""

    def __init__(self, *, pause: float = 0.002, malformed_every: int = 0) -> None:
        self.pause = pause
        self.malformed_every = malformed_every
        self.lock = threading.Lock()
        self.n = 0
        self.books: dict[str, int] = {}
        self.stop = threading.Event()
        self.flood = False

    def _next(self) -> int:
        with self.lock:
            self.n += 1
            return self.n

    def frame(self, topic: str, *, first: bool = False) -> str:
        n = self._next()
        now_ms = REAL_TIME_NS() // 1_000_000
        kind, _, symbol = topic.rpartition(".")
        if kind.startswith("orderbook"):
            self.books[topic] = u = self.books.get(topic, 100) + 1
            levels = [[f"{100 - i}.{n % 10}", str(n)] for i in range(50 if first else 2)]
            data = {"s": symbol, "b": levels, "a": [[f"{101 + i}.5", "1"] for i in range(2)], "u": u, "seq": n}
            message = {"topic": topic, "type": "snapshot" if first else "delta", "ts": now_ms, "data": data, "cts": now_ms - 1}
        elif kind == "publicTrade":
            trade = {"T": now_ms - 1, "s": symbol, "S": "Buy", "v": "0.1", "p": f"100.{n}", "i": str(n)}
            message = {"topic": topic, "type": "snapshot", "ts": now_ms, "data": [trade]}
        else:
            message = {
                "topic": topic, "type": "snapshot" if first else "delta", "cs": n, "ts": now_ms,
                "data": {"symbol": symbol, "markPrice": f"100.{n}", "openInterest": str(n)},
            }
        text = json.dumps(message, separators=(",", ":"))
        return text[: len(text) // 2] if self.malformed_every and n % self.malformed_every == 0 else text

    def handle(self, connection: ServerConnection) -> None:
        topics: list[str] = []
        turn = 0
        try:
            while not self.stop.is_set():
                try:
                    message = json.loads(connection.recv(timeout=0))
                except TimeoutError:
                    message = None
                if message is not None and message["op"] == "subscribe":
                    for topic in message["args"]:
                        topics.append(topic)
                        if not topic.startswith("publicTrade."):
                            connection.send(self.frame(topic, first=True))
                    connection.send('{"success":true,"ret_msg":"","op":"subscribe"}')
                elif message is not None and message["op"] == "unsubscribe":
                    topics = [topic for topic in topics if topic not in message["args"]]
                for _ in range(40 if self.flood else 1):
                    if topics:
                        connection.send(self.frame(topics[turn % len(topics)]))
                        turn += 1
                if not self.flood:
                    time.sleep(self.pause)
        except ConnectionClosed:
            return


class Adapter(BybitAdapter):
    """Bybit with a side lane that hands the writer a settled payment for each
    symbol in turn, as fast as frames come: rows of the symbols' own segments,
    from a thread of their own."""

    def __init__(self, url: str) -> None:
        super().__init__(ws_url=url, rest_url="http://unused")

    def fetch_tables(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "instruments": [
                {"symbol": name, "status": "Trading", "quoteCoin": "USDT", "settleCoin": "USDT",
                 "contractType": "LinearPerpetual", "symbolType": ""}
                for name in SYMBOLS
            ],
            "tickers": [],
        }

    def start_lanes(self, feeds_by_symbol: Any, emit: Any, stop: threading.Event) -> list[threading.Thread]:
        def run() -> None:
            n = 0
            while not stop.wait(0.003):
                n += 1
                emit(
                    funding_row(
                        venue="bybit", symbol=SYMBOLS[n % len(SYMBOLS)], local_receive_ts_ns=time.time_ns(),
                        funding_time_ms=n, funding_rate=n / 1e7,
                    )
                )

        thread = threading.Thread(target=run, name="test-lane", daemon=True)
        thread.start()
        return [thread]


def capture_config(root: Path, **storage_settings: Any) -> CaptureConfig:
    settings = {"segment_max_mb": 0.05, "status_interval_seconds": 0.2, "min_free_disk_gb": 0.001, **storage_settings}
    return CaptureConfig(
        venue=VenueSettings("bybit", "linear"),
        storage=StorageSettings(root=root, **settings),
        tiers=(Tier("all", FEEDS, Universe("listed", quote="USDT")),),
        topics_per_connection=5,
        snapshot_cadence="hour",
        raw=RawSettings(),
    )


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """The host's wall clock, `offset` nanoseconds from the test's."""

    held = {"offset": 0}
    monkeypatch.setattr(time, "time_ns", lambda: REAL_TIME_NS() + held["offset"])
    monkeypatch.setattr(shard_module, "RECONNECT_BACKOFF_MIN_SECONDS", 0.1)
    return held


@pytest.fixture
def venue() -> Iterator[tuple[Venue, str]]:
    scripted = Venue()
    with serve(scripted.handle, "127.0.0.1", 0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield scripted, f"ws://127.0.0.1:{server.socket.getsockname()[1]}"
        scripted.stop.set()
        server.shutdown()


def wait_until(condition: Callable[[], bool], seconds: float = 20.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "gave up waiting"
        time.sleep(0.01)


def recorded(
    root: Path, url: str, spawn: Any, during: Callable[[Recorder], None], *, config: CaptureConfig | None = None
) -> Recorder:
    """One recorder's life on `root`: started, `during` run beside it, stopped."""

    recorder = Recorder(config or capture_config(root), adapter=Adapter(url))
    recorder.reader = record.ReaderProcess(recorder.frames, spawn=spawn)
    recorder._install_signals = lambda: None  # type: ignore[method-assign]  # the main thread's alone
    failures: list[BaseException] = []

    def run() -> None:
        try:
            recorder.run()
        except BaseException as exc:  # reported on the test's thread
            failures.append(exc)

    runner = threading.Thread(target=run, name="test-recorder", daemon=True)
    runner.start()
    try:
        during(recorder)
    finally:
        recorder.stop.set()
        runner.join(60.0)
    assert not runner.is_alive() and failures == [], failures
    return recorder


def finish(root: Path) -> None:
    """What `pack` does for an idle root before it looks at its hours."""

    compressor = storage.Compressor(root, storage.Manifest(root))
    compressor.start()
    compressor.close()


def segments(root: Path, hour: str) -> dict[str, bytes]:
    """Every segment of an hour, by its name in the hour: its rows as they decompress."""

    directory = root / hour.replace("T", "/")
    return {
        str(path.relative_to(directory)): subprocess.run(["zstd", "-dcq", str(path)], check=True, capture_output=True).stdout
        for path in sorted(directory.glob("*/segment-*.zst"))
    }


def across_the_hour(clock: dict[str, int]) -> Callable[[Recorder], None]:
    """Record a second and a half of the hour that ends, and as much of the next."""

    def during(recorder: Recorder) -> None:
        wait_until(lambda: recorder.written_rows > 0)
        clock["offset"] = BOUNDARY_NS - 1_500_000_000 - REAL_TIME_NS()
        # The maintenance tick re-subscribes every book and ticker as the hour turns.
        wait_until(lambda: time.time_ns() > BOUNDARY_NS + 1_500_000_000)
        assert sum(shard.reanchors for shard in recorder._all_shards()) > 0

    return during


def set_back(clock: dict[str, int], seconds: float = 4.0) -> None:
    clock["offset"] = BOUNDARY_NS - int(seconds * 1e9) - REAL_TIME_NS()


def numbers(rows: Iterable[Any]) -> list[int]:
    """The venue's own numbers of the frames these rows came from; a lane's rows have none."""

    found = []
    for row in rows:
        if row["kind"] == "public_trade":
            found.append(int(row["trade_id"]))
        elif row["kind"] != "funding_settlement":
            found.append(int(row["cross_sequence"]))
    return found


def journalled(root: Path, hours: Iterable[str]) -> list[int]:
    """The numbers of every well-formed data frame the journal holds of those hours."""

    probe = BybitAdapter()
    found = []
    for hour in hours:
        for frame in raw.iter_frames(HostRoot(root), hour, strict=True):
            try:
                found.extend(numbers(probe.normalize(frame.payload, 1, 1)))
            except ValueError:
                continue
    return found


def taped(root: Path, hours: Iterable[str]) -> list[int]:
    return numbers(iter_rows(HostRoot(root), hours, typed=False, strict=True))


def sound(root: Path, hours: str, capsys: pytest.CaptureFixture[str]) -> None:
    """Every file is its receipt's, every row and block in order, and nothing left lying about."""

    capsys.readouterr()
    assert verify.main([str(root), "--hours", hours, "--rows", "--strict"]) == 0, capsys.readouterr().out
    assert not [path for path in root.rglob("_meta/*") if not path.name.endswith(".zst")]
    assert not any((root / storage.REBUILD_DIRECTORY).glob("*/*"))


def test_an_hour_recorded_whole_is_rebuilt_byte_for_byte(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    _scripted, url = venue
    root = tmp_path / "bybit-linear"
    set_back(clock)
    first = recorded(root, url, reader_in_thread, across_the_hour(clock))
    # And a restart within the hour: another recorder, another adapter, another journal.
    second = recorded(root, url, reader_in_thread, lambda recorder: wait_until(lambda: recorder.written_rows > 300))
    assert first.dropped_frames == second.dropped_frames == 0
    finish(root)
    clock["offset"] = 0

    out = tmp_path / "again" / "bybit-linear"
    assert renormalize.main([str(root), "--hours", BOTH, "--out", str(out)]) == 0, capsys.readouterr().out
    for hour in (BEFORE, AFTER):
        live = segments(root, hour)
        assert len(live) > len(SYMBOLS), "no segment rolled at the size cap"
        assert segments(out, hour) == live
    kinds = {row["kind"] for row in iter_rows(HostRoot(root), [AFTER], typed=False)}
    assert kinds == {"orderbook_snapshot", "orderbook_delta", "public_trade", "ticker", "funding_settlement"}
    sound(out, BOTH, capsys)

    # Written over the hours themselves, the tape is the same and its account says as much.
    tables = sorted(path.name for path in (root / BEFORE.replace("T", "/") / "_meta").glob("instruments-*"))
    was = {hour: segments(root, hour) for hour in (BEFORE, AFTER)}
    ledger = build_ledger(HostRoot(root), [BEFORE, AFTER])
    assert renormalize.main([str(root), "--hours", BOTH]) == 0, capsys.readouterr().out
    assert {hour: segments(root, hour) for hour in (BEFORE, AFTER)} == was
    assert sorted(path.name for path in (root / BEFORE.replace("T", "/") / "_meta").glob("instruments-*")) == tables != []
    again = build_ledger(HostRoot(root), [BEFORE, AFTER])
    assert [(cell.symbol, cell.feed, cell.status, cell.records) for cell in again.cells] == [
        (cell.symbol, cell.feed, cell.status, cell.records) for cell in ledger.cells
    ]
    assert {reason.code for cell in again.cells for reason in cell.reasons} == {
        reason.code for cell in ledger.cells for reason in cell.reasons
    }
    sound(root, BOTH, capsys)


def test_the_recorder_rebuilds_an_hour_it_overran_in_before_it_packs(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    scripted, url = venue
    root = tmp_path / "bybit-linear"
    monkeypatch.setattr(reader, "QUEUE_PUT_TIMEOUT_SECONDS", 0.3)
    monkeypatch.setattr(reader, "SOCKET_QUEUE_FRAMES", 128)
    monkeypatch.setattr(repair_module, "SETTLE_SECONDS", 0.5)
    monkeypatch.setattr(repair_module, "POLL_SECONDS", 0.1)
    monkeypatch.setattr(repair_module, "ROOM_BYTES", 0)
    # The recorder hears of a drop once the frames ahead of it are queued, which the stalled writer holds up.
    overran = threading.Event()
    overrun = reader.Reader._overrun
    monkeypatch.setattr(reader.Reader, "_overrun", lambda loop, link: (overran.set(), overrun(loop, link))[1])
    set_back(clock, 60.0)
    seen: dict[str, Any] = {}

    def packable() -> set[str]:
        return {candidate.name for candidate in pack.finished_candidates(root, now=time.time(), grace_seconds=0)}

    def during(recorder: Recorder) -> None:
        wait_until(lambda: recorder.written_rows > 200)
        # The writer stands still while the venue floods it.
        moving = threading.Event()
        write_item = recorder._write_item

        def stalled(*args: Any) -> int:
            moving.wait(30.0)
            return write_item(*args)

        monkeypatch.setattr(recorder, "_write_item", stalled)
        scripted.flood = True
        assert overran.wait(30.0), "the flood never overran the queue"
        scripted.flood = False
        moving.set()
        wait_until(lambda: storage.repair_marks(root) == [tuple(BEFORE.split("T"))])
        wait_until(lambda: any(shard.reconnects for shard in recorder._all_shards()))
        wait_until(lambda: all(shard.connected for shard in recorder._all_shards()) and recorder.frames.empty())
        # The hour ends, and time passes: everything but the mark is ready to pack.
        clock["offset"] = 0
        monkeypatch.setattr(recorder.repairs, "room", lambda: -1)
        wait_until(lambda: list(iter_coverage(HostRoot(root), [AFTER])) != [])
        wait_until(lambda: recorder.compressor.depth() == 0)
        seen["waiting"] = packable()
        monkeypatch.setattr(recorder.repairs, "room", lambda: 1)
        wait_until(lambda: recorder.repairs.repaired == 1, 60.0)
        seen["repaired"] = packable()
        wait_until(lambda: json.loads((root / "status.json").read_text())["raw"]["repairs"]["repaired"] == 1)

    recorder = recorded(root, url, reader_in_thread, during, config=capture_config(root, queue_frames=256))
    assert recorder.dropped_frames > 0
    assert f"{BEFORE}Z" not in seen["waiting"] and f"{BEFORE}Z" in seen["repaired"]
    read = journalled(root, [BEFORE])
    assert sorted(taped(root, [BEFORE])) == sorted(read) and len(set(read)) == len(read)

    (record_,) = iter_coverage(HostRoot(root), [BEFORE])
    assert record_["overruns"] == [] and record_["rebuilt"]["before"]["overruns"]
    assert record_["rebuilt"]["before"]["counts"]["dropped_frames"] == recorder.dropped_frames
    assert record_["counts"]["received_frames"] == record_["rebuilt"]["frames"] >= len(read)
    # A lane told there was no room asks again, or its row is gone: left out, and still counted.
    assert record_["counts"]["dropped_frames"] == record_["rebuilt"]["refused_rows"] > 0 and not record_["disk_blocked"]
    ledger = build_ledger(HostRoot(root), [BEFORE])
    codes = {reason.code for cell in ledger.cells for reason in cell.reasons}
    # The frames are back; the time the overrun links were down is not, and the ledger says that alone.
    assert "queue_overrun" not in codes and "shard_disconnected" in codes
    finish(root)
    sound(root, BEFORE, capsys)


class Broken(Adapter):
    """A normalizer with a bug: it cannot take every fiftieth trade."""

    def normalize(self, raw: str | bytes, received_ns: int, received_mono_ns: int = 0) -> list[dict[str, Any]]:
        rows = super().normalize(raw, received_ns, received_mono_ns)
        if any(row["kind"] == "public_trade" and int(row["trade_id"]) % 50 == 0 for row in rows):
            raise KeyError("a field the venue renamed")
        return rows


def test_frames_a_normalizer_could_not_take_come_back_once_it_is_fixed(
    tmp_path: Path, clock: dict[str, int], reader_in_thread: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    scripted = Venue(malformed_every=97)
    root = tmp_path / "bybit-linear"
    set_back(clock, 30.0)
    monkeypatch.setattr(sys.modules[__name__], "Adapter", Broken)
    with serve(scripted.handle, "127.0.0.1", 0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        url = f"ws://127.0.0.1:{server.socket.getsockname()[1]}"
        recorder = recorded(root, url, reader_in_thread, lambda recorder: wait_until(lambda: recorder.written_rows > 1_500))
        scripted.stop.set()
        server.shutdown()
    clock["offset"] = 0
    finish(root)
    read, had = journalled(root, [BEFORE]), taped(root, [BEFORE])
    refused = set(read) - set(had)
    assert recorder.malformed_frames > len(refused) > 0 and all(number % 50 == 0 for number in refused)
    assert storage.repair_marks(root) == [], "a rebuild through the same normalizer would give the same hour"

    assert renormalize.main([str(root), "--hours", BEFORE, "--json"]) == 0
    told = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert sorted(taped(root, [BEFORE])) == sorted(read)
    # What the venue sent torn stays out, and is counted.
    assert told["malformed_frames"] == recorder.malformed_frames - len(refused) > 0
    assert told["missing"] == [] and told["frames"] == recorder.received_frames - _lane_rows(root)
    sound(root, BEFORE, capsys)


def _lane_rows(root: Path) -> int:
    return sum(row["kind"] == "funding_settlement" for row in iter_rows(HostRoot(root), [BEFORE], typed=False))


#: Puts every process of a test's recorder on the test's clock, its reader included.
SITE = """
import os, time
_real, _offset = time.time_ns, int(os.environ["TEST_CLOCK_OFFSET_NS"])
time.time_ns = lambda: _real() + _offset
"""


@contextlib.contextmanager
def recording(root: Path, url: str, directory: Path) -> Iterator[tuple[subprocess.Popen[bytes], Callable[[], dict[str, Any]]]]:
    """`market_tape record`, for real, in the hour that ended: its process, and its status as it stands."""

    config = directory / "capture.toml"
    symbols = ", ".join(f'"{symbol}"' for symbol in SYMBOLS)
    config.write_text(
        f"""
[venue]
name = "bybit"
market = "linear"
ws_url = "{url}"
rest_url = "http://127.0.0.1:9"
[storage]
root = "{root}"
status_interval_seconds = 0.2
min_free_disk_gb = 0.001
[[tier]]
name = "all"
feeds = ["book:50", "trades", "ticker"]
universe = {{ kind = "symbols", symbols = [{symbols}] }}
""",
        encoding="utf-8",
    )
    site = directory / "site"
    site.mkdir()
    (site / "sitecustomize.py").write_text(SITE, encoding="utf-8")
    repo = str(Path(renormalize.__file__).resolve().parents[1])
    process = subprocess.Popen(
        [sys.executable, "-m", "market_tape", "record", "--config", str(config)],
        env={
            **os.environ,
            "PYTHONPATH": f"{site}{os.pathsep}{repo}",
            "TEST_CLOCK_OFFSET_NS": str(BOUNDARY_NS - 600 * 10**9 - REAL_TIME_NS()),
        },
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )

    def status() -> dict[str, Any]:
        try:
            return dict(json.loads((root / "status.json").read_text()))
        except FileNotFoundError:
            return {"written_rows": 0}

    try:
        yield process, status
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(10.0)


def killed_recorder(root: Path, url: str, directory: Path, *, group: bool) -> None:
    """A recorder SIGKILLed as it writes: alone, its reader left to finish, or with it."""

    with recording(root, url, directory) as (process, status):
        wait_until(lambda: status()["written_rows"] > 500, 30.0)
        if group:
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
        process.wait(10.0)
        # Alone, the reader meets the end of its pipes, journals what it holds and exits.
        wait_until(lambda: group or not _journal_open(root), 20.0)


def _journal_open(root: Path) -> bool:
    return any(path.name.startswith("frames-") for path in (root / raw.DIRECTORY).rglob("*.partial"))


@pytest.mark.parametrize("group", [False, True], ids=["the recorder alone", "the recorder and its reader"])
def test_an_hour_a_killed_recorder_left_is_whole_before_pack_ships_it(
    tmp_path: Path, venue: tuple[Venue, str], capsys: pytest.CaptureFixture[str], group: bool
) -> None:
    _scripted, url = venue
    root = tmp_path / "bybit-linear"
    killed_recorder(root, url, tmp_path, group=group)
    assert list(root.glob("*/*/*/segment-*.partial")), "the recorder was killed with nothing open"

    # The recorder stays down, and `pack` finds the root idle.
    tape = pack.Tape("bybit-linear", root, "box:tape/bybit-linear")
    done = pack.recover_idle_root(tape, timeout=60.0, dry_run=False)
    assert done["failed"] == 0 and "1 hour(s) rebuilt from the raw journal" in capsys.readouterr().out
    assert [candidate.name for candidate in pack.finished_candidates(root, now=time.time(), grace_seconds=0)] == [f"{BEFORE}Z"]

    read = journalled(root, [BEFORE])
    assert sorted(taped(root, [BEFORE])) == sorted(read) and len(set(read)) == len(read) > 500
    (record_,) = iter_coverage(HostRoot(root), [BEFORE])
    window = record_["window"]
    assert record_["rebuilt"]["before"] is None and record_["counts"]["received_frames"] >= len(read)
    last = max(row["local_receive_ts_ns"] for row in iter_rows(HostRoot(root), [BEFORE], typed=False))
    assert window["from_ns"] == record_["started_at_ns"] and 0 <= window["to_ns"] - last < 2_000_000_000
    assert {symbol for tier in record_["tiers"] for symbol in tier["members"]} == set(SYMBOLS)
    # Every connection was up from its open to the end; the hour is short of what came before and after, and no more.
    ledger = build_ledger(HostRoot(root), [BEFORE])
    reasons = [reason for cell in ledger.cells for reason in cell.reasons]
    assert {reason.code for reason in reasons} == {"recorder_down", "shard_disconnected", "tier_membership_partial"}
    opening = [reason for reason in reasons if reason.code != "recorder_down"]
    assert all(window["from_ns"] <= reason.from_ns < reason.to_ns < window["from_ns"] + 5 * 10**9 for reason in opening)
    assert not list((root / raw.DIRECTORY).glob("running-*"))
    sound(root, BEFORE, capsys)


def test_a_killed_readers_journal_is_closed_and_the_next_one_writes_its_own(tmp_path: Path, venue: tuple[Venue, str]) -> None:
    _scripted, url = venue
    root = tmp_path / "bybit-linear"
    with recording(root, url, tmp_path) as (process, status):
        wait_until(lambda: status()["written_rows"] > 300, 30.0)
        first = status()["reader_pid"]
        os.kill(first, signal.SIGKILL)
        wait_until(lambda: status().get("reader_pid") not in (None, first), 30.0)
        before = status()["written_rows"]
        wait_until(lambda: status()["written_rows"] > before + 300, 30.0)
        wait_until(lambda: str(status()["raw"]["frames"].get("run")).endswith("-002"), 30.0)
        said = status()["raw"]
        process.terminate()
        assert process.wait(30.0) == 0
    # The first reader's count is in the sum, as far as it had told it.
    assert said["frames"]["lost_records"] == 0 and not said["frames"]["failing"] and said["frames"]["alive"]
    journal = [path.name for path in (root / raw.DIRECTORY).rglob("frames-*")]
    assert {raw.parse_name(name).launch for name in journal} == {1, 2} and not [n for n in journal if n.endswith(".partial")]
    finish(root)
    # The first reader never said it had ended, and what it had not yet written is what is missing.
    ends = [found for found in raw.replay(HostRoot(root), [BEFORE], start_ns=BOUNDARY_NS - HOUR_NS, end_ns=BOUNDARY_NS)
            if isinstance(found, raw.ReplayEnd)]
    assert [(end.launch, end.whole) for end in ends] == [(1, False), (2, True)]
    read, had = journalled(root, [BEFORE]), taped(root, [BEFORE])
    assert len(set(read)) == len(read) and len(set(had) - set(read)) < 300 and len(set(read) & set(had)) > 600
    assert storage.repair_marks(root) == [] and not list((root / raw.DIRECTORY).glob("running-*"))


def test_the_next_recorder_rebuilds_the_hour_a_killed_one_left(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(repair_module, "SETTLE_SECONDS", 0.1)
    monkeypatch.setattr(repair_module, "POLL_SECONDS", 0.1)
    monkeypatch.setattr(repair_module, "ROOM_BYTES", 0)
    _scripted, url = venue
    root = tmp_path / "bybit-linear"
    killed_recorder(root, url, tmp_path, group=False)
    before = len(journalled(root, [BEFORE]))
    set_back(clock, 300.0)

    def during(recorder: Recorder) -> None:
        # It starts within the hour, records some of it, and lives past its end.
        wait_until(lambda: recorder.written_rows > 200)
        assert storage.repair_marks(root) == [tuple(BEFORE.split("T"))] and recorder.repairs.repaired == 0
        clock["offset"] = 0
        wait_until(lambda: recorder.repairs.repaired == 1, 60.0)

    recorded(root, url, reader_in_thread, during)
    read = journalled(root, [BEFORE])
    assert len(read) > before > 0 and sorted(taped(root, [BEFORE])) == sorted(read)
    records = sorted(iter_coverage(HostRoot(root), [BEFORE]), key=lambda record: record["started_at_ns"])
    assert [record["rebuilt"]["before"] is None for record in records] == [True, False]
    assert records[0]["window"]["to_ns"] <= records[1]["window"]["from_ns"]


@pytest.fixture
def quiet_hour(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any, monkeypatch: pytest.MonkeyPatch
) -> Path:
    """A root with a second or two of the hour that ended, recorded whole, its journal in many small files."""

    monkeypatch.setattr(raw, "FILE_BYTES", 40_000)
    root = tmp_path / "bybit-linear"
    set_back(clock, 30.0)
    recorded(root, venue[1], reader_in_thread, lambda recorder: wait_until(lambda: recorder.written_rows > 1_500))
    clock["offset"] = 0
    finish(root)
    return root


def spoil(root: Path) -> None:
    """Give the hour a tape worth replacing: one symbol's rows gone, receipts and all."""

    manifest = storage.Manifest(root)
    for path in sorted((root / BEFORE.replace("T", "/") / SYMBOLS[0]).glob("segment-*")):
        path.unlink()
        manifest.append({"kind": "segment_deleted", "path": str(path.relative_to(root)), "reason": "test"})


@pytest.mark.parametrize("cut", ["before", "after"], ids=["before the change", "after the change"])
@pytest.mark.parametrize("one_step", [True, False], ids=["renameat2", "three renames"])
def test_a_rebuild_a_crash_cuts_short_leaves_the_old_hour_or_the_new_one_whole(
    quiet_hour: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], cut: str, one_step: bool
) -> None:
    root = quiet_hour
    whole = segments(root, BEFORE)
    spoil(root)
    spoiled = segments(root, BEFORE)

    class Crash(BaseException):
        pass

    def crash(*_args: Any, **_kwargs: Any) -> None:
        raise Crash

    if not one_step:
        def none(*_args: Any, **_kwargs: Any) -> Any:
            raise OSError("no such library")

        monkeypatch.setattr(renormalize.ctypes, "CDLL", none)
    with monkeypatch.context() as patched:
        if cut == "after":
            patched.setattr(renormalize, "_finish_install", crash)
        elif one_step:
            patched.setattr(renormalize, "_swap", crash)
        else:
            # Between the first rename and the second: the hour has no directory at all.
            rename = os.rename

            def second(source: Any, target: Any) -> None:
                if Path(target) == root / BEFORE.replace("T", "/"):
                    raise Crash
                rename(source, target)

            patched.setattr(renormalize.os, "rename", second)
        with pytest.raises(Crash):
            renormalize.main([str(root), "--hours", BEFORE])

    renormalize.finish_installs(root, storage.Manifest(root))
    assert segments(root, BEFORE) == (whole if cut == "after" else spoiled)
    if cut == "before":
        assert renormalize.main([str(root), "--hours", BEFORE]) == 0
    assert segments(root, BEFORE) == whole
    sound(root, BEFORE, capsys)


def test_a_shipped_hour_is_refused_and_can_be_written_elsewhere(
    quiet_hour: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = quiet_hour
    spoil(root)
    was = segments(root, BEFORE)
    ledger = tmp_path / "uploaded-tapes.jsonl"
    ledger.write_text(json.dumps({"name": f"{BEFORE}Z", "tape": "bybit-linear"}) + "\n", encoding="utf-8")
    assert renormalize.main([str(root), "--hours", BEFORE, "--ledger", str(ledger)]) == 1
    assert "is shipped" in capsys.readouterr().out
    (root / pack.SHIPPED_NAME).write_text(json.dumps({"name": f"{BEFORE}Z"}) + "\n", encoding="utf-8")
    assert renormalize.main([str(root), "--hours", BEFORE]) == 1
    assert segments(root, BEFORE) == was

    out = tmp_path / "fixed" / "bybit-linear"
    assert renormalize.main([str(root), "--hours", BEFORE, "--out", str(out)]) == 0
    assert set(segments(out, BEFORE)) > set(was) and segments(root, BEFORE) == was
    sound(out, BEFORE, capsys)
    # A root its recorder holds, and a source that is no root, take no hour in place.
    held = storage.lock_root(root)
    assert held is not None
    with pytest.raises(SystemExit) as refused:
        renormalize.main([str(root), "--hours", BEFORE])
    storage.unlock_root(held)
    assert refused.value.code == 2 and "a recorder holds" in capsys.readouterr().err


def test_a_journal_missing_frames_does_not_replace_a_tape_that_has_them(
    quiet_hour: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = quiet_hour
    was = segments(root, BEFORE)
    journal = sorted((root / raw.DIRECTORY).rglob("frames-*.zst"))
    assert len(journal) > 4, "the journal is one file, and this needs a middle one"
    journal[2].unlink()
    assert renormalize.main([str(root), "--hours", BEFORE]) == 1
    said = capsys.readouterr().out
    assert "stays as it is" in said and "are missing" in said and segments(root, BEFORE) == was

    assert renormalize.main([str(root), "--hours", BEFORE, "--force"]) == 0
    (record_,) = iter_coverage(HostRoot(root), [BEFORE])
    lost = record_["counts"]["dropped_frames"]
    assert lost > 0 and record_["counts"]["received_frames"] == record_["rebuilt"]["before"]["counts"]["received_frames"] - _lane_rows(root)
    ((from_ns, to_ns),) = record_["disk_blocked"]
    assert 0 < to_ns - from_ns < 10_000_000_000
    ledger = build_ledger(HostRoot(root), [BEFORE])
    assert all("disk_blocked" in cell.reason_codes for cell in ledger.cells)

    # A tape that lost more than the journal did takes the journal's.
    for symbol in SYMBOLS:
        for path in (root / BEFORE.replace("T", "/") / symbol).glob("segment-*"):
            storage.Manifest(root).append({"kind": "segment_deleted", "path": str(path.relative_to(root)), "reason": "test"})
            path.unlink()
    assert renormalize.main([str(root), "--hours", BEFORE]) == 0
    assert set(segments(root, BEFORE)) == {name for name in segments(root, BEFORE) if name.split("/")[0] in SYMBOLS} != set()


def test_a_book_based_from_rest_is_rebuilt_with_its_resets_and_snapshots_in_their_places(
    tmp_path: Path, clock: dict[str, int]
) -> None:
    """Binance's diff book: its chains start again where a shard re-subscribed,
    and its snapshots come from a lane. Both are the recorder's own, journalled
    by their place in its queue, and the rebuilt rows flag the same gaps. A
    snapshot the queue had no room for was not on the tape, and is not now."""

    root = tmp_path / "binance-usdm"
    set_back(clock, 60.0)
    config = CaptureConfig(
        venue=VenueSettings("binance", "usdm"),
        storage=StorageSettings(root=root),
        tiers=(Tier("deep", (Feed("book", "1000"),), Universe("symbols", symbols=("BTCUSDT",))),),
    )
    recorder = Recorder(config)
    assert recorder.journal is not None
    recorder.journal.start()
    topic = recorder.adapter.topics("BTCUSDT", (Feed("book", "1000"),))[0]
    base_ns = time.time_ns()
    frames = raw.Journal(root, stream="frames", run=raw.run_name(recorder.started_at_ns, 1), about=recorder.journal.about)
    frames.start()
    recorder.frames.begin_reader(1)
    recorder.reader.tiers[1] = "deep"
    count = 0

    def diff(u: int, pu: int) -> None:
        nonlocal count
        data = {"e": "depthUpdate", "E": 1, "T": 1, "s": "BTCUSDT", "U": u, "u": u, "pu": pu, "b": [["1", "2"]], "a": []}
        event = raw.event(raw.FRAME, 1, base_ns + count, count + 1, json.dumps({"stream": topic, "data": data}).encode())
        frames.put((event,), records=1, position=count, first_ns=base_ns + count, last_ns=base_ns + count)
        recorder.frames.put_batch([event])
        count += 1

    def snapshot(update_id: int) -> bool:
        payload = {"lastUpdateId": update_id, "E": 1, "T": 1, "bids": [["1", "2"]], "asks": [["3", "4"]]}
        return bool(recorder.emit(recorder.adapter.depth_snapshots.snapshot_row("BTCUSDT", payload, base_ns + count)))  # type: ignore[attr-defined]

    shard = Shard(index=0, tier="deep", topics=[topic], adapter=recorder.adapter, on_frame=None, on_overrun=None,
                  reader=recorder.reader, on_reset=recorder._on_chain_reset)
    shard._reset_chains([topic])
    diff(1, 0)
    assert snapshot(1)
    diff(2, 1)
    # Its `pu` meets the last `u`, and it is a gap all the same: the subscription is new.
    shard._reset_chains([topic])
    diff(3, 2)
    recorder.frames.maxsize = recorder.frames.qsize()
    assert not snapshot(3)
    recorder.frames.maxsize = 0
    diff(4, 3)
    assert snapshot(4)
    diff(5, 4)
    frames.close("stopped", position=count)
    recorder.journal.close()
    recorder.coverage.note_shards([shard.coverage()])
    recorder.frames.put(None)
    recorder._write_loop()
    recorder.writer.close()
    recorder._write_coverage(recorder.coverage.close(time.time_ns()))
    finish(root)
    clock["offset"] = 0

    out = tmp_path / "again" / "binance-usdm"
    assert renormalize.main([str(root), "--hours", BEFORE, "--out", str(out)]) == 0
    assert segments(out, BEFORE) == segments(root, BEFORE)
    rows = list(iter_rows(HostRoot(out), [BEFORE], typed=False))
    assert [(row["update_id"], row["sequence_gap"]) for row in rows] == [
        (1, True), (1, False), (2, False), (3, True), (4, False), (4, False), (5, False),
    ]
    (record_,) = iter_coverage(HostRoot(out), [BEFORE])
    assert [(gap["to_ns"] - gap["from_ns"]) for gap in record_["book_gaps"]] == [1, 2]


def test_without_a_journal_nothing_is_marked_and_nothing_can_be_rebuilt(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "bybit-linear"
    set_back(clock, 30.0)

    def during(recorder: Recorder) -> None:
        wait_until(lambda: recorder.written_rows > 100)
        recorder._on_overrun(recorder._all_shards()[0], 1)

    recorder = recorded(root, venue[1], reader_in_thread, during, config=replace(capture_config(root), raw=RawSettings(enabled=False)))
    clock["offset"] = 0
    assert recorder.journal is None and not (root / raw.DIRECTORY).exists()
    status = json.loads((root / "status.json").read_text())["raw"]
    assert status["enabled"] is False and status["repairs"]["marked"] == [] == storage.repair_marks(root)
    finish(root)
    assert renormalize.main([str(root), "--hours", BEFORE]) == 1
    assert "holds no raw journal" in capsys.readouterr().out


@pytest.mark.parametrize("name", VENUES)
@pytest.mark.parametrize("warm", [False, True], ids=["its first hour", "an hour later"])
def test_every_venues_frames_are_rebuilt_as_its_adapter_wrote_them(
    tmp_path: Path, clock: dict[str, int], monkeypatch: pytest.MonkeyPatch, name: str, warm: bool
) -> None:
    """The contract tests' frames of each venue in the registry, through the
    recorder's queue and writer and through its journal: the table some need to
    read a frame, rows its lanes hand over and frames it cannot take included.
    `warm`, the recorder took its table and its books' first frames the hour before."""

    lines = [json.loads(line) for line in (FRAMES / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]
    tables, told = lines[0]["tables"], lines[1:]
    spec = venue_spec(name)
    root = tmp_path / f"{name}-{spec.markets[0]}"
    # Line n is received n ms after the first: a minute into the hour, or as it turns half way through them.
    hour_ns = BOUNDARY_NS - HOUR_NS
    first_ns = hour_ns - len(told) // 2 * 1_000_000 if warm else hour_ns + 60 * 10**9
    clock["offset"] = first_ns - 10**9 - REAL_TIME_NS()
    config = CaptureConfig(
        venue=VenueSettings(name, spec.markets[0]),
        storage=StorageSettings(root=root),
        tiers=(Tier("deep", (Feed("trades"),), Universe("listed")),),
    )
    recorder = Recorder(config)
    adapter: Any = recorder.adapter
    assert recorder.journal is not None
    recorder.journal.start()
    frames = raw.Journal(root, stream="frames", run=raw.run_name(recorder.started_at_ns, 1), about=recorder.journal.about)
    frames.start()
    recorder.frames.begin_reader(1)
    recorder.reader.tiers[1] = "deep"

    def fetched() -> dict[str, Any]:
        if hasattr(adapter, "take_tables"):
            adapter.take_tables(tables)
        return dict(tables)

    monkeypatch.setattr(adapter, "fetch_tables", fetched)
    recorder._take_tables(time.time_ns(), first=True)
    count = 0
    for n, line in enumerate(told):
        wall_ns = first_ns + n * 1_000_000
        if "row" in line:
            assert recorder.emit({**line["row"], "local_receive_ts_ns": wall_ns})
            continue
        event = raw.event(raw.FRAME, 1, wall_ns, n + 1, line["frame"].encode())
        frames.put((event,), records=1, position=count, first_ns=wall_ns, last_ns=wall_ns)
        recorder.frames.put_batch([event])
        count += 1
    recorder.journal.tick(hour_ns + 20 * 10**9, recorder.coverage.close(time.time_ns()), 0)
    frames.close("stopped", position=count)
    recorder.journal.close()
    recorder.frames.put(None)
    recorder._write_loop()
    recorder.writer.close()
    finish(root)
    clock["offset"] = 0

    out = tmp_path / "again" / root.name
    assert renormalize.main([str(root), "--hours", BEFORE, "--out", str(out)]) == 0
    live = segments(root, BEFORE)
    assert live and segments(out, BEFORE) == live
    assert recorder.malformed_frames >= 1, "the venue's frames hold none its adapter refuses"
    if warm:
        assert any(segments(root, raw.hour_name(hour_ns - 1))), "nothing was recorded before the hour turned"


def test_a_full_disk_asks_for_an_hour_once_and_a_start_outlives_what_it_cannot_finish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    recorder = Recorder(capture_config(tmp_path), adapter=Adapter("ws://unused"))
    recorder.disk_blocked = True

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise OSError(28, "No space left on device")

    for n in range(100):
        recorder._write_item(raw.event(raw.FRAME, 1, BOUNDARY_NS + n, 1, b"{}"), 1, [], [], defaultdict(int), {})
        if n == 50:
            assert recorder.repairs.wanted == {tuple(AFTER.split("T")): "the disk was full"}
            with monkeypatch.context() as full:
                full.setattr(repair_module, "mark_repair", refuse)
                recorder.repairs.write_marks()
            assert recorder.repairs.wanted and "could not mark" in caplog.text
            recorder.repairs.write_marks()
    assert recorder.repairs.wanted == {} and storage.repair_marks(tmp_path) == [tuple(AFTER.split("T"))]
    assert recorder.disk_dropped_frames == 100

    # An account nobody can read is let go of; one the disk will not let be acted on waits for the next start.
    account = tmp_path / raw.DIRECTORY / "running-5.json"
    account.parent.mkdir()
    account.write_text("{torn", encoding="utf-8")
    recorder._take_over(adopt_killed, tmp_path)
    assert not account.exists() and "cannot be read" in caplog.text
    recorder._take_over(refuse)
    assert "could not finish what the last recorder left" in caplog.text
