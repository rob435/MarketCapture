"""Every topic on two connections (`connection.redundancy = 2`), end to end.

The real `Recorder` records a scripted Bybit over real sockets. The venue has
one sequence of messages and sends each of them to every connection that has
subscribed its topic, so what a connection that never dropped would have
brought is known. The connections are cut under it, one leg at a time, and the
host's clock crosses an hour. What it holds the recorder to:

- the tape is the venue's sequence, each message once and in its order, with no
  gap, whatever connection was cut and through the hourly re-subscribe;
- a rebuild of the hours from the raw journal is that tape, byte for byte;
- a topic's two links are on different shards, sockets and, where there are
  several, addresses, and the recorder never takes both down itself;
- the hour's record names each link's outages, and the ledger calls a cell
  whole that either link carried throughout;
- `status.json` counts both links' bytes and says what each link saved.
"""

from __future__ import annotations

import json
import random
import socket as sockets
import subprocess
import threading
import time
from collections import deque
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable, Iterator

import pytest
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import ServerConnection, serve

from market_tape import coverage, raw, reader, record, renormalize, storage
from market_tape.config import CaptureConfig, ConfigError, Feed, StorageSettings, Tier, Universe, VenueSettings, parse_config
from market_tape.coverage import CoverageFold, build_ledger
from market_tape.load import HostRoot, iter_coverage, iter_rows
from market_tape.record import Recorder, Shard
from market_tape.recorder import core as core_module
from market_tape.recorder import shard as shard_module
from market_tape.recorder.links import Links
from market_tape.registry import VENUES, venue_spec
from market_tape.schema import funding_row
from market_tape.venues.binance import BinanceAdapter
from market_tape.venues.bybit import BybitAdapter

FRAMES = Path(__file__).parent / "venue_frames"
HOUR_NS = raw.HOUR_NS
BOUNDARY_NS = (time.time_ns() // HOUR_NS - 1) * HOUR_NS
BEFORE, AFTER = raw.hour_name(BOUNDARY_NS - 1), raw.hour_name(BOUNDARY_NS)
BOTH = f"{BEFORE}..{raw.hour_name(BOUNDARY_NS + HOUR_NS)}"
SYMBOLS = ("AAAUSDT", "BBBUSDT", "CCCUSDT")
FEEDS = (Feed("book", "50"), Feed("trades"), Feed("ticker"), Feed("liquidations"))
REAL_TIME_NS = time.time_ns
#: Topics of one symbol.
WIDTH = len(FEEDS)


class Venue:
    """A Bybit with one sequence of messages, sent to whoever has subscribed their
    topic, each connection a few milliseconds behind of its own."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.rng = random.Random(7)
        self.n = 0
        self.books: dict[str, tuple[int, dict[str, str]]] = {name: (100, {"100": "1", "99": "2"}) for name in SYMBOLS}
        self.tickers = {name: {"markPrice": "1", "openInterest": "1"} for name in SYMBOLS}
        #: By topic, the messages sent, each `(number, text)`.
        self.sent: dict[str, list[tuple[int, str]]] = {}
        self.connections: dict[int, Connection] = {}
        self.opened = 0

    def run(self) -> None:
        while not self.stop.wait(0.001):
            with self.lock:
                self.push()

    def push(self) -> None:
        symbol = self.rng.choice(SYMBOLS)
        kind = self.rng.choices(("book", "trade", "ticker", "liquidation"), (6, 3, 3, 1))[0]
        self.n += 1
        now_ms = REAL_TIME_NS() // 1_000_000
        if kind == "book":
            topic = f"orderbook.50.{symbol}"
            update, book = self.books[symbol]
            price, size = str(95 + self.n % 10), str(self.n % 4)
            book.pop(price, None)
            if size != "0":
                book[price] = size
            self.books[symbol] = (update + 1, book)
            data: Any = {"s": symbol, "b": [[price, size]], "a": [], "u": update + 1, "seq": self.n}
            message = {"topic": topic, "type": "delta", "ts": now_ms, "data": data, "cts": now_ms}
        elif kind == "trade":
            topic = f"publicTrade.{symbol}"
            trades = [{"T": now_ms, "s": symbol, "S": "Buy", "v": "1", "p": "1", "i": f"{self.n}-{i}"} for i in range(self.n % 3 + 1)]
            message = {"topic": topic, "type": "snapshot", "ts": now_ms, "data": trades}
        elif kind == "ticker":
            topic = f"tickers.{symbol}"
            field = self.rng.choice(("markPrice", "openInterest"))
            self.tickers[symbol][field] = str(self.n)
            message = {"topic": topic, "type": "delta", "cs": self.n, "ts": now_ms, "data": {"symbol": symbol, field: str(self.n)}}
        else:
            topic = f"allLiquidation.{symbol}"
            one = {"T": now_ms, "s": symbol, "S": "Buy", "v": "1", "p": str(self.n)}
            message = {"topic": topic, "type": "snapshot", "ts": now_ms, "data": [one] * (self.n % 2 + 1)}
        text = json.dumps(message, separators=(",", ":"))
        self.sent.setdefault(topic, []).append((self.n, text))
        for connection in self.connections.values():
            if topic in connection.topics:
                connection.queue.append((time.monotonic() + connection.lag(), text))

    def whole(self, topic: str) -> str | None:
        """What a subscribe answers."""

        now_ms = REAL_TIME_NS() // 1_000_000
        kind, _, symbol = topic.rpartition(".")
        if kind == "orderbook.50":
            update, book = self.books[symbol]
            data: Any = {"s": symbol, "b": [[price, size] for price, size in sorted(book.items())], "a": [], "u": update, "seq": self.n}
            return json.dumps({"topic": topic, "type": "snapshot", "ts": now_ms, "data": data, "cts": now_ms})
        if kind == "tickers":
            data = {"symbol": symbol, **self.tickers[symbol]}
            return json.dumps({"topic": topic, "type": "snapshot", "cs": self.n, "ts": now_ms, "data": data})
        return None

    def handle(self, socket: ServerConnection) -> None:
        with self.lock:
            self.opened += 1
            connection = self.connections[self.opened] = Connection(self.opened, socket)
        try:
            while not self.stop.is_set() and not connection.cut:
                try:
                    message = json.loads(socket.recv(timeout=0.001))
                except TimeoutError:
                    message = {}
                with self.lock:
                    for topic in message.get("args") or ():
                        if message["op"] == "unsubscribe":
                            connection.topics.discard(topic)
                        else:
                            connection.topics.add(topic)
                            answer = self.whole(topic)
                            if answer is not None:
                                connection.queue.append((time.monotonic() + connection.lag(), answer))
                    if message.get("op") == "subscribe":
                        connection.queue.append((time.monotonic(), '{"success":true,"ret_msg":"","op":"subscribe"}'))
                while connection.queue and connection.queue[0][0] <= time.monotonic():
                    socket.send(connection.queue.popleft()[1])
        except (ConnectionClosed, OSError):
            return
        finally:
            with self.lock:
                self.connections.pop(connection.number, None)


class Connection:
    def __init__(self, number: int, socket: ServerConnection) -> None:
        self.number = number
        self.socket = socket
        self.topics: set[str] = set()
        self.queue: deque[tuple[float, str]] = deque()
        self.rng = random.Random(number)
        self.cut = False

    def lag(self) -> float:
        """Never less than the message before had: one connection keeps its order."""

        due = time.monotonic() + self.rng.choice((0.0, 0.001, 0.004, 0.02))
        return max(due, self.queue[-1][0] if self.queue else 0.0) - time.monotonic()

    def drop(self) -> None:
        """The path is gone, mid-frame or not: whatever is still queued is lost."""

        self.cut = True
        self.socket.socket.shutdown(sockets.SHUT_RDWR)


class Adapter(BybitAdapter):
    """Bybit, with a side lane whose rows are the symbols' own segments' too."""

    #: `market_tape/recorder/links.py`: whether a frame the other link brought first may be left unread.
    rows_stand_alone = False

    def fetch_tables(self) -> dict[str, list[dict[str, Any]]]:
        return {"instruments": [], "tickers": []}

    def start_lanes(self, feeds_by_symbol: Any, emit: Any, stop: threading.Event) -> list[threading.Thread]:
        def run() -> None:
            n = 0
            while not stop.wait(0.005):
                n += 1
                emit(
                    funding_row(venue="bybit", symbol=SYMBOLS[n % len(SYMBOLS)], local_receive_ts_ns=time.time_ns(),
                                funding_time_ms=n, funding_rate=n / 1e7)
                )

        thread = threading.Thread(target=run, name="test-lane", daemon=True)
        thread.start()
        return [thread]


def capture_config(root: Path, *, redundancy: int = 2, per_connection: int = 2 * WIDTH) -> CaptureConfig:
    return CaptureConfig(
        venue=VenueSettings("bybit", "linear"),
        storage=StorageSettings(root=root, segment_max_mb=0.05, status_interval_seconds=0.2, min_free_disk_gb=0.001),
        tiers=(Tier("all", FEEDS, Universe("symbols", symbols=SYMBOLS)),),
        topics_per_connection=per_connection,
        redundancy=redundancy,
    )


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    held = {"offset": 0}
    monkeypatch.setattr(time, "time_ns", lambda: REAL_TIME_NS() + held["offset"])
    monkeypatch.setattr(shard_module, "RECONNECT_BACKOFF_MIN_SECONDS", 0.2)
    monkeypatch.setattr(shard_module, "LEG_APART_SECONDS", 0.3)
    return held


@pytest.fixture
def venue() -> Iterator[tuple[Venue, str]]:
    scripted = Venue()
    with serve(scripted.handle, "127.0.0.1", 0, compression=None) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        threading.Thread(target=scripted.run, daemon=True).start()
        yield scripted, f"ws://127.0.0.1:{server.socket.getsockname()[1]}"
        scripted.stop.set()
        server.shutdown()


def wait_until(condition: Callable[[], bool], seconds: float = 30.0) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "gave up waiting"
        time.sleep(0.01)


def recorded(root: Path, url: str, spawn: Any, during: Callable[[Recorder], None], *, config: CaptureConfig | None = None) -> Recorder:
    recorder = Recorder(config or capture_config(root), adapter=Adapter(ws_url=url, rest_url="http://unused"))
    recorder.reader = record.ReaderProcess(recorder.frames, spawn=spawn)
    recorder._install_signals = lambda: None  # type: ignore[method-assign]  # the main thread's alone
    failures: list[BaseException] = []

    def run() -> None:
        try:
            recorder.run()
        except BaseException as exc:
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


def both_up(recorder: Recorder) -> bool:
    shards = recorder._all_shards()
    return bool(shards) and all(shard.connected and shard.last_message_ns for shard in shards)


def finish(root: Path) -> None:
    compressor = storage.Compressor(root, storage.Manifest(root))
    compressor.start()
    compressor.close()


def rows_by_symbol(root: Path, hour: str) -> dict[str, bytes]:
    """Each symbol's rows of an hour as they stand on the tape, its segment files end to end."""

    directory = root / hour.replace("T", "/")
    found: dict[str, bytes] = {}
    for path in sorted(directory.glob("*/segment-*.zst")):
        held = subprocess.run(["zstd", "-dcq", str(path)], check=True, capture_output=True).stdout
        found[path.parent.name] = found.get(path.parent.name, b"") + held
    return found


def check_tape(venue: Venue, rows: list[dict[str, Any]]) -> None:
    """The rows are the venue's messages from the first each topic brought to the
    last, every one once and in its order, and the whole books and tickers among
    them say what the changes before them built."""

    for symbol in SYMBOLS:
        mine = [row for row in rows if row["symbol"] == symbol]
        sent = {kind: [json.loads(text) for _, text in venue.sent.get(f"{kind}.{symbol}", [])]
                for kind in ("orderbook.50", "publicTrade", "tickers", "allLiquidation")}
        trades = [row["trade_id"] for row in mine if row["kind"] == "public_trade"]
        whole = [trade["i"] for message in sent["publicTrade"] for trade in message["data"]]
        first = whole.index(trades[0])
        assert trades == whole[first : first + len(trades)], symbol
        prints = [row["bankruptcy_price"] for row in mine if row["kind"] == "liquidation"]
        whole = [one["p"] for message in sent["allLiquidation"] for one in message["data"]]
        first = whole.index(prints[0]) if prints else 0
        assert prints == whole[first : first + len(prints)], symbol
        pushes = [row["cross_sequence"] for row in mine if row["kind"] == "ticker" and row["message_type"] == "delta"]
        whole = [message["cs"] for message in sent["tickers"]]
        assert pushes == whole[whole.index(pushes[0]) :][: len(pushes)], symbol
        books = [row for row in mine if row["kind"].startswith("orderbook")]
        assert books[0]["kind"] == "orderbook_snapshot" and not any(row["sequence_gap"] for row in books)
        changes = [row["update_id"] for row in books if row["kind"] == "orderbook_delta"]
        assert changes == list(range(changes[0], changes[0] + len(changes))), symbol
        built: dict[str, str] = {}
        last = None
        for row in books:
            if row["kind"] == "orderbook_snapshot":
                assert last in (None, row["update_id"])
                assert not built or dict(row["bids"]) == built
                built = dict(row["bids"])
            else:
                assert row["previous_update_id"] == last
                (price, size), = row["bids"]
                built.pop(price, None)
                if size != "0":
                    built[price] = size
            last = row["update_id"]


@pytest.mark.parametrize("stand_alone", (False, True))
def test_no_cut_and_no_hour_costs_a_row_and_the_journal_says_the_same(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any, capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch, stand_alone: bool,
) -> None:
    monkeypatch.setattr(BybitAdapter, "rows_stand_alone", stand_alone, raising=False)
    monkeypatch.setattr(Adapter, "rows_stand_alone", stand_alone)
    scripted, url = venue
    root = tmp_path / "bybit-linear"
    clock["offset"] = BOUNDARY_NS - 6_000_000_000 - REAL_TIME_NS()
    cuts: list[int] = []
    statuses: list[dict[str, Any]] = []

    def cut(recorder: Recorder, leg: int) -> None:
        """Drop one of a leg's connections, once every link is up and level."""

        wait_until(lambda: both_up(recorder))
        time.sleep(0.4)
        shard = [shard for shard in recorder._all_shards() if shard.leg == leg][len(cuts) % 2]
        assert shard.socket is not None
        ident = shard.socket.ident
        topics = set(shard.topics)
        with scripted.lock:
            candidates = [one for one in scripted.connections.values() if one.topics == topics]
            # Both legs' twins carry the same topics; the older number is this link's when it opened first.
            twin = next(other for other in recorder._twins(shard))
            assert twin.socket is not None
            candidates.sort(key=lambda one: one.number)
            candidates[0 if ident < twin.socket.ident else -1].drop()
        cuts.append(ident)
        wait_until(lambda: shard.socket is not None and shard.socket.ident != ident and shard.connected)

    def during(recorder: Recorder) -> None:
        wait_until(lambda: recorder.written_rows > 100)
        for leg in (0, 1, 1, 0):
            cut(recorder, leg)
        wait_until(lambda: time.time_ns() > BOUNDARY_NS + 1_500_000_000)
        wait_until(lambda: sum(shard.reanchors for shard in recorder._all_shards() if shard.leg == 0) > 0)
        cut(recorder, 1)
        # The second leg's turn comes in the second half of the hour.
        assert sum(shard.reanchors for shard in recorder._all_shards() if shard.leg == 1) == 0
        wait_until(lambda: both_up(recorder))
        time.sleep(0.6)
        statuses.append(json.loads((root / "status.json").read_text()))

    recorder = recorded(root, url, reader_in_thread, during)
    assert recorder.dropped_frames == recorder.malformed_frames == 0
    finish(root)
    clock["offset"] = 0
    rows = [row for row in iter_rows(HostRoot(root), [BEFORE, AFTER], typed=False, strict=True)]
    check_tape(scripted, rows)
    for symbol in SYMBOLS:
        for hour in (BEFORE, AFTER):
            held = [row for row in iter_rows(HostRoot(root), [hour], symbols=[symbol], typed=False)]
            assert sum(row["kind"] == "orderbook_snapshot" for row in held) == 1, "one whole book an hour"
            assert sum(row.get("message_type") == "snapshot" for row in held) == 1, "one whole ticker an hour"

    # The journal has both links' frames, and gives the same tape again.
    links = {frame.link for frame in raw.iter_frames(HostRoot(root), BEFORE, strict=True)}
    assert len(links) == 4 + 4 and set(cuts[:4]) <= links
    out = tmp_path / "again" / "bybit-linear"
    assert renormalize.main([str(root), "--hours", BOTH, "--out", str(out)]) == 0, capsys.readouterr().out
    for hour in (BEFORE, AFTER):
        assert rows_by_symbol(out, hour) == rows_by_symbol(root, hour)

    # Each cut is in the record, under its link; no cell is out for one.
    for source in (root, out):
        spans = [span for record_ in iter_coverage(HostRoot(source), [BEFORE, AFTER]) for span in record_["disconnects"]]
        assert {span.get("leg", 0) for span in spans} == {0, 1}
        reasons = [reason for cell in build_ledger(HostRoot(source), [BEFORE, AFTER]).cells for reason in cell.reasons]
        assert {reason.code for reason in reasons} <= {"recorder_down", "tier_membership_partial", "shard_disconnected"}
        down = [reason for reason in reasons if reason.code == "shard_disconnected"]
        venue_rows = [row["local_receive_ts_ns"] for row in rows if row["kind"] != "funding_settlement"]
        first, last = min(venue_rows), max(venue_rows)
        margin = 300_000_000
        within = [reason for reason in down if reason.to_ns > first + margin and reason.from_ns < last - margin]
        assert within == [], "a topic had neither link but before its first opened and at the stop"
    (status,) = statuses
    redundancy = status["redundancy"]
    assert redundancy["links"] == 2 and redundancy["topics"] == {"both": len(SYMBOLS) * WIDTH, "one": 0, "none": 0}
    assert [leg["connected"] for leg in redundancy["legs"]] == [2, 2] and all(leg["reconnects"] >= 1 for leg in redundancy["legs"])
    assert all(leg["first"] > 0 and leg["repeats"] > 0 for leg in redundancy["legs"])
    assert sum(leg["only"] for leg in redundancy["legs"]) > 0, "a cut link's rows came by the other alone"
    assert sum(leg["received_24h"] for leg in redundancy["legs"]) <= status["bytes"]["received_24h"]
    assert {shard["leg"] for shard in status["shards"]} == {0, 1} and all(shard["address"] == "127.0.0.1" for shard in status["shards"])


def test_an_overrun_of_both_links_is_put_right_from_the_journal(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any,
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    """The one outage two links share is the recorder's own: its writer behind, both are dropped."""

    scripted, url = venue
    root = tmp_path / "bybit-linear"
    monkeypatch.setattr(reader, "QUEUE_PUT_TIMEOUT_SECONDS", 0.3)
    monkeypatch.setattr(reader, "SOCKET_QUEUE_FRAMES", 64)
    clock["offset"] = BOUNDARY_NS - 60_000_000_000 - REAL_TIME_NS()
    config = capture_config(root)
    config = replace(config, storage=replace(config.storage, queue_frames=128))

    def during(recorder: Recorder) -> None:
        wait_until(lambda: both_up(recorder) and recorder.written_rows > 200)
        moving = threading.Event()
        write_item = recorder._write_item
        monkeypatch.setattr(recorder, "_write_item", lambda *args: (moving.wait(30.0), write_item(*args))[1])
        wait_until(lambda: scripted.connections == {} or len(scripted.connections) < 4)
        time.sleep(1.0)
        moving.set()
        wait_until(lambda: recorder.dropped_frames > 0 and both_up(recorder) and recorder.frames.qsize() < 50)
        time.sleep(0.5)

    recorder = recorded(root, url, reader_in_thread, during, config=config)
    assert recorder.dropped_frames > 0
    finish(root)
    clock["offset"] = 0
    assert renormalize.main([str(root), "--hours", BEFORE]) == 0, capsys.readouterr().out
    rows = [row for row in iter_rows(HostRoot(root), [BEFORE], typed=False, strict=True)]
    books = [row for row in rows if row["kind"].startswith("orderbook")]
    changes = {symbol: [row["update_id"] for row in books if row["symbol"] == symbol and row["kind"] == "orderbook_delta"] for symbol in SYMBOLS}
    read: dict[str, set[int]] = {symbol: set() for symbol in SYMBOLS}
    for frame in raw.iter_frames(HostRoot(root), BEFORE, strict=True):
        message = json.loads(frame.payload)
        if str(message.get("topic")).startswith("orderbook") and message["type"] == "delta":
            read[message["data"]["s"]].add(message["data"]["u"])
    # Every change either link read is on the rebuilt tape, once and in order.
    assert {symbol: sorted(found) for symbol, found in read.items()} == changes


def test_a_rebuild_does_without_the_links_own_story(
    tmp_path: Path, clock: dict[str, int], venue: tuple[Venue, str], reader_in_thread: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """The recorder's stream, which says what each connection carried, is lost;
    the reader's still says which leg each frame came on."""

    scripted, url = venue
    root = tmp_path / "bybit-linear"
    clock["offset"] = BOUNDARY_NS - 60_000_000_000 - REAL_TIME_NS()

    def during(recorder: Recorder) -> None:
        wait_until(lambda: both_up(recorder) and recorder.written_rows > 500)
        with scripted.lock:
            next(iter(scripted.connections.values())).drop()
        wait_until(lambda: any(shard.reconnects for shard in recorder._all_shards()) and both_up(recorder))
        time.sleep(0.5)

    recorded(root, url, reader_in_thread, during)
    finish(root)
    clock["offset"] = 0
    lost = list((root / raw.DIRECTORY).glob("*/*/rows-*"))
    assert lost
    for path in lost:
        path.unlink()
    out = tmp_path / "again" / "bybit-linear"
    assert renormalize.main([str(root), "--hours", BEFORE, "--out", str(out)]) == 0, capsys.readouterr().out
    rows = [row for row in iter_rows(HostRoot(out), [BEFORE], typed=False, strict=True)]
    assert {row["kind"] for row in rows} >= {"orderbook_delta", "public_trade", "ticker"}
    check_tape(scripted, rows)


@pytest.mark.parametrize("name", VENUES)
def test_two_links_of_any_venue_say_what_one_does(name: str) -> None:
    """Each venue's own frames (`venue_frames/`), on two connections of which one is cut anywhere."""

    lines = [json.loads(line) for line in (FRAMES / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]
    spec = venue_spec(name)
    start_ns, mono_ns, ms = 1_798_286_400_000_000_000, 5_000_000_000, 1_000_000

    def adapter() -> Any:
        made = spec.adapter(market=spec.markets[0], ws_url="ws://unused", rest_url="http://unused")
        if callable(getattr(made, "take_tables", None)):
            made.take_tables(lines[0]["tables"])
        return made

    def rows_of(read: Callable[[], list[dict[str, Any]]]) -> list[dict[str, Any]]:
        try:
            return read()
        except (KeyError, ValueError, TypeError, IndexError):
            return []  # a frame the venue broke

    def bare(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [{key: value for key, value in row.items() if not key.startswith("local_receive")} for row in rows]

    frames = [(n, line["frame"].encode()) for n, line in enumerate(lines) if "frame" in line]
    single = adapter()
    wanted = bare([row for n, frame in frames for row in rows_of(lambda: single.normalize(frame, start_ns + n * ms, mono_ns + n * ms))])
    assert wanted
    for cut in range(0, len(frames) + 1, max(1, len(frames) // 12)):
        for gone in (0, 1):
            links = Links([adapter(), adapter()], hourly=True)
            for leg in (0, 1):
                links.event({"event": "open", "link": leg + 1, "leg": leg, "mono_ns": 1}, start_ns)
            events = [(n * ms + leg * 3 * ms, leg, frame) for at, (n, frame) in enumerate(frames) for leg in (0, 1) if leg != gone or at < cut]
            tape: list[dict[str, Any]] = []
            for at, leg, frame in sorted(events, key=lambda event: event[:2]):
                if links.repeat(leg + 1, frame, mono_ns + at) is None:
                    tape += rows_of(lambda: links.take(leg + 1, frame, start_ns + at, mono_ns + at)[1])
            tape += links.close()
            assert bare(tape) == wanted, f"leg {gone} cut after {cut} frames"


@pytest.mark.parametrize("seed", range(12))
def test_a_frame_left_unread_changes_nothing(seed: int, monkeypatch: pytest.MonkeyPatch) -> None:
    """The same two connections, read in full, with a book's repeated changes
    left unread, and with every repeated frame: one tape."""

    rng = random.Random(seed)
    ticks = [REAL_TIME_NS()]
    monkeypatch.setitem(globals(), "REAL_TIME_NS", lambda: ticks[0])
    venue = Venue()
    topics = [topic for symbol in SYMBOLS for topic in BybitAdapter().topics(symbol, FEEDS)]
    read, changes, frames = (Links([BybitAdapter(), BybitAdapter()], hourly=True) for _ in range(3))
    read.alone = changes.alone = read.changes_alone = False
    frames.alone = True
    tapes: list[list[dict[str, Any]]] = [[], [], []]
    left_unread = [0, 0, 0]
    idents = [0, 0]
    queues: list[deque[tuple[int, str]]] = [deque(), deque()]
    up_since = [0, 0]
    opened = 0

    def event(what: str, leg: int, **more: Any) -> None:
        said = {"event": what, "link": idents[leg], "leg": leg, "mono_ns": ticks[0], **more}
        for links, tape in zip((read, changes, frames), tapes):
            tape += links.event(said, ticks[0])

    def subscribe(leg: int, names: list[str]) -> None:
        event("take", leg, topics=names)
        answers = [answer for name in names if (answer := venue.whole(name)) is not None]
        # The old subscription's last messages are ahead of the new one's first.
        due = queues[leg][-1][0] if queues[leg] else ticks[0]
        queues[leg].extend((max(due, ticks[0] + 2_000_000), answer) for answer in answers)

    for step in range(4_000):
        ticks[0] += rng.choice((0, 200_000, 1_000_000, 3_000_000))
        for leg in (0, 1):
            if not idents[leg]:
                if rng.random() < 0.05 or not idents[1 - leg]:
                    opened += 1
                    idents[leg], up_since[leg] = opened, ticks[0]
                    event("open", leg)
                    subscribe(leg, topics)
            elif idents[1 - leg] and ticks[0] - up_since[1 - leg] > 300_000_000 and rng.random() < 0.004:
                event("end", leg)
                idents[leg] = 0
                queues[leg].clear()
            elif idents[1 - leg] and rng.random() < 0.002:
                subscribe(leg, rng.sample([topic for topic in topics if topic.startswith(("orderbook", "tickers"))], 2))
        sent = {name: len(messages) for name, messages in venue.sent.items()}
        venue.push()
        text = next(messages[-1][1] for name, messages in venue.sent.items() if len(messages) != sent.get(name, 0))
        for leg in (0, 1):
            if idents[leg]:
                due = max(ticks[0] + rng.choice((1, 2, 5, 30)) * 1_000_000, queues[leg][-1][0] if queues[leg] else 0)
                queues[leg].append((due, text))
        for due, leg in sorted((due, leg) for leg in (0, 1) for due, _ in queues[leg] if due <= ticks[0]):
            payload = queues[leg].popleft()[1].encode()
            for n, links in enumerate((read, changes, frames)):
                if links.repeat(idents[leg], payload, due) is not None:
                    left_unread[n] += 1
                else:
                    tapes[n] += links.take(idents[leg], payload, due, due)[1]
    for links, tape in zip((read, changes, frames), tapes):
        tape += links.close()
    assert left_unread[0] == 0 < left_unread[1] < left_unread[2]
    assert tapes[0] == tapes[1] == tapes[2]
    check_tape(venue, tapes[0])


# --------------------------------------------------------------- the parts


def test_a_gap_a_rest_lane_mends_is_told_to_the_lane(tmp_path: Path) -> None:
    """The first leg's adapter runs the lane, and sees the gap only where its own link shows it."""

    asked: list[int] = []

    class Lane(BinanceAdapter):
        def rebase_book(self, row: dict[str, Any]) -> None:
            asked.append(row["update_id"])

    config = replace(
        capture_config(tmp_path),
        venue=VenueSettings("binance", "usdm"),
        tiers=(Tier("all", (Feed("book", "1000"),), Universe("symbols", symbols=("AAAUSDT",))),),
    )
    recorder = Recorder(config, adapter=Lane(ws_url="ws://unused", rest_url="http://unused"))
    assert recorder.links is not None and type(recorder.adapters[1]) is Lane
    recorder.reader.tiers.update({1: "all", 2: "all"})

    def diff(update: int, previous: int) -> bytes:
        data = {"e": "depthUpdate", "E": 1, "T": 1, "s": "AAAUSDT", "U": previous + 1, "u": update, "pu": previous, "b": [["1", "1"]], "a": []}
        return json.dumps({"stream": "aaausdt@depth@0ms", "data": data}).encode()

    items: list[Any] = [
        ("link_event", {"event": "open", "link": link, "leg": link - 1, "mono_ns": 1}, BOUNDARY_NS, "lanes", 0) for link in (1, 2)
    ]
    for n, (link, frame) in enumerate(
        ((1, diff(10, 5)), (2, diff(10, 5)), (2, diff(20, 10)), (1, diff(20, 10)), (2, diff(40, 30)), (1, diff(40, 30)), (1, diff(50, 40)))
    ):
        items.append(reader.EVENT.pack(len(frame), reader.FRAME, link, BOUNDARY_NS + n, 1_000 + n) + frame)
    recorder.frames.push(items[0])
    recorder.frames.push(items[1])
    recorder.frames.put_batch(items[2:])
    recorder.frames.put(None)
    recorder._write_loop()
    recorder.writer.close()
    assert asked == [10, 40], "the first change of the tape's chain, and the one after what neither link brought"
    assert recorder.written_rows == 4 and recorder.malformed_frames == 0
    totals = recorder.meter.totals
    assert totals["leg:0"] + totals["leg:1"] == totals["all"] == totals["tier:all"]


def shards_of(recorder: Recorder, *, connected: bool = True) -> dict[int, list[Shard]]:
    """The recorder's shards as planned, none started, by leg."""

    recorder.feeds_by_symbol = {}
    resolved = recorder.resolve_tiers(time.time_ns())
    topics, _ = recorder.plan_topics(resolved)
    recorder._reconcile_tier("all", topics["all"])
    shards = recorder._all_shards()
    for shard in shards:
        shard.connected = connected
        shard.socket = object()  # type: ignore[assignment]
    return {leg: [shard for shard in shards if shard.leg == leg] for leg in (0, 1)}


@pytest.fixture
def idle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Recorder:
    monkeypatch.setattr(Shard, "start", lambda shard: None)
    monkeypatch.setattr(Shard, "join", lambda shard, timeout=10.0: None)
    return Recorder(capture_config(tmp_path), adapter=Adapter(ws_url="ws://unused", rest_url="http://unused"))


def test_every_topic_is_planned_on_a_shard_of_each_leg(idle: Recorder) -> None:
    legs = shards_of(idle, connected=False)
    wanted = set(idle.adapter.topics("AAAUSDT", FEEDS)) | set(idle.adapter.topics("BBBUSDT", FEEDS)) | set(idle.adapter.topics("CCCUSDT", FEEDS))
    for shards in legs.values():
        carried = [topic for shard in shards for topic in shard.topics]
        assert sorted(carried) == sorted(wanted)
    assert legs[0][0].adapter is idle.adapter and legs[1][0].adapter is not idle.adapter
    # A topic given up leaves both, and one added joins both, on the connections they have.
    kept = [topic for topic in idle.tier_topics["all"] or sorted(wanted) if "AAA" not in topic]
    idle._reconcile_tier("all", [*kept, "publicTrade.DDDUSDT"])
    for leg in (0, 1):
        carried = [topic for shard in idle._all_shards() if shard.leg == leg for topic in shard.topics]
        assert sorted(carried) == sorted([*kept, "publicTrade.DDDUSDT"])


def test_the_legs_re_anchor_in_their_own_halves_and_never_without_the_other(idle: Recorder, monkeypatch: pytest.MonkeyPatch) -> None:
    legs = shards_of(idle)
    hour_ns = BOUNDARY_NS
    minute = 60 * 1_000_000_000
    asked: list[tuple[int, int]] = []

    def reanchor(shard: Shard, hour: str, limit: int) -> int:
        asked.append((shard.leg, shard.index))
        shard.mark_anchored(hour)
        return 1

    monkeypatch.setattr(Shard, "reanchor", reanchor)
    for shard in idle._all_shards():
        shard.reanchor_hour = ""

    def tick(at_ns: int) -> list[int]:
        asked.clear()
        idle._reanchor(at_ns)
        return sorted(leg for leg, _ in asked)

    twin = legs[1][0]
    twin.connected = False
    assert tick(hour_ns + minute) == [0], "the shard whose topics' other link is down waits"
    twin.connected = True
    assert tick(hour_ns + 2 * minute) == [0]
    assert tick(hour_ns + 29 * minute) == [] and tick(hour_ns + 31 * minute) == [1, 1]
    # Alone for most of an hour, a link re-anchors as a single one does.
    for shard in legs[1]:
        shard.connected = False
    assert tick(hour_ns + HOUR_NS + 40 * minute) == [] and tick(hour_ns + HOUR_NS + 51 * minute) == [0, 0]


def test_two_links_of_one_age_are_set_apart_one_pair_at_a_time(idle: Recorder, monkeypatch: pytest.MonkeyPatch) -> None:
    legs = shards_of(idle)
    again: list[int] = []
    monkeypatch.setattr(Shard, "recycle", lambda shard: again.append(shard.index))
    now = time.monotonic()
    for shard in idle._all_shards():
        shard.opened_at = now - core_module.LINK_AGES_APART_SECONDS - 5.0 + 4.0 * shard.leg
    idle._part_ages()
    assert again == [legs[1][0].index], "the second leg's, and one a tick"
    legs[1][0].opened_at = now
    legs[0][1].connected = False
    idle._part_ages()
    assert len(again) == 1, "the first pair is apart, and the second's other link is down"
    legs[0][1].connected = True
    idle._part_ages()
    assert again == [legs[1][0].index, legs[1][1].index]


def test_a_link_in_its_backoff_goes_at_once_when_the_other_drops(monkeypatch: pytest.MonkeyPatch, idle: Recorder) -> None:
    (first, *_), (second, *_) = shards_of(idle).values()
    monkeypatch.setattr(shard_module, "RECONNECT_BACKOFF_MIN_SECONDS", 0.01)
    second.connected = False
    waited: list[float] = []

    def wait() -> None:
        started = time.monotonic()
        second._wait(30.0)
        waited.append(time.monotonic() - started)

    waiting = threading.Thread(target=wait)
    waiting.start()
    idle._link_dropped(first)
    waiting.join(5.0)
    assert waited and waited[0] < 1.0
    assert not second.hurried.is_set()
    idle._link_dropped(first)
    assert not second.hurried.is_set(), "once a minute: two links that keep dropping back off"


def test_a_book_to_be_taken_again_goes_to_whichever_link_is_up(idle: Recorder) -> None:
    (first, *_), (second, *_) = shards_of(idle).values()
    topic = first.topics[0]
    assert idle._shard_for(topic) is first and idle._shard_for(topic, 1) is second
    first.connected = False
    assert idle._shard_for(topic) is second
    idle.resync_outstanding.add(topic)
    idle._link_dropped(first)
    assert idle.resync_pending == [topic] and idle.resync_now.is_set()


def test_an_open_tries_the_other_link_s_address_last(monkeypatch: pytest.MonkeyPatch) -> None:
    listener = sockets.create_server(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    tried: list[str] = []

    def resolve(host: str, port: int, *_: Any) -> list[Any]:
        return [(sockets.AF_INET, sockets.SOCK_STREAM, 0, "", (address, port)) for address in ("127.0.0.1", "127.0.0.2", "127.0.0.3")]

    real = sockets.socket.connect

    class Watched(sockets.socket):
        def connect(self, address: Any) -> None:
            tried.append(address[0])
            if address[0] != "127.0.0.1":
                raise ConnectionRefusedError(address[0])
            real(self, address)

    monkeypatch.setattr(reader.sockets, "getaddrinfo", resolve)
    monkeypatch.setattr(reader.sockets, "socket", Watched)
    try:
        reader.connect_ipv4("venue", port, lambda: 5.0, avoid=["127.0.0.1"]).close()
        assert tried == ["127.0.0.2", "127.0.0.3", "127.0.0.1"], "the other link's address, after every other"
        tried.clear()
        reader.connect_ipv4("venue", port, lambda: 5.0).close()
        assert tried == ["127.0.0.1"]
    finally:
        listener.close()


def test_the_ledger_calls_a_cell_whole_that_either_link_carried() -> None:
    adapter = BybitAdapter()
    book, trades = adapter.topics("AAAUSDT", (Feed("book", "50"), Feed("trades")))
    start, second = BOUNDARY_NS, 1_000_000_000

    def record_of(*events: tuple[str, int, int]) -> dict[str, Any]:
        fold = CoverageFold(venue="bybit", market="linear", pid=1, started_at_ns=start, feeds={"all": ("book:50", "trades")}, now_ns=start)
        fold.members("all", ["AAAUSDT"], start)
        for shard in (0, 1):
            fold.connected(shard, "all", [book, trades], start, leg=shard)
        for what, shard, at in events:
            if what == "overrun":
                fold.overrun(shard, start + at * second)
            else:
                getattr(fold, what)(shard, "all", [book, trades], start + at * second, leg=shard)
        return fold.close(start + HOUR_NS)

    def reasons(*events: tuple[str, int, int]) -> list[tuple[str, int, int]]:
        found = coverage._reasons([record_of(*events)], "AAAUSDT", "trades", coverage._Topics()) or []
        return [(reason.code, (reason.from_ns - start) // second, (reason.to_ns - start) // second) for reason in found]

    down, up = "disconnected", "connected"
    assert reasons((down, 0, 100), (up, 0, 160), (down, 1, 300), (up, 1, 360)) == [], "never both at once"
    assert reasons((down, 0, 100), (down, 1, 150), (up, 1, 160), (up, 0, 200)) == [("shard_disconnected", 150, 160)]
    assert reasons(("overrun", 0, 100), (down, 0, 100), (up, 0, 105)) == [], "the other link has what it dropped"
    assert reasons(("overrun", 0, 100), ("overrun", 1, 102)) == [("queue_overrun", 96, 100)]


def test_a_record_of_one_link_reads_as_it_did() -> None:
    fold = CoverageFold(venue="bybit", market="linear", pid=1, started_at_ns=BOUNDARY_NS, feeds={"all": ("trades",)}, now_ns=BOUNDARY_NS)
    fold.disconnected(0, "all", ["publicTrade.AAAUSDT"], BOUNDARY_NS)
    record_ = fold.close(BOUNDARY_NS + 1_000)
    assert "leg" not in record_["disconnects"][0] and "leg" not in record_["shards"][0]


def test_the_config_names_one_link_or_two(tmp_path: Path) -> None:
    table = {
        "venue": {"name": "bybit", "market": "linear"},
        "tier": [{"name": "all", "feeds": ["trades"], "universe": {"kind": "symbols", "symbols": ["AAAUSDT"]}}],
    }
    assert parse_config(table, base_dir=tmp_path).redundancy == 1
    assert parse_config({**table, "connection": {"redundancy": 2}}, base_dir=tmp_path).redundancy == 2
    for wrong in (0, 3, "2", True, 1.0):
        with pytest.raises(ConfigError, match="connection.redundancy must be one of"):
            parse_config({**table, "connection": {"redundancy": wrong}}, base_dir=tmp_path)
