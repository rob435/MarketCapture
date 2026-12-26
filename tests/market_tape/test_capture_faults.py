"""Faults the capture must not turn into silence: each was once made to happen,
and lost data, or the recorder, without a word."""

from __future__ import annotations

import gzip
import json
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from market_tape.config import Feed, parse_config
from market_tape.coverage import CoverageFold, build_ledger
from market_tape.load import HostRoot
from market_tape.pack import SHIPPED_NAME
from market_tape.parity import compare_file
from market_tape.recorder import repair
from market_tape.recorder.core import Recorder
from market_tape.recorder.links import Links
from market_tape.renormalize import Loose, Rebuilt, build, worse
from market_tape.storage import CoverageRecords, Manifest, mark_repair, repair_marks, utc_day_hour
from market_tape.tardis import COLUMNS
from market_tape.venues.asked import AGAIN_MAX_SECONDS, AGAIN_SECONDS, Asked
from market_tape.venues.binance import BinanceAdapter
from market_tape.venues.bybit import BybitAdapter
from market_tape.venues import adapter_for

HOUR_NS = 3_600 * 1_000_000_000
BASE_NS = 1_800_000_000 * 1_000_000_000
MS = 1_000_000
TICKER, TRADES = "tickers.BTCUSDT", "publicTrade.BTCUSDT"


# ---------------------------------------------- two links: a fault in the merge


class Two:
    """Two connections of one recorder's merge, a millisecond a message."""

    def __init__(self) -> None:
        self.links = Links([BybitAdapter(), BybitAdapter()], hourly=True)
        self.at = 0
        self.tape: list[dict[str, Any]] = []
        # Two seconds before an hour's turn.
        self.wall = BASE_NS - 2_000 * MS

    def event(self, what: str, link: int, leg: int, topics: list[str] | None = None) -> None:
        self.at += MS
        said = {"event": what, "link": link, "leg": leg, "mono_ns": 10**12 + self.at, **({"topics": topics} if topics else {})}
        self.tape += self.links.event(said, self.wall + self.at)

    def frame(self, link: int, message: dict[str, Any]) -> None:
        self.at += MS
        payload = json.dumps({**message, "ts": (self.wall + self.at) // MS}).encode()
        if self.links.repeat(link, payload, 10**12 + self.at) is None:
            self.tape += self.links.take(link, payload, self.wall + self.at, 10**12 + self.at)[1]

    def ticker(self, link: int, kind: str, number: int) -> None:
        self.frame(link, {"topic": TICKER, "type": kind, "cs": number, "data": {"symbol": "BTCUSDT", "markPrice": str(number)}})

    def trade(self, link: int, number: int) -> None:
        print_ = {"T": 1, "s": "BTCUSDT", "S": "Buy", "v": "1", "p": "1", "i": str(number)}
        self.frame(link, {"topic": TRADES, "type": "snapshot", "data": [print_]})

    def begin(self) -> None:
        for link, leg in ((1, 0), (2, 1)):
            self.event("open", link, leg)
            self.event("take", link, leg, [TICKER, TRADES])
        self.ticker(1, "snapshot", 1)
        self.ticker(2, "snapshot", 1)


def test_a_link_that_drops_while_its_ticker_is_taken_again_ends_nothing() -> None:
    two = Two()
    two.begin()
    two.at += 2_500 * MS  # the hour turns
    two.event("end", 2, 1)
    two.event("open", 3, 1)
    two.event("take", 3, 1, [TICKER, TRADES])
    two.ticker(3, "snapshot", 3)
    two.event("take", 1, 0, [TICKER])  # the hourly re-subscribe goes out
    two.ticker(3, "delta", 4)
    two.event("end", 1, 0)  # and its link drops before the answer
    for number in range(20):
        two.trade(3, number)
    assert two.links.faults == 0
    assert [row["trade_id"] for row in two.tape if row["kind"] == "public_trade"] == [str(n) for n in range(20)]
    assert [row["cross_sequence"] for row in two.tape if row["kind"] == "ticker"] == [1, 3, 4]


@pytest.mark.parametrize("broken", ["take", "ended", "expire", "flush"])
def test_a_merge_that_fails_begins_afresh_and_the_tape_goes_on(broken: str, monkeypatch: pytest.MonkeyPatch) -> None:
    two = Two()
    two.begin()

    def fail(*_: Any, **__: Any) -> Any:
        raise KeyError(broken)

    monkeypatch.setattr(two.links.merger, broken, fail)
    two.links.merger.due = 0 if broken == "expire" else two.links.merger.due
    two.trade(1, 1)
    two.event("end", 2, 1)
    two.trade(1, 2)
    two.tape += two.links.close()
    assert two.links.faults == 1
    assert [row["trade_id"] for row in two.tape if row["kind"] == "public_trade"] == ["1", "2"]


def test_a_merge_that_fails_leaves_the_writer_writing_and_is_counted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from market_tape import reader
    from market_tape.recorder.queue import LANES, LINK_EVENT

    config = parse_config(
        {
            "schema": 1,
            "venue": {"name": "bybit", "market": "linear"},
            "storage": {"root": str(tmp_path / "bybit-linear"), "min_free_disk_gb": 0.01},
            "connection": {"redundancy": 2},
            "tier": [{"name": "t", "feeds": ["trades"], "universe": {"kind": "symbols", "symbols": ["BTCUSDT"]}}],
        },
        base_dir=tmp_path,
    )
    recorder = Recorder(config)
    assert recorder.links is not None

    def push(event: str, link: int, leg: int, **more: Any) -> None:
        said = {"event": event, "link": link, "leg": leg, "mono_ns": time.monotonic_ns(), **more}
        recorder.frames.push((LINK_EVENT, said, time.time_ns(), LANES, 0))

    for link in (1, 2):
        push("open", link, link - 1)
        push("take", link, link - 1, topics=[TRADES])
    monkeypatch.setattr(recorder.links.merger, "ended", lambda *_: {}[1])
    push("end", 2, 1)
    print_ = {"T": 1, "s": "BTCUSDT", "S": "Buy", "v": "1", "p": "1", "i": "7"}
    body = json.dumps({"topic": TRADES, "type": "snapshot", "ts": 1, "data": [print_]}).encode()
    recorder.frames.put_batch([reader.EVENT.pack(len(body), reader.FRAME, 1, time.time_ns(), time.monotonic_ns()) + body], timeout=1)
    recorder.worker.start()
    deadline = time.monotonic() + 10
    while recorder.written_rows < 1 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert recorder.worker.is_alive() and recorder.written_rows == 1
    assert recorder._links_status(time.time_ns())["merge_faults"] == 1
    recorder._roll_coverage(time.time_ns())
    assert recorder.coverage.close(time.time_ns())["counts"]["merge_faults"] == 1


# ------------------------------------------------------- repairs and rebuilds


def test_an_hour_is_marked_while_another_is_being_rebuilt(tmp_path: Path) -> None:
    hour = time.time_ns() // HOUR_NS
    for back in (4, 1):
        day, name = utc_day_hour((hour - back) * HOUR_NS)
        (tmp_path / day / name).mkdir(parents=True, exist_ok=True)
    mark_repair(tmp_path, *utc_day_hour((hour - 4) * HOUR_NS), "killed")
    repairs = repair.Repairs(
        tmp_path, Manifest(tmp_path), settled=lambda *_: True, room=lambda: 1 << 50, build=lambda *_: subprocess.Popen(["sleep", "60"])
    )
    repairs.start()
    try:
        deadline = time.monotonic() + 10
        while repairs.running is None and time.monotonic() < deadline:
            time.sleep(0.01)
        assert repairs.running is not None
        repairs.mark((hour - 1) * HOUR_NS, "the capture queue overran")
        deadline = time.monotonic() + 5
        while len(repair_marks(tmp_path)) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(repair_marks(tmp_path)) == 2 and repairs.running is not None, "pack reads the marks on disk"
    finally:
        repairs.close()


def test_an_hour_that_has_shipped_is_not_replaced(tmp_path: Path) -> None:
    root = tmp_path / "bybit-linear"
    root.mkdir()
    (root / SHIPPED_NAME).write_text('{"name": "2027-01-15T08Z"}\n', encoding="utf-8")
    assert "has shipped" in build(root, "2027-01-15T08")["refused"]


def test_a_rebuild_that_lacks_its_journal_must_give_more_rows_a_reader_can_use(tmp_path: Path) -> None:
    def rebuilt(rows: int, loose: int, missing: bool = True) -> Rebuilt:
        receipts = [{"kind": "segment_compressed", "symbol": "BTCUSDT", "records": rows}]
        return Rebuilt("h", tmp_path, receipts, missing=["files before it are missing"] if missing else [], loose={"BTCUSDT": loose})

    held = {"BTCUSDT": 4_842}
    assert worse(rebuilt(4_842, 164), held), "as many rows, and the first of them follow no book"
    assert worse(rebuilt(4_842, 0), held), "nothing gained is no reason"
    assert worse(rebuilt(5_000, 164), held), "158 more, 164 of no use"
    assert worse(rebuilt(5_100, 164), held) is None
    assert worse(rebuilt(4_000, 0, missing=False), held) is None, "a whole journal is the hour"


def test_loose_changes_are_those_from_a_gap_to_the_next_whole_book() -> None:
    loose = Loose()
    for kind, gap in (("delta", 0), ("delta", 1), ("delta", 0), ("snapshot", 0), ("delta", 0), ("delta", 1)):
        loose.take({"kind": f"orderbook_{kind}", "symbol": "BTCUSDT", "depth": 50, "sequence_gap": bool(gap)})
    loose.take({"kind": "orderbook_delta", "symbol": "BTCUSDT", "depth": 1, "sequence_gap": False})
    assert loose.rows == {"BTCUSDT": 3}


# ------------------------------------------------------------ dark topics


def test_a_topic_is_dark_until_its_own_subscribe_has_gone_out(tmp_path: Path) -> None:
    root = tmp_path / "bybit-linear"
    root.mkdir()
    early, late = "publicTrade.AAAUSDT", "publicTrade.ZZZUSDT"
    fold = CoverageFold(venue="bybit", market="linear", pid=1, started_at_ns=BASE_NS, feeds={"t": ("trades",)}, now_ns=BASE_NS)
    fold.members("t", ["AAAUSDT", "ZZZUSDT"], BASE_NS)
    minute = HOUR_NS // 60
    fold.disconnected(0, "t", [early, late], BASE_NS)
    fold.subscribed(0, [early, late], BASE_NS)
    # The socket drops at 10:00 and is back at 10:03; the paced venue is asked for the last name two minutes later.
    fold.disconnected(0, "t", [early, late], BASE_NS + 10 * minute)
    fold.disconnected(0, "t", [early, late], BASE_NS + 13 * minute)
    fold.subscribed(0, [early], BASE_NS + 13 * minute)
    fold.subscribed(0, [late], BASE_NS + 15 * minute)
    # Later the venue turns out to have refused one of them, asked for at 20:00.
    fold.dark(0, "t", [late], BASE_NS + 20 * minute)
    CoverageRecords(root, Manifest(root)).write(fold.roll(BASE_NS + HOUR_NS))
    cells = {cell.symbol: cell for cell in build_ledger(HostRoot(root), ["2027-01-15T08"]).cells}

    def spans(symbol: str) -> list[tuple[int, int]]:
        return [((r.from_ns - BASE_NS) // minute, (r.to_ns - BASE_NS) // minute) for r in cells[symbol].reasons]

    assert spans("AAAUSDT") == [(10, 13)]
    assert spans("ZZZUSDT") == [(10, 15), (20, 60)]
    assert fold.close(BASE_NS + HOUR_NS + minute)["disconnects"][0]["topics"] == [late], "dark across the turn"


def test_bybit_refusing_a_request_leaves_every_topic_of_it_dark_until_granted() -> None:
    adapter = BybitAdapter()
    topics = [f"publicTrade.S{n}USDT" for n in range(12)]
    first, second = (json.loads(text) for text in adapter.subscribe_messages(topics))
    assert (len(first["args"]), len(second["args"])) == (10, 2)

    def reply(request: dict[str, Any], **more: Any) -> None:
        assert adapter.normalize(json.dumps({"op": "subscribe", "req_id": request["req_id"], "conn_id": "c", **more}), 1) == []

    assert adapter.overdue_topics(0.0) == {}, "Bybit answers every request: silence says nothing"
    reply(second, success=True, ret_msg="")
    reply(first, success=False, ret_msg="error:handler not found,topic:publicTrade.S3USDT")
    dark = adapter.overdue_topics(30.0)
    assert sorted(dark) == sorted(topics[:10]) and all(due for _, due in dark.values())
    assert all(abs(since - time.time_ns()) < 60 * 10**9 for since, _ in dark.values())
    # Each is asked for alone: nine are granted, one of them as already there; the bad one stays dark.
    for topic in topics[:10]:
        (alone,) = (json.loads(text) for text in adapter.add_messages([topic]))
        if topic == "publicTrade.S3USDT":
            reply(alone, success=False, ret_msg="error:handler not found")
        elif topic == "publicTrade.S4USDT":
            reply(alone, success=False, ret_msg="error:already subscribed,topic:publicTrade.S4USDT")
        else:
            reply(alone, success=True)
    assert {topic: due for topic, (_, due) in adapter.overdue_topics(30.0).items()} == {"publicTrade.S3USDT": False}
    adapter.remove_messages(["publicTrade.S3USDT"])
    assert adapter.overdue_topics(30.0) == {} and adapter.lane_status()["subscriptions"]["refusals"] == 3


def test_a_refusal_without_an_id_is_known_by_the_topic_it_names() -> None:
    adapter = BybitAdapter()
    adapter.subscribe_messages([f"publicTrade.S{n}USDT" for n in range(12)])
    refusal = {"success": False, "ret_msg": "error:handler not found,topic:publicTrade.S10USDT", "op": "subscribe"}
    adapter.normalize(json.dumps(refusal), 1)
    assert sorted(adapter.overdue_topics(30.0)) == ["publicTrade.S10USDT", "publicTrade.S11USDT"]
    adapter.normalize(json.dumps({**refusal, "ret_msg": "Invalid symbol"}), 1)
    assert len(adapter.overdue_topics(30.0)) == 2 and adapter.lane_status()["subscriptions"]["refusals"] == 2


def test_binance_refusals_are_known_by_their_request() -> None:
    adapter = BinanceAdapter()
    first, second = (json.loads(adapter.subscribe_messages([topic])[0]) for topic in ("btcusdt@trade", "ethusdt@trade"))
    adapter.normalize(json.dumps({"result": None, "id": first["id"]}), 1)
    adapter.normalize(json.dumps({"error": {"code": 2, "msg": "Invalid request"}, "id": second["id"]}), 1)
    assert list(adapter.overdue_topics(30.0)) == ["ethusdt@trade"]


@pytest.mark.parametrize(
    ("venue", "market", "symbol", "answer"),
    [
        ("okx", "swap", "BTC-USDT-SWAP", {"event": "subscribe", "arg": {"channel": "trades-all", "instId": "BTC-USDT-SWAP"}}),
        ("bitget", "futures", "BTCUSDT", {"event": "subscribe", "arg": {"instType": "usdt-futures", "topic": "publicTrade", "symbol": "BTCUSDT"}}),
        (
            "hyperliquid", "perp", "BTC",
            {"channel": "subscriptionResponse", "data": {"method": "subscribe", "subscription": {"type": "trades", "coin": "BTC"}}},
        ),
    ],
)
def test_a_venue_that_answers_by_topic_is_taken_at_its_silence(venue: str, market: str, symbol: str, answer: dict[str, Any]) -> None:
    adapter: Any = adapter_for(venue, market=market)
    topics = adapter.topics(symbol, (Feed("trades"), Feed("book", "1")))
    adapter.subscribe_messages(topics)
    assert adapter.overdue_topics(0.0) == {}, "a venue never heard to answer may not answer at all"
    adapter.normalize(json.dumps(answer), 1)
    left = adapter.overdue_topics(0.0)
    assert len(topics) == 2 and len(left) == 1 and not next(iter(left)).lower().startswith(("trades", "publictrade"))


def test_a_topic_refused_again_and_again_is_asked_for_ever_more_rarely(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = [1_000.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    asked = Asked()
    asked.refused(asked.ask(["x"]), "no")
    waits = []
    for _ in range(8):
        waited = 0.0
        while not asked.overdue(30.0)["x"][1]:
            clock[0] += 5.0
            waited += 5.0
        waits.append(waited)
        asked.refused(asked.ask(["x"]), "no")
    assert waits[:4] == [0.0, AGAIN_SECONDS, 2 * AGAIN_SECONDS, 4 * AGAIN_SECONDS] and max(waits) == AGAIN_MAX_SECONDS
    asked.accepted(asked.ask(["x"]))
    assert not asked.topics and not asked.requests


def test_the_ledger_of_requests_is_safe_between_threads() -> None:
    asked = Asked()
    faults: list[BaseException] = []

    def work(name: str) -> None:
        try:
            for _ in range(300):
                ident = asked.ask([name, f"{name}2"])
                asked.overdue(0.0)
                asked.answered(name)
                asked.refused(ident, "no") if ident % 2 else asked.accepted(ident)
                asked.forget([f"{name}2"])
        except BaseException as exc:
            faults.append(exc)

    threads = [threading.Thread(target=work, args=(f"t{n}",)) for n in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not faults and not asked.topics and not asked.requests


# ------------------------------------------------------------------ parity


def _day(root: Path, data_type: str, rows: list[str]) -> None:
    path = root / "bybit" / data_type / "2026-12-01" / "BTCUSDT.csv.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress("\n".join([",".join(COLUMNS[data_type]), *(f"bybit,BTCUSDT,{row}" for row in rows), ""]).encode()))


def test_parity_fails_a_book_that_begins_late_and_liquidations_written_twice(tmp_path: Path) -> None:
    day = 1_796_083_200_000_000
    book = [f"{day + n * 10_000_000},{day + n * 10_000_000 + 5},{'true' if n % 60 == 0 else 'false'},bid,9,{n % 7 + 1}" for n in range(600)]
    _day(tmp_path / "theirs", "incremental_book_L2", book)
    _day(tmp_path / "ours", "incremental_book_L2", book[480:])

    def result(data_type: str) -> Any:
        return compare_file(tmp_path / "ours", tmp_path / "theirs", "bybit", data_type, "2026-12-01", "BTCUSDT")

    late = result("incremental_book_L2")
    assert not late.passed and late.missing > 400 and late.differ == 0
    once = [f"{day + n},{day + n + 5},,buy,9,{n}" for n in range(1, 50)]
    _day(tmp_path / "theirs", "liquidations", once)
    _day(tmp_path / "ours", "liquidations", [row for row in once for _ in range(2)])
    twice = result("liquidations")
    assert not twice.passed and twice.doubtful == 49 and "repeats" in twice.why
    # A trade Tardis lost is no fault of ours.
    trades = [f"{day + n},{day + n + 5},id{n},buy,9,1" for n in range(50)]
    _day(tmp_path / "theirs", "trades", trades[:40])
    _day(tmp_path / "ours", "trades", trades)
    more = result("trades")
    assert more.passed and more.extra == 10
