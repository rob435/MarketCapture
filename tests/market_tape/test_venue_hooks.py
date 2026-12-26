"""The optional hooks a venue's adapter may carry (`market_tape/venues/__init__.py`),
as the recorder's own code acts on them."""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

import pytest

from market_tape.book import Book
from market_tape.config import CaptureConfig, Feed, StorageSettings, Tier, Universe, VenueSettings
from market_tape.coverage import CoverageFold, build_ledger
from market_tape.load import HostRoot
from market_tape.recorder import shard as shards
from market_tape.recorder.core import REANCHOR_TOPICS_PER_TICK, Recorder, _quoted
from market_tape.recorder.shard import Pacer, Shard
from market_tape.schema import book_row, parse_row
from market_tape.storage import CoverageRecords, Manifest
from market_tape.venues import adapter_for
from market_tape.venues.binance import BinanceAdapter
from market_tape.venues.lanes import HourlyLane, LaneFeed, LaneState, RestBudget

HOUR_NS = 3_600 * 1_000_000_000
BASE_NS = 1_800_000_000 * 1_000_000_000


class Socket:
    def __init__(self) -> None:
        self.sent: list[tuple[float, str]] = []

    def send_text(self, text: str) -> None:
        self.sent.append((time.monotonic(), text))


class Adapter:
    """A venue that takes one topic a message and says which it never answered."""

    topics_per_message = 1

    def __init__(self) -> None:
        self.dark: dict[str, tuple[int, bool]] = {}

    def anchored_topics(self, topics: Any) -> list[str]:
        return [topic for topic in topics if topic.startswith("book")]

    def add_messages(self, topics: list[str]) -> list[str]:
        return [f"+{topic}" for topic in topics]

    subscribe_messages = add_messages

    def remove_messages(self, topics: list[str]) -> list[str]:
        return [f"-{topic}" for topic in topics]

    def overdue_topics(self, seconds: float) -> dict[str, tuple[int, bool]]:
        assert seconds == shards.ANSWER_SECONDS
        return dict(self.dark)


def shard(topics: list[str], adapter: Any, pacer: Pacer | None = None) -> tuple[Shard, Socket]:
    made = Shard(0, "t", topics, adapter, on_frame=None, on_overrun=None, pacer=pacer)
    socket = Socket()
    made.socket, made.connected = socket, True  # type: ignore[assignment]
    return made, socket


# --------------------------------------------------------------- the pacing


def test_every_shard_waits_its_turn_on_the_venues_one_schedule() -> None:
    pacer = Pacer(6_000 / shards.PACE_SHARE)  # a message each 10 ms
    assert pacer.interval == pytest.approx(0.01)
    made = [shard([f"trade{n}-{i}" for i in range(10)], Adapter(), pacer) for n in range(4)]
    began = time.monotonic()
    threads = [threading.Thread(target=one._send_all, args=(one.adapter.subscribe_messages(one.topics),)) for one, _ in made]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    sent = sorted(at for _, socket in made for at, _ in socket.sent)
    assert len(sent) == 40 and sent[0] - began < 0.2
    assert sent[-1] - began >= 39 * 0.01 - 0.001


def test_a_re_taken_book_goes_both_ways_in_one_turn_a_topic_at_a_time() -> None:
    pacer = Pacer(1_200 / shards.PACE_SHARE)  # a message each 50 ms
    one, socket = shard(["book1", "trade1", "book2"], Adapter(), pacer)
    assert one.reanchor("2027-01-15T08", limit=10) == 2
    assert [text for _, text in socket.sent] == ["-book1", "+book1", "-book2", "+book2"]
    at = [when for when, _ in socket.sent]
    assert at[1] - at[0] < 0.05 and at[3] - at[2] < 0.05, "blind for a round trip, not for a turn"
    assert at[2] - at[0] >= 0.099, "two messages, two turns"


def test_a_stopping_shard_waits_for_no_turn() -> None:
    pacer = Pacer(1)
    stop = threading.Event()
    pacer.wait(1, stop)
    stop.set()
    began = time.monotonic()
    pacer.wait(1, stop)
    assert time.monotonic() - began < 1.0
    with pytest.raises(ValueError):
        Pacer(0)


def test_a_paced_venue_never_holds_the_heartbeat_past_half_its_tick(tmp_path: Path) -> None:
    def build(venue: str, market: str, symbol: str) -> Recorder:
        return Recorder(
            CaptureConfig(
                venue=VenueSettings(venue, market),
                storage=StorageSettings(root=tmp_path / venue, status_interval_seconds=30.0),
                tiers=(Tier("t", (Feed("trades"),), Universe("symbols", symbols=(symbol,))),),
            )
        )

    lighter = build("lighter", "perp", "BTCUSDT")
    assert lighter.pacer is not None and lighter.pacer.per_minute == 200
    assert lighter.topics_per_tick * 2 * lighter.pacer.interval <= 15.0
    bybit = build("bybit", "linear", "BTCUSDT")
    assert bybit.pacer is None and bybit.topics_per_tick == REANCHOR_TOPICS_PER_TICK


def test_what_the_venue_did_not_grant_is_told_and_asked_for_again_one_by_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(shards, "LIVE_MESSAGE_SPACING_SECONDS", 0.0)
    adapter = Adapter()
    adapter.topics_per_message = 10
    one, socket = shard(["book1", "trade1", "trade2", "trade3"], adapter)
    told: list[Any] = []
    one.on_dark = lambda _, topics, since: told.append((*topics, since))
    one.on_subscribed = lambda _, topics: told.append(("sent", *topics))
    adapter.dark = {"trade1": (7, True), "trade2": (8, True), "trade3": (9, False), "another-shard's": (1, True)}
    one.subscribing = True
    assert one.ask_again(10) == 0 and not told, "its first subscribes are still on their way out"
    one.subscribing = False
    assert one.ask_again(1) == 1
    assert told == [("trade1", 7), ("trade2", 8), ("trade3", 9), ("sent", "trade1")], "all are dark; one is asked for"
    assert one.ask_again(10) == 2
    assert [text for _, text in socket.sent] == ["+trade1", "+trade1", "+trade2"]
    assert one.ask_again(0) == 0
    one.connected = False
    assert one.ask_again(10) == 0


# ------------------------------------------------------------- the coverage


def test_a_feed_on_several_topics_is_whole_only_when_each_was_up(tmp_path: Path) -> None:
    root = tmp_path / "okx-swap"
    root.mkdir()
    topics = adapter_for("okx", market="swap").topics("BTC-USDT-SWAP", (Feed("ticker"),))
    assert len(topics) > 1
    fold = CoverageFold(venue="okx", market="swap", pid=1, started_at_ns=BASE_NS, feeds={"t": ("ticker", "trades")}, now_ns=BASE_NS)
    fold.members("t", ["BTC-USDT-SWAP"], BASE_NS)
    # The connection of the feed's last topic was down; its first one's never was.
    fold.disconnected(1, "t", topics[-1:], BASE_NS + HOUR_NS // 4)
    fold.connected(1, "t", topics[-1:], BASE_NS + HOUR_NS // 2)
    CoverageRecords(root, Manifest(root)).write(fold.roll(BASE_NS + HOUR_NS))
    cells = {cell.feed: cell for cell in build_ledger(HostRoot(root), ["2027-01-15T08"]).cells}
    assert [reason.code for reason in cells["ticker"].reasons] == ["shard_disconnected"]
    assert not cells["trades"].reasons


# ----------------------------------------------------------------- the rest


def test_a_symbol_whose_answer_cannot_be_read_costs_no_other_symbol() -> None:
    emitted: list[Any] = []

    def rows(symbol: str, listed: Any, received: int, after: int) -> list[dict[str, Any]]:
        if symbol == "BAD":
            raise KeyError("fundingRate")
        return [{"symbol": symbol, "at": 5}]

    feed = LaneFeed(
        name="funding", symbols=("AAA", "BAD", "ZZZ"), fetch=lambda symbol, limit: ([], None), rows=rows, stamp="at",
        limit=1, step_ms=1, max_limit=1, pause=0.0,
    )
    lane = HourlyLane(
        venue="v", feeds=(feed,), emit=emitted.append, stop=threading.Event(), state=LaneState(), budget=RestBudget(), offset_seconds=0.0
    )
    counts = lane.pass_once()
    assert [row["symbol"] for row in emitted] == ["AAA", "ZZZ"] and counts["failures"] == 1


def test_binance_is_asked_for_the_snapshot_a_merged_tape_lacks() -> None:
    adapter = BinanceAdapter()
    adapter.rebase_book({"symbol": "BTCUSDT", "first_update_id": 7, "previous_update_id": 5})
    lane = adapter.depth_snapshots
    assert list(lane.wanted) == ["BTCUSDT"] and lane.chain_first["BTCUSDT"] == 7


def test_a_diff_that_names_the_snapshot_as_the_one_before_it_applies() -> None:
    def row(snapshot: bool, update_id: int, first: int = 0, previous: int = 0) -> Any:
        return parse_row(
            book_row(
                venue="binance", symbol="BTCUSDT", snapshot=snapshot, depth=1000, local_receive_ts_ns=1, exchange_system_ts_ns=1,
                exchange_engine_ts_ns=1, bids=[["9", "1"]], asks=[], update_id=update_id, previous_update_id=previous,
                first_update_id=first,
            )
        )

    # On a waiting book, and as the first of those a snapshot on a good book is met with.
    book = Book()
    assert book.apply(row(True, 100)) and book.apply(row(False, 110, first=103, previous=100))
    assert book.apply(row(True, 100)) and book.last_update_id == 110 and not book.snapshots_passed
    assert not book.apply(row(False, 130, first=125, previous=120))


def test_a_quote_is_read_off_a_symbols_shape() -> None:
    assert _quoted("BTCUSDT", "USDT") and _quoted("BTC-USDT-SWAP", "USDT")
    assert not _quoted("BTC-USD-SWAP", "USDT") and not _quoted("ADAUSD_PERP", "PERP") and not _quoted("WLDUSDC", "USDT")


def test_the_program_knows_every_verb_it_lists(capsys: pytest.CaptureFixture[str]) -> None:
    from market_tape.__main__ import main

    for verb in ("tardis-meta", "parity", "tardis", "renormalize", "raw", "verify"):
        with pytest.raises(SystemExit) as left:
            main([verb, "--help"])
        assert left.value.code == 0 and verb in capsys.readouterr().out
