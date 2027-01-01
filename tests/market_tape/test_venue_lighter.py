"""The Lighter adapter: names, channels, the nonce chain, prints, stats, REST, and the recorder on a scripted venue.

What every venue must do is `test_venue_contract.py`'s; here is what only
Lighter does. The scripted cases of the chain are those of the engine that
trades there (`engine/ec-lighter/src/market/books.rs`)."""

from __future__ import annotations

import http.server
import io
import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from email.message import Message
from pathlib import Path
from typing import Any

import pytest
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import ServerConnection, serve

from market_tape import pack
from market_tape.book import Book
from market_tape.config import CaptureConfig, ConfigError, Feed, StorageSettings, Tier, Universe, VenueSettings, load_config, parse_feed
from market_tape.coverage import build_ledger
from market_tape.load import HostRoot, iter_rows
from market_tape.record import Recorder
from market_tape.recorder import shard as shards
from market_tape.schema import parse_row
from market_tape.venues import validate_config
from market_tape.venues.lighter import SEEN_PRINTS, LighterAdapter
from market_tape.venues.lighter_rest import SYMBOL_OVERRIDES, tape_symbol

TABLES = json.loads((Path(__file__).parent / "venue_frames" / "lighter.jsonl").open(encoding="utf-8").readline())["tables"]
EXAMPLES = Path(__file__).resolve().parents[2] / "market_tape" / "examples"
NOW_MS = 1_798_286_400_000
RECEIVED = NOW_MS * 1_000_000 + 5_000_000
MONO = 7_000_000_000


def feeds(*texts: str) -> tuple[Feed, ...]:
    return tuple(parse_feed(text) for text in texts)


def ready() -> LighterAdapter:
    adapter = LighterAdapter()
    adapter.take_tables(TABLES)
    return adapter


def rows(adapter: LighterAdapter, message: dict[str, Any]) -> list[dict[str, Any]]:
    return adapter.normalize(json.dumps(message), RECEIVED, MONO)


# ------------------------------------------------------------- names, feeds


def test_names_are_the_engines_and_one_to_one() -> None:
    named = {name: tape_symbol(name) for name in ("BTC", "1000PEPE", "1000SHIB", "0G", "EURUSD", "2Z")}
    assert named == {
        "BTC": "BTCUSDT",
        "1000PEPE": "1000PEPEUSDT",
        "1000SHIB": "SHIB1000USDT",
        "0G": "0GUSDT",
        "EURUSD": "EURUSDUSDT",
        "2Z": "2ZUSDT",
    }
    # What makes no tape symbol, `SHIB1000` because the override has its name.
    for name in ("ETH/USDC", "btc", "BTC-PERP", "SNDK_DELISTED", "XUSDT", "USDT", "", None, "A" * 28, "SHIB1000"):
        assert tape_symbol(name) is None, name
    assert tape_symbol("A" * 27) == "A" * 27 + "USDT"
    assert all(tape_symbol(name) == symbol for name, symbol in SYMBOL_OVERRIDES.items())


def test_feeds_map_to_channels_and_the_rest_are_refused() -> None:
    adapter = LighterAdapter()
    asked = feeds("book:full", "book:1", "trades", "liquidations", "ticker", "funding")
    adapter.validate_feeds(asked)
    # Trades and liquidations share a channel; settled funding is REST.
    assert adapter.topics("BTCUSDT", asked) == ["order_book/BTCUSDT", "ticker/BTCUSDT", "trade/BTCUSDT", "market_stats/BTCUSDT"]
    assert adapter.topics("BTCUSDT", feeds("liquidations")) == ["trade/BTCUSDT"]
    assert adapter.topics("BTCUSDT", feeds("funding")) == []
    for text in ("book:50", "kline:1m", "open_interest:60", "account_ratio", "taker_volume"):
        with pytest.raises(ConfigError):
            adapter.validate_feeds(feeds(text))
    with pytest.raises(ConfigError):
        LighterAdapter(market="spot")


def test_subscriptions_name_the_market_by_its_id_a_message_each() -> None:
    adapter = ready()
    topics = ["order_book/BTCUSDT", "trade/SHIB1000USDT"]
    assert adapter.subscribe_messages(topics) == [
        '{"type":"subscribe","channel":"order_book/1"}',
        '{"type":"subscribe","channel":"trade/17"}',
    ]
    assert adapter.remove_messages(topics) == [
        '{"type":"unsubscribe","channel":"order_book/1"}',
        '{"type":"unsubscribe","channel":"trade/17"}',
    ]
    assert adapter.anchored_topics(["order_book/BTCUSDT", "ticker/BTCUSDT", "trade/BTCUSDT", "market_stats/BTCUSDT"]) == [
        "order_book/BTCUSDT"
    ]
    # The venue's protocol pings are free of its message limit; a ping of ours in text is not.
    assert not hasattr(adapter, "ping_message")


def test_no_connection_opens_until_the_market_table_is_read(caplog: pytest.LogCaptureFixture) -> None:
    adapter = LighterAdapter()
    with pytest.raises(ConnectionError, match="market table"):
        adapter.connection_url(["order_book/BTCUSDT"])
    with pytest.raises(ValueError, match="unknown channel"):
        rows(adapter, book("subscribed", 100, 100))
    adapter.take_tables(TABLES)
    assert adapter.connection_url(["order_book/BTCUSDT"]) == "wss://mainnet.zklighter.elliot.ai/stream?readonly=true"
    # A name the venue does not list costs its own feed, and says so.
    with caplog.at_level(logging.WARNING):
        assert len(adapter.subscribe_messages(["order_book/NOPEUSDT", "order_book/ETHUSDT"])) == 1
    assert "NOPEUSDT" in caplog.text


def test_a_market_that_changed_its_id_is_taken_again_by_the_new_one() -> None:
    adapter = ready()
    adapter.subscribe_messages(["trade/BTCUSDT", "trade/ETHUSDT"])
    old = next(row for row in TABLES["instruments"] if row["symbol"] == "BTC")
    adapter.take_tables({"instruments": [{**old, "status": "inactive"}, {**old, "market_id": 900}], "tickers": []})

    # Both ids are the market's while the old subscription still runs, and the hourly re-anchor moves it.
    assert {adapter.symbols["1"], adapter.symbols["900"]} == {"BTCUSDT"}
    assert adapter.anchored_topics(["trade/BTCUSDT", "trade/ETHUSDT"]) == ["trade/BTCUSDT"]
    assert adapter.remove_messages(["trade/BTCUSDT"]) == ['{"type":"unsubscribe","channel":"trade/1"}']
    assert adapter.add_messages(["trade/BTCUSDT"]) == ['{"type":"subscribe","channel":"trade/900"}']
    assert adapter.anchored_topics(["trade/BTCUSDT", "trade/ETHUSDT"]) == []


# ------------------------------------------------------------------ the book


def book(kind: str, begin: int, nonce: int, *, asks: Any = (), bids: Any = (), market: int = 1) -> dict[str, Any]:
    levels = [[{"price": price, "size": size} for price, size in side] for side in (asks, bids)]
    return {
        "channel": f"order_book:{market}",
        "offset": 7,
        "order_book": {
            "code": 0,
            "asks": levels[0],
            "bids": levels[1],
            "offset": 7,
            "nonce": nonce,
            "begin_nonce": begin,
            "last_updated_at": NOW_MS * 1_000 + 123,
        },
        "timestamp": NOW_MS,
        "type": f"{kind}/order_book",
    }


def test_a_book_row_keeps_the_venues_text_and_both_its_clocks() -> None:
    row = rows(ready(), book("subscribed", 100, 100, asks=[("47800.50", "1.20000")], bids=[("47800.0", "0.50000")]))[0]
    assert row["kind"] == "orderbook_snapshot" and row["depth"] == 0 and row["symbol"] == "BTCUSDT"
    assert (row["asks"], row["bids"]) == ([["47800.50", "1.20000"]], [["47800.0", "0.50000"]])
    assert row["exchange_system_ts_ns"] == NOW_MS * 1_000_000
    assert row["exchange_engine_ts_ns"] == (NOW_MS * 1_000 + 123) * 1_000
    assert (row["local_receive_ts_ns"], row["local_receive_mono_ns"]) == (RECEIVED, MONO)


def test_an_update_chains_on_the_last_nonce_and_a_break_stands_until_a_snapshot() -> None:
    adapter = ready()

    def step(*args: Any, **levels: Any) -> tuple[int, int, bool] | None:
        made = rows(adapter, book(*args, **levels))
        return (made[0]["previous_update_id"], made[0]["update_id"], made[0]["sequence_gap"]) if made else None

    assert step("update", 10, 20) == (10, 20, True), "before any snapshot there is nothing to follow"
    assert step("subscribed", 100, 100) == (20, 100, False)
    assert step("update", 100, 125) == (100, 125, False)
    assert step("update", 100, 125) is None, "held already"
    assert step("update", 110, 124) is None
    assert step("update", 125, 125) == (125, 125, False), "a batch that moved nothing"
    assert step("update", 130, 150) == (130, 150, True)
    assert step("update", 150, 160) == (150, 160, True), "chained onto a broken book"
    assert step("subscribed", 170, 170) == (160, 170, False)
    assert step("update", 170, 171) == (170, 171, False)
    # The hourly re-anchor of a quiet book answers with the nonce already held.
    assert step("subscribed", 171, 171) == (171, 171, False)
    assert step("update", 171, 180) == (171, 180, False)
    with pytest.raises(ValueError):
        step("update", 190, 185)
    # Another market's chain is its own.
    assert step("subscribed", 5, 5, market=0) == (0, 5, False)
    assert step("update", 180, 181) == (180, 181, False)


@pytest.mark.parametrize("level", [("-1", "1"), ("0", "1"), ("nan", "1"), ("1", "-1"), ("1", "inf"), ("", "1"), (47800.5, "1")])
def test_a_level_that_is_no_price_and_size_refuses_its_frame(level: tuple[Any, Any]) -> None:
    adapter = ready()
    rows(adapter, book("subscribed", 100, 100))
    with pytest.raises(ValueError):
        rows(adapter, book("update", 100, 101, bids=[("1", "1"), level]))
    assert not rows(adapter, book("update", 100, 101))[0]["sequence_gap"]


def test_the_top_of_book_is_whole_in_every_push() -> None:
    adapter = ready()

    def top(kind: str, ask: Any, bid: Any) -> dict[str, Any]:
        side = {"s": "BTC", "a": ask, "b": bid, "last_updated_at": NOW_MS * 1_000}
        return rows(adapter, {"channel": "ticker:1", "nonce": 9, "ticker": side, "timestamp": NOW_MS, "type": f"{kind}/ticker"})[0]

    level = {"price": "2064.30", "size": "1.0392"}
    row = top("update", None, level)
    assert (row["kind"], row["depth"], row["update_id"]) == ("orderbook_snapshot", 1, 9)
    assert (row["asks"], row["bids"]) == ([], [["2064.30", "1.0392"]])
    assert top("subscribed", {"price": "0", "size": "0"}, level)["asks"] == [], "a side with nothing resting"


# ---------------------------------------------------------------- the prints


def print_(ident: int, *, maker_ask: Any = True, kind: str = "trade", market: int = 1, at: int = NOW_MS) -> dict[str, Any]:
    return {
        "trade_id": ident,
        "trade_id_str": str(ident),
        "type": kind,
        "market_id": market,
        "size": "0.10000",
        "price": "47801.0",
        "is_maker_ask": maker_ask,
        "timestamp": at,
        "transaction_time": at * 1_000 + 95_511,
    }


def trades(kind: str, prints: list[Any], liquidations: list[Any] | None = None) -> dict[str, Any]:
    return {"channel": "trade:1", "nonce": 5, "trades": prints, "liquidation_trades": liquidations or [], "type": f"{kind}/trade"}


def ids(made: list[dict[str, Any]]) -> list[str]:
    return [row["trade_id"] for row in made if row["kind"] == "public_trade"]


def test_a_print_is_the_takers_and_stamped_by_its_block() -> None:
    """And stands in the order it traded, where the venue lists the newest first."""

    sold, bought = rows(ready(), trades("update", [print_(9002), print_(9001, maker_ask=False)]))
    assert (bought["side"], bought["trade_id"], sold["side"], sold["trade_id"]) == ("Buy", "9002", "Sell", "9001")
    assert float(bought["price"]) == 47801.0 and float(bought["qty"]) == 0.1
    assert bought["exchange_ts_ns"] == NOW_MS * 1_000_000 and bought["exchange_system_ts_ns"] == 0


def test_a_liquidation_is_told_from_the_trades_by_the_list_it_is_in() -> None:
    forced = print_(9003, maker_ask=False, kind="liquidation")
    made = rows(ready(), trades("update", [print_(9001)], [forced, print_(9004, kind="deleverage")]))
    assert [row["kind"] for row in made] == ["public_trade", "liquidation"]
    # The order sold, so a long was closed.
    assert made[1]["position_side"] == "Buy" and float(made[1]["bankruptcy_price"]) == 47801.0
    # In both lists it is both.
    both = rows(ready(), trades("update", [forced], [forced]))
    assert [row["kind"] for row in both] == ["public_trade", "liquidation"]


def test_a_resubscribes_list_brings_only_the_prints_that_were_missed() -> None:
    adapter = ready()
    assert rows(adapter, trades("subscribed", [print_(3), print_(2), print_(1)])) == [], "from before the tape"
    assert ids(rows(adapter, trades("update", [print_(4)]))) == ["4"]
    # The link drops: 5 and 6 trade, and the next subscribe lists them.
    assert ids(rows(adapter, trades("subscribed", [print_(n) for n in (6, 5, 4, 3, 2, 1)]))) == ["5", "6"]
    assert ids(rows(adapter, trades("update", [print_(7), print_(6)]))) == ["7"]
    # What has been forgotten is older than what is remembered.
    first, last = 8, 8 + 2 * SEEN_PRINTS
    assert len(rows(adapter, trades("update", [print_(n) for n in range(last, first - 1, -1)]))) == last - first + 1
    assert rows(adapter, trades("subscribed", [print_(n) for n in range(last, 0, -1)])) == []
    assert ids(rows(adapter, trades("update", [print_(last + 1)]))) == [str(last + 1)]


@pytest.mark.parametrize(
    "broken",
    [
        {"market_id": 2},
        {"is_maker_ask": None},
        {"price": "0"},
        {"size": "nan"},
        {"timestamp": 0},
        {"trade_id": 0},
        {"trade_id": None},
    ],
)
def test_a_print_that_cannot_be_read_refuses_its_frame(broken: dict[str, Any]) -> None:
    adapter = ready()
    with pytest.raises((TypeError, ValueError)):
        rows(adapter, trades("update", [print_(2), {**print_(1), **broken}]))
    # Nothing of the refused frame is remembered as seen.
    assert ids(rows(adapter, trades("update", [print_(2), print_(1)]))) == ["1", "2"]


# ----------------------------------------------------------------- the stats


def stats(kind: str = "update", market: int = 1, **fields: Any) -> dict[str, Any]:
    body = {"symbol": "BTC", "market_id": 1, "mark_price": "47796.8", "index_price": "47818.5", **fields}
    return {"channel": f"market_stats:{market}", "market_stats": body, "timestamp": NOW_MS, "type": f"{kind}/market_stats"}


def test_stats_are_stated_under_the_tapes_names_and_units() -> None:
    row = rows(
        ready(),
        stats(
            "subscribed",
            last_trade_price="47801.0",
            best_bid_price="47800.0",
            best_ask_price="47801.0",
            open_interest="99917448.72",
            current_funding_rate="-0.0008",
            funding_rate="0.0012",
            funding_timestamp=NOW_MS - 600_000,
            daily_base_token_volume=12800.5,
            daily_quote_token_volume=613284824.58,
            daily_price_low=47000.5,
            daily_price_high=48000.5,
            daily_price_change=-1.33,
        ),
    )[0]
    assert (row["message_type"], row["exchange_system_ts_ns"]) == ("snapshot", NOW_MS * 1_000_000)
    values = {name: float(value) for name, value in row["values"].items()}
    assert values == {
        "mark_price": 47796.8,
        "index_price": 47818.5,
        "last_price": 47801.0,
        "bid_price": 47800.0,
        "ask_price": 47801.0,
        "open_interest": 99917448.72,
        "open_interest_value": 99917448.72,
        "funding_rate": pytest.approx(-0.000008),
        "next_funding_time_ms": NOW_MS + 3_000_000,
        "volume_24h": 12800.5,
        "turnover_24h": 613284824.58,
        "low_price_24h": 47000.5,
        "high_price_24h": 48000.5,
        "price_change_24h_pct": pytest.approx(-0.0133),
    }
    assert type(row["values"]["next_funding_time_ms"]) is int


def test_stats_the_venue_has_not_are_left_out() -> None:
    adapter = ready()
    values = rows(adapter, stats(last_trade_price="0", open_interest="0.000000", current_funding_rate=""))[0]["values"]
    assert "last_price" not in values and "funding_rate" not in values and "next_funding_time_ms" not in values
    assert float(values["open_interest"]) == 0
    empty = {"mark_price": "0", "index_price": "0", "open_interest": "0", "current_funding_rate": "0", "funding_timestamp": 0}
    assert rows(adapter, stats(**empty)) == []
    assert rows(adapter, stats(funding_timestamp=NOW_MS - 12 * 3_600_000 - 1)) == []
    assert rows(adapter, stats(funding_timestamp=NOW_MS - 12 * 3_600_000)) != []
    for broken in ({"mark_price": "x"}, {"open_interest": "-1"}, {"market_id": 2}):
        with pytest.raises(ValueError):
            rows(adapter, stats(**broken))


def test_a_refusal_and_an_unanswered_subscribe_show_in_the_status(caplog: pytest.LogCaptureFixture) -> None:
    adapter = ready()
    adapter.subscribe_messages(["order_book/BTCUSDT", "trade/BTCUSDT"])
    rows(adapter, book("subscribed", 1, 1))
    with caplog.at_level(logging.WARNING):
        assert rows(adapter, {"error": {"code": 30009, "message": "Too Many Websocket Messages!"}}) == []
    assert "30009" in caplog.text
    status = adapter.lane_status()["subscriptions"]
    assert (status["unanswered"], status["refusals"]) == (1, 1) and "30009" in status["last_refusal"]
    rows(adapter, trades("subscribed", []))
    assert adapter.lane_status()["subscriptions"]["unanswered"] == 0


# ------------------------------------------------------------------ the REST


class Answer(io.BytesIO):
    def __enter__(self) -> Answer:
        return self

    def __exit__(self, *_exc: Any) -> None:
        return None


def test_the_tables_are_the_perpetuals_and_their_figures(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[str] = []

    def urlopen(request: Any, timeout: float) -> Answer:
        asked.append(request.full_url)
        if "orderBookDetails" in request.full_url:
            return Answer(json.dumps({"code": 200, "order_book_details": TABLES["instruments"]}).encode())
        listed = [
            {"market_id": 1, "exchange": "bybit", "symbol": "BTC", "rate": 0.5},
            {"market_id": 1, "exchange": "lighter", "symbol": "BTC", "rate": 0.000096},
        ]
        return Answer(json.dumps({"code": 200, "funding_rates": listed}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    adapter = LighterAdapter(rest_url="http://venue")
    tables = adapter.fetch_tables()
    assert asked == ["http://venue/api/v1/orderBookDetails?filter=perp", "http://venue/api/v1/funding-rates"]
    assert tables["instruments"] == TABLES["instruments"]
    assert adapter.market_ids["BTCUSDT"] == 1 and "SNDK_DELISTEDUSDT" not in adapter.market_ids

    # An hour's rate, as the ticker pushes it: the table states eight.
    assert adapter.funding_rates(tables["tickers"]) == {"BTCUSDT": pytest.approx(0.000012)}
    assert set(adapter.turnovers(tables["tickers"])) >= {"BTCUSDT", "ETHUSDT", "SHIB1000USDT"}
    assert adapter.listed_symbols(tables["instruments"], quote="USDT") == ["BTCUSDT", "ETHUSDT", "SHIB1000USDT"]
    assert adapter.listed_symbols(tables["instruments"], quote="USDC") == []
    # RESOLV no longer trades, a delisted name names nothing, and QQQ and XAU are no crypto.
    assert adapter.excluded_listed(tables["instruments"], quote="USDT") == {"strategy_index:3": 1, "strategy_index:5": 1}
    frozen = [{**row, "is_frozen": True} for row in tables["instruments"]]
    assert adapter.listed_symbols(frozen, quote="USDT") == []


def test_settled_funding_is_signed_by_who_paid_and_written_once(monkeypatch: pytest.MonkeyPatch) -> None:
    now_ms = NOW_MS + 200_000
    settled = [
        {"timestamp": NOW_MS // 1_000 - 3_600, "value": "0.57", "rate": "0.0012", "direction": "long"},
        {"timestamp": NOW_MS // 1_000, "value": "1.91", "rate": "0.0040", "direction": "short"},
    ]
    asked: list[dict[str, list[str]]] = []

    def urlopen(request: Any, timeout: float) -> Answer:
        asked.append(urllib.parse.parse_qs(urllib.parse.urlparse(request.full_url).query))
        return Answer(json.dumps({"code": 200, "resolution": "1h", "fundings": settled}).encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(time, "time_ns", lambda: now_ms * 1_000_000)
    adapter, written = ready(), []
    lane = adapter.rest_lane({"BTCUSDT": feeds("funding"), "ETHUSDT": feeds("ticker")}, lambda row: written.append(row), threading.Event())
    assert lane is not None
    lane.clock_ns, lane.sleep = (lambda: now_ms * 1_000_000), (lambda _seconds: None)

    assert lane.pass_once()["funding"] == 1
    assert [(row["symbol"], row["funding_time_ms"], row["funding_rate"]) for row in written] == [("BTCUSDT", NOW_MS, -0.00004)]
    assert asked == [
        {
            "market_id": ["1"],
            "resolution": ["1h"],
            "start_timestamp": [str(now_ms // 1_000 - 7_200)],
            "end_timestamp": [str(now_ms // 1_000)],
            "count_back": ["2"],
        }
    ]
    settled.append({"timestamp": NOW_MS // 1_000 + 3_600, "value": "0.57", "rate": "0.0012", "direction": "long"})
    assert lane.pass_once()["funding"] == 1
    assert written[-1]["funding_rate"] == 0.000012 and written[-1]["funding_time_ms"] == NOW_MS + 3_600_000
    # A side it cannot read is no positive rate: the symbol is left for the next pass.
    settled.append({"timestamp": NOW_MS // 1_000 + 7_200, "value": "0.57", "rate": "0.0012", "direction": ""})
    assert lane.pass_once() == {"funding": 0, "failures": 1}
    assert adapter.rest_lane({"BTCUSDT": feeds("ticker")}, lambda row: None, threading.Event()) is None


@pytest.mark.parametrize("status", [405, 429])
def test_a_rate_limit_pauses_the_lane(status: int, monkeypatch: pytest.MonkeyPatch) -> None:
    headers = Message()
    headers["Retry-After"] = "7"

    def urlopen(request: Any, timeout: float) -> Answer:
        raise urllib.error.HTTPError(request.full_url, status, "Too Many Requests", headers, None)

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    adapter = ready()
    lane = adapter.rest_lane({"BTCUSDT": feeds("funding"), "ETHUSDT": feeds("funding")}, lambda row: None, threading.Event())
    assert lane is not None
    slept: list[float] = []
    lane.sleep = slept.append
    assert lane.pass_once() == {"funding": 0, "failures": 2}
    assert max(slept) == pytest.approx(7.0, abs=0.5) and adapter.rest_budget.rate_limited == 2


@pytest.mark.parametrize("path", sorted(EXAMPLES.glob("lighter-*.toml")), ids=lambda path: path.stem)
def test_the_examples_can_be_recorded(path: Path) -> None:
    config = load_config(path)
    assert config.venue.name == "lighter"
    validate_config(LighterAdapter(), config)


# ------------------------------------------------------- the recorder, whole


class Venue:
    """A Lighter of two markets: one book each, moved every few milliseconds,
    its updates skipped now and then on the way out. Its first REST answer is
    an error, as a recorder started during an outage meets."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.messages: list[dict[str, Any]] = []
        self.links: dict[ServerConnection, set[str]] = {}
        self.nonce = 1_000
        self.books = {str(market): {"asks": {"100.10": "1"}, "bids": {"100.00": "1"}} for market in (0, 1)}
        self.last = {market: self.nonce for market in self.books}
        self.dropped = 0
        self.refused_tables = 0
        self.trade_id = 50
        self.traded: list[str] = []

    def say(self, link: ServerConnection, message: dict[str, Any]) -> None:
        link.send(json.dumps(message))

    def frame(self, kind: str, market: str, begin: int, changes: dict[str, dict[str, str]]) -> dict[str, Any]:
        now = time.time_ns()
        sides = {side: [{"price": p, "size": s} for p, s in levels.items()] for side, levels in changes.items()}
        body = {"code": 0, **sides, "offset": 1, "nonce": self.last[market], "begin_nonce": begin, "last_updated_at": now // 1_000}
        return {"channel": f"order_book:{market}", "order_book": body, "timestamp": now // 1_000_000, "type": f"{kind}/order_book"}

    def handle(self, link: ServerConnection) -> None:
        self.say(link, {"session_id": "s", "type": "connected"})
        with self.lock:
            self.links[link] = set()
        try:
            for raw in link:
                message = json.loads(raw)
                name, _, market = message["channel"].partition("/")
                channel = f"{name}:{market}"
                with self.lock:
                    self.messages.append(message)
                    if message["type"] == "unsubscribe":
                        self.links[link].discard(channel)
                        self.say(link, {"type": "unsubscribed", "channel": channel})
                        continue
                    self.links[link].add(channel)
                    if name == "order_book":
                        self.say(link, self.frame("subscribed", market, self.last[market], self.books[market]))
                    elif name == "trade":
                        self.say(link, {"channel": channel, "trades": [self.print(49, int(market))], "nonce": 1, "type": "subscribed/trade"})
        except ConnectionClosed:
            pass
        finally:
            with self.lock:
                self.links.pop(link, None)

    def print(self, ident: int, market: int = 1) -> dict[str, Any]:
        return print_(ident, market=market, at=time.time_ns() // 1_000_000)

    def run(self) -> None:
        turn = 0
        while not self.stop.wait(0.004):
            turn += 1
            market = str(turn % 2)
            with self.lock:
                begin, self.nonce = self.last[market], self.nonce + 3
                self.last[market] = self.nonce
                price = f"{100 + turn % 5 / 10 + 0.2:.2f}"
                changes = {"asks": {price: str(turn % 4)}, "bids": {"100.00": f"{turn}.50"}}
                for side, levels in changes.items():
                    for level, size in levels.items():
                        self.books[market][side][level] = size
                        if size == "0":
                            del self.books[market][side][level]
                message = self.frame("update", market, begin, changes)
                if turn % 151 == 0:  # odd, so each market loses its turn
                    self.dropped += 1
                    continue
                self.trade_id += 1
                for link, channels in list(self.links.items()):
                    try:
                        if message["channel"] in channels:
                            self.say(link, message)
                        if "trade:1" in channels and turn % 10 == 0:
                            self.traded.append(str(self.trade_id))
                            self.say(link, {"channel": "trade:1", "trades": [self.print(self.trade_id)], "liquidation_trades": [], "nonce": 1, "type": "update/trade"})
                    except ConnectionClosed:
                        pass

    def rest(self) -> type[http.server.BaseHTTPRequestHandler]:
        venue = self

        class Tables(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                payload: dict[str, Any] = {"code": 200, "order_book_details": TABLES["instruments"], "funding_rates": []}
                if venue.refused_tables == 0:
                    venue.refused_tables, payload = 1, {"code": 500, "message": "internal"}
                body = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args: Any) -> None:
                return None

        return Tables


def test_the_recorder_records_lighter_through_a_rest_outage_and_missed_updates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(shards, "RECONNECT_BACKOFF_MIN_SECONDS", 0.1)
    monkeypatch.setattr(shards, "RECONNECT_BACKOFF_MAX_SECONDS", 0.3)
    # This venue loses an update every 0.6 s, more often than the real one's limit lets a book be re-taken.
    monkeypatch.setattr(LighterAdapter, "messages_per_minute", 60_000)
    venue = Venue()
    rest = http.server.ThreadingHTTPServer(("127.0.0.1", 0), venue.rest())
    root = tmp_path / "lighter-perp"
    with serve(venue.handle, "127.0.0.1", 0) as server:
        for target in (rest.serve_forever, server.serve_forever, venue.run):
            threading.Thread(target=target, daemon=True).start()
        port = server.socket.getsockname()[1]
        config = CaptureConfig(
            venue=VenueSettings("lighter", "perp", ws_url=f"ws://127.0.0.1:{port}/stream", rest_url=f"http://127.0.0.1:{rest.server_port}"),
            storage=StorageSettings(root=root, segment_max_mb=1.0, status_interval_seconds=0.3, min_free_disk_gb=0.01),
            tiers=(Tier("majors", feeds("book:full", "trades"), Universe("symbols", symbols=("BTCUSDT", "ETHUSDT"))),),
        )
        recorder = Recorder(config)
        monkeypatch.setattr(recorder, "_install_signals", lambda: None)

        def stop_once_recorded() -> None:
            deadline = time.monotonic() + 25.0
            while time.monotonic() < deadline:
                resyncs = sum(shard.resyncs for shard in recorder._all_shards())
                if resyncs >= 2 and recorder.written_rows >= 500 and not recorder.resync_outstanding:
                    break
                time.sleep(0.05)
            recorder.stop.set()

        threading.Thread(target=stop_once_recorded, daemon=True).start()
        recorder.run()
        venue.stop.set()
        server.shutdown()
    rest.shutdown()

    status = json.loads((root / "status.json").read_text(encoding="utf-8"))
    assert venue.refused_tables == 1 and status["snapshot_failures"] == 1
    assert status["malformed_frames"] == 0 and status["dropped_frames"] == 0
    assert status["lanes_status"]["subscriptions"]["refusals"] == 0
    assert {message["channel"] for message in venue.messages} == {"order_book/0", "order_book/1", "trade/0", "trade/1"}

    recovered = pack.recover_idle_root(pack.Tape("lighter-perp", root, "box:x"), timeout=60.0, dry_run=False)
    assert recovered["failed"] == 0
    source = HostRoot(root)
    assert source.venue == "lighter"
    hours = source.hours()
    made = list(iter_rows(source, hours, typed=False))
    gaps = [row for row in made if row.get("sequence_gap")]
    assert gaps and venue.dropped >= 2

    # Each book, from its rows alone, is right wherever its chain holds, and a re-subscribe mended every break.
    for symbol, market in (("BTCUSDT", "1"), ("ETHUSDT", "0")):
        book_, valid = Book(), 0
        for row in made:
            if row["symbol"] == symbol and row["kind"].startswith("orderbook"):
                valid += book_.apply(parse_row(row))  # type: ignore[arg-type]
        assert valid > 100 and book_.valid, symbol
    prints = [row["trade_id"] for row in made if row["kind"] == "public_trade"]
    assert prints and "49" not in prints, "a print from before the tape"
    assert set(prints) <= set(venue.traded) and len(set(prints)) == len(prints)
    first = venue.traded.index(prints[0])
    assert prints == venue.traded[first : first + len(prints)], "none missed"

    # The ledger reads the topics without a market table, and answers for the time no socket was open.
    ledger = build_ledger(source, hours, symbols=["BTCUSDT"], feeds=["book:0", "trades"], read_rows=True)
    assert ledger.cells and all("shard_disconnected" in cell.reason_codes for cell in ledger.cells)
    assert any("book_gap" in cell.reason_codes for cell in ledger.cells if cell.feed == "book:0"), ledger.cells
