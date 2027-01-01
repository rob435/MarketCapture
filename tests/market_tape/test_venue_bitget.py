"""The Bitget adapter beyond the contract every venue is held to (`test_venue_contract.py`): the three
product types, how its chain breaks and mends, what of a ticker is kept, its liquidations, its tables."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from market_tape.book import Book
from market_tape.config import ConfigError, load_config, parse_feed
from market_tape.recorder.links import Links
from market_tape.schema import parse_row
from market_tape.venues import adapter_for, bitget, validate_config
from market_tape.venues.bitget import BitgetAdapter

EXAMPLES = Path(bitget.__file__).parents[1] / "examples"
FEEDS = [parse_feed(text) for text in ("book:1000", "book:50", "book:5", "book:1", "trades", "ticker", "liquidations")]
T0 = 1_798_286_400_000
MS = 1_000_000


def take(adapter: BitgetAdapter, message: Any) -> list[dict[str, Any]]:
    return adapter.normalize(message if isinstance(message, str) else json.dumps(message), T0 * MS, 1)


def push(topic: str, action: str, *data: dict[str, Any], symbol: str = "BTCUSDT", ts: int = T0) -> dict[str, Any]:
    return {"arg": {"instType": "usdt-futures", "topic": topic, "symbol": symbol}, "action": action, "data": list(data), "ts": ts}


def book(action: str, seq: Any, pseq: Any, topic: str = "books", bids: Any = (("100.1", "3"),), asks: Any = ()) -> dict[str, Any]:
    return push(topic, action, {"b": list(bids), "a": list(asks), "seq": seq, "pseq": pseq, "ts": str(T0 - 3)})


# -------------------------------------------------------------- topics


def test_a_symbols_spelling_says_its_product_type() -> None:
    adapter = BitgetAdapter()
    assert adapter.topics("BTCUSDT", FEEDS) == [
        "books:BTCUSDT", "books50:BTCUSDT", "books5:BTCUSDT", "books1:BTCUSDT", "publicTrade:BTCUSDT", "ticker:BTCUSDT",
        "liquidation:usdt-futures",
    ]
    assert adapter.anchored_topics(adapter.topics("BTCUSDT", FEEDS)) == ["books:BTCUSDT", "books50:BTCUSDT"]
    topics = [topic for symbol in ("BTCPERP", "BTCUSD_CM", "ETHCMH27") for topic in adapter.topics(symbol, FEEDS[-2:])]
    (message,) = adapter.subscribe_messages(topics)
    assert json.loads(message) == {
        "op": "subscribe",
        "args": [
            {"instType": "usdc-futures", "topic": "ticker", "symbol": "BTCPERP"},
            {"instType": "usdc-futures", "topic": "liquidation"},
            {"instType": "coin-futures", "topic": "ticker", "symbol": "BTCUSD_CM"},
            {"instType": "coin-futures", "topic": "liquidation"},
            {"instType": "coin-futures", "topic": "ticker", "symbol": "ETHCMH27"},
            {"instType": "coin-futures", "topic": "liquidation"},
        ],
    }
    assert adapter.ping_message() == "ping"


def test_a_request_stays_inside_the_venues_4096_bytes() -> None:
    adapter = BitgetAdapter()
    topics = [f"publicTrade:1000000NAME{index}USDT" for index in range(100)]
    messages = adapter.subscribe_messages(topics)
    assert len(messages) == 3 and max(len(text) for text in messages) < 4096
    assert sum(len(json.loads(text)["args"]) for text in messages) == 100


@pytest.mark.parametrize("text", ["book:15", "book:full", "kline:1m", "open_interest:60s", "funding"])
def test_what_the_recorder_cannot_have_is_refused(text: str) -> None:
    with pytest.raises(ConfigError):
        BitgetAdapter().validate_feeds([parse_feed(text)])


@pytest.mark.parametrize("name", ["bitget-quickstart", "bitget-full-universe"])
def test_the_examples_can_be_recorded(name: str) -> None:
    config = load_config(EXAMPLES / f"{name}.toml")
    validate_config(adapter_for("bitget", market=config.venue.market), config)


# ---------------------------------------------------------------- book


def test_a_missed_change_is_a_gap_until_the_next_snapshot() -> None:
    adapter, rebuilt = BitgetAdapter(), Book()
    base = 1_304_314_508_780_744_705  # past what a float holds
    messages = [
        book("snapshot", base, 0, asks=[["100.2", "5"]]),
        book("update", base + 1, base, bids=[["100.1", "0"], ["100.0", "7"]]),
        book("update", base + 4, base + 3),
        book("update", base + 5, base + 4),
        book("snapshot", str(base + 9), "0"),  # the docs' table calls both text
        book("update", str(base + 10), str(base + 9)),
    ]
    rows = [row for message in messages for row in take(adapter, message)]
    assert [row["sequence_gap"] for row in rows] == [False, False, True, True, False, False]
    assert (rows[1]["update_id"], rows[1]["previous_update_id"]) == (base + 1, base)
    assert [rebuilt.apply(parse_row(row)) for row in rows] == [True, True, False, False, True, True]  # type: ignore[arg-type]


def test_a_restart_of_the_numbers_proves_nothing_and_is_a_gap() -> None:
    adapter = BitgetAdapter()
    take(adapter, book("snapshot", 10, 0))
    assert take(adapter, book("update", 3, 0))[0]["sequence_gap"]
    assert take(adapter, book("update", 4, 3))[0]["sequence_gap"], "still no snapshot under it"
    assert not take(adapter, book("snapshot", 5, 0))[0]["sequence_gap"]


def test_the_two_chained_books_of_a_symbol_are_apart() -> None:
    adapter = BitgetAdapter()
    take(adapter, book("snapshot", 10, 0))
    take(adapter, book("snapshot", 11, 0, topic="books50"))
    deep, shallow = take(adapter, book("update", 12, 10))[0], take(adapter, book("update", 13, 11, topic="books50"))[0]
    assert (deep["depth"], deep["sequence_gap"], shallow["depth"], shallow["sequence_gap"]) == (1000, False, 50, False)


def test_a_book_is_stamped_with_its_own_time_not_the_pushs() -> None:
    (row,) = take(BitgetAdapter(), book("snapshot", 10, 0, topic="books1", asks=[["100.2", "5"]]))
    assert (row["depth"], row["exchange_system_ts_ns"]) == (1, (T0 - 3) * MS)
    assert (row["bids"], row["asks"]) == ([["100.1", "3"]], [["100.2", "5"]])


@pytest.mark.parametrize("broken", [
    book("update", None, 10), book("update", 12, None), book("update", 12, 10, bids=[["100.1"]]), book("resend", 12, 10),
    book("update", 12, 10, topic="books5"), book("update", 12, 10, topic="books500"),
])
def test_a_book_that_cannot_be_read_is_refused_and_the_chain_stands(broken: dict[str, Any]) -> None:
    adapter = BitgetAdapter()
    take(adapter, book("snapshot", 10, 0))
    with pytest.raises((IndexError, TypeError, ValueError)):
        take(adapter, broken)
    assert not take(adapter, book("update", 12, 10))[0]["sequence_gap"]


# ------------------------------------------------- trades, ticker, liquidations


def test_a_print_keeps_both_of_the_venues_times() -> None:
    trade = {"p": "49034.9", "S": "sell", "T": str(T0 - 20), "v": "0.0019", "i": "1520623296250134530", "L": "1", "isRPI": "no"}
    (row,) = take(BitgetAdapter(), push("publicTrade", "update", trade))
    assert (row["side"], row["price"], row["qty"], row["trade_id"]) == ("Sell", "49034.9", "0.0019", "1520623296250134530")
    assert (row["exchange_ts_ns"], row["exchange_system_ts_ns"]) == ((T0 - 20) * MS, T0 * MS)
    assert take(BitgetAdapter(), push("publicTrade", "snapshot", trade)) == [], "the past a subscribe once brought"


def test_a_ticker_keeps_its_figures_and_funding_only_with_its_time() -> None:
    full = {"lastPrice": "49038.5", "markPrice": "49040.1", "indexPrice": "49064.7363043478260893", "openInterest": "40150.26220000035",
            "fundingRate": "-0.000014", "nextFundingTime": "1798300800000", "bid1Price": "49038.5", "ask1Price": "49038.6",
            "bid1Size": "2.077", "ask1Size": "2.7645", "turnover24h": "2722815496.20664", "volume24h": "54743.4882",
            "price24hPcnt": "-0.01032", "openPrice24h": "49549.9", "highPrice24h": "50666.5", "lowPrice24h": "48706", "deliveryTime": ""}
    (row,) = take(BitgetAdapter(), push("ticker", "snapshot", full))
    assert row["message_type"] == "snapshot" and row["exchange_system_ts_ns"] == T0 * MS
    assert row["values"] == {
        "last_price": "49038.5", "mark_price": "49040.1", "index_price": "49064.7363043478260893", "open_interest": "40150.26220000035",
        "funding_rate": "-0.000014", "next_funding_time_ms": 1_798_300_800_000, "bid_price": "49038.5", "ask_price": "49038.6",
        "bid_size": "2.077", "ask_size": "2.7645", "turnover_24h": "2722815496.20664", "volume_24h": "54743.4882",
        "price_change_24h_pct": "-0.01032", "prev_price_24h": "49549.9", "high_price_24h": "50666.5", "low_price_24h": "48706",
    }
    for absent in ("0", ""):
        delivery = {"lastPrice": "1572.11", "markPrice": "0", "fundingRate": "0.0001", "nextFundingTime": absent}
        (row,) = take(BitgetAdapter(), push("ticker", "update", delivery, symbol="ETHCMH27"))
        assert (row["message_type"], row["values"]) == ("delta", {"last_price": "1572.11"})


def test_a_liquidations_side_is_the_positions() -> None:
    message = {
        "arg": {"instType": "usdt-futures", "topic": "liquidation"}, "action": "update", "ts": T0,
        "data": [
            {"symbol": "BTCUSDT", "side": "buy", "price": "89000", "amount": "37.722858", "ts": str(T0 - 900)},
            {"symbol": "ETHUSDT", "side": "sell", "price": "1561.2", "amount": "5", "ts": str(T0 - 100)},
        ],
    }
    rows = take(BitgetAdapter(), message)
    assert [(row["symbol"], row["position_side"], row["qty"], row["bankruptcy_price"]) for row in rows] == [
        ("BTCUSDT", "Buy", "37.722858", "89000"), ("ETHUSDT", "Sell", "5", "1561.2"),
    ]
    assert rows[0]["exchange_ts_ns"] == (T0 - 900) * MS
    assert take(BitgetAdapter(), message | {"action": "snapshot"}) == []


# -------------------------------------------------------------- tables


def contract(symbol: str, **fields: Any) -> dict[str, Any]:
    base = {"symbol": symbol, "baseCoin": "BTC", "quoteCoin": "USDT", "symbolType": "crypto", "instrumentType": "crypto", "type": "perpetual",
            "status": "online", "priceMultiplier": "0.1", "quantityMultiplier": "0.0001", "minOrderQty": "0.0001", "minOrderAmount": "5",
            "makerFeeRate": "0.0002", "takerFeeRate": "0.0006", "launchTime": "0", "deliveryTime": ""}
    return base | fields


def test_the_domain_is_what_the_contract_is_on_not_what_the_venue_files_it_under() -> None:
    adapter = BitgetAdapter()
    table = [
        contract("BTCUSDT"), contract("BTCPERP", quoteCoin="USDC"), contract("BTCUSD_CM", quoteCoin="USD"),
        contract("GONEUSDT", status="offline"), contract("ETHCMH27", quoteCoin="USD", type="delivery"),
        contract("RIOUSDT", instrumentType="stock"), contract("XAUUSDT", instrumentType="metal", symbolType="metal"),
    ]
    assert adapter.listed_symbols(table, quote="USDT") == ["BTCUSDT"]
    assert adapter.listed_symbols(table, quote=None) == ["BTCPERP", "BTCUSDT", "BTCUSD_CM"]
    assert adapter.excluded_listed(table, quote="USDT") == {"metal": 1, "stock": 1}


def test_the_tables_hold_the_three_product_types(monkeypatch: pytest.MonkeyPatch) -> None:
    def fetch(url: str) -> Any:
        category = url.rpartition("=")[2]
        return {"code": "00000", "data": [{"symbol": f"{category}-{url.split('?')[0].rpartition('/')[2]}", "turnover24h": "5", "fundingRate": ""}]}

    monkeypatch.setattr(bitget, "fetch_json", fetch)
    adapter = BitgetAdapter()
    tables = adapter.fetch_tables()
    assert [row["symbol"] for row in tables["instruments"]] == [f"{kind}-FUTURES-instruments" for kind in ("USDT", "USDC", "COIN")]
    assert adapter.turnovers(tables["tickers"]) == {f"{kind}-FUTURES-TICKERS": 5.0 for kind in ("USDT", "USDC", "COIN")}
    assert adapter.funding_rates(tables["tickers"]) == {}
    monkeypatch.setattr(bitget, "fetch_json", lambda url: {"code": "40034", "msg": "no", "data": None})
    with pytest.raises(RuntimeError, match="40034"):
        adapter.fetch_tables()


def test_the_instrument_table_as_tardis_states_it() -> None:
    made = bitget.tardis_instruments([
        contract("BTCUSDT"),
        contract("ETHCMH27", baseCoin="ETH", quoteCoin="USD", type="delivery", quantityMultiplier="1", launchTime="1790323167585", deliveryTime="1806048000000"),
    ])
    assert made["BTCUSDT"] == {
        "id": "BTCUSDT", "exchange": "bitget-futures", "baseCurrency": "BTC", "quoteCurrency": "USDT", "type": "perpetual",
        "contractType": "linear_perpetual", "active": True, "priceIncrement": 0.1, "amountIncrement": 0.0001, "minTradeAmount": 0.0001,
        "makerFee": 0.0002, "takerFee": 0.0006, "inverse": False, "contractMultiplier": 1.0, "settlementCurrency": "USDT",
        "minNotional": 5.0, "underlyingType": "native",
    }
    dated = made["ETHCMH27"]
    assert (dated["type"], dated["contractType"], dated["settlementCurrency"]) == ("future", "inverse_future", "ETH")
    assert (dated["listing"], dated["expiry"]) == ("2026-09-25T07:59:27.585Z", "2027-03-26T08:00:00.000Z")


# --------------------------------------------------------------- two links


def test_one_ticker_stamped_by_each_connection_is_one_row() -> None:
    """Live on 2027-01-01: the venue pushes the same ticker down both links, and
    each connection puts a stamp of its own on it, a millisecond or three apart."""

    links = Links((BitgetAdapter(), BitgetAdapter()), hourly=True)
    links.legs = {1: 0, 2: 1}
    ticker = {
        "highPrice24h": "0.295", "lowPrice24h": "0.2473", "openPrice24h": "0.2664", "lastPrice": "0.2495",
        "turnover24h": "2513417.8819", "volume24h": "9483459", "bid1Price": "0.2497", "ask1Price": "0.2498",
        "bid1Size": "4763", "ask1Size": "1039", "price24hPcnt": "-0.06344", "indexPrice": "0.249488",
        "markPrice": "0.2495", "fundingRate": "0.000013", "openInterest": "6255392", "deliveryTime": "",
        "deliveryStartTime": "", "deliveryStatus": "", "nextFundingTime": "1798786800000",
    }
    tape = []
    sent = 1_798_784_787_405
    for at, (link, stamp, last) in enumerate(
        [(1, 0, "0.2495"), (2, 2, "0.2495"), (2, 300, "0.2496"), (1, 299, "0.2496"), (1, 600, "0.2495"), (2, 600, "0.2495")]
    ):
        frame = json.dumps(
            {"action": "snapshot", "arg": {"instType": "usdt-futures", "topic": "ticker", "symbol": "ICNTUSDT"},
             "data": [{**ticker, "lastPrice": last}], "ts": sent + stamp}
        ).encode()
        now = (sent + 70) * 1_000_000 + at * 100_000_000
        tape += links.take(link, frame, now, now)[1]
    assert [(row["values"]["last_price"], row["exchange_system_ts_ns"] // 1_000_000 - sent) for row in tape] == [
        ("0.2495", 0), ("0.2496", 300), ("0.2495", 600),
    ]
    assert [leg["only"] for leg in links.merger.status()] == [0, 0]
