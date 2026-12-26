"""The OKX adapter beyond the contract every venue is held to (`test_venue_contract.py`): its two
endpoints, how its chain breaks and mends, the replayed liquidations, its five-channel ticker, its tables."""

from __future__ import annotations

import http.server
import json
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Any

import pytest
from websockets.exceptions import ConnectionClosed
from websockets.sync.server import ServerConnection, serve

from market_tape import pack
from market_tape.book import Book
from market_tape.config import CaptureConfig, ConfigError, Feed, StorageSettings, Tier, Universe, VenueSettings, load_config, parse_feed
from market_tape.load import HostRoot, iter_rows
from market_tape.record import Recorder
from market_tape.schema import parse_row
from market_tape.venues import adapter_for, common, okx, validate_config
from market_tape.venues.okx import OkxAdapter

EXAMPLES = Path(okx.__file__).parents[1] / "examples"
BTC = "BTC-USDT-SWAP"
FEEDS = [parse_feed(text) for text in ("book:400", "book:1", "book:5", "trades", "ticker", "liquidations")]
T0 = 1_798_286_400_000
MS = 1_000_000


def take(adapter: OkxAdapter, message: Any, at_ms: int = T0) -> list[dict[str, Any]]:
    return adapter.normalize(message if isinstance(message, str) else json.dumps(message), at_ms * MS, 1)


def book(action: str, seq: int, previous: int, bids: Any = (("100.1", "3", "0", "1"),), asks: Any = (), ts: int = T0) -> dict[str, Any]:
    data = {"bids": list(bids), "asks": list(asks), "ts": str(ts), "checksum": 0, "prevSeqId": previous, "seqId": seq}
    return {"arg": {"channel": "books", "instId": BTC}, "action": action, "data": [data]}


def push(channel: str, symbol: str = BTC, **fields: Any) -> dict[str, Any]:
    return {"arg": {"channel": channel, "instId": symbol}, "data": [{"instId": symbol, "ts": str(T0), **fields}]}


# -------------------------------------------------------------- topics


def test_a_symbols_feeds_name_the_venues_channels() -> None:
    adapter = OkxAdapter()
    topics = adapter.topics(BTC, FEEDS)
    assert topics == [
        "books:BTC-USDT-SWAP", "bbo-tbt:BTC-USDT-SWAP", "books5:BTC-USDT-SWAP", "trades-all:BTC-USDT-SWAP",
        "tickers:BTC-USDT-SWAP", "mark-price:BTC-USDT-SWAP", "open-interest:BTC-USDT-SWAP", "funding-rate:BTC-USDT-SWAP",
        "index-tickers:BTC-USDT", "liquidation-orders:SWAP",
    ]
    # Only the changes-after-a-snapshot book needs a subscribe to mean anything.
    assert adapter.anchored_topics(topics) == ["books:BTC-USDT-SWAP"]
    assert adapter.topics("BTC-USD_UM-SWAP", [Feed("ticker")])[-1] == "index-tickers:BTC-USD"
    assert adapter.ping_message() == "ping"


def test_each_endpoint_gets_its_own_channels() -> None:
    adapter = OkxAdapter()
    assert adapter.connection_url(["trades-all:X"]) == "wss://ws.okx.com/ws/v5/business"
    assert adapter.connection_url(["books:X", "liquidation-orders:SWAP"]) == "wss://ws.okx.com/ws/v5/public"
    with pytest.raises(ValueError, match="one endpoint"):
        adapter.connection_url(["books:X", "trades-all:X"])


def test_requests_carry_a_hundred_channels_and_the_liquidations_by_type() -> None:
    adapter = OkxAdapter()
    topics = [f"books:C{index}-USDT-SWAP" for index in range(130)] + ["liquidation-orders:SWAP"]
    first, second = (json.loads(text) for text in adapter.subscribe_messages(topics))
    assert first["op"] == "subscribe" and (len(first["args"]), len(second["args"])) == (100, 31)
    assert first["args"][0] == {"channel": "books", "instId": "C0-USDT-SWAP"}
    assert second["args"][-1] == {"channel": "liquidation-orders", "instType": "SWAP"}
    assert json.loads(adapter.remove_messages(topics[:1])[0]) == {"op": "unsubscribe", "args": first["args"][:1]}


@pytest.mark.parametrize("text", ["book:50", "book:full", "kline:1m", "open_interest:60s", "funding", "account_ratio"])
def test_what_the_recorder_cannot_have_is_refused(text: str) -> None:
    with pytest.raises(ConfigError):
        OkxAdapter().validate_feeds([parse_feed(text)])


@pytest.mark.parametrize("name", ["okx-liquidations", "okx-full-universe"])
def test_the_examples_can_be_recorded(name: str) -> None:
    config = load_config(EXAMPLES / f"{name}.toml")
    validate_config(adapter_for("okx", market=config.venue.market), config)


# ---------------------------------------------------------------- book


def test_a_missed_change_is_a_gap_until_the_next_snapshot() -> None:
    adapter, rebuilt = OkxAdapter(), Book()
    messages = [
        book("snapshot", 10, -1, asks=[["100.2", "5", "0", "1"]]),
        book("update", 15, 10, bids=[["100.1", "0", "0", "0"], ["100.0", "7", "0", "2"]]),
        book("update", 21, 18),  # 15 to 18 never came
        book("update", 22, 21),  # follows, but nothing says onto what
        book("snapshot", 30, -1),
        book("update", 31, 30),
    ]
    rows = [row for message in messages for row in take(adapter, message)]
    assert [row["sequence_gap"] for row in rows] == [False, False, True, True, False, False]
    assert [row["kind"] for row in rows].count("orderbook_snapshot") == 2
    assert rows[0]["bids"] == [["100.1", "3"]] and rows[1]["bids"][0] == ["100.1", "0"]
    assert (rows[2]["update_id"], rows[2]["previous_update_id"]) == (21, 18)
    assert [rebuilt.apply(parse_row(row)) for row in rows] == [True, True, False, False, True, True]  # type: ignore[arg-type]


def test_a_change_before_any_snapshot_is_a_gap() -> None:
    assert take(OkxAdapter(), book("update", 15, 10))[0]["sequence_gap"]


def test_a_restart_of_the_numbers_keeps_the_chain() -> None:
    # The venue's docs, "Sequence ID": 10, 15, a keepalive, a restart at 3, 5.
    adapter, rebuilt = OkxAdapter(), Book()
    messages = [
        book("snapshot", 10, -1),
        book("update", 15, 10),
        book("update", 15, 15, bids=()),
        book("update", 3, 15),
        book("update", 5, 3),
    ]
    made = [take(adapter, message) for message in messages]
    assert [len(rows) for rows in made] == [1, 1, 0, 1, 1]
    rows = [row for rows in made for row in rows]
    assert not any(row["sequence_gap"] for row in rows)
    assert all(rebuilt.apply(parse_row(row)) for row in rows)  # type: ignore[arg-type]


def test_a_keepalive_that_names_another_number_is_a_gap() -> None:
    adapter = OkxAdapter()
    take(adapter, book("snapshot", 10, -1))
    assert take(adapter, book("update", 12, 12, bids=()))[0]["sequence_gap"]


def test_an_empty_change_with_a_new_number_stays_in_the_chain() -> None:
    adapter = OkxAdapter()
    take(adapter, book("snapshot", 10, -1))
    rows = take(adapter, book("update", 12, 10, bids=())) + take(adapter, book("update", 13, 12))
    assert [(row["previous_update_id"], row["update_id"], row["sequence_gap"]) for row in rows] == [(10, 12, False), (12, 13, False)]


@pytest.mark.parametrize("field, value", [("ts", "0"), ("seqId", None), ("prevSeqId", "x"), ("bids", None)])
def test_a_book_that_cannot_be_read_is_refused_and_the_chain_stands(field: str, value: Any) -> None:
    adapter = OkxAdapter()
    take(adapter, book("snapshot", 10, -1))
    broken = book("update", 12, 10)
    broken["data"][0][field] = value
    with pytest.raises((TypeError, ValueError)):
        take(adapter, broken)
    assert not take(adapter, book("update", 12, 10))[0]["sequence_gap"]


def test_the_whole_books_are_snapshots_at_their_depth() -> None:
    adapter = OkxAdapter()
    for channel, depth in (("bbo-tbt", 1), ("books5", 5)):
        message = book("", 40, 0, asks=[["100.2", "5", "0", "1"]])
        message["arg"]["channel"] = channel
        del message["action"], message["data"][0]["prevSeqId"]
        (row,) = take(adapter, message)
        assert (row["kind"], row["depth"], row["update_id"], row["sequence_gap"]) == ("orderbook_snapshot", depth, 40, False)
    assert take(adapter, book("update", 41, 40))[0]["sequence_gap"], "a whole book is no base for the 400-level one"


def test_a_channel_nobody_asked_for_is_refused() -> None:
    with pytest.raises(ValueError, match="price-limit"):
        take(OkxAdapter(), push("price-limit"))


# -------------------------------------------------------------- ticker


def test_the_index_rides_the_swaps_next_row() -> None:
    adapter = OkxAdapter()
    assert take(adapter, push("index-tickers", "BTC-USDT", idxPx="49067.4")) == []
    assert take(adapter, push("index-tickers", "ETH-USDT", idxPx="1561.2")) == []
    (row,) = take(adapter, push("mark-price", markPx="49041.5"))
    assert row["values"] == {"mark_price": "49041.5", "index_price": "49067.4"}
    assert take(adapter, push("index-tickers", "BTC-USDT", idxPx="")) == [], "a blank price is none"
    (row,) = take(adapter, push("open-interest", oi="3475037.44000001784", oiCcy="34750.37"))
    assert row["values"] == {"open_interest": "3475037.44000001784", "index_price": "49067.4"}


def test_a_ticker_row_keeps_the_newest_stamp_of_its_channels() -> None:
    adapter = OkxAdapter()
    stamps = [
        take(adapter, push(channel, **fields))[0]["exchange_system_ts_ns"] // MS - T0
        for channel, fields in (
            ("tickers", {"last": "", "ts": str(T0 + 9)}),  # states no last price: dates nothing after it
            ("mark-price", {"markPx": "1", "ts": str(T0 + 5)}),
            ("open-interest", {"oi": "7", "ts": str(T0 + 2)}),
            ("funding-rate", {"fundingRate": "0.0001", "fundingTime": "1798300800000", "nextFundingRate": "", "ts": str(T0 + 6)}),
            ("tickers", {"last": "0", "ts": str(T0 + 30)}),
            ("mark-price", {"markPx": "1", "ts": str(T0 + 7)}),
        )
    ]
    assert stamps == [9, 5, 5, 6, 6, 7]


def test_the_day_and_the_top_are_kept_and_the_missing_left_out() -> None:
    fields = {"last": "49041.6", "askPx": "49041.7", "askSz": "212.07", "bidPx": "", "bidSz": "", "open24h": "49560.2",
              "high24h": "50686", "low24h": "48702.3", "volCcy24h": "153479.3905", "vol24h": "15347939.05"}
    (row,) = take(OkxAdapter(), push("tickers", **fields))
    assert row["values"] == {
        "last_price": "49041.6", "ask_price": "49041.7", "ask_size": "212.07", "volume_24h": "15347939.05",
        "prev_price_24h": "49560.2", "high_price_24h": "50686", "low_price_24h": "48702.3",
    }
    with pytest.raises(ValueError):
        take(OkxAdapter(), push("tickers", last="n/a"))


# -------------------------------------------------------- liquidations

ACK = {"event": "subscribe", "arg": {"channel": "liquidation-orders", "instType": "SWAP"}, "connId": "a4d3ae55"}


def orders(*told: tuple[str, str, int]) -> dict[str, Any]:
    data = [
        {"instId": symbol, "details": [{"bkLoss": "0", "bkPx": "49092.9", "ccy": "", "posSide": "net", "side": side, "sz": "3", "ts": str(ts)}]}
        for symbol, side, ts in told
    ]
    return {"arg": {"channel": "liquidation-orders", "instType": "SWAP"}, "data": data}


def test_a_liquidation_states_the_position_that_was_closed() -> None:
    rows = take(OkxAdapter(), orders((BTC, "sell", T0 - 5), ("ETH-USDT-SWAP", "buy", T0 - 4)))
    assert [(row["symbol"], row["position_side"], row["exchange_ts_ns"] // MS - T0) for row in rows] == [
        (BTC, "Buy", -5), ("ETH-USDT-SWAP", "Sell", -4),
    ]
    assert (rows[0]["qty"], rows[0]["bankruptcy_price"]) == ("3", "49092.9")
    with pytest.raises(KeyError):
        take(OkxAdapter(), orders((BTC, "net", T0)))


def test_the_first_message_after_a_subscribe_repeats_the_past() -> None:
    adapter = OkxAdapter()
    assert take(adapter, ACK) == []
    assert take(adapter, orders((BTC, "sell", T0 - 60_000), (BTC, "sell", T0 - 9))) == []
    assert len(take(adapter, orders((BTC, "sell", T0 - 60_000)), T0 + 1)) == 1, "a later message is live, however late it is"


def test_what_a_reconnect_missed_is_taken_from_the_repeat() -> None:
    adapter = OkxAdapter()
    take(adapter, ACK)
    take(adapter, orders((BTC, "sell", T0 - 60_000)))
    take(adapter, orders((BTC, "sell", T0 + 1_000)), T0 + 1_100)
    take(adapter, ACK, T0 + 60_000)
    repeat = orders((BTC, "sell", T0 - 60_000), (BTC, "sell", T0 + 1_000), (BTC, "buy", T0 + 30_000),
                    ("ETH-USDT-SWAP", "buy", T0 - 1), ("ETH-USDT-SWAP", "buy", T0 + 20_000))
    rows = take(adapter, repeat, T0 + 60_010)
    assert [(row["symbol"], row["exchange_ts_ns"] // MS - T0) for row in rows] == [(BTC, 30_000), ("ETH-USDT-SWAP", 20_000)]
    assert {row["local_receive_ts_ns"] for row in rows} == {(T0 + 60_010) * MS}


# -------------------------------------------------------------- tables


def test_the_tables_put_the_funding_beside_the_tickers(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = {
        "/api/v5/public/instruments?instType=SWAP": [{"instId": BTC}],
        "/api/v5/market/tickers?instType=SWAP": [{"instId": BTC, "last": "50000", "volCcy24h": "2"}, {"instId": "NEW-USDT-SWAP", "last": ""}],
        "/api/v5/public/funding-rate?instId=ANY": [{"instId": BTC, "fundingRate": "-0.00001", "fundingTime": "1", "ts": "2"}],
    }
    asked: list[str] = []

    def fetch(url: str) -> Any:
        asked.append(url)
        return {"code": "0", "data": answers[url.removeprefix("https://www.okx.com")], "msg": ""}

    monkeypatch.setattr(okx, "fetch_json", fetch)
    adapter = OkxAdapter()
    tables = adapter.fetch_tables()
    assert len(asked) == 3 and tables["instruments"] == [{"instId": BTC}]
    assert tables["tickers"][0] == {"instId": BTC, "last": "50000", "volCcy24h": "2", "fundingRate": "-0.00001", "fundingTime": "1"}
    assert adapter.funding_rates(tables["tickers"]) == {BTC: -0.00001}
    assert adapter.turnovers(tables["tickers"]) == {BTC: 100_000.0}
    monkeypatch.setattr(okx, "fetch_json", lambda url: {"code": "50011", "data": [], "msg": "Too Many Requests"})
    with pytest.raises(RuntimeError, match="50011"):
        adapter.fetch_tables()


def swap(symbol: str, **fields: Any) -> dict[str, Any]:
    base = {"instType": "SWAP", "instId": symbol, "state": "live", "instCategory": "1", "ctType": "linear", "ctVal": "0.01",
            "ctMult": "1", "tickSz": "0.1", "lotSz": "0.01", "minSz": "0.01", "settleCcy": "USDT", "uly": "BTC-USDT", "listTime": "1573557408000"}
    return base | fields


def test_the_domain_is_live_crypto_of_the_quote() -> None:
    adapter = OkxAdapter()
    table = [
        swap(BTC), swap("BTC-USD-SWAP"), swap("ETH-USD_UM-SWAP"), swap("OLD-USDT-SWAP", state="suspend"),
        swap("AAPL-USDT-SWAP", instCategory="3"), swap("XAU-USDT-SWAP", instCategory="4"), swap("ODD-USDT-SWAP", instCategory="9"),
    ]
    assert adapter.listed_symbols(table, quote="USDT") == [BTC]
    assert adapter.listed_symbols(table, quote="USD") == ["BTC-USD-SWAP", "ETH-USD_UM-SWAP"]
    assert adapter.excluded_listed(table, quote="USDT") == {"9": 1, "commodity": 1, "equity": 1}


def test_the_instrument_table_says_what_a_contract_holds() -> None:
    table = [
        swap(BTC),
        swap("BTC-USD-SWAP", ctType="inverse", ctVal="100", settleCcy="BTC", uly="BTC-USD", lotSz="0.1", minSz="0.1", listTime=""),
        swap("PEPE-USDT-SWAP", ctVal="10000000", tickSz="0.0000000001", uly="PEPE-USDT"),
    ]
    made = okx.tardis_instruments(table)
    assert made[BTC] == {
        "id": BTC, "exchange": "okex-swap", "baseCurrency": "BTC", "quoteCurrency": "USDT", "type": "perpetual",
        "contractType": "linear_perpetual", "active": True, "underlyingIndex": "BTC-USDT", "underlyingType": "native",
        "priceIncrement": 0.1, "amountIncrement": 0.01, "minTradeAmount": 0.01, "inverse": False,
        "contractMultiplier": 0.01, "settlementCurrency": "USDT", "listing": "2019-11-12T11:16:48.000Z",
    }
    inverse = made["BTC-USD-SWAP"]
    assert (inverse["contractType"], inverse["inverse"], inverse["contractMultiplier"], inverse["settlementCurrency"]) == ("inverse_perpetual", True, 100.0, "BTC")
    assert "listing" not in inverse
    assert (made["PEPE-USDT-SWAP"]["contractMultiplier"], made["PEPE-USDT-SWAP"]["priceIncrement"]) == (10_000_000.0, 1e-10)


# ------------------------------------------------------- the recorder


class ScriptedOkx:
    """OKX's websocket as its docs have it: `/public` and `/business` refuse
    each other's channels, a subscribe is acknowledged, `books` opens with a
    snapshot and then skips one change, `liquidation-orders` opens with the past."""

    def __init__(self) -> None:
        self.seen: Counter[str] = Counter()
        self.lock = threading.Lock()

    def handle(self, connection: ServerConnection) -> None:
        path = connection.request.path if connection.request is not None else ""
        live: dict[str, int] = {}
        closed = threading.Event()

        def listen() -> None:
            try:
                for raw in connection:
                    if raw == "ping":
                        connection.send("pong")
                        continue
                    message = json.loads(raw)
                    for arg in message["args"]:
                        channel = arg["channel"]
                        with self.lock:
                            self.seen[f"{message['op']} {path} {channel}"] += 1
                        if (channel == "trades-all") != (path == "/business"):
                            connection.send(json.dumps({"event": "error", "code": "60018", "msg": "Wrong URL or channel"}))
                            continue
                        if message["op"] == "unsubscribe":
                            live.pop(channel, None)
                        connection.send(json.dumps({"event": message["op"], "arg": arg, "connId": "a4d3ae55"}))
                        if message["op"] == "subscribe":
                            live[channel] = 0
            except ConnectionClosed:
                pass
            finally:
                closed.set()

        threading.Thread(target=listen, daemon=True).start()
        try:
            while not closed.is_set():
                now = time.time_ns() // MS
                for channel in list(live):
                    count = live[channel] = live.get(channel, 0) + 1
                    for message in self.pushes(channel, count, now):
                        connection.send(json.dumps(message))
                time.sleep(0.01)
        except ConnectionClosed:
            pass

    def pushes(self, channel: str, count: int, now: int) -> list[dict[str, Any]]:
        if channel == "books":
            if count == 1:
                return [book("snapshot", 100, -1, asks=[["100.2", "5", "0", "1"]], ts=now)]
            with self.lock:
                first = self.seen["subscribe /public books"] == 1
            # On the first subscription the tenth change is never sent.
            return [] if first and count == 10 else [book("update", 99 + count, 98 + count, ts=now)]
        if channel == "liquidation-orders":
            return [orders((BTC, "sell", now - 3_600_000))] if count == 1 else [orders(("ETH-USDT-SWAP", "buy", now))]
        if channel == "trades-all":
            return [push(channel, tradeId=str(count), px="100.15", sz="2", side="buy" if count % 2 else "sell", ts=str(now))]
        if channel == "mark-price":
            return [push(channel, markPx="100.1", ts=str(now))]
        return []


class Tables(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        path = self.path.partition("?")[0]
        data = [swap(BTC), swap("AAPL-USDT-SWAP", instCategory="3")] if path.endswith("instruments") else []
        body = json.dumps({"code": "0", "msg": "", "data": data}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: Any) -> None:
        return None


def test_the_recorder_records_okx_and_mends_a_broken_book(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    venue = ScriptedOkx()
    rest = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Tables)
    threading.Thread(target=rest.serve_forever, daemon=True).start()
    root = tmp_path / "okx-swap"
    with serve(venue.handle, "127.0.0.1", 0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        port = server.socket.getsockname()[1]
        config = CaptureConfig(
            venue=VenueSettings("okx", "swap", ws_url=f"ws://127.0.0.1:{port}", rest_url=f"http://127.0.0.1:{rest.server_port}"),
            storage=StorageSettings(root=root, segment_max_mb=1.0, status_interval_seconds=0.3, min_free_disk_gb=0.01),
            tiers=(Tier("crypto", (Feed("book", "400"), Feed("trades"), Feed("ticker"), Feed("liquidations")), Universe("listed", quote="USDT")),),
            snapshot_cadence="hour",
            # An hour that turned meanwhile would take the book again of itself, and be counted for the gap's.
            reanchor_each_hour=False,
        )
        recorder = Recorder(config)
        monkeypatch.setattr(recorder, "_install_signals", lambda: None)

        def stop_once_mended() -> None:
            deadline = time.monotonic() + 20.0
            mended = 0
            while time.monotonic() < deadline and not (mended and recorder.written_rows > mended + 200):
                with venue.lock:
                    if not mended and venue.seen["subscribe /public books"] >= 2:
                        mended = recorder.written_rows
                time.sleep(0.05)
            recorder.stop.set()

        threading.Thread(target=stop_once_mended, daemon=True).start()
        recorder.run()
        server.shutdown()
    rest.shutdown()

    assert venue.seen["unsubscribe /public books"] == 1 and venue.seen["subscribe /public books"] == 2
    assert venue.seen["subscribe /business trades-all"] == 1
    assert not any(key.startswith("subscribe /business") and not key.endswith("trades-all") for key in venue.seen)
    assert json.loads((root / "status.json").read_text())["malformed_frames"] == 0
    pack.recover_idle_root(pack.Tape("okx-swap", root, "box:x"), timeout=60.0, dry_run=False)
    source = HostRoot(root)
    rows = list(iter_rows(source, source.hours(), typed=False))
    books = [row for row in rows if row["kind"].startswith("orderbook")]
    kinds = [row["kind"] for row in books]
    assert kinds[0] == "orderbook_snapshot" and kinds.count("orderbook_snapshot") == 2
    second = kinds.index("orderbook_snapshot", 1)
    gaps = [index for index, row in enumerate(books) if row["sequence_gap"]]
    assert gaps and gaps[0] == 9 and max(gaps) < second, "the skipped change is a gap, and the new snapshot ends it"
    rebuilt = Book()
    assert [rebuilt.apply(parse_row(row)) for row in books][second:] == [True] * (len(books) - second)  # type: ignore[arg-type]
    assert {row["side"] for row in rows if row["kind"] == "public_trade"} == {"Buy", "Sell"}
    assert {row["symbol"] for row in rows if row["kind"] == "liquidation"} == {"ETH-USDT-SWAP"}, "every swap's, and none of the past"
    assert any(row["kind"] == "ticker" for row in rows)


# -------------------------------------------------- the shared helpers


def test_a_ticker_field_is_stated_missing_or_refused() -> None:
    assert common.number("1.50") == "1.50" and common.number(3) == 3.0
    assert common.number(None) is None and common.number("") is None
    assert common.positive("0") is None and common.positive("-1") is None and common.positive("0.0001") == "0.0001"
    assert common.non_negative("0") == "0" and common.non_negative("-1") is None
    for broken in ("abc", "nan", "inf", {}):
        with pytest.raises(ValueError):
            common.number(broken)
    for broken in (0, "0", "", None, "x", -1):
        with pytest.raises((TypeError, ValueError)):
            common.stamp_ns(broken)
