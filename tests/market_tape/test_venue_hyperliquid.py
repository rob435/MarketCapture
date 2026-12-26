"""The Hyperliquid adapter beyond the contract every venue is held to (`test_venue_contract.py`): diffs that
name levels by their place, prints a subscribe repeats, the venue's spelling of a coin, its one-list tables."""

from __future__ import annotations

import base64
import http.server
import json
import random
import threading
import zlib
from pathlib import Path
from typing import Any

import pytest

from market_tape.book import Book
from market_tape.config import ConfigError, load_config, parse_feed
from market_tape.schema import parse_row
from market_tape.venues import adapter_for, common, hyperliquid, validate_config
from market_tape.venues.hyperliquid import HyperliquidAdapter

EXAMPLES = Path(hyperliquid.__file__).parents[1] / "examples"
FEEDS = [parse_feed(text) for text in ("book:20", "book:1", "trades", "ticker")]
T0 = 1_798_286_400_000
MS = 1_000_000


def take(adapter: HyperliquidAdapter, channel: str, data: Any, at_ms: int = T0) -> list[dict[str, Any]]:
    return adapter.normalize(json.dumps({"channel": channel, "data": data}), at_ms * MS, 1)


def whole(time: int, bids: list[tuple[str, str]], asks: list[tuple[str, str]], coin: str = "BTC") -> dict[str, Any]:
    return {"s": {"coin": coin, "time": time, "levels": [[{"px": px, "sz": sz, "n": 1} for px, sz in side] for side in (bids, asks)]}}


def diff(time: int, bids: Any = (), asks: Any = (), gone: Any = ((), ()), coin: str = "BTC") -> dict[str, Any]:
    changed = [[{"p": px, "s": sz} for px, sz in side] for side in (bids, asks)]
    return {"c": coin, "t": time, "l": changed, "r": [list(places) for places in gone]}


def deflated(data: dict[str, Any]) -> dict[str, str]:
    packer = zlib.compressobj(9, zlib.DEFLATED, -15)
    return {"c": base64.b64encode(packer.compress(json.dumps(data).encode()) + packer.flush()).decode()}


def trade(time: int, tid: int, side: str = "B", coin: str = "BTC") -> dict[str, Any]:
    users = ["0xc4721a0c4b530afc9da4254f85e82be0109c4895", "0x7ca165f354e3260e2f8d5a7508cc9dd2fa009235"]
    return {"coin": coin, "side": side, "px": "49051.0", "sz": "0.00563", "time": time, "hash": "0x9a", "tid": tid, "users": users}


# -------------------------------------------------------------- topics


def test_each_subscription_is_a_message_in_the_venues_spelling() -> None:
    adapter = HyperliquidAdapter()
    topics = adapter.topics("KPEPE", FEEDS)
    assert topics == ["l2:KPEPE", "bbo:KPEPE", "trades:KPEPE", "activeAssetCtx:KPEPE"]
    assert adapter.anchored_topics(topics) == ["l2:KPEPE"]
    assert [json.loads(text) for text in adapter.subscribe_messages(topics)] == [
        {"method": "subscribe", "subscription": {"type": "l2", "c": "kPEPE"}},
        {"method": "subscribe", "subscription": {"type": "bbo", "coin": "kPEPE"}},
        {"method": "subscribe", "subscription": {"type": "trades", "coin": "kPEPE"}},
        {"method": "subscribe", "subscription": {"type": "activeAssetCtx", "coin": "kPEPE"}},
    ]
    assert json.loads(adapter.remove_messages(["trades:KAS"])[0]) == {"method": "unsubscribe", "subscription": {"type": "trades", "coin": "KAS"}}
    assert json.loads(adapter.ping_message()) == {"method": "ping"}


def test_a_feed_the_venue_has_not_is_refused_with_the_reason() -> None:
    adapter = HyperliquidAdapter()
    with pytest.raises(ConfigError, match="no public stream says which trades are liquidations"):
        adapter.validate_feeds([parse_feed("liquidations")])
    for text in ("book:50", "book:full", "kline:1m", "funding"):
        with pytest.raises(ConfigError):
            adapter.validate_feeds([parse_feed(text)])


@pytest.mark.parametrize("name", ["hyperliquid-trades", "hyperliquid-full-universe"])
def test_the_examples_can_be_recorded(name: str) -> None:
    config = load_config(EXAMPLES / f"{name}.toml")
    validate_config(adapter_for("hyperliquid", market=config.venue.market), config)


# ---------------------------------------------------------------- book


def test_a_removal_is_written_as_the_price_that_stood_in_its_place() -> None:
    adapter = HyperliquidAdapter()
    take(adapter, "l2", whole(T0, [("100", "1"), ("99", "2"), ("98", "3")], [("101", "4"), ("102.0", "5")]))
    # Both places are of the book before this diff, whatever else it changes.
    (row,) = take(adapter, "l2", {"u": diff(T0 + 500, [("99", "7"), ("99.5", "1")], (), ((0, 2), (1,)))})
    assert row["bids"] == [["100", "0"], ["98", "0"], ["99", "7"], ["99.5", "1"]] and row["asks"] == [["102.0", "0"]]
    assert (row["previous_update_id"], row["update_id"], row["sequence_gap"]) == (T0, T0 + 500, False)
    # And the next one's are of the book this one left: 99.5, 99 against 101.
    (row,) = take(adapter, "l2", deflated(diff(T0 + 1_000, (), [("103", "1")], ((1,), (0,)))))
    assert row["bids"] == [["99", "0"]] and row["asks"] == [["101", "0"], ["103", "1"]]


def test_random_books_rebuild_from_their_diffs() -> None:
    """A venue that cuts its diffs as the docs say, over two hundred random
    books of 20 levels, prices of two widths on each side: the tape rebuilds
    every one of them."""

    rng = random.Random(7)
    adapter, rebuilt = HyperliquidAdapter(), Book()

    def draw() -> list[dict[float, str]]:
        return [{float(rng.randint(low, low + 40)): str(rng.randint(1, 9)) for _ in range(20)} for low in (80, 980)]

    held = draw()
    order = [lambda side: sorted(side, reverse=True), sorted]
    levels = [[(f"{px:.1f}", side[px]) for px in rank(side)] for side, rank in zip(held, order)]
    for row in take(adapter, "l2", whole(T0, *levels)):
        assert rebuilt.apply(parse_row(row))  # type: ignore[arg-type]
    for step in range(1, 200):
        following = [{**{px: size for px, size in side.items() if rng.random() < 0.8}, **{px: size for px, size in new.items() if rng.random() < 0.3}}
                     for side, new in zip(held, draw())]
        gone = [[place for place, px in enumerate(rank(side)) if px not in new] for side, new, rank in zip(held, following, order)]
        changed = [[(f"{px:.1f}", size) for px, size in new.items() if side.get(px) != size] for side, new in zip(held, following)]
        update = diff(T0 + 500 * step, *changed, gone)
        (row,) = take(adapter, "l2", deflated(update) if step % 2 else {"u": update})
        assert rebuilt.apply(parse_row(row))  # type: ignore[arg-type]
        held = following
        bids, asks = rebuilt.levels(100)
        assert dict(bids) == {px: float(size) for px, size in held[0].items()}
        assert dict(asks) == {px: float(size) for px, size in held[1].items()}


def test_a_diff_the_snapshot_covers_is_no_row() -> None:
    adapter = HyperliquidAdapter()
    take(adapter, "l2", whole(T0, [("100", "1")], [("101", "4")]))
    assert take(adapter, "l2", {"u": diff(T0, [("100", "9")])}) == []
    assert take(adapter, "l2", {"u": diff(T0 - 400, gone=((3,), ()))}) == [], "its places are of a book long gone"
    (row,) = take(adapter, "l2", {"u": diff(T0 + 1, [("100", "9")])})
    assert row["previous_update_id"] == T0 and not row["sequence_gap"]


def test_a_place_the_book_has_not_is_a_gap_until_the_next_snapshot() -> None:
    adapter, rebuilt = HyperliquidAdapter(), Book()
    rows = [
        *take(adapter, "l2", {"u": diff(T0 - 500, [("100", "1")], gone=((0,), ()))}),  # before any snapshot
        *take(adapter, "l2", whole(T0, [("100", "1")], [("101", "4")])),
        *take(adapter, "l2", {"u": diff(T0 + 500, [("99", "2")], gone=((5,), ()))}),
        *take(adapter, "l2", {"u": diff(T0 + 1_000, [("98", "2")])}),
        *take(adapter, "l2", whole(T0 + 1_500, [("97", "1")], [("101", "4")])),
        *take(adapter, "l2", {"u": diff(T0 + 2_000, gone=((0,), ()))}),
    ]
    assert [row["sequence_gap"] for row in rows] == [True, False, True, True, False, False]
    assert [rebuilt.apply(parse_row(row)) for row in rows] == [False, True, False, False, True, True]  # type: ignore[arg-type]
    assert rows[-1]["bids"] == [["97", "0"]]


def test_two_coins_books_are_apart() -> None:
    adapter = HyperliquidAdapter()
    take(adapter, "l2", whole(T0, [("100", "1")], [("101", "4")]))
    take(adapter, "l2", whole(T0, [("0.0031", "7")], [("0.0032", "7")], coin="kPEPE"))
    (row,) = take(adapter, "l2", {"u": diff(T0 + 500, gone=((0,), ()), coin="kPEPE")})
    assert (row["symbol"], row["bids"]) == ("KPEPE", [["0.0031", "0"]])


# -------------------------------------------------------------- trades


def test_a_print_and_its_taker() -> None:
    rows = take(HyperliquidAdapter(), "trades", [trade(T0 - 700, 887583618351969), trade(T0 - 700, 5, side="A")])
    assert [(row["trade_id"], row["side"], row["price"], row["qty"]) for row in rows] == [
        ("887583618351969", "Buy", "49051.0", "0.00563"), ("5", "Sell", "49051.0", "0.00563"),
    ]
    assert {row["exchange_ts_ns"] for row in rows} == {(T0 - 700) * MS}
    wallets = ("0xc4721a0c4b530afc9da4254f85e82be0109c4895", "0x7ca165f354e3260e2f8d5a7508cc9dd2fa009235")
    assert [(row["buyer"], row["seller"]) for row in rows] == [wallets, wallets], "buyer first, whoever took"
    typed = parse_row(rows[0])
    assert (typed.buyer, typed.seller) == wallets  # type: ignore[union-attr]
    assert take(HyperliquidAdapter(), "trades", []) == []
    with pytest.raises(KeyError):
        take(HyperliquidAdapter(), "trades", [trade(T0, 5, side="C")])


@pytest.mark.parametrize("times", [(T0 - 900, T0 - 200), (T0 - 31_000,), (T0 - 31_000, T0 - 31_000)])
def test_the_prints_a_first_subscribe_repeats_are_no_rows(times: tuple[int, ...]) -> None:
    adapter = HyperliquidAdapter()
    assert take(adapter, "trades", [trade(time, tid) for tid, time in enumerate(times)]) == []
    assert len(take(adapter, "trades", [trade(T0 + 100, 77)], T0 + 600)) == 1
    assert len(take(adapter, "trades", [trade(T0 + 200, 78)], T0 + 90_000)) == 1, "and a live block is kept however late"


def test_what_a_reconnect_missed_is_taken_from_the_repeat() -> None:
    adapter = HyperliquidAdapter()
    take(adapter, "trades", [trade(T0, 1), trade(T0, 2)], T0 + 300)
    take(adapter, "trades", [trade(T0, 1, coin="ETH")], T0 + 300)
    repeat = [trade(T0 - 400, 9), trade(T0, 1), trade(T0, 2), trade(T0, 3), trade(T0 + 5_000, 4), trade(T0 + 9_000, 5)]
    rows = take(adapter, "trades", repeat, T0 + 10_000)
    assert [row["trade_id"] for row in rows] == ["3", "4", "5"]
    assert {row["local_receive_ts_ns"] for row in rows} == {(T0 + 10_000) * MS}
    assert take(adapter, "trades", repeat[-1:], T0 + 10_010) == [], "a print is written once"
    assert len(take(adapter, "trades", [trade(T0 + 9_600, 6)], T0 + 10_020)) == 1


# -------------------------------------------------------------- ticker and top


def test_the_context_has_no_stamp_and_no_last_price() -> None:
    context = {"funding": "0.000009189", "openInterest": "49029.31562", "prevDayPx": "49507.0", "dayNtlVlm": "3022977476.58", "premium": None,
               "oraclePx": "49068.2", "markPx": "49044.5", "midPx": None, "impactPxs": None, "dayBaseVlm": "60805.04"}
    (row,) = take(HyperliquidAdapter(), "activeAssetCtx", {"coin": "kPEPE", "ctx": context})
    assert (row["symbol"], row["exchange_system_ts_ns"], row["message_type"]) == ("KPEPE", 0, "snapshot")
    assert row["values"] == {
        "funding_rate": "0.000009189", "open_interest": "49029.31562", "index_price": "49068.2", "mark_price": "49044.5",
        "prev_price_24h": "49507.0", "turnover_24h": "3022977476.58", "volume_24h": "60805.04",
    }


def test_a_side_with_nothing_resting_is_empty() -> None:
    level = {"px": "49056.0", "sz": "4.7184", "n": 6}
    (row,) = take(HyperliquidAdapter(), "bbo", {"coin": "BTC", "time": T0 - 5, "bbo": [None, level]})
    assert (row["bids"], row["asks"], row["depth"]) == ([], [["49056.0", "4.7184"]], 1)
    assert (row["kind"], row["update_id"], row["exchange_system_ts_ns"]) == ("orderbook_snapshot", T0 - 5, (T0 - 5) * MS)


def test_a_channel_nobody_asked_for_is_refused() -> None:
    with pytest.raises(ValueError, match="l2Book"):
        take(HyperliquidAdapter(), "l2Book", {})


# -------------------------------------------------------------- tables


def test_the_tables_pair_each_coin_with_its_context_and_teach_its_spelling() -> None:
    """Over a real socket: the venue takes a POST and answers two lists side by side."""

    universe = [{"szDecimals": 5, "name": "BTC"}, {"szDecimals": 0, "name": "kWOOF"}, {"szDecimals": 1, "name": "MATIC", "isDelisted": True}]
    contexts = [{"funding": "0.00001", "dayNtlVlm": "9.5"}, {"funding": "-0.0002", "dayNtlVlm": "1"}, {"funding": "0.0", "dayNtlVlm": "0.0"}]
    asked: list[Any] = []

    class Info(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            asked.append((self.path, self.headers["Content-Type"], json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            body = json.dumps([{"universe": universe}, contexts[: len(contexts) - (len(asked) > 1)]]).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args: Any) -> None:
            return None

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Info)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    adapter = HyperliquidAdapter(rest_url=f"http://127.0.0.1:{server.server_port}")
    try:
        tables = adapter.fetch_tables()
        with pytest.raises(RuntimeError, match="3 coins and 2 contexts"):
            adapter.fetch_tables()
    finally:
        server.shutdown()
    assert asked[0] == ("/info", "application/json", {"type": "metaAndAssetCtxs"})
    assert adapter.listed_symbols(tables["instruments"], quote="USDC") == ["BTC", "KWOOF"]
    assert adapter.listed_symbols(tables["instruments"], quote="USDT") == []
    assert adapter.turnovers(tables["tickers"]) == {"BTC": 9.5, "KWOOF": 1.0, "MATIC": 0.0}
    assert adapter.funding_rates(tables["tickers"]) == {"BTC": 0.00001, "KWOOF": -0.0002, "MATIC": 0.0}
    assert json.loads(adapter.subscribe_messages(["trades:KWOOF"])[0])["subscription"]["coin"] == "kWOOF"


def test_a_table_read_nobody_answers_raises() -> None:
    with pytest.raises(OSError):
        common.fetch_json("http://127.0.0.1:9/info", {"type": "meta"}, timeout=1.0)


def test_the_instrument_table_as_tardis_states_it() -> None:
    made = hyperliquid.tardis_instruments([{"szDecimals": 5, "name": "BTC"}, {"szDecimals": 0, "name": "kPEPE", "isDelisted": True}])
    assert made["BTC"] == {
        "id": "BTC", "exchange": "hyperliquid", "baseCurrency": "BTC", "quoteCurrency": "USDC", "type": "perpetual",
        "contractType": "linear_perpetual", "active": True, "underlyingType": "native", "priceIncrement": 0.1, "amountIncrement": 0.00001,
        "minTradeAmount": 0.00001, "inverse": False, "contractMultiplier": 1.0, "settlementCurrency": "USDC",
    }
    assert (made["KPEPE"]["id"], made["KPEPE"]["active"], made["KPEPE"]["priceIncrement"], made["KPEPE"]["amountIncrement"]) == ("KPEPE", False, 1e-6, 1.0)
