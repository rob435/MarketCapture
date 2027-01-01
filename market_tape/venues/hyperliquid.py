"""Hyperliquid perpetuals of the validators' own dex, Tardis's `hyperliquid`.

One endpoint, one subscription a message. A topic is `<type>:<COIN>`, the coin
in the tape's upper case; the venue writes its thousands in lower (`kPEPE`),
which the subscribe message restores. Markets of the deployers' dexes
(`xyz:NVDA`, stocks and commodities for the most part) and spot pairs, which
Tardis does record, are not recorded here.

| Feed | Subscription | Rows |
| --- | --- | --- |
| `book:20` | `l2` | 20 levels a side, which Tardis records since 2026-12-14: a snapshot, then a diff at most each 500 ms |
| `book:1` | `bbo` | the top, whole, on each block that changed it |
| `trades` | `trades` | each print, sizes in the coin |
| `ticker` | `activeAssetCtx` | mark, oracle (as `index_price`), the hour's funding rate, open interest in the coin, the day's turnover |

No public stream says which trades are liquidations, so there is no such feed.

- **Book.** A diff names a level it removes by its place in the book before, so
  the adapter keeps that book's prices and writes a removal as the price at
  size `0`. A diff carries no sequence number: `update_id` is its block's time
  and `previous_update_id` the row before's, as this adapter saw it
  (`linked`). A diff no newer than the snapshot is one the snapshot holds and
  is no row. A diff that cannot be placed (no book held, or a place past its
  end) is a gap and is mended by a re-subscribe. The venue sends diffs plain
  (`u`) or deflated (`c`); both are read. A diff counts from the last one its
  own connection was sent, and nothing says two connections are sent the same
  ones: do not chain one's onto the other's.
- **Trades.** A live message is one block's prints and they share its time.
  After a subscribe the venue sends the latest prints as one more message,
  told as Tardis tells it: one with several times, or a block over 30 s old.
  On a coin's first subscribe it is no row. After a reconnect Tardis drops it
  too; here its prints the tape lacks are written, received when the message
  was, and a print the tape holds is never written again (blocks come in
  order, so an older block is a repeat). Each print names its `users`, the
  buyer's wallet and the seller's: the row's `buyer` and `seller`.
- **Ticker.** The message has no stamp, so a row's `exchange_system_ts_ns` is
  0 and Tardis's `timestamp` is the receive stamp. The venue settles funding
  hourly and states no next time, and no last price: a mid is no trade.

Limits, an IP: 10 connections, 30 new ones a minute, 1000 subscriptions, 2000
messages sent a minute. Four topics a coin over the 177 coins listed on
2026-12-26 are 708 subscriptions; a second link of all of them does not fit.

From Hyperliquid's published docs, its live `info` answers of 2026-12-26 and
Tardis's mapper; run live on 2027-01-01 beside Tardis's own client
(`market_tape/parity.py`): prints and tickers the same. The venue thins `bbo`,
and now and then cuts a book's changes, for each connection apart: the two differ
in about 1 % of tops, as two of Tardis's clients do, and in 9 of 1,803 readings of the
book, each the same again at the next change.
"""

from __future__ import annotations

import base64
import json
import logging
import zlib
from collections.abc import Iterable, Mapping
from typing import Any

from market_tape.config import Feed
from market_tape.jsonfast import loads as fast_loads
from market_tape.registry import CHAIN_LINKED, VenueSpec
from market_tape.schema import table_number, ticker_row, trade_row, typed_book_row
from market_tape.venues.common import StreamAdapter, fetch_json, non_negative, positive, stamp_ns, stated, table_numbers

PUBLIC_WS = "wss://api.hyperliquid.xyz/ws"
PUBLIC_REST = "https://api.hyperliquid.xyz"
QUOTE = "USDC"
BOOK_CHANNELS = {1: "bbo", 20: "l2"}
BOOK_LEVELS = 20
SIDES = {"B": "Buy", "A": "Sell"}
#: The coins counted in thousands, by the tape's name; `fetch_tables` adds any listed since.
KILO_COINS = {name.upper(): name for name in ("kPEPE", "kSHIB", "kBONK", "kFLOKI", "kLUNC", "kDOGS", "kNEIRO")}
#: Live prints arrive within seconds of their block (13 s at most in the days Tardis sampled).
MAX_LIVE_TRADE_DELAY_NS = 30_000_000_000
#: A perpetual's price has at most this many decimals less the size's.
PRICE_DECIMALS = 6
TICKER_FIELDS = {"prevDayPx": "prev_price_24h", "dayNtlVlm": "turnover_24h", "dayBaseVlm": "volume_24h"}


class _Unplaced(ValueError):
    """A diff that removes a level the held book does not have."""


class _Book:
    """What a diff is read against: each side's prices, best first, as the venue wrote them."""

    __slots__ = ("last", "snapshot", "based", "bids", "asks")

    def __init__(self) -> None:
        self.last = 0
        #: The time of the snapshot the book came from.
        self.snapshot = 0
        self.based = False
        self.bids: list[str] = []
        self.asks: list[str] = []


def _side(prices: list[str], removed: Iterable[int], changed: Iterable[Mapping[str, Any]], *, bids: bool) -> tuple[list[list[str]], list[str]]:
    """One side of a diff as levels, removals first, and the prices held after it."""

    rows: list[list[str]] = []
    gone = set()
    for place in removed:
        if not 0 <= place < len(prices):
            raise _Unplaced(f"no level {place} in a side of {len(prices)}")
        gone.add(place)
        rows.append([prices[place], "0"])
    kept = [price for place, price in enumerate(prices) if place not in gone] if gone else list(prices)
    held = {float(price) for price in kept}
    grown = False
    for level in changed:
        price = level["p"]
        rows.append([price, level["s"]])
        if float(price) not in held:
            held.add(float(price))
            kept.append(price)
            grown = True
    if grown:
        kept.sort(key=float, reverse=bids)
    return rows, kept


class HyperliquidAdapter(StreamAdapter):
    name = "hyperliquid"
    markets = ("perp",)
    default_ws_url = PUBLIC_WS
    default_rest_url = PUBLIC_REST
    max_topics_per_connection = 1000
    #: The venue's limit on an IP (its docs, "Rate limits and user limits"), and one subscription a message.
    messages_per_minute = 2000
    topics_per_message = 1
    book_channels = BOOK_CHANNELS
    chained_channels = ("l2",)
    missing_feeds = {"liquidations": "no public stream says which trades are liquidations"}

    def __init__(self, *, market: str | None = None, ws_url: str | None = None, rest_url: str | None = None) -> None:
        super().__init__(market=market, ws_url=ws_url, rest_url=rest_url)
        self.coins = dict(KILO_COINS)
        self.books: dict[str, _Book] = {}
        #: Each coin's newest block with a print on the tape, and the ids of its prints.
        self.printed: dict[str, tuple[int, set[str]]] = {}

    def topics(self, symbol: str, feeds: Iterable[Feed]) -> list[str]:
        result = []
        for feed in feeds:
            if feed.name == "book":
                result.append(f"{BOOK_CHANNELS[feed.levels]}:{symbol}")
            elif feed.name == "trades":
                result.append(f"trades:{symbol}")
            elif feed.name == "ticker":
                result.append(f"activeAssetCtx:{symbol}")
        return result

    def ping_message(self) -> str:
        return json.dumps({"method": "ping"})

    def requests(self, operation: str, topics: list[str]) -> list[str]:
        return [json.dumps({"method": operation, "subscription": self._subscription(topic)}) for topic in topics]

    def _subscription(self, topic: str) -> dict[str, str]:
        channel, _, symbol = topic.partition(":")
        return {"type": channel, "c" if channel == "l2" else "coin": self.coins.get(symbol, symbol)}

    # --------------------------------------------------------------- tables

    def fetch_tables(self) -> dict[str, list[dict[str, Any]]]:
        """The dex's universe, and each coin's context under its name: the
        venue answers the two as lists that run side by side."""

        meta, contexts = fetch_json(f"{self.rest_url}/info", {"type": "metaAndAssetCtxs"})
        universe = meta["universe"]
        if len(universe) != len(contexts):
            raise RuntimeError(f"venue lists {len(universe)} coins and {len(contexts)} contexts")
        self.coins.update({coin["name"].upper(): coin["name"] for coin in universe if not coin["name"].isupper()})
        return {
            "instruments": universe,
            "tickers": [{"coin": coin["name"], **context} for coin, context in zip(universe, contexts)],
        }

    def listed_symbols(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> list[str]:
        if quote not in (None, QUOTE):
            return []
        return sorted(str(row["name"]).upper() for row in instruments if not row.get("isDelisted"))

    def excluded_listed(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> dict[str, int]:
        """None: this dex lists crypto alone, and says nothing of a coin's kind."""

        return {}

    def turnovers(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        return table_numbers(tickers, "coin", "dayNtlVlm")

    def funding_rates(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        return table_numbers(tickers, "coin", "funding")

    # ------------------------------------------------------------- messages

    def normalize(self, raw: str | bytes, received_ns: int, received_mono_ns: int = 0) -> list[dict[str, Any]]:
        message = fast_loads(raw)
        channel = message["channel"]
        if channel == "l2":
            return self._l2(message["data"], received_ns, received_mono_ns)
        if channel == "bbo":
            return [self._top(message["data"], received_ns, received_mono_ns)]
        if channel == "trades":
            return self._trades(message["data"], received_ns, received_mono_ns)
        if channel == "activeAssetCtx":
            return [self._ticker(message["data"], received_ns, received_mono_ns)]
        if channel == "error":
            # A refused subscription's topics carry no rows.
            self.asked.refused(None, str(message.get("data")))
            logging.warning("hyperliquid error: %s", message.get("data"))
        elif channel == "subscriptionResponse":
            if message["data"]["method"] == "subscribe":
                granted = message["data"]["subscription"]
                coin = granted.get("coin") or granted.get("c")
                self.asked.answered(f"{granted['type']}:{str(coin).upper()}")
        elif channel != "pong":
            raise ValueError(f"no such channel here: {channel!r}")
        return []

    def _l2(self, data: Mapping[str, Any], received_ns: int, received_mono_ns: int) -> list[dict[str, Any]]:
        if "s" in data:
            whole = data["s"]
            symbol, time_ms = whole["coin"].upper(), int(whole["time"])
            bids, asks = _levels(whole["levels"])
            held = self.books.get(symbol) or _Book()
            row = self._row(symbol, True, BOOK_LEVELS, time_ms, bids, asks, held.last, False, received_ns, received_mono_ns)
            held.last = held.snapshot = time_ms
            held.based = True
            held.bids = sorted((level[0] for level in bids), key=float, reverse=True)
            held.asks = sorted((level[0] for level in asks), key=float)
            self.books[symbol] = held
            return [row]
        diff = data["u"] if "u" in data else fast_loads(zlib.decompress(base64.b64decode(data["c"]), wbits=-15))
        symbol, time_ms = diff["c"].upper(), int(diff["t"])
        (new_bids, new_asks), (old_bids, old_asks) = diff["l"], diff["r"]
        held = self.books.get(symbol) or _Book()
        if held.based and time_ms <= held.snapshot:
            return []
        gap = not held.based
        try:
            bids, bid_prices = _side([] if gap else held.bids, () if gap else old_bids, new_bids, bids=True)
            asks, ask_prices = _side([] if gap else held.asks, () if gap else old_asks, new_asks, bids=False)
        except _Unplaced:
            gap = True
            bids, bid_prices = _side([], (), new_bids, bids=True)
            asks, ask_prices = _side([], (), new_asks, bids=False)
        row = self._row(symbol, False, BOOK_LEVELS, time_ms, bids, asks, held.last, gap, received_ns, received_mono_ns)
        held.last, held.based = time_ms, not gap
        held.bids, held.asks = bid_prices, ask_prices
        self.books[symbol] = held
        return [row]

    def _top(self, data: Mapping[str, Any], received_ns: int, received_mono_ns: int) -> dict[str, Any]:
        bids, asks = _levels([[side] if side else [] for side in data["bbo"]])
        symbol, time_ms = data["coin"].upper(), int(data["time"])
        return self._row(symbol, True, 1, time_ms, bids, asks, 0, False, received_ns, received_mono_ns)

    def _row(
        self,
        symbol: str,
        snapshot: bool,
        depth: int,
        time_ms: int,
        bids: list[list[str]],
        asks: list[list[str]],
        previous: int,
        gap: bool,
        received_ns: int,
        received_mono_ns: int,
    ) -> dict[str, Any]:
        return typed_book_row(
            self.name,
            symbol,
            snapshot,
            depth,
            received_ns,
            received_mono_ns,
            stamp_ns(time_ms),
            0,  # exchange_engine_ts_ns: the block's time is the one stamp
            bids,
            asks,
            time_ms,
            previous,
            0,
            0,
            0,
            False,
            gap,
        )

    def _trades(
        self, trades: list[Mapping[str, Any]], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        rows = [
            trade_row(
                venue=self.name,
                symbol=trade["coin"].upper(),
                local_receive_ts_ns=received_ns,
                local_receive_mono_ns=received_mono_ns,
                exchange_ts_ns=stamp_ns(trade["time"]),
                trade_id=str(trade["tid"]),
                price=trade["px"],
                qty=trade["sz"],
                side=SIDES[trade["side"]],
                buyer=trade["users"][0],
                seller=trade["users"][1],
            )
            for trade in trades
        ]
        if not rows:
            return []
        symbol = rows[0]["symbol"]
        blocks = {row["exchange_ts_ns"] for row in rows}
        printed = self.printed.get(symbol)
        if printed is None and (len(blocks) > 1 or received_ns - max(blocks) > MAX_LIVE_TRADE_DELAY_NS):
            return []
        if printed is not None:
            block, ids = printed
            rows = [
                row
                for row in rows
                if row["exchange_ts_ns"] > block or (row["exchange_ts_ns"] == block and row["trade_id"] not in ids)
            ]
            if not rows:
                return []
        newest = max(row["exchange_ts_ns"] for row in rows)
        ids = {row["trade_id"] for row in rows if row["exchange_ts_ns"] == newest}
        if printed is not None and printed[0] == newest:
            ids |= printed[1]
        self.printed[symbol] = (newest, ids)
        return rows

    def _ticker(self, data: Mapping[str, Any], received_ns: int, received_mono_ns: int) -> dict[str, Any]:
        context = data["ctx"]
        values = stated(context, {"funding": "funding_rate", **TICKER_FIELDS})
        for field, name in (("markPx", "mark_price"), ("oraclePx", "index_price")):
            price = positive(context.get(field))
            if price is not None:
                values[name] = price
        open_interest = non_negative(context.get("openInterest"))
        if open_interest is not None:
            values["open_interest"] = open_interest
        return ticker_row(
            venue=self.name,
            symbol=data["coin"].upper(),
            local_receive_ts_ns=received_ns,
            local_receive_mono_ns=received_mono_ns,
            exchange_system_ts_ns=0,
            message_type="snapshot",
            values=values,
        )


def _levels(sides: Iterable[Iterable[Mapping[str, Any]]]) -> tuple[list[list[str]], list[list[str]]]:
    bids, asks = ([[level["px"], level["sz"]] for level in side] for side in sides)
    return bids, asks


def tardis_instruments(instruments: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """The price increment is the finest a price may have: it may also have no
    more than five significant figures unless it is whole, so a high price
    moves in coarser steps."""

    result: dict[str, dict[str, Any]] = {}
    for row in instruments:
        symbol = str(row["name"]).upper()
        size_decimals = int(row["szDecimals"])
        result[symbol] = {
            "id": symbol,
            "exchange": SPEC.tardis_exchange,
            "baseCurrency": symbol,
            "quoteCurrency": QUOTE,
            "type": "perpetual",
            "contractType": "linear_perpetual",
            "active": not row.get("isDelisted", False),
            "underlyingType": "native",
            "priceIncrement": table_number(f"1e-{PRICE_DECIMALS - size_decimals}", "szDecimals"),
            "amountIncrement": table_number(f"1e-{size_decimals}", "szDecimals"),
            "minTradeAmount": table_number(f"1e-{size_decimals}", "szDecimals"),
            "inverse": False,
            "contractMultiplier": 1,
            "settlementCurrency": QUOTE,
        }
    return result


SPEC = VenueSpec(
    name="hyperliquid",
    markets=HyperliquidAdapter.markets,
    adapter=HyperliquidAdapter,
    book_chain=CHAIN_LINKED,
    tardis_exchange="hyperliquid",
    tardis_book_depth=BOOK_LEVELS,
    tardis_instruments=tardis_instruments,
    ticker_by_content=True,
)
