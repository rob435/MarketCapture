"""Bitget perpetual futures (USDT-, USDC- and coin-margined), Tardis's `bitget-futures`.

The v3 (unified account) websocket, which Tardis records since 2026-04-28. One
endpoint, one recorder for the three product types: a symbol's spelling says
its own (`BTCUSDT`, `BTCPERP` in USDC, `BTCUSD_CM` in the coin). A topic is
`<topic>:<symbol>`, the liquidation topic `liquidation:<product type>`.

| Feed | Topic | Rows |
| --- | --- | --- |
| `book:1000`, `book:50` | `books`, `books50` | the whole book on subscribe (up to 1000 levels a side, fewer on some names), then the changes of each 50 and 20 ms. `seq` and `pseq` are the chain (`linked`) |
| `book:1`, `book:5` | `books1`, `books5` | whole in every push |
| `trades` | `publicTrade` | each print; a `snapshot` of earlier prints, which the venue sent on subscribe until 2026-11-17, is no row |
| `ticker` | `ticker` | last, mark, index, funding, next funding, open interest, best bid and ask, the day's figures |
| `liquidations` | `liquidation` | every symbol's of the product type, whatever symbol asked: the topic takes no symbol |

Sizes are the venue's, as Tardis keeps them: a trade's and a book level's are
base coin on `USDT` and `PERP` names and quote coin on `_CM` names; open
interest and `volume_24h` are base coin on all. **A liquidation's `qty` is
quote coin on every name** (the venue's docs): divide by its price for a size.

- **Book.** A row is stamped with the book's own `ts`, not the push's a moment
  later, as Tardis stamps it. `pseq` 0 on a change says the venue restarted
  its numbers, and nothing then proves the change follows the book held: it is
  a gap, and the re-subscribe brings a snapshot. Tardis applies such a change.
- **Ticker.** Stamped with the push's `ts`, which each connection puts on for
  itself: two links' stamps of one ticker were 1 to 3 ms apart in a third of them
  (2027-01-01). `fundingRate` is taken only beside
  a `nextFundingTime`, as Tardis takes it: a delivery contract states neither.
- **Liquidations.** `side` is the position's (`buy`, a long). Since 2026-06-23
  a push holds only the largest long and the largest short of each symbol in
  the second before: no source has the rest.

Limits: 1000 topics a connection, 240 subscribe requests an hour a connection,
4096 bytes a request; Bitget advises under 50 topics a connection and closes
one that sends no `ping` for two minutes.

From Bitget's published docs, its live REST answers of 2026-12-26 and Tardis's
mapper; run live on 2027-01-01 beside Tardis's own client
(`market_tape/parity.py`): prints, books, tickers and liquidations the same.
The venue thins `books1` for each connection apart: 2 % of its stamps differ,
as between two of Tardis's clients.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping
from typing import Any

from market_tape.config import Feed
from market_tape.jsonfast import loads as fast_loads
from market_tape.registry import CHAIN_LINKED, VenueSpec
from market_tape.schema import iso_ms, liquidation_row, table_number, ticker_row, trade_row, typed_book_row
from market_tape.venues.common import (
    SIDES,
    Chain,
    StreamAdapter,
    batches,
    fetch_json,
    levels,
    non_negative,
    positive,
    stamp_ns,
    stated,
    table_numbers,
)

PUBLIC_WS = "wss://ws.bitget.com/v3/ws/public"
PUBLIC_REST = "https://api.bitget.com"
CATEGORIES = ("USDT-FUTURES", "USDC-FUTURES", "COIN-FUTURES")
BOOK_CHANNELS = {1: "books1", 5: "books5", 50: "books50", 1000: "books"}
DEPTHS = {channel: depth for depth, channel in BOOK_CHANNELS.items()}
PRICE_FIELDS = {"lastPrice": "last_price", "markPrice": "mark_price", "indexPrice": "index_price"}
TICKER_FIELDS = {
    "bid1Price": "bid_price",
    "bid1Size": "bid_size",
    "ask1Price": "ask_price",
    "ask1Size": "ask_size",
    "turnover24h": "turnover_24h",
    "volume24h": "volume_24h",
    "price24hPcnt": "price_change_24h_pct",
    "openPrice24h": "prev_price_24h",
    "highPrice24h": "high_price_24h",
    "lowPrice24h": "low_price_24h",
}
#: `instrumentType` is the asset behind the contract; `symbolType` calls some stocks and currencies `crypto`.
UNDERLYING_TYPES = {
    "crypto": "native",
    "stock": "equity",
    "etf": "equity",
    "metal": "commodity",
    "energy": "commodity",
    "index": "index",
    "fx": "fx",
}
#: Topics in one request: about 75 bytes each, inside the 4096.
TOPICS_PER_REQUEST = 40


def product_type(symbol: str) -> str:
    if symbol.endswith("USDT"):
        return "usdt-futures"
    return "usdc-futures" if symbol.endswith("PERP") else "coin-futures"


class BitgetAdapter(StreamAdapter):
    name = "bitget"
    markets = ("futures",)
    default_ws_url = PUBLIC_WS
    default_rest_url = PUBLIC_REST
    max_topics_per_connection = 1000
    book_channels = BOOK_CHANNELS
    chained_channels = ("books50", "books")
    topics_per_message = TOPICS_PER_REQUEST

    def __init__(self, *, market: str | None = None, ws_url: str | None = None, rest_url: str | None = None) -> None:
        super().__init__(market=market, ws_url=ws_url, rest_url=rest_url)
        self.chains: dict[tuple[str, str], Chain] = {}

    def topics(self, symbol: str, feeds: Iterable[Feed]) -> list[str]:
        result = []
        for feed in feeds:
            if feed.name == "book":
                result.append(f"{BOOK_CHANNELS[feed.levels]}:{symbol}")
            elif feed.name == "trades":
                result.append(f"publicTrade:{symbol}")
            elif feed.name == "ticker":
                result.append(f"ticker:{symbol}")
            elif feed.name == "liquidations":
                result.append(f"liquidation:{product_type(symbol)}")
        return result

    def ping_message(self) -> str:
        return "ping"

    def requests(self, operation: str, topics: list[str]) -> list[str]:
        return [
            json.dumps({"op": operation, "args": [self._argument(topic) for topic in chunk]})
            for chunk in batches(topics, TOPICS_PER_REQUEST)
        ]

    @staticmethod
    def _argument(topic: str) -> dict[str, str]:
        channel, _, name = topic.partition(":")
        if channel == "liquidation":
            return {"instType": name, "topic": channel}
        return {"instType": product_type(name), "topic": channel, "symbol": name}

    # --------------------------------------------------------------- tables

    def fetch_tables(self) -> dict[str, list[dict[str, Any]]]:
        return {
            "instruments": self._table("instruments"),
            "tickers": self._table("tickers"),
        }

    def _table(self, name: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for category in CATEGORIES:
            url = f"{self.rest_url}/api/v3/market/{name}?category={category}"
            answer = fetch_json(url)
            if not isinstance(answer, dict) or answer.get("code") != "00000" or not isinstance(answer.get("data"), list):
                raise RuntimeError(f"venue refused {url}: {str(answer)[:200]}")
            rows.extend(answer["data"])
        return rows

    def listed_symbols(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> list[str]:
        return sorted(
            str(row["symbol"]) for row in self._online(instruments, quote) if row.get("instrumentType") == "crypto"
        )

    def excluded_listed(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> dict[str, int]:
        counts: dict[str, int] = {}
        for row in self._online(instruments, quote):
            label = str(row.get("instrumentType") or "")
            if label != "crypto":
                counts[label] = counts.get(label, 0) + 1
        return dict(sorted(counts.items()))

    @staticmethod
    def _online(instruments: Iterable[Mapping[str, Any]], quote: str | None) -> list[Mapping[str, Any]]:
        return [
            row
            for row in instruments
            if row.get("type") == "perpetual"
            and row.get("status") == "online"
            and (quote is None or row.get("quoteCoin") == quote)
        ]

    def turnovers(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        return table_numbers(tickers, "symbol", "turnover24h")

    def funding_rates(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        return table_numbers(tickers, "symbol", "fundingRate")

    # ------------------------------------------------------------- messages

    def normalize(self, raw: str | bytes, received_ns: int, received_mono_ns: int = 0) -> list[dict[str, Any]]:
        if raw in ("pong", b"pong"):
            return []
        message = fast_loads(raw)
        if "event" in message:
            if message["event"] == "subscribe":
                argument = message["arg"]
                self.asked.answered(f"{argument['topic']}:{argument.get('symbol') or argument['instType']}")
            elif message["event"] == "error":
                self.asked.refused(None, f"{message.get('code')}: {message.get('msg')}")
                # A refused subscription's topics carry no rows.
                logging.warning("bitget error %s: %s", message.get("code"), message.get("msg"))
            return []
        channel = message["arg"]["topic"]
        action = message["action"]
        if action not in ("snapshot", "update"):
            raise ValueError(f"no such action: {action!r}")
        if channel in DEPTHS:
            return self._books(channel, action, message, received_ns, received_mono_ns)
        if channel == "publicTrade":
            return self._trades(message, received_ns, received_mono_ns) if action == "update" else []
        if channel == "ticker":
            return self._tickers(action, message, received_ns, received_mono_ns)
        if channel == "liquidation":
            return self._liquidations(message, received_ns, received_mono_ns) if action == "update" else []
        raise ValueError(f"no such topic here: {channel!r}")

    def _books(
        self, channel: str, action: str, message: Mapping[str, Any], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        symbol = message["arg"]["symbol"]
        chained = channel in self.chained_channels
        snapshot = action == "snapshot"
        if not chained and not snapshot:
            raise ValueError(f"{channel} is whole in every push, not {action!r}")
        key = (channel, symbol)
        chain = self.chains.get(key) or Chain()
        last, based = chain.last, chain.based
        rows = []
        for book in message["data"]:
            update_id = int(book["seq"])
            gap = False
            previous = last if chained else 0
            if not snapshot:
                previous = int(book["pseq"])
                gap = not based or previous == 0 or previous != last
            rows.append(
                typed_book_row(
                    self.name,
                    symbol,
                    snapshot,
                    DEPTHS[channel],
                    received_ns,
                    received_mono_ns,
                    stamp_ns(book["ts"]),
                    0,  # exchange_engine_ts_ns: `ts` is the book's one stamp
                    levels(book["b"]),
                    levels(book["a"]),
                    update_id,
                    previous,
                    0,  # first_update_id: Bitget publishes none
                    0,
                    0,
                    False,
                    gap,
                )
            )
            last, based = update_id, not gap
        if chained:
            chain.take(last, based=based)
            self.chains[key] = chain
        return rows

    def _trades(self, message: Mapping[str, Any], received_ns: int, received_mono_ns: int) -> list[dict[str, Any]]:
        symbol = message["arg"]["symbol"]
        sent_ns = stamp_ns(message["ts"])
        return [
            trade_row(
                venue=self.name,
                symbol=symbol,
                local_receive_ts_ns=received_ns,
                local_receive_mono_ns=received_mono_ns,
                exchange_system_ts_ns=sent_ns,
                exchange_ts_ns=stamp_ns(trade["T"]),
                trade_id=trade["i"],
                price=trade["p"],
                qty=trade["v"],
                side=SIDES[trade["S"]],
            )
            # The venue lists a message's trades newest first; the tape holds them as they happened.
            for trade in reversed(message["data"])
        ]

    def _tickers(
        self, action: str, message: Mapping[str, Any], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        rows = []
        for ticker in message["data"]:
            values = stated(ticker, TICKER_FIELDS)
            for field, name in PRICE_FIELDS.items():
                price = positive(ticker.get(field))
                if price is not None:
                    values[name] = price
            open_interest = non_negative(ticker.get("openInterest"))
            if open_interest is not None:
                values["open_interest"] = open_interest
            funding_time = non_negative(ticker.get("nextFundingTime"))
            if funding_time is not None and int(funding_time):
                values["next_funding_time_ms"] = int(funding_time)
                values.update(stated(ticker, {"fundingRate": "funding_rate"}))
            rows.append(
                ticker_row(
                    venue=self.name,
                    symbol=message["arg"]["symbol"],
                    local_receive_ts_ns=received_ns,
                    local_receive_mono_ns=received_mono_ns,
                    exchange_system_ts_ns=stamp_ns(message["ts"]),
                    message_type="snapshot" if action == "snapshot" else "delta",
                    values=values,
                )
            )
        return rows

    def _liquidations(
        self, message: Mapping[str, Any], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        sent_ns = stamp_ns(message["ts"])
        return [
            liquidation_row(
                venue=self.name,
                symbol=liquidation["symbol"],
                local_receive_ts_ns=received_ns,
                local_receive_mono_ns=received_mono_ns,
                exchange_system_ts_ns=sent_ns,
                exchange_ts_ns=stamp_ns(liquidation["ts"]),
                position_side=SIDES[liquidation["side"]],
                qty=liquidation["amount"],
                bankruptcy_price=liquidation["price"],
            )
            for liquidation in message["data"]
        ]


def tardis_instruments(instruments: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for row in instruments:
        symbol = str(row["symbol"])
        inverse = product_type(symbol) == "coin-futures"
        perpetual = {"perpetual": True, "delivery": False}[row["type"]]
        info = {
            "id": symbol,
            "exchange": SPEC.tardis_exchange,
            "baseCurrency": row["baseCoin"],
            "quoteCurrency": row["quoteCoin"],
            "type": "perpetual" if perpetual else "future",
            "contractType": f"{'inverse' if inverse else 'linear'}_{'perpetual' if perpetual else 'future'}",
            "active": row["status"] == "online",
            "priceIncrement": table_number(row["priceMultiplier"], "priceMultiplier"),
            "amountIncrement": table_number(row["quantityMultiplier"], "quantityMultiplier"),
            "minTradeAmount": table_number(row["minOrderQty"], "minOrderQty"),
            "makerFee": table_number(row["makerFeeRate"], "makerFeeRate"),
            "takerFee": table_number(row["takerFeeRate"], "takerFeeRate"),
            "inverse": inverse,
            # An order is counted in base coin, or on a `_CM` name in quote coin: one unit is one unit.
            "contractMultiplier": 1,
            "settlementCurrency": row["baseCoin"] if inverse else row["quoteCoin"],
        }
        if row.get("minOrderAmount"):
            info["minNotional"] = table_number(row["minOrderAmount"], "minOrderAmount")
        if row.get("instrumentType") in UNDERLYING_TYPES:
            info["underlyingType"] = UNDERLYING_TYPES[row["instrumentType"]]
        if int(row.get("launchTime") or 0):
            info["listing"] = iso_ms(int(row["launchTime"]))
        if row.get("deliveryTime"):
            info["expiry"] = iso_ms(int(row["deliveryTime"]))
        result[symbol] = info
    return result


SPEC = VenueSpec(
    name="bitget",
    markets=BitgetAdapter.markets,
    adapter=BitgetAdapter,
    book_chain=CHAIN_LINKED,
    tardis_exchange="bitget-futures",
    tardis_book_depth=1000,
    tardis_instruments=tardis_instruments,
    ticker_by_content=True,
    #: Three listed names are written in Chinese (`龙虾USDT`, 2026-12-26).
    symbol_pattern=r"[A-Z0-9\u4e00-\u9fff]+(_CM)?",
)
