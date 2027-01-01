"""OKX perpetual swaps (`instType` SWAP), the exchange Tardis calls `okex-swap`.

Two endpoints, one connection group each: `/public` carries every channel here
but `trades-all`, which only `/business` serves. A topic is `<channel>:<id>`.

| Feed | Channels | Rows |
| --- | --- | --- |
| `book:400` | `books` | 400 levels a side: a snapshot on subscribe, then the changes of each 100 ms. `seqId` and `prevSeqId` are the chain (`linked`) |
| `book:1`, `book:5` | `bbo-tbt`, `books5` | whole in every push, each 10 and 100 ms it changed |
| `trades` | `trades-all` | one print a push, unaggregated, as Tardis has recorded since 2023-10-19 (`trades` merges a taker order's fills at one price) |
| `ticker` | `tickers`, `mark-price`, `open-interest`, `funding-rate`, `index-tickers` | see below |
| `liquidations` | `liquidation-orders` | every swap's, whatever symbol asked: the channel takes no symbol |

Sizes, open interest and `volume_24h` are contracts, as the venue and Tardis
state them; `tardis_instruments` gives what a contract holds
(`contractMultiplier`, 0.01 BTC on BTC-USDT-SWAP).

- **Book.** Each delta names the message before it, so a delta chains on
  `prevSeqId` even where maintenance restarts the numbers (`seqId` below
  `prevSeqId`). A quiet book's keepalive (no levels, `seqId` equal to
  `prevSeqId`) changes nothing and is no row. The `checksum` is a fixed 0.
- **Ticker.** Five channels, each stating its own fields, a row a push. The
  index is told by its own name (`BTC-USDT`), so it is held and stated on the
  swap's next row. A row's `exchange_system_ts_ns` is the newest stamp the
  swap's channels have stated: they are stamped apart and may arrive a little
  out of order. Both are Tardis's rules, and make our `derivative_ticker` its.
  The venue pushes no 24h turnover in quote currency and no 24h change, so the
  universes that follow those live (`turnover_surge`, `volume_burst`,
  `top_movers`, `price_move`) find nothing here, and `top_turnover` ranks by
  the tables. `nextFundingRate` is blank on every swap (read 2026-12-26).
- **Liquidations.** `side` is the liquidating order's, `bkPx` the bankruptcy
  price. The first message after a subscribe is acknowledged repeats earlier
  liquidations. Tardis drops it whole; here an order in it newer than the last
  taken of its swap is one a reconnect missed, and is written, received when
  the message was. On the first subscribe that is none.
  OKX says the channel does not hold every liquidation; Tardis's note on it is
  at most one a contract a second.

Limits: 480 subscribe requests an hour a connection, 64 KB a request, 3 new
connections a second an IP; a connection idle for 30 s is closed, which the
recorder's `ping` prevents. OKX advises under 30 book channels a connection.

From OKX's published docs, its live REST answers of 2026-12-26 and Tardis's
mapper; run live on 2027-01-01 beside Tardis's own client
(`market_tape/parity.py`): prints, books, tops and liquidations the same. A
ticker is five channels' words, which reach two connections in different turns: 3 %
of its stamps differ, as between two of Tardis's clients. The first liquidation
message held one order of a second before; a replay was not seen.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal
from typing import Any

from market_tape.config import Feed
from market_tape.jsonfast import loads as fast_loads
from market_tape.registry import CHAIN_LINKED, VenueSpec
from market_tape.schema import Number, iso_ms, liquidation_row, table_number, ticker_row, trade_row, typed_book_row
from market_tape.venues.common import (
    CLOSED_POSITION,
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

PUBLIC_WS = "wss://ws.okx.com/ws/v5"
PUBLIC_REST = "https://www.okx.com"
BOOK_CHANNELS = {1: "bbo-tbt", 5: "books5", 400: "books"}
DEPTHS = {channel: depth for depth, channel in BOOK_CHANNELS.items()}
INDEX_CHANNEL = "index-tickers"
FUNDING_CHANNEL = "funding-rate"
#: The one figure each of these channels dates the swap's ticker by: its field, the tape's name, how it reads.
FIGURES: Mapping[str, tuple[str, str, Callable[[Any], Number | None]]] = {
    "tickers": ("last", "last_price", positive),
    "mark-price": ("markPx", "mark_price", positive),
    "open-interest": ("oi", "open_interest", non_negative),
}
#: The channels of one swap's ticker, by its own name.
TICKER_CHANNELS = (*FIGURES, FUNDING_CHANNEL)
LIQUIDATION_CHANNEL = "liquidation-orders"
BUSINESS_CHANNELS = ("trades-all",)
TICKER_FIELDS = {
    "bidPx": "bid_price",
    "bidSz": "bid_size",
    "askPx": "ask_price",
    "askSz": "ask_size",
    "vol24h": "volume_24h",
    "open24h": "prev_price_24h",
    "high24h": "high_price_24h",
    "low24h": "low_price_24h",
}
#: `instCategory` of the base asset: 1 crypto, 3 stocks, 4 commodities, 5 forex, 6 bonds.
CRYPTO_CATEGORY = "1"
UNDERLYING_TYPES = {"1": "native", "3": "equity", "4": "commodity", "5": "fx", "6": "fixed_income"}
#: Channels in one request: about 60 bytes each, far inside the 64 KB.
TOPICS_PER_REQUEST = 100


def index_of(symbol: str) -> str:
    """The index a swap follows: `BTC-USDT` of `BTC-USDT-SWAP`, `BTC-USD` of `BTC-USD_UM-SWAP`."""

    return "-".join(symbol.partition("_")[0].split("-")[:2])


def fetch_data(url: str) -> list[dict[str, Any]]:
    answer = fetch_json(url)
    if not isinstance(answer, dict) or answer.get("code") != "0" or not isinstance(answer.get("data"), list):
        raise RuntimeError(f"venue refused {url}: {str(answer)[:200]}")
    return answer["data"]


class OkxAdapter(StreamAdapter):
    name = "okx"
    markets = ("swap",)
    default_ws_url = PUBLIC_WS
    default_rest_url = PUBLIC_REST
    book_channels = BOOK_CHANNELS
    chained_channels = ("books",)
    topics_per_message = TOPICS_PER_REQUEST

    def __init__(self, *, market: str | None = None, ws_url: str | None = None, rest_url: str | None = None) -> None:
        super().__init__(market=market, ws_url=ws_url, rest_url=rest_url)
        self.chains: dict[str, Chain] = {}
        self.index_prices: dict[str, Number] = {}
        #: Per swap, the newest stamp its ticker channels have stated.
        self.ticker_stamps: dict[str, int] = {}
        #: A subscribe of the liquidation channel was acknowledged and its replay has not come yet.
        self.replay_due = False
        #: When the first such subscribe was acknowledged, and the newest order taken of each swap.
        self.liquidations_from_ns = 0
        self.liquidated_ns: dict[str, int] = {}

    def topics(self, symbol: str, feeds: Iterable[Feed]) -> list[str]:
        result: list[str] = []
        for feed in feeds:
            if feed.name == "book":
                result.append(f"{BOOK_CHANNELS[feed.levels]}:{symbol}")
            elif feed.name == "trades":
                result.append(f"trades-all:{symbol}")
            elif feed.name == "ticker":
                result.extend(f"{channel}:{symbol}" for channel in TICKER_CHANNELS)
                result.append(f"{INDEX_CHANNEL}:{index_of(symbol)}")
            elif feed.name == "liquidations":
                result.append(f"{LIQUIDATION_CHANNEL}:SWAP")
        return result

    def connection_group(self, topic: str) -> str:
        return "business" if topic.partition(":")[0] in BUSINESS_CHANNELS else "public"

    def connection_url(self, topics: list[str]) -> str:
        groups = {self.connection_group(topic) for topic in topics} or {"public"}
        if len(groups) != 1:
            raise ValueError(f"one OKX connection reads one endpoint, got {sorted(groups)}")
        return f"{self.ws_url}/{groups.pop()}"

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
        return {"channel": channel, "instType" if channel == LIQUIDATION_CHANNEL else "instId": name}

    # --------------------------------------------------------------- tables

    def fetch_tables(self) -> dict[str, list[dict[str, Any]]]:
        """The swaps, and their tickers with the current `fundingRate` and
        `fundingTime` beside, which OKX's own ticker table lacks."""

        funding = {row["instId"]: row for row in fetch_data(f"{self.rest_url}/api/v5/public/funding-rate?instId=ANY")}
        tickers = []
        for ticker in fetch_data(f"{self.rest_url}/api/v5/market/tickers?instType=SWAP"):
            rates = funding.get(ticker["instId"], {})
            tickers.append(ticker | {name: rates[name] for name in ("fundingRate", "fundingTime") if name in rates})
        return {
            "instruments": fetch_data(f"{self.rest_url}/api/v5/public/instruments?instType=SWAP"),
            "tickers": tickers,
        }

    def listed_symbols(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> list[str]:
        return sorted(
            str(row["instId"]) for row in self._live(instruments, quote) if row.get("instCategory") == CRYPTO_CATEGORY
        )

    def excluded_listed(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> dict[str, int]:
        counts: dict[str, int] = {}
        for row in self._live(instruments, quote):
            category = str(row.get("instCategory") or "")
            if category != CRYPTO_CATEGORY:
                label = UNDERLYING_TYPES.get(category, category)
                counts[label] = counts.get(label, 0) + 1
        return dict(sorted(counts.items()))

    @staticmethod
    def _live(instruments: Iterable[Mapping[str, Any]], quote: str | None) -> list[Mapping[str, Any]]:
        return [
            row
            for row in instruments
            if row.get("instType") == "SWAP"
            and row.get("state") == "live"
            and (quote is None or index_of(str(row["instId"])).partition("-")[2] == quote)
        ]

    def turnovers(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        """The day's volume in base currency at the last price: OKX states no quote turnover."""

        result: dict[str, float] = {}
        for row in tickers:
            volume, last = non_negative(row.get("volCcy24h")), positive(row.get("last"))
            if volume is not None and last is not None:
                result[str(row["instId"])] = float(volume) * float(last)
        return result

    def funding_rates(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        return table_numbers(tickers, "instId", "fundingRate")

    # ------------------------------------------------------------- messages

    def normalize(self, raw: str | bytes, received_ns: int, received_mono_ns: int = 0) -> list[dict[str, Any]]:
        if raw in ("pong", b"pong"):
            return []
        message = fast_loads(raw)
        if "event" in message:
            self._event(message, received_ns)
            return []
        channel = message["arg"]["channel"]
        if channel in DEPTHS:
            return self._books(channel, message, received_ns, received_mono_ns)
        if channel == "trades-all":
            return [self._trade(trade, received_ns, received_mono_ns) for trade in message["data"]]
        if channel in TICKER_CHANNELS:
            return self._tickers(channel, message["data"], received_ns, received_mono_ns)
        if channel == INDEX_CHANNEL:
            for index in message["data"]:
                price = positive(index["idxPx"])
                if price is not None:
                    self.index_prices[index["instId"]] = price
            return []
        if channel == LIQUIDATION_CHANNEL:
            return self._liquidations(message["data"], received_ns, received_mono_ns)
        raise ValueError(f"no such channel here: {channel!r}")

    def _event(self, message: Mapping[str, Any], received_ns: int) -> None:
        event = message["event"]
        if event == "subscribe":
            argument = message["arg"]
            channel = argument["channel"]
            liquidations = channel == LIQUIDATION_CHANNEL
            self.asked.answered(f"{channel}:{argument['instType' if liquidations else 'instId']}")
            if liquidations:
                self.replay_due = True
                self.liquidations_from_ns = self.liquidations_from_ns or received_ns
        elif event in ("error", "notice"):
            if event == "error":
                self.asked.refused(None, f"{message.get('code')}: {message.get('msg')}")
            # A refused subscription's topics carry no rows; a notice says the connection is about to close.
            logging.warning("okx %s %s: %s", event, message.get("code"), message.get("msg"))

    def _books(
        self, channel: str, message: Mapping[str, Any], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        symbol = message["arg"]["instId"]
        depth = DEPTHS[channel]
        chained = channel in self.chained_channels
        snapshot = not chained or message["action"] == "snapshot"
        if chained and not snapshot and message["action"] != "update":
            raise ValueError(f"no such book action: {message['action']!r}")
        chain = self.chains.get(symbol) or Chain()
        last, based = chain.last, chain.based
        rows = []
        for book in message["data"]:
            update_id = int(book["seqId"])
            bids, asks = levels(book["bids"]), levels(book["asks"])
            gap = False
            previous = last if chained else 0
            if not snapshot:
                previous = int(book["prevSeqId"])
                gap = not based or previous != last
                if not gap and update_id == previous and not bids and not asks:
                    continue
            rows.append(
                typed_book_row(
                    self.name,
                    symbol,
                    snapshot,
                    depth,
                    received_ns,
                    received_mono_ns,
                    stamp_ns(book["ts"]),
                    0,  # exchange_engine_ts_ns: `ts` is the one stamp OKX gives
                    bids,
                    asks,
                    update_id,
                    previous,
                    0,  # first_update_id: OKX publishes none
                    0,
                    0,
                    False,
                    gap,
                )
            )
            last, based = update_id, not gap
        if chained:
            chain.take(last, based=based)
            self.chains[symbol] = chain
        return rows

    def _trade(self, trade: Mapping[str, Any], received_ns: int, received_mono_ns: int) -> dict[str, Any]:
        return trade_row(
            venue=self.name,
            symbol=trade["instId"],
            local_receive_ts_ns=received_ns,
            local_receive_mono_ns=received_mono_ns,
            exchange_ts_ns=stamp_ns(trade["ts"]),
            trade_id=trade["tradeId"],
            price=trade["px"],
            qty=trade["sz"],
            side=SIDES[trade["side"]],
        )

    def _tickers(
        self, channel: str, data: Iterable[Mapping[str, Any]], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        rows = []
        for ticker in data:
            symbol, own_stamp = ticker["instId"], stamp_ns(ticker["ts"])
            values: dict[str, Number] = {}
            if channel == FUNDING_CHANNEL:
                dated = True
                values.update(stated(ticker, {"fundingRate": "funding_rate"}))
                funding_time = non_negative(ticker.get("fundingTime"))
                if funding_time is not None and int(funding_time):
                    values["next_funding_time_ms"] = int(funding_time)
            else:
                field, name, read = FIGURES[channel]
                figure = read(ticker.get(field))
                dated = figure is not None
                if figure is not None:
                    values[name] = figure
                if channel == "tickers":
                    values.update(stated(ticker, TICKER_FIELDS))
            stamp = self.ticker_stamps.get(symbol, 0)
            if dated:
                stamp = self.ticker_stamps[symbol] = max(stamp, own_stamp)
            index = self.index_prices.get(index_of(symbol))
            if index is not None:
                values["index_price"] = index
            rows.append(
                ticker_row(
                    venue=self.name,
                    symbol=symbol,
                    local_receive_ts_ns=received_ns,
                    local_receive_mono_ns=received_mono_ns,
                    exchange_system_ts_ns=stamp or own_stamp,
                    message_type="delta",
                    values=values,
                )
            )
        return rows

    def _liquidations(
        self, data: Iterable[Mapping[str, Any]], received_ns: int, received_mono_ns: int
    ) -> list[dict[str, Any]]:
        rows = [
            liquidation_row(
                venue=self.name,
                symbol=swap["instId"],
                local_receive_ts_ns=received_ns,
                local_receive_mono_ns=received_mono_ns,
                exchange_system_ts_ns=0,
                exchange_ts_ns=stamp_ns(order["ts"]),
                position_side=CLOSED_POSITION[order["side"]],
                qty=order["sz"],
                bankruptcy_price=order["bkPx"],
            )
            for swap in data
            for order in swap["details"]
        ]
        if self.replay_due:
            self.replay_due = False
            rows = [
                row
                for row in rows
                if row["exchange_ts_ns"] > self.liquidated_ns.get(row["symbol"], self.liquidations_from_ns)
            ]
        for row in rows:
            symbol = row["symbol"]
            self.liquidated_ns[symbol] = max(row["exchange_ts_ns"], self.liquidated_ns.get(symbol, 0))
        return rows


def tardis_instruments(instruments: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for row in instruments:
        symbol = str(row["instId"])
        base, quote = index_of(symbol).split("-")
        inverse = {"linear": False, "inverse": True}[row["ctType"]]
        info = {
            "id": symbol,
            "exchange": SPEC.tardis_exchange,
            "baseCurrency": base,
            "quoteCurrency": quote,
            "type": "perpetual",
            "contractType": "inverse_perpetual" if inverse else "linear_perpetual",
            "active": row["state"] == "live",
            "underlyingIndex": row["uly"],
            "priceIncrement": table_number(row["tickSz"], "tickSz"),
            "amountIncrement": table_number(row["lotSz"], "lotSz"),
            "minTradeAmount": table_number(row["minSz"], "minSz"),
            "inverse": inverse,
            "contractMultiplier": table_number(Decimal(row["ctVal"]) * Decimal(row["ctMult"]), "ctVal"),
            "settlementCurrency": row["settleCcy"],
        }
        if row.get("instCategory") in UNDERLYING_TYPES:
            info["underlyingType"] = UNDERLYING_TYPES[row["instCategory"]]
        if row.get("listTime"):
            info["listing"] = iso_ms(int(row["listTime"]))
        result[symbol] = info
    return result


SPEC = VenueSpec(
    name="okx",
    markets=OkxAdapter.markets,
    adapter=OkxAdapter,
    book_chain=CHAIN_LINKED,
    tardis_exchange="okex-swap",
    tardis_book_depth=400,
    tardis_instruments=tardis_instruments,
    symbol_pattern=r"[A-Z0-9]+-[A-Z0-9]+(_[A-Z0-9]+)?-SWAP",
)
