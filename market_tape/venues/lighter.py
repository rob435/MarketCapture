"""Lighter perpetuals: the adapter, its channels and message shapes, and its funding lane.

| Channel | Feed here | Row |
| --- | --- | --- |
| `order_book/<id>` | `book:full` | the whole book on subscribing, then the levels that changed, batched every 50 ms |
| `ticker/<id>` | `book:1` | the best bid and offer, whole, whenever the book's nonce moves |
| `trade/<id>` | `trades`, `liquidations` | the prints, and apart from them the liquidation prints: either feed records both |
| `market_stats/<id>` | `ticker` | mark, index, last, running funding rate, open interest, the day's figures: whole in every push |
| REST `fundings` | `funding` | the settled hourly payments, one hourly walk (`market_tape/venues/lanes.py`) |

The venue names a market by its numeric id and says its name in none of the
book's messages, so the adapter reads the market table first
(`market_tape/venues/lighter_rest.py`): `fetch_tables` takes it on the way,
and whoever normalizes stored frames hands it over with `take_tables`. The
recorder's topics are spelled with the tape symbol (`order_book/BTCUSDT`), so
a coverage record reads the same whatever table its reader holds; the id is
put in as a message is written. Until a table is read no connection opens
(`connection_url` refuses, which the shard retries). A market whose id has
changed since it was subscribed is re-taken by the next hourly re-anchor.

The book's chain is `linked` (`market_tape/registry.py`): an update applies
when its `begin_nonce` is the last `nonce`. A subscribe brings the whole book
and nothing else does, so a broken chain is flagged and re-subscribed. An
update at or behind the nonce already held says nothing the book lacks and
makes no row. `offset` belongs to one API server and is not read.

Rows say what Tardis's client makes of the same frames
(`tests/market_tape/venue_frames/lighter.tardis.jsonl`), so:

- a print's time is its block's (`timestamp`, ms), as Tardis states it, not
  the later `transaction_time`; the prints of a push stay in the venue's order;
- a liquidation row is a `liquidation_trades` entry of type `liquidation`;
  `bankruptcy_price` is the price it traded at, and the position closed is the
  one opposite the taker. It is a trade row too only when `trades` lists it;
- open interest is one side's value in quote currency, and is stated as both
  `open_interest` and `open_interest_value`: over the push's mark price it is
  the size in coins;
- a push for a market whose last funding is over twelve hours old, or that
  states nothing at all, makes no row.

Beyond Tardis: a subscribe's answer lists the market's last prints. The first
such list only marks where the tape starts; after a re-subscribe, the prints
in it that no push brought are written, received when the list was, so a
reconnect loses only what the list no longer holds. And a ticker row states
the next funding instant, an hour past the last one the venue names.

One adapter reads one connection's frames of a topic. The nonces are the
matching engine's and the same on every connection, but two servers may cut
the updates into different batches, so a second connection's updates do not
chain onto the first's.

Limits per IP (docs.lighter.xyz, "Rate limits", read 2026-12-26): 1,000
subscriptions over all connections, 50 connections, and 200 messages a minute
from this end (`messages_per_minute`), every subscribe and unsubscribe one of
them, and each names one topic (`topics_per_message`). A protocol ping is free
and one every two minutes keeps a connection, so there is no keepalive text.
A refused subscribe names no channel: `lane_status` counts the topics asked
for and not answered. A server about to restart says `shutdown` and closes
within seconds; the shard reconnects.

Measured versus assumed: no websocket of the venue can be reached from where
this was written. The channels follow the venue's reference (read 2026-12-26)
and the engine that trades there (`engine/ec-lighter` of
`liquidity-migration`); the REST reads were made against the venue. That a
re-subscribe answers with a fresh book, and what a `subscribed/trade` lists,
are that engine's word.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Iterable, Mapping
from typing import Any

from market_tape.config import ConfigError, Feed
from market_tape.jsonfast import loads as fast_loads
from market_tape.registry import CHAIN_LINKED, VenueSpec
from market_tape.schema import Number, liquidation_row, ticker_row, trade_row, typed_book_row
from market_tape.venues import Emit
from market_tape.venues.lanes import HourlyLane, LaneFeed, LaneState, RestBudget
from market_tape.venues.lighter_rest import (
    CRYPTO_STRATEGY_INDEX,
    FUNDING_LIMIT,
    FUNDING_MAX_LIMIT,
    FUNDING_PAUSE_SECONDS,
    FUNDING_STEP_MS,
    PUBLIC_REST,
    QUOTE,
    fetch_fundings,
    fetch_instruments,
    fetch_tickers,
    funding_rows,
    perpetuals,
    settlements,
    tape_symbol,
    tardis_instruments,
)

PUBLIC_WS = "wss://mainnet.zklighter.elliot.ai/stream"
#: The venue's cap per connection, and per IP over all of them.
MAX_SUBSCRIPTIONS = 1_000
#: The client messages the venue takes a minute from one IP.
MESSAGES_PER_MINUTE = 200
#: The whole book, and its top.
FULL_BOOK, TOP_OF_BOOK = 0, 1
CHANNELS = {"trades": "trade", "liquidations": "trade", "ticker": "market_stats"}
CONTROL_TYPES = frozenset({"connected", "authenticated", "ping", "pong", "shutdown", "unsubscribed"})
#: Prices of `market_stats`; the venue states 0 for one it has not, as for a market that never traded.
PRICE_FIELDS = {
    "mark_price": "mark_price",
    "index_price": "index_price",
    "last_trade_price": "last_price",
    "best_bid_price": "bid_price",
    "best_ask_price": "ask_price",
    "daily_price_high": "high_price_24h",
    "daily_price_low": "low_price_24h",
}
VOLUME_FIELDS = {"daily_base_token_volume": "volume_24h", "daily_quote_token_volume": "turnover_24h"}
#: Stated as percentages, kept as fractions: the hourly rate for the payment still to come, and the day's change.
PERCENT_FIELDS = {"current_funding_rate": "funding_rate", "daily_price_change": "price_change_24h_pct"}
#: Past this age of its last funding a market no longer trades, and its stats are left over.
STALE_FUNDING_MS = 12 * 3_600_000
#: The prints remembered per market, to tell what a re-subscribe's list repeats.
SEEN_PRINTS = 1_024
LANE_OFFSET_SECONDS = 180.0
INFINITY = float("inf")


class Seen:
    """The ids of a market's last `SEEN_PRINTS` prints. Ids only grow, so one
    at or below the newest forgotten has been seen."""

    __slots__ = ("recent", "floor")

    def __init__(self) -> None:
        self.recent: dict[int, None] = {}
        self.floor = 0

    def __contains__(self, ident: int) -> bool:
        return ident <= self.floor or ident in self.recent

    def add(self, idents: Iterable[int]) -> None:
        self.recent.update(dict.fromkeys(sorted(idents)))
        while len(self.recent) > SEEN_PRINTS:
            oldest = next(iter(self.recent))
            del self.recent[oldest]
            self.floor = max(self.floor, oldest)


class LighterAdapter:
    name = "lighter"
    max_topics_per_connection: int | None = MAX_SUBSCRIPTIONS
    messages_per_minute = MESSAGES_PER_MINUTE
    topics_per_message = 1

    def __init__(self, *, market: str = "perp", ws_url: str | None = None, rest_url: str | None = None) -> None:
        if market != "perp":
            raise ConfigError(f"the Lighter recorder records the perp market, not {market!r}")
        self.market = market
        self.ws_url = ws_url or PUBLIC_WS
        self.rest_url = rest_url or PUBLIC_REST
        #: Tape symbol to market id, never forgetting one, and the id as a channel spells it to tape symbol.
        self.market_ids: dict[str, int] = {}
        self.symbols: dict[str, str] = {}
        #: Topic to the market id its last subscribe named, and to when that was, until the venue answers it.
        self.subscribed: dict[str, int] = {}
        self.unanswered: dict[str, float] = {}
        self.refusals = 0
        self.last_refusal = ""
        #: Symbol to its book's last nonce, and the books whose chain broke since their last snapshot.
        self.nonces: dict[str, int] = {}
        self.broken: set[str] = set()
        #: (list, symbol) to the prints it has brought.
        self.prints: dict[tuple[str, str], Seen] = {}
        #: The funding lane's stamps and its standing with the venue: the adapter's, so they outlive a lane restart.
        self.lane_state = LaneState()
        self.rest_budget = RestBudget()
        self.readers = {
            "order_book": self._book,
            "ticker": self._top_of_book,
            "trade": self._trades,
            "market_stats": self._stats,
        }

    # ---------------------------------------------------------------- feeds

    def validate_feeds(self, feeds: Iterable[Feed]) -> None:
        for feed in feeds:
            if feed.name == "book":
                if feed.levels not in (FULL_BOOK, TOP_OF_BOOK):
                    raise ConfigError(f"Lighter publishes its whole book, book:full, and its top, book:1, not {feed.text}")
            elif feed.name == "open_interest":
                raise ConfigError("Lighter pushes open interest on the ticker; drop the open_interest feed")
            elif feed.name not in CHANNELS and feed.name != "funding":
                raise ConfigError(f"the Lighter recorder records no {feed.name}")

    def topics(self, symbol: str, feeds: Iterable[Feed]) -> list[str]:
        channels = []
        for feed in feeds:
            if feed.name == "book":
                channels.append("order_book" if feed.levels == FULL_BOOK else "ticker")
            elif feed.name in CHANNELS:
                channels.append(CHANNELS[feed.name])
        return [f"{channel}/{symbol}" for channel in dict.fromkeys(channels)]

    def connection_group(self, topic: str) -> str:
        return ""

    def connection_url(self, topics: list[str]) -> str:
        if not self.market_ids:
            raise ConnectionError("Lighter's market table has not been read, so no market can be named")
        return self.ws_url

    def anchored_topics(self, topics: Iterable[str]) -> list[str]:
        """The books; and any topic subscribed by an id its market no longer has."""

        return [topic for topic in topics if topic.startswith("order_book/") or self._moved(topic)]

    def _moved(self, topic: str) -> bool:
        held = self.subscribed.get(topic)
        return held is not None and held != self.market_ids.get(topic.partition("/")[2])

    def subscribe_messages(self, topics: list[str]) -> list[str]:
        messages = []
        for topic in topics:
            channel, _, symbol = topic.partition("/")
            ident = self.market_ids.get(symbol)
            if ident is None:
                logging.warning("lighter lists no market for %s; %s is not subscribed", symbol, topic)
                continue
            self.subscribed[topic] = ident
            self.unanswered[topic] = time.monotonic()
            messages.append(_message("subscribe", channel, ident))
        return messages

    def add_messages(self, topics: list[str]) -> list[str]:
        return self.subscribe_messages(topics)

    def remove_messages(self, topics: list[str]) -> list[str]:
        messages = []
        for topic in topics:
            channel, _, symbol = topic.partition("/")
            ident = self.subscribed.pop(topic, self.market_ids.get(symbol))
            self.unanswered.pop(topic, None)
            if ident is not None:
                messages.append(_message("unsubscribe", channel, ident))
        return messages

    # ----------------------------------------------------------------- lane

    def rest_lane(
        self, feeds_by_symbol: Mapping[str, tuple[Feed, ...]], emit: Emit, stop: threading.Event
    ) -> HourlyLane | None:
        """The funding lane for the symbols that ask for it, not started; None when none does."""

        symbols = tuple(sorted(symbol for symbol, feeds in feeds_by_symbol.items() if Feed("funding") in feeds))
        if not symbols:
            return None
        feed = LaneFeed(
            name="funding",
            symbols=symbols,
            fetch=lambda symbol, limit: (self._fetch_fundings(symbol, limit), None),
            rows=lambda symbol, settled, received, after: funding_rows(
                self.name, symbol, settled, received, after_ms=after
            ),
            stamp="funding_time_ms",
            limit=FUNDING_LIMIT,
            step_ms=FUNDING_STEP_MS,
            max_limit=FUNDING_MAX_LIMIT,
            pause=FUNDING_PAUSE_SECONDS,
            newest_only_first=True,
        )
        return HourlyLane(
            venue=self.name,
            feeds=(feed,),
            emit=emit,
            stop=stop,
            state=self.lane_state,
            budget=self.rest_budget,
            offset_seconds=LANE_OFFSET_SECONDS,
        )

    def _fetch_fundings(self, symbol: str, limit: int) -> list[dict[str, Any]]:
        ident = self.market_ids.get(symbol)
        if ident is None:
            raise LookupError(f"Lighter lists no market for {symbol}")
        return settlements(fetch_fundings(self.rest_url, ident, limit, time.time_ns() // 1_000_000))

    def start_lanes(
        self, feeds_by_symbol: Mapping[str, tuple[Feed, ...]], emit: Emit, stop: threading.Event
    ) -> list[threading.Thread]:
        lane = self.rest_lane(feeds_by_symbol, emit, stop)
        if lane is None:
            return []
        thread = lane.thread()
        thread.start()
        return [thread]

    def overdue_topics(self, seconds: float) -> list[str]:
        """The topics asked for over `seconds` ago that the venue has not
        answered: a refusal names no channel, so silence is all that tells."""

        before = time.monotonic() - seconds
        return [topic for topic, asked in list(self.unanswered.items()) if asked <= before]

    def lane_status(self) -> dict[str, Any]:
        waiting = list(self.unanswered.values())
        return {
            "rest": self.lane_state.status(),
            "rest_budget": self.rest_budget.status(time.time_ns()),
            "subscriptions": {
                "unanswered": len(waiting),
                "longest_wait_seconds": round(time.monotonic() - min(waiting), 1) if waiting else 0.0,
                "refusals": self.refusals,
                "last_refusal": self.last_refusal,
            },
        }

    # --------------------------------------------------------------- tables

    def take_tables(self, tables: Mapping[str, list[dict[str, Any]]]) -> None:
        """Learn every market's id and name from the venue's instrument table."""

        ids, symbols = dict(self.market_ids), dict(self.symbols)
        for row in perpetuals(tables.get("instruments") or []):
            symbol = tape_symbol(row.get("symbol"))
            if symbol is None:
                continue
            ident = int(row["market_id"])
            ids[symbol] = ident
            symbols[str(ident)] = symbol
        self.market_ids, self.symbols = ids, symbols

    def fetch_tables(self) -> dict[str, list[dict[str, Any]]]:
        instruments = fetch_instruments(self.rest_url)
        self.take_tables({"instruments": instruments})
        return {"instruments": instruments, "tickers": fetch_tickers(self.rest_url, instruments)}

    def listed_symbols(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> list[str]:
        """`quote` is the tape symbol's (`USDT`); the venue settles every market in USDC."""

        return sorted(
            {
                symbol
                for symbol, row in self._trading(instruments, quote=quote)
                if row.get("strategy_index") == CRYPTO_STRATEGY_INDEX
            }
        )

    def excluded_listed(self, instruments: Iterable[Mapping[str, Any]], *, quote: str | None) -> dict[str, int]:
        counts: dict[str, int] = {}
        for _, row in self._trading(instruments, quote=quote):
            label = row.get("strategy_index")
            if label != CRYPTO_STRATEGY_INDEX:
                counts[f"strategy_index:{label}"] = counts.get(f"strategy_index:{label}", 0) + 1
        return dict(sorted(counts.items()))

    @staticmethod
    def _trading(
        instruments: Iterable[Mapping[str, Any]], *, quote: str | None
    ) -> Iterable[tuple[str, Mapping[str, Any]]]:
        if quote not in (None, QUOTE):
            return
        for row in perpetuals(instruments):
            symbol = tape_symbol(row.get("symbol"))
            if symbol is not None and row.get("status") == "active" and not row.get("is_frozen"):
                yield symbol, row

    def turnovers(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        return self._figures(tickers, "daily_quote_token_volume")

    def funding_rates(self, tickers: Iterable[Mapping[str, Any]]) -> dict[str, float]:
        """The hourly rate, as `market_stats` pushes it: the table's covers eight hours."""

        return {symbol: rate / 8.0 for symbol, rate in self._figures(tickers, "funding_rate_8h").items()}

    @staticmethod
    def _figures(tickers: Iterable[Mapping[str, Any]], key: str) -> dict[str, float]:
        figures: dict[str, float] = {}
        for row in tickers:
            symbol = tape_symbol(row.get("symbol"))
            if symbol is not None and row.get(key) not in (None, ""):
                figures[symbol] = float(row[key])
        return figures

    # ------------------------------------------------------------- messages

    def normalize(self, raw: str | bytes, received_ns: int, received_mono_ns: int = 0) -> list[dict[str, Any]]:
        """`VenueAdapter.normalize`. A frame it cannot read raises, and leaves every chain as it was."""

        message = fast_loads(raw)
        if not isinstance(message, dict):
            raise ValueError("a Lighter frame that is no JSON object")
        if message.get("error") is not None:
            self._refused(message["error"])
            return []
        kind = message.get("type")
        if kind in CONTROL_TYPES:
            if kind == "shutdown":
                logging.info("lighter closes a connection in %s ms: its server restarts", message.get("close_in_ms"))
            return []
        state, _, channel = str(kind).partition("/")
        read = self.readers.get(channel)
        if read is None or state not in ("subscribed", "update"):
            raise ValueError(f"a Lighter frame of unknown type {kind!r}")
        family, _, ident = str(message.get("channel")).partition(":")
        symbol = self.symbols.get(ident)
        if family != channel or symbol is None:
            raise ValueError(f"a Lighter {kind} frame of unknown channel {message.get('channel')!r}")
        rows = read(message, symbol, int(ident), state == "subscribed", received_ns, received_mono_ns)
        if state == "subscribed":
            self.unanswered.pop(f"{channel}/{symbol}", None)
        return rows

    def _refused(self, error: Any) -> None:
        self.refusals += 1
        self.last_refusal = str(error)[:200]
        logging.warning("lighter refused a message: %s", self.last_refusal)

    def _book(
        self, message: Mapping[str, Any], symbol: str, ident: int, snapshot: bool, received_ns: int, mono_ns: int
    ) -> list[dict[str, Any]]:
        book = message["order_book"]
        nonce = int(book["nonce"])
        bids, asks = _levels(book.get("bids")), _levels(book.get("asks"))
        sent_ns = int(message["timestamp"]) * 1_000_000
        engine_ns = int(book.get("last_updated_at") or 0) * 1_000
        last = self.nonces.get(symbol)
        gap = False
        if snapshot:
            previous = last or 0
        else:
            previous = int(book["begin_nonce"])
            if previous > nonce:
                raise ValueError(f"a Lighter book update from nonce {previous} back to {nonce}")
            broken = last is None or symbol in self.broken
            if not broken and previous != last and nonce <= last:  # type: ignore[operator]
                return []
            gap = broken or previous != last
        row = typed_book_row(
            self.name,
            symbol,
            snapshot,
            FULL_BOOK,
            received_ns,
            mono_ns,
            sent_ns,
            engine_ns,
            bids,
            asks,
            nonce,
            previous,
            0,  # first_update_id
            0,  # cross_sequence
            0,  # previous_cross_sequence
            False,  # restart_snapshot
            gap,
        )
        self.nonces[symbol] = nonce
        if gap:
            self.broken.add(symbol)
        elif snapshot:
            self.broken.discard(symbol)
        return [row]

    def _top_of_book(
        self, message: Mapping[str, Any], symbol: str, ident: int, snapshot: bool, received_ns: int, mono_ns: int
    ) -> list[dict[str, Any]]:
        top = message["ticker"]
        return [
            typed_book_row(
                self.name,
                symbol,
                True,  # every push is the whole top
                TOP_OF_BOOK,
                received_ns,
                mono_ns,
                int(message["timestamp"]) * 1_000_000,
                int(top.get("last_updated_at") or message.get("last_updated_at") or 0) * 1_000,
                _side(top.get("b")),
                _side(top.get("a")),
                int(message["nonce"]),
                0,  # previous_update_id
                0,  # first_update_id
                0,  # cross_sequence
                0,  # previous_cross_sequence
                False,  # restart_snapshot
                False,  # sequence_gap
            )
        ]

    def _trades(
        self, message: Mapping[str, Any], symbol: str, ident: int, snapshot: bool, received_ns: int, mono_ns: int
    ) -> list[dict[str, Any]]:
        if "trades" not in message and "liquidation_trades" not in message:
            raise ValueError("a Lighter trade frame without prints")
        sent_ns = int(message.get("timestamp") or 0) * 1_000_000
        lists = {
            "trades": message.get("trades") or [],
            "liquidation_trades": [
                entry for entry in message.get("liquidation_trades") or [] if entry.get("type") == "liquidation"
            ],
        }
        rows: list[dict[str, Any]] = []
        brought: dict[tuple[str, str], list[int]] = {}
        for name, entries in lists.items():
            key = (name, symbol)
            seen = self.prints.get(key)
            # A first subscribe's list is what traded before the tape: noted, not written.
            write = not snapshot or seen is not None
            brought[key] = []
            for entry in entries:
                if int(entry.get("market_id", ident)) != ident:
                    raise ValueError(f"a Lighter print of market {entry['market_id']} on the channel of {ident}")
                number = int(entry["trade_id"])
                price, qty = entry["price"], entry["size"]
                traded_ns = int(entry["timestamp"]) * 1_000_000
                maker_ask = entry["is_maker_ask"]
                if number <= 0 or traded_ns <= 0 or not (0 < float(price) < INFINITY and 0 < float(qty) < INFINITY):
                    raise ValueError(f"an unreadable Lighter print: {str(entry)[:200]}")
                if not isinstance(maker_ask, bool):
                    raise ValueError(f"a Lighter print without a side: {str(entry)[:200]}")
                brought[key].append(number)
                if not write or (seen is not None and number in seen):
                    continue
                taker, other = ("Buy", "Sell") if maker_ask else ("Sell", "Buy")
                if name == "trades":
                    row = trade_row(
                        venue=self.name,
                        symbol=symbol,
                        local_receive_ts_ns=received_ns,
                        local_receive_mono_ns=mono_ns,
                        exchange_system_ts_ns=sent_ns,
                        exchange_ts_ns=traded_ns,
                        trade_id=str(number),
                        price=price,
                        qty=qty,
                        side=taker,
                    )
                else:
                    row = liquidation_row(
                        venue=self.name,
                        symbol=symbol,
                        local_receive_ts_ns=received_ns,
                        local_receive_mono_ns=mono_ns,
                        exchange_system_ts_ns=sent_ns,
                        exchange_ts_ns=traded_ns,
                        position_side=other,
                        qty=qty,
                        bankruptcy_price=price,
                        liquidation_id=str(number),
                    )
                rows.append(row)
        for key, numbers in brought.items():
            self.prints.setdefault(key, Seen()).add(numbers)
        return rows

    def _stats(
        self, message: Mapping[str, Any], symbol: str, ident: int, snapshot: bool, received_ns: int, mono_ns: int
    ) -> list[dict[str, Any]]:
        stats = message["market_stats"]
        if int(stats.get("market_id", ident)) != ident:
            raise ValueError(f"Lighter stats of market {stats['market_id']} on the channel of {ident}")
        sent_ms = int(message["timestamp"])
        values: dict[str, Number] = {}
        for field, name in PRICE_FIELDS.items():
            if _number(stats, field):
                values[name] = stats[field]
        for field, name in VOLUME_FIELDS.items():
            if _number(stats, field) is not None:
                values[name] = stats[field]
        for field, name in PERCENT_FIELDS.items():
            stated = _number(stats, field, signed=True)
            if stated is not None:
                # The division Tardis's client makes, to the last bit.
                values[name] = stated / 100.0
        interest = _number(stats, "open_interest")
        if interest is not None:
            values["open_interest"] = values["open_interest_value"] = stats["open_interest"]
        funded_ms = int(stats.get("funding_timestamp") or 0)
        if funded_ms:
            if sent_ms - funded_ms > STALE_FUNDING_MS:
                return []
            values["next_funding_time_ms"] = funded_ms + FUNDING_STEP_MS if funded_ms <= sent_ms else funded_ms
        elif not (interest or any(values.get(name) for name in ("mark_price", "index_price", "funding_rate"))):
            return []
        return [
            ticker_row(
                venue=self.name,
                symbol=symbol,
                local_receive_ts_ns=received_ns,
                local_receive_mono_ns=mono_ns,
                exchange_system_ts_ns=sent_ms * 1_000_000,
                message_type="snapshot" if snapshot else "delta",
                values=values,
            )
        ]


def _message(op: str, channel: str, ident: int) -> str:
    return json.dumps({"type": op, "channel": f"{channel}/{ident}"}, separators=(",", ":"))


def _levels(raw: Any) -> list[list[str]]:
    """`[{"price": text, "size": text}, ...]` as the tape's levels, the venue's text kept; None is no level."""

    levels = []
    for level in raw or ():
        price, size = level["price"], level["size"]
        if type(price) is not str or type(size) is not str:
            raise ValueError(f"a Lighter level that is not decimal text: {level!r}")
        if not (0.0 < float(price) < INFINITY and 0.0 <= float(size) < INFINITY):
            raise ValueError(f"a Lighter level out of range: {level!r}")
        levels.append([price, size])
    return levels


def _side(raw: Any) -> list[list[str]]:
    """The best level of one side; none where the venue states none, or states it as zero."""

    if not raw or not float(raw.get("price") or 0) or not float(raw.get("size") or 0):
        return []
    return _levels([raw])


def _number(stats: Mapping[str, Any], field: str, *, signed: bool = False) -> float | None:
    raw = stats.get(field)
    if raw is None or raw == "":
        return None
    number = float(raw)
    if not (-INFINITY < number < INFINITY) or (number < 0 and not signed):
        raise ValueError(f"Lighter stats with {field} {raw!r}")
    return number


SPEC = VenueSpec(
    name="lighter",
    markets=("perp",),
    adapter=LighterAdapter,
    book_chain=CHAIN_LINKED,
    tardis_exchange="lighter",
    tardis_book_depth=FULL_BOOK,
    tardis_instruments=tardis_instruments,
)
