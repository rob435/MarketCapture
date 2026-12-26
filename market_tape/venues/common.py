"""What the OKX, Bitget and Hyperliquid adapters share.

All three record public streams only: a book, trades, a ticker and, where the
venue publishes one, a liquidation stream. None needs a REST side lane, and
each reads its instrument tables with plain unauthenticated requests.

**A frame is taken whole or refused.** A field the row cannot do without
(`frame["seqId"]`, a side, a stamp) that is missing or unreadable raises, the
recorder counts the frame as malformed, and the adapter's state is as it was
before the frame: every normalizer reads all it needs before it moves a chain.
A ticker field is the exception the venues themselves make: absent, null or
blank it is one the venue did not state, and it is left out of the row.

**Of any one topic an adapter reads one connection's frames.** The book chains,
and the message OKX replays after a subscribe, are the subscription's: a topic
that rides two connections needs an adapter for each.
"""

from __future__ import annotations

import json
import threading
import urllib.request
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

from market_tape.config import ConfigError, Feed
from market_tape.schema import Number, kept_number
from market_tape.venues import Emit
from market_tape.venues.asked import Asked

SIDES = {"buy": "Buy", "sell": "Sell"}
#: The position a liquidating order closes: a sell closes a long.
CLOSED_POSITION = {"buy": "Sell", "sell": "Buy"}
STREAM_FEEDS = ("book", "trades", "ticker", "liquidations")


def fetch_json(url: str, body: Mapping[str, Any] | None = None, timeout: float = 20.0) -> Any:
    """The JSON answer of a GET, or of a POST of `body`."""

    headers = {"User-Agent": "market-tape"}
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=headers), timeout=timeout) as response:
        return json.loads(response.read())


def number(value: Any) -> Number | None:
    """A ticker field as a row keeps it: None where the venue states none,
    refused where it is no finite number."""

    return None if value is None or value == "" else kept_number(value, "a field")


def positive(value: Any) -> Number | None:
    """A price: these venues write one they do not have as `0` or blank."""

    kept = number(value)
    return kept if kept is not None and float(kept) > 0 else None


def non_negative(value: Any) -> Number | None:
    kept = number(value)
    return kept if kept is not None and float(kept) >= 0 else None


def stated(data: Mapping[str, Any], fields: Mapping[str, str]) -> dict[str, Number]:
    """The `fields` (venue name to tape name) that `data` states."""

    values: dict[str, Number] = {}
    for venue_name, tape_name in fields.items():
        value = number(data.get(venue_name))
        if value is not None:
            values[tape_name] = value
    return values


def table_numbers(rows: Iterable[Mapping[str, Any]], name: str, field: str) -> dict[str, float]:
    """`field` of each table row that states it, under the row's `name` in the tape's upper case."""

    found = {str(row[name]).upper(): number(row.get(field)) for row in rows}
    return {symbol: float(value) for symbol, value in found.items() if value is not None}


def stamp_ns(ms: Any) -> int:
    """A venue's millisecond stamp in nanoseconds; one that is missing, zero or no integer is refused."""

    stamp = int(ms)
    if stamp <= 0:
        raise ValueError(f"no stamp: {ms!r}")
    return stamp * 1_000_000


def levels(raw: Iterable[Any]) -> list[list[str]]:
    """Price and size of each level in the venue's own text, whatever else a level carries."""

    return [[level[0], level[1]] for level in raw]


def batches(items: list[Any], size: int) -> Iterator[list[Any]]:
    return (items[start : start + size] for start in range(0, len(items), size))


class StreamAdapter:
    """The half of a `VenueAdapter` that is the same for a venue recorded from
    public streams alone. A subclass gives the names below, its topics, its
    subscription frames, its tables and `normalize`."""

    name: str
    markets: tuple[str, ...]
    default_ws_url: str
    default_rest_url: str
    max_topics_per_connection: int | None = None
    #: The level counts it offers, and the topic prefix of each.
    book_channels: Mapping[int, str]
    #: Those of `book_channels` that are a snapshot and then changes: a
    #: re-subscribe anchors them. The rest are whole in every push, and so is
    #: every ticker push of these venues for the fields its channel carries.
    chained_channels: tuple[str, ...]
    #: Why a feed of `STREAM_FEEDS` cannot be had, where one cannot.
    missing_feeds: Mapping[str, str] = {}

    def __init__(self, *, market: str | None = None, ws_url: str | None = None, rest_url: str | None = None) -> None:
        self.market = market if market is not None else self.markets[0]
        if self.market not in self.markets:
            raise ConfigError(f"the {self.name} recorder records {', '.join(self.markets)}, not market {market!r}")
        self.ws_url = ws_url or self.default_ws_url
        self.rest_url = rest_url or self.default_rest_url
        #: What this adapter's connection was asked for and the venue has not granted.
        self.asked = Asked()

    def validate_feeds(self, feeds: Iterable[Feed]) -> None:
        for feed in feeds:
            if feed.name in self.missing_feeds:
                raise ConfigError(f"{self.name}: {self.missing_feeds[feed.name]}; drop the {feed.text} feed")
            if feed.name not in STREAM_FEEDS:
                offered = [name for name in STREAM_FEEDS if name not in self.missing_feeds]
                raise ConfigError(f"the {self.name} recorder offers {', '.join(offered)}, not {feed.text}")
            if feed.name == "book" and feed.levels not in self.book_channels:
                offered = [f"book:{depth}" for depth in self.book_channels]
                raise ConfigError(f"{self.name} offers {', '.join(offered)}, not {feed.text}")

    def connection_group(self, topic: str) -> str:
        return ""

    def connection_url(self, topics: list[str]) -> str:
        return self.ws_url

    def anchored_topics(self, topics: Iterable[str]) -> list[str]:
        return [topic for topic in topics if topic.partition(":")[0] in self.chained_channels]

    def subscribe_messages(self, topics: list[str]) -> list[str]:
        self.asked.ask(topics)
        return self.requests("subscribe", topics)

    def add_messages(self, topics: list[str]) -> list[str]:
        return self.subscribe_messages(topics)

    def overdue_topics(self, seconds: float) -> dict[str, tuple[int, bool]]:
        return self.asked.overdue(seconds)

    def lane_status(self) -> dict[str, Any]:
        return {"subscriptions": self.asked.status()}

    def remove_messages(self, topics: list[str]) -> list[str]:
        self.asked.forget(topics)
        return self.requests("unsubscribe", topics)

    def requests(self, operation: str, topics: list[str]) -> list[str]:
        raise NotImplementedError

    def start_lanes(
        self, feeds_by_symbol: Mapping[str, tuple[Feed, ...]], emit: Emit, stop: threading.Event
    ) -> list[threading.Thread]:
        return []


class Chain:
    """One book topic's place in its venue's numbering."""

    __slots__ = ("last", "based")

    def __init__(self) -> None:
        self.last = 0
        self.based = False

    def follows(self, previous: int) -> bool:
        return self.based and previous == self.last

    def take(self, update_id: int, *, based: bool) -> None:
        self.last = update_id
        self.based = based
