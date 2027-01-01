"""Every venue the tape knows, one `VenueSpec` each. Nothing outside a venue's
own module branches on a venue's name: config, coverage, the book rebuild and
the Tardis export read what differs from its spec.

Adding a venue is a module `market_tape/venues/<name>.py` that exports `SPEC`
and an adapter (`market_tape.venues.VenueAdapter`), a line in `MODULES`, and
its recorded frames under `tests/market_tape/venue_frames/<name>.jsonl`, which
the contract tests (`tests/market_tape/test_venue_contract.py`) then hold it
to. A venue module is imported when its spec is first asked for.

`book_chain` says how a book's delta follows the row before it:

| Chain | A delta applies when | A gap is mended by |
| --- | --- | --- |
| `consecutive` | `update_id` is one past the last (Bybit) | the venue's next snapshot, which a re-subscribe brings |
| `linked` | `previous_update_id` is the last `update_id` | the venue's next snapshot, which a re-subscribe brings |
| `snapshot_lane` | `previous_update_id` is the last `update_id`, the first one after a snapshot spanning its id (Binance) | a REST snapshot, which lands behind the deltas it covers |
| `whole` | never: every row is the whole book | nothing to mend |
"""

from __future__ import annotations

import importlib
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import cache
from typing import Any

CHAIN_CONSECUTIVE = "consecutive"
CHAIN_LINKED = "linked"
CHAIN_SNAPSHOT_LANE = "snapshot_lane"
CHAIN_WHOLE = "whole"
BOOK_CHAINS = (CHAIN_CONSECUTIVE, CHAIN_LINKED, CHAIN_SNAPSHOT_LANE, CHAIN_WHOLE)

#: Venue name, as a config and every row state it: the module that holds its `SPEC`.
MODULES: Mapping[str, str] = {
    "bybit": "market_tape.venues.bybit",
    "binance": "market_tape.venues.binance",
    "lighter": "market_tape.venues.lighter",
    "okx": "market_tape.venues.okx",
    "bitget": "market_tape.venues.bitget",
    "hyperliquid": "market_tape.venues.hyperliquid",
}
VENUES = tuple(MODULES)


@dataclass(frozen=True, slots=True)
class VenueSpec:
    """What the rest of the package needs to know of one venue."""

    name: str
    markets: tuple[str, ...]
    #: `adapter(market=..., ws_url=..., rest_url=...)` builds the venue's `VenueAdapter`.
    adapter: Callable[..., Any]
    book_chain: str
    #: Tardis's exchange id for this venue's market.
    tardis_exchange: str
    #: The depth of the book rows that become Tardis's `incremental_book_L2`; 0 is the whole book.
    tardis_book_depth: int
    #: The venue's raw instrument table (`fetch_tables()["instruments"]`) as
    #: tape symbol: Tardis `InstrumentInfo` object, its values as of that table.
    #: Its `id` is how Tardis spells the symbol in a file name and a `symbol`
    #: column; a venue without this hook is spelled as its tape symbols are.
    tardis_instruments: Callable[[Iterable[Mapping[str, Any]]], dict[str, dict[str, Any]]] | None = None
    #: No stamp tells two connections' copies of a ticker from two tickers: the venue puts
    #: none on it, or each connection its own. It is known by what it says
    #: (`market_tape/merge.py`, `market_tape/parity.py`).
    ticker_by_content: bool = False
    #: What a tape symbol of this venue looks like, upper case, whole match.
    symbol_pattern: str = r"[A-Z0-9]+"

    def __post_init__(self) -> None:
        if self.book_chain not in BOOK_CHAINS:
            raise ValueError(f"{self.name}: book_chain {self.book_chain!r} is none of {BOOK_CHAINS}")


def spec_of_exchange(exchange: str) -> VenueSpec | None:
    """The venue Tardis calls `exchange`, if the tape knows it."""

    return next((spec for spec in map(venue_spec, VENUES) if spec.tardis_exchange == exchange), None)


@cache
def venue_spec(name: str) -> VenueSpec:
    if name not in MODULES:
        raise ValueError(f"unknown venue {name!r}; venues are {', '.join(VENUES)}")
    spec = importlib.import_module(MODULES[name]).SPEC
    if spec.name != name:
        raise ValueError(f"{MODULES[name]} states the spec of {spec.name!r}, not {name!r}")
    return spec


def book_chain(venue: str) -> str:
    """The chain rule of `venue`'s books. A venue no module records (a converted
    root's) is read by update ids one apart, as its writer numbered them."""

    return venue_spec(venue).book_chain if venue in MODULES else CHAIN_CONSECUTIVE
