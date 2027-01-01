"""Export days of tape as Tardis's day files, for a reader that takes Tardis's downloads.

```text
<out>/<exchange>/<type>/<YYYY-MM-DD>/<SYMBOL>.csv.gz     one file per type, UTC day and symbol
<out>/<exchange>/trades_lean/<YYYY-MM-DD>/<SYMBOL>.parquet   `trades` without exchange, symbol and id
<out>/<exchange>/manifest.jsonl                          a receipt per file: path, bytes, sha256, rows, header
<out>/<exchange>/exports.jsonl                           a line per exported symbol-day: its hours, rows, counts, holes
<out>/<exchange>/_exports/<YYYY-MM-DD>.json              the types of that day this wrote, and whether each is whole
<out>/<exchange>/_plans/<YYYY-MM-DD>.json                the symbols recorded that day, by type
<out>/<exchange>/_receipts/<type>/<YYYY-MM-DD>.tsv       size and name of a whole day's files
```

`<exchange>` is Tardis's name for the venue (its spec's `tardis_exchange`): `bybit`, and
`binance-futures` for Binance USD-M. A file is named, and its `symbol` column spelled, by
Tardis's id for the symbol in capitals (the spec's `tardis_instruments` over the day's
instrument tables; the tape's own symbol where no table names it). The headers are Tardis's
documented ones (`COLUMNS`), every time is microseconds since the epoch, `timestamp` the
venue's stamp and `local_timestamp` the recorder's receive stamp, and a day holds the rows of
its 24 hour directories. `liquidity-migration`'s `ec convert tardis [--venue binance] --root
<out>` reads the result as it reads a Tardis download; its module doc
(`engine/ec-research/src/convert/tardis.rs`) is the contract this follows, and Tardis's own
client the oracle its values are held to (`tests/market_tape/fixtures/tardis_oracle`).

| Type | From the tape | Rule |
| --- | --- | --- |
| `incremental_book_L2` | book rows of one depth (`--book-depth`; the spec's `tardis_book_depth` by default) | A snapshot row is a run of `is_snapshot=true` rows, a delta a run of `false` rows. A REST snapshot (Binance) takes in the diffs held for it, as Tardis's does: one run stating the book they leave, stamped with its own time (`T`) |
| `quotes`, `book_snapshot_5`, `book_snapshot_25` | the same rows, the book rebuilt | A row each time one of the best 1, 5 or 25 levels a side changed. Where a message leaves the best bid at or over the best ask, the levels it overlaps are taken off the other side, as Tardis's are |
| `book_ticker` | book rows of depth 1 (Bybit `orderbook.1`, Binance `bookTicker`) | One row per top of book the venue pushed; an empty side is empty columns |
| `trades`, `trades_lean` | `public_trade` | `timestamp` is the trade's own time, `side` the taker's. The lean file (needs polars) holds floats and each trade id once |
| `derivative_ticker` | `ticker` | A row carries every field the day has stated so far and is written when one of them changed in value. `timestamp` is the newest the venue has sent; a REST poll (Binance's open interest) does not move it. A price that is not above zero is none. `predicted_funding_rate` is empty (neither venue states one) |
| `liquidations` | `liquidation` | `side` is the liquidating order's: a liquidated long (`position_side` `Buy`) is `sell`. `price` is the average it filled at where the venue states one (Binance), as Tardis's files have since 2026-12-29 |

A price or size is the venue's own decimal text, digit for digit: `95412.40` where Tardis, which
passes it through a double, writes `95412.4`. A value the tape holds as a number (trades and
tickers of schema 2 and before) is written as its shortest decimal that reads back the same,
never in exponent form.

**Where this differs from a Tardis file, on purpose:**

* A book that lost its chain (`market_tape.registry`, `book_chain`) writes nothing until the next
  snapshot re-bases it. Tardis writes on, and its reader cannot tell.
* Binance's hourly REST snapshot re-bases a book that is whole, so there is a run of snapshot rows
  an hour, not one a connection: it states the levels the price has drifted to since the last,
  which no diff has. Rows Tardis writes before a file's first snapshot, for a reader to skip, are
  left out.
* No snapshot run passes `SNAPSHOT_LEVELS`, the most the converter's record holds: the diffs that
  would take it past that follow it as their own messages.

**A day opens whole.** Where the source holds the hour before midnight, the book is followed
through it, and if the day's first book row is a change that goes on from it, the day begins with
that book as a snapshot, `local_timestamp` at midnight and `timestamp` the last change's: the best
`OPENING_LEVELS` a side. The chain is the proof that nothing was lost across midnight; a day that
opens on a snapshot, or on a change that does not go on, needs or gets none. The line in
`exports.jsonl` states it (`opened`).

A day's file never states a `local_timestamp` behind the row before it or outside its day: the
tape's rows already run in receive order within a symbol, and a stamp that still falls outside (an
hour's first row read a moment before the boundary, a held diff) is moved to the bound and
counted (`restamped`). A symbol recorded for a type that pushed nothing all day leaves an empty
gzip, as Tardis serves one. Each file is written as `.part`, renamed when whole, and receipted
after; the gzip stream carries no clock, so the same tape exports to the same bytes.

**What is whole, and who wrote it.** A day is exported only when the source holds all 24 of its
hours finished, unless `allow_partial`: an hour is not while it lasts, while one of its segments is
open, or while it waits to be rebuilt from the journal (`market_tape/load.py`). A part that holds
such an hour names it (`unfinished_hours`), leaves it out of `hours`, and is cut again by every run. The recorder's coverage records say who was recorded for what and
when it was not (`market_tape/coverage.py`): the first is the day's plan, the second the `holes`
of each symbol's line. A type's day is whole when all 24 hours are there, each with a coverage
record, and every symbol of the plan is exported; only then is its receipt written, and only over
hours that all have a record is a plan. `_receipts/trades` names the lean files, which is where
its reader looks, so it is written with `trades_lean`. A type of a day whose files are there and
are not claimed in `_exports` is another producer's: it is left alone whatever was asked, and
named in the log. A symbol-day already in `exports.jsonl` with the hours the source holds now is
skipped unless `overwrite`.

`grouped` adds Tardis's `PERPETUALS` file of `trades`, `derivative_ticker` and `liquidations`:
every perpetual's rows in `local_timestamp` order. `ec convert` reads any file of a day as a
symbol, so leave it out of a root that is converted.
"""

from __future__ import annotations

import contextlib
import fcntl
import gzip
import hashlib
import heapq
import json
import logging
import os
import re
import zlib
from bisect import bisect_left
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import IO, Any

from market_tape.coverage import build_ledger
from market_tape.jsonfast import loads as fast_loads
from market_tape.load import (
    BLOCK_SUFFIX,
    META,
    Member,
    Source,
    TapeRowError,
    iter_rows,
    iter_snapshots,
    member_stream,
    open_source,
)
from market_tape.registry import CHAIN_LINKED, CHAIN_SNAPSHOT_LANE, CHAIN_WHOLE, VENUES, VenueSpec, venue_spec
from market_tape.schema import (
    KIND_BOOK_DELTA,
    KIND_BOOK_SNAPSHOT,
    KIND_LIQUIDATION,
    KIND_TICKER,
    KIND_TRADE,
    SNAPSHOT_INSTRUMENTS,
)

__all__ = [
    "COLUMNS",
    "DEFAULT_TYPES",
    "GROUPED",
    "TYPES",
    "ExportError",
    "day_range",
    "export_days",
    "export_symbol_day",
]

logger = logging.getLogger(__name__)


def _snapshot_columns(depth: int) -> tuple[str, ...]:
    cells = (f"{side}[{level}].{value}" for level in range(depth) for side in ("asks", "bids") for value in ("price", "amount"))
    return ("exchange", "symbol", "timestamp", "local_timestamp", *cells)


#: Tardis's documented header of each type (docs.tardis.dev/downloadable-csv-files/data-types,
#: api.tardis.dev/v1/dataset-schemas), and the columns of the lean trades file.
COLUMNS: Mapping[str, tuple[str, ...]] = {
    "incremental_book_L2": ("exchange", "symbol", "timestamp", "local_timestamp", "is_snapshot", "side", "price", "amount"),
    "book_ticker": ("exchange", "symbol", "timestamp", "local_timestamp", "ask_amount", "ask_price", "bid_price", "bid_amount"),
    "trades": ("exchange", "symbol", "timestamp", "local_timestamp", "id", "side", "price", "amount"),
    "derivative_ticker": (
        "exchange",
        "symbol",
        "timestamp",
        "local_timestamp",
        "funding_timestamp",
        "funding_rate",
        "predicted_funding_rate",
        "open_interest",
        "last_price",
        "index_price",
        "mark_price",
    ),
    "liquidations": ("exchange", "symbol", "timestamp", "local_timestamp", "id", "side", "price", "amount"),
    "quotes": ("exchange", "symbol", "timestamp", "local_timestamp", "ask_amount", "ask_price", "bid_price", "bid_amount"),
    "book_snapshot_5": _snapshot_columns(5),
    "book_snapshot_25": _snapshot_columns(25),
    "trades_lean": ("timestamp", "local_timestamp", "buy", "price", "amount"),
}
TYPES: tuple[str, ...] = tuple(COLUMNS)
#: What is exported when no type is named: the ones the research archive is converted from.
DEFAULT_TYPES = ("incremental_book_L2", "book_ticker", "trades", "derivative_ticker", "liquidations")
LEAN = "trades_lean"
#: The types cut from the rebuilt book, and the levels a side each tracks.
BOOK_DEPTHS: Mapping[str, int] = {"quotes": 1, "book_snapshot_5": 5, "book_snapshot_25": 25}
#: Tardis's id for the file of every perpetual together, and the types it has one of.
GROUPED = "PERPETUALS"
GROUPED_TYPES = ("trades", "derivative_ticker", "liquidations")
#: Files one merge holds open; more are merged in turns.
MERGE_FILES = 200
BOOK_KINDS = (KIND_BOOK_SNAPSHOT, KIND_BOOK_DELTA)
#: The tape kinds each type is cut from; a read asks for no others.
KINDS: Mapping[str, tuple[str, ...]] = {
    "incremental_book_L2": BOOK_KINDS,
    "book_ticker": BOOK_KINDS,
    "trades": (KIND_TRADE,),
    "derivative_ticker": (KIND_TICKER,),
    "liquidations": (KIND_LIQUIDATION,),
    "quotes": BOOK_KINDS,
    "book_snapshot_5": BOOK_KINDS,
    "book_snapshot_25": BOOK_KINDS,
    "trades_lean": (KIND_TRADE,),
}
#: `derivative_ticker`'s value columns, the tape's ticker field each is, and
#: what a value of it must be to be one: any number, not below zero, above zero.
TICKER_COLUMNS: tuple[tuple[str, str, str], ...] = (
    ("funding_timestamp", "next_funding_time_ms", "above"),
    ("funding_rate", "funding_rate", "any"),
    ("open_interest", "open_interest", "not below"),
    ("last_price", "last_price", "above"),
    ("index_price", "index_price", "above"),
    ("mark_price", "mark_price", "above"),
)
#: Diffs held while a book waits for a REST snapshot it can chain onto, and
#: applied ones kept so a snapshot landing on a based book can be: the snapshot
#: lane bases a cold universe in eleven minutes, and `@depth@0ms` pushes tens a second.
HELD_DIFFS = 48_000
RECENT_DIFFS = 6_000
#: Levels, both sides together, one snapshot run may state: the converter's
#: record is 64 KiB of 16-byte levels.
SNAPSHOT_LEVELS = 4_000
OPENING_LEVELS = 2_000
#: Decimal places a price is ordered by, exactly.
PRICE_DECIMALS = 24
#: With zlib's `Z_FILTERED`, which costs these files what level 6 alone does in
#: size and half of it in time.
GZIP_LEVEL = 4
US_PER_DAY = 86_400_000_000


class ExportError(RuntimeError):
    """A day that cannot be exported as asked."""


class _Unplain(ValueError):
    """Text the quick reading took for a plain number is not one."""


def day_range(start: str, end: str) -> list[str]:
    """Days from start to end as `YYYY-MM-DD`; end is exclusive, and end == start means that one day."""

    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if last < first:
        raise ValueError(f"end {end!r} is before start {start!r}")
    if last == first:
        return [first.isoformat()]
    return [(first + timedelta(days=offset)).isoformat() for offset in range((last - first).days)]


def _hours_of(day: str) -> list[str]:
    return [f"{day}T{index:02d}" for index in range(24)]


# --------------------------------------------------------------------- text

# The tape's bytes are read, and the files' written, as latin-1 text: one
# character a byte, whatever the bytes, and `str` is quicker than `bytes` at
# everything done to it here.


def _latin(text: str) -> str:
    """A name or an id as the bytes the tape holds it in, one character each."""

    return text if text.isascii() else text.encode().decode("latin-1")


def _text(value: Any) -> str:
    """A number as decimal text: the tape's own where it is text, the shortest
    decimal that reads back the same where it is a float, never an exponent."""

    if isinstance(value, str):
        return format(Decimal(value), "f") if "e" in value or "E" in value else value
    if value is None:
        return ""
    if isinstance(value, bool):
        raise ValueError(f"a flag is no number: {value!r}")
    if isinstance(value, int):
        return str(value)
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError(f"not a finite number: {value!r}")
    text = repr(value)
    if "e" in text or "E" in text:
        text = format(Decimal(text), "f")
    if text.endswith(".0"):
        text = text[:-2]
    return text


@lru_cache(maxsize=1 << 16)
def _plain(text: str) -> str:
    """One spelling a value: `1.50` and `1.5` are the same number."""

    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text


def _stamp(us: int) -> str:
    """Microseconds as the sixteen digits every stamp of 2001 to 2286 has, so
    two stamps compare as text; one outside is outside any day, on its side."""

    return f"{min(max(us, 0), 9_999_999_999_999_999):016d}"


def _zero(amount: str) -> bool:
    return not amount.strip("0.")


@lru_cache(maxsize=1 << 17)
def _price_key(price: str) -> int:
    """A price's place in the book, exactly: a whole number of 10^-`PRICE_DECIMALS`."""

    whole, _, fraction = price.partition(".")
    if len(fraction) > PRICE_DECIMALS:
        raise ExportError(f"price {price} has more than {PRICE_DECIMALS} decimals")
    try:
        return int(whole + fraction.ljust(PRICE_DECIMALS, "0"))
    except ValueError as exc:
        raise _Unplain(f"price {price!r} is no plain number") from exc


# -------------------------------------------------------------------- files


class _Hashed:
    """A file that takes the digest and the length of what is written to it."""

    def __init__(self, path: Path) -> None:
        self.handle = path.open("wb")
        self.digest = hashlib.sha256()
        self.size = 0

    def write(self, data: bytes) -> int:
        self.digest.update(data)
        self.size += len(data)
        return self.handle.write(data)

    def flush(self) -> None:
        self.handle.flush()

    def close(self) -> None:
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()


class _Gzip:
    """A gzip stream that owns its file. Its header carries no name and no
    clock, so the same rows are the same bytes."""

    def __init__(self, path: Path) -> None:
        self.under = _Hashed(path)
        self.stream = zlib.compressobj(GZIP_LEVEL, zlib.DEFLATED, 16 + zlib.MAX_WBITS, zlib.DEF_MEM_LEVEL, zlib.Z_FILTERED)

    def write(self, data: bytes) -> None:
        self.under.write(self.stream.compress(data))

    def close(self) -> None:
        try:
            self.under.write(self.stream.flush())
        finally:
            self.under.close()


class _Out:
    """One type's day file of one symbol, opened at its first row. A row opens
    with `prefix`: the end of the line before it, then `exchange,symbol,`.
    Rows are appended to `lines` and written by `flush`, which turns what
    stands between a level's price and amount (`CELL`) into the comma it is."""

    def __init__(self, path: Path, data_type: str, prefix: str, floor_us: int) -> None:
        self.path = path
        self.part = path.with_name(path.name + ".part")
        self.data_type = data_type
        self.prefix = "\n" + prefix
        self.lines: list[str] = []
        self.rows = 0
        #: What every row holds as many of. `incremental_book_L2`: one `CELL`.
        #: Any other file: a comma less than its columns. A file of a book's
        #: levels: no `e` or `E` but those of its prefix and of `true` or `false`.
        self.levels = data_type == "incremental_book_L2"
        self.commas = len(COLUMNS[data_type]) - 1
        self.letters: tuple[int, int] | None = None
        if KINDS[data_type] == BOOK_KINDS:
            self.letters = (prefix.count("e") + self.levels, prefix.count("E"))
        self.restamped = 0
        self.ceiling = _stamp(floor_us + US_PER_DAY - 1)
        #: The stamp of the row before, the day's first instant before any.
        self.last = _stamp(floor_us)
        self.handle: _Gzip | None = None

    def local(self, local: str) -> str:
        """`local` held inside the day and never behind the row before it."""

        if self.last <= local <= self.ceiling:
            self.last = local
            return local
        self.restamped += 1
        self.last = min(max(local, self.last), self.ceiling)
        return self.last

    def flush(self) -> None:
        if not self.lines:
            return
        text = "".join(self.lines)
        self.lines.clear()
        rows = text.count("\n")
        if self.levels:
            packed, text = text, text.replace(CELL, ",")
            whole = len(packed) - len(text) == rows * (len(CELL) - 1)
        else:
            whole = text.count(",") == rows * self.commas
        if self.letters is not None:
            whole &= text.count("e") == rows * self.letters[0] and text.count("E") == rows * self.letters[1]
        if not whole or '"' in text:
            raise _Unplain(f"{self.path}: a row of {self.data_type} holds a value that is no plain number or name")
        self.rows += rows
        if self.handle is None:
            self._open().write(",".join(COLUMNS[self.data_type]).encode())
        self.handle.write(text.encode("latin-1"))  # type: ignore[union-attr]  # opened above

    def _open(self) -> _Gzip:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = _Gzip(self.part)
        return self.handle

    def finish(self, *, empty: bool) -> dict[str, Any] | None:
        """Close and rename the file; its receipt, or None when it took no row
        and is not to be left `empty`, as Tardis serves a stream that said nothing."""

        self.flush()
        if self.handle is None and not empty:
            return None
        handle = self.handle or self._open()
        self.handle = None
        if self.rows:
            handle.write(b"\n")
        handle.close()
        os.replace(self.part, self.path)
        return _receipt(self.data_type, handle.under.size, handle.under.digest.hexdigest(), self.rows)

    def discard(self) -> None:
        handle, self.handle = self.handle, None
        try:
            if handle is not None:
                handle.close()
        finally:
            self.part.unlink(missing_ok=True)


def _receipt(data_type: str, size: int, sha256: str, rows: int) -> dict[str, Any]:
    """What Tardis's reader keeps of a file it fetched: the first twelve columns, none of an empty file."""

    header = list(COLUMNS[data_type][:12]) if rows else []
    return {"type": data_type, "bytes": size, "sha256": sha256, "rows": rows, "header": header}


class _Lean(_Out):
    """`trades` as the parquet file `research/data/tardis/lean.py` rewrites a fetched one to:
    floats, the taker's side as `buy` (null where unknown), a trade id's first row alone."""

    def __init__(self, path: Path, data_type: str, prefix: str, floor_us: int) -> None:
        super().__init__(path, data_type, prefix, floor_us)
        self.columns: tuple[list[int], list[int], list[bool | None], list[float], list[float]] = ([], [], [], [], [])
        self.seen: set[str] = set()

    def take(self, venue: str, local: str, ident: str, side: str, price: str, amount: str) -> None:
        if ident:
            if ident in self.seen:
                return
            self.seen.add(ident)
        stamps, received, buys, prices, amounts = self.columns
        stamps.append(int(venue))
        received.append(int(local))
        buys.append({"buy": True, "sell": False}.get(side))
        prices.append(float(price))
        amounts.append(float(amount))
        self.rows += 1

    def finish(self, *, empty: bool) -> dict[str, Any] | None:
        if not self.rows and not empty:
            return None
        import polars as pl

        types = (pl.Int64, pl.Int64, pl.Boolean, pl.Float64, pl.Float64)
        frame = pl.DataFrame(dict(zip(COLUMNS[LEAN], self.columns)), schema=dict(zip(COLUMNS[LEAN], types)))
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with contextlib.closing(_Hashed(self.part)) as under:
            frame.write_parquet(under, compression="zstd", compression_level=9, statistics=False)  # type: ignore[arg-type]
        os.replace(self.part, self.path)
        return _receipt(self.data_type, under.size, under.digest.hexdigest(), self.rows)


# ------------------------------------------------------------------ the book

#: Between two levels, and between a level's price and size, in a side's packed
#: text: the JSON of a tape row's levels without its outermost `["` and `"]`.
LEVEL = '"],["'
CELL = '","'


def _pairs(side: str) -> Iterator[list[str]]:
    """A packed side's levels, `[price, size]` each."""

    if side:
        for level in side.split(LEVEL):
            yield level.split(CELL)


def _pack(levels: Iterable[Sequence[Any]]) -> str:
    return LEVEL.join(f"{_text(price)}{CELL}{_text(amount)}" for price, amount in levels)


#: Takes a message: snapshot or not, venue and receive stamp, packed bids and asks.
Sink = Callable[[bool, str, str, str, str], None]
#: A diff kept: its ids (`update_id`, `previous_update_id`, `first_update_id`), whether
#: the recorder flagged a gap before it, its stamps and its packed bids and asks.
Diff = tuple[int, int, int, bool, str, str, str, str]


class _Chain:
    """One symbol's book of one depth, message by message.

    The chain rule is `market_tape.book.Book`'s, kept here without the levels:
    this passes messages on, and needs to know only whether each one still
    describes the venue's book."""

    def __init__(self, chain: str, sinks: Sequence[Sink]) -> None:
        self.rest_based = chain == CHAIN_SNAPSHOT_LANE
        self.linked = chain == CHAIN_LINKED
        self.whole = chain == CHAIN_WHOLE
        self.sinks = sinks
        self.based = False
        self.last_update_id = 0
        #: REST-based: the snapshot's id while its first diff is still awaited, else 0.
        self.awaiting = 0
        self.held: deque[Diff] = deque(maxlen=HELD_DIFFS)
        self.recent: deque[Diff] = deque(maxlen=RECENT_DIFFS)
        self.unbased_rows = 0
        self.stale_snapshots = 0
        #: The book as midnight found it, until the day's first message shows whether it still held.
        self.opening: _Opening | None = None

    def turn_to(self, sinks: Sequence[Sink], opening: _Opening | None) -> None:
        """Midnight: the chain goes on, what it says goes to the new day's `sinks`."""

        self.sinks = sinks
        self.opening = opening if self.based else None
        self.unbased_rows = self.stale_snapshots = 0

    def take(
        self, snapshot: bool, update_id: Any, previous: Any, first: Any, gap: bool, venue: str, engine: str, local: str, bids: str, asks: str
    ) -> None:
        """One book row: its ids as numbers or the digits of one, its stamps, its packed sides."""

        update_id = int(update_id)
        if self.rest_based:
            if snapshot:
                self._rest_snapshot(update_id, engine, local, bids, asks)
            else:
                self._diff((update_id, int(previous), int(first), gap, venue, local, bids, asks))
            return
        if snapshot:
            self.based = True
        elif not self.based or gap or self.whole or (
            int(previous) != self.last_update_id if self.linked else update_id != self.last_update_id + 1
        ):
            self.based = False
            self.unbased_rows += 1
            return
        self.last_update_id = update_id
        if self.opening is not None:
            self._open(snapshot)
        for sink in self.sinks:
            sink(snapshot, venue, local, bids, asks)

    # A REST snapshot is read while the diffs flow, so it lands after diffs it
    # does not cover and may be older than the newest.

    def _rest_snapshot(self, snapshot_id: int, engine: str, local: str, bids: str, asks: str) -> None:
        later = [diff for diff in (self.recent if self.based else self.held) if diff[0] >= snapshot_id]
        if later and not (later[0][2] <= snapshot_id or later[0][1] == snapshot_id):
            # Older than every diff that could chain onto it. A based book
            # stays the chain's; an unbased one waits for the next snapshot.
            self.stale_snapshots += 1
            return
        sides = dict(_pairs(bids)), dict(_pairs(asks))
        taken = 0
        last = snapshot_id
        for update_id, previous, _, gap, _, _, *changes in later:
            if taken and (gap or previous != last):
                break
            if sum(map(len, sides)) + sum(side.count(LEVEL) + 1 for side in changes if side) > SNAPSHOT_LEVELS:
                break
            for side, levels in zip(sides, changes):
                for price, amount in _pairs(levels):
                    if _zero(amount):
                        side.pop(price, None)
                    else:
                        side[price] = amount
            last = update_id
            taken += 1
        self.based = True
        self.last_update_id = last
        self.awaiting = 0 if taken else snapshot_id
        self.held.clear()
        self.recent.clear()
        self.recent.extend(later[:taken])
        self._emit(True, engine, local, *(LEVEL.join(price + CELL + amount for price, amount in side.items()) for side in sides))
        for position in range(taken, len(later)):
            diff = later[position]
            if not self._diff((*diff[:5], max(local, diff[5]), *diff[6:])):
                self.held.extend(later[position + 1 :])
                return

    def _diff(self, diff: Diff) -> bool:
        update_id, previous, first, gap, venue, local, bids, asks = diff
        if not self.based:
            if gap:
                # A chain broken here: nothing before it can meet a snapshot.
                self.held.clear()
            self.held.append(diff)
            self.unbased_rows += 1
            return False
        if self.awaiting:
            if update_id < self.awaiting:
                return True
            if not (first <= self.awaiting or previous == self.awaiting):
                return self._lost(diff)
            self.awaiting = 0
        elif gap or previous != self.last_update_id:
            return self._lost(diff)
        self.last_update_id = update_id
        self.recent.append(diff)
        self._emit(False, venue, local, bids, asks)
        return True

    def _lost(self, diff: Diff) -> bool:
        self.based = False
        self.awaiting = 0
        self.held.clear()
        self.recent.clear()
        self.held.append(diff)
        self.unbased_rows += 1
        return False

    def _emit(self, snapshot: bool, venue: str, local: str, bids: str, asks: str) -> None:
        if self.opening is not None:
            self._open(snapshot)
        for sink in self.sinks:
            sink(snapshot, venue, local, bids, asks)

    def _open(self, snapshot: bool) -> None:
        """The day's first message. A change goes on from the book midnight
        found, so that book opened the day; a snapshot needs none before it."""

        opening, self.opening = self.opening, None
        if opening is not None and not snapshot:
            opening.open(self.sinks)


class _Opening:
    """The book followed through the hour before midnight, and how the day opened on it."""

    def __init__(self, hour: str, floor_us: int) -> None:
        self.hour = hour
        self.floor = _stamp(floor_us)
        self.bids: dict[int, str] = {}
        self.asks: dict[int, str] = {}
        self.venue = self.floor
        self.stated: dict[str, Any] | None = None

    def take(self, snapshot: bool, venue: str, local: str, bids: str, asks: str) -> None:
        if snapshot:
            self.bids.clear()
            self.asks.clear()
        for side, levels in ((self.bids, bids), (self.asks, asks)):
            for price, amount in _pairs(levels):
                if _zero(amount):
                    side.pop(_price_key(price), None)
                else:
                    side[_price_key(price)] = price + CELL + amount
        self.venue = venue

    def open(self, sinks: Sequence[Sink]) -> None:
        bids = [self.bids[key] for key in sorted(self.bids, reverse=True)[:OPENING_LEVELS]]
        asks = [self.asks[key] for key in sorted(self.asks)[:OPENING_LEVELS]]
        for sink in sinks:
            sink(True, self.venue, self.floor, LEVEL.join(bids), LEVEL.join(asks))
        self.stated = {
            "hour": self.hour,
            "timestamp": int(self.venue),
            "bids": len(bids),
            "asks": len(asks),
            "left_out": len(self.bids) + len(self.asks) - len(bids) - len(asks),
        }


def _l2_sink(out: _Out) -> Sink:
    """`incremental_book_L2`: a row a level, as the message states it."""

    prefix, append, ceiling = out.prefix, out.lines.append, out.ceiling

    def take(snapshot: bool, venue: str, local: str, bids: str, asks: str) -> None:
        if out.last <= local <= ceiling:
            out.last = local
        else:
            local = out.local(local)
        flag = "true" if snapshot else "false"
        if bids:
            row = f"{prefix}{venue},{local},{flag},bid,"
            append(f"{row}{bids.replace(LEVEL, row)}")
        if asks:
            row = f"{prefix}{venue},{local},{flag},ask,"
            append(f"{row}{asks.replace(LEVEL, row)}")

    return take


class _Rebuilt:
    """The book itself, for the types that state its best levels."""

    def __init__(self, outs: Mapping[int, _Out]) -> None:
        #: Each depth's file, and the levels its last row stated.
        self.outs = sorted(outs.items())
        self.stated = {depth: "" for depth in outs}
        self.deepest = max(outs)
        # A side's levels by place, best first: a bid's place is its price's negative.
        self.cells: tuple[dict[int, str], dict[int, str]] = ({}, {})
        self.places: tuple[list[int], list[int]] = ([], [])

    def take(self, snapshot: bool, venue: str, local: str, bids: str, asks: str) -> None:
        nearest = self._replace(bids, asks) if snapshot else self._change(bids, asks)
        bid_places, ask_places = self.places
        if bid_places and ask_places and -bid_places[0] >= ask_places[0]:
            self._uncross(asks)
            nearest = 0
        if nearest >= self.deepest:
            return
        for depth, out in self.outs:
            if nearest < depth:
                levels = self._quote() if depth == 1 else self._levels(depth)
                if levels != self.stated[depth]:
                    self.stated[depth] = levels
                    out.lines.append(f"{out.prefix}{venue},{out.local(local)},{levels}")

    def _change(self, bids: str, asks: str) -> int:
        """Apply a delta; the place, from the best, of the nearest level it changed."""

        nearest = self.deepest
        for sign, levels, cells, places in ((-1, bids, self.cells[0], self.places[0]), (1, asks, self.cells[1], self.places[1])):
            for price, amount in _pairs(levels):
                place = sign * _price_key(price)
                held = cells.get(place)
                if _zero(amount):
                    if held is None:
                        continue
                    del cells[place]
                    at = bisect_left(places, place)
                    del places[at]
                elif held is None:
                    cells[place] = price + "," + amount
                    at = bisect_left(places, place)
                    places.insert(at, place)
                else:
                    cell = price + "," + amount
                    if cell == held or _same_amount(held, amount):
                        continue
                    cells[place] = cell
                    at = bisect_left(places, place)
                if at < nearest:
                    nearest = at
        return nearest

    def _replace(self, bids: str, asks: str) -> int:
        for side, (sign, levels) in enumerate(((-1, bids), (1, asks))):
            before = self.cells[side]
            cells: dict[int, str] = {}
            for price, amount in _pairs(levels):
                place = sign * _price_key(price)
                if _zero(amount):
                    cells.pop(place, None)
                    continue
                held = before.get(place)
                # A size restated in other digits is no change of it.
                cells[place] = held if held is not None and _same_amount(held, amount) else price + "," + amount
            before.clear()
            before.update(cells)
            self.places[side][:] = sorted(cells)
        return 0

    def _uncross(self, asks: str) -> None:
        """Tardis's rule: the message that crossed the book is right, and the
        other side is missing its deletes. If it stated the best ask, the bids
        at or over it go; otherwise the asks at or under the best bid do."""

        bid_places, ask_places = self.places
        stated_ask = any(_price_key(price) == ask_places[0] for price, _ in _pairs(asks))
        side = 0 if stated_ask else 1
        while bid_places and ask_places and -bid_places[0] >= ask_places[0]:
            del self.cells[side][self.places[side].pop(0)]

    def _levels(self, depth: int) -> str:
        bids, asks = ([cells[place] for place in places[:depth]] for cells, places in zip(self.cells, self.places))
        bids += [","] * (depth - len(bids))
        asks += [","] * (depth - len(asks))
        return ",".join([cell for level in zip(asks, bids) for cell in level])

    def _quote(self) -> str:
        bids, asks = self.places
        bid = self.cells[0][bids[0]] if bids else ","
        ask_price, _, ask_amount = (self.cells[1][asks[0]] if asks else ",").partition(",")
        return f"{ask_amount},{ask_price},{bid}"


def _same_amount(cell: str, amount: str) -> bool:
    held = cell.partition(",")[2]
    return held == amount or _plain(held) == _plain(amount)


class _Top:
    """One symbol's depth-1 book as `book_ticker` rows: the venue's top of book as it pushed it."""

    def __init__(self, out: _Out) -> None:
        self.out = out
        self.bid, self.ask = ",", ","

    def take(self, snapshot: bool, venue: str, local: str, bids: str, asks: str) -> None:
        if snapshot:
            self.bid = self.ask = ","
        for price, amount in _pairs(bids):
            if not _zero(amount):
                self.bid = price + "," + amount
                break
        for price, amount in _pairs(asks):
            if not _zero(amount):
                self.ask = amount + "," + price
                break
        out = self.out
        out.lines.append(f"{out.prefix}{venue},{out.local(local)},{self.ask},{self.bid}")


# ------------------------------------------------------------- the other rows


class _Ticker:
    """One symbol's ticker rows as `derivative_ticker`: the whole state, at each change of it."""

    def __init__(self, out: _Out) -> None:
        self.out = out
        self.state: dict[str, str] = {}
        self.venue_us = 0

    def take(self, row: Mapping[str, Any]) -> None:
        values = row.get("values") or {}
        local_us = int(row["local_receive_ts_ns"]) // 1_000
        if row.get("message_type") != "poll":
            # A poll is ours, not the venue's push: its answer moves a value, never the stamp.
            self.venue_us = max(self.venue_us, int(row.get("exchange_system_ts_ns") or 0) // 1_000)
        state = self.state
        changed = False
        for column, name, must_be in TICKER_COLUMNS:
            value = values.get(name)
            if value is None:
                continue
            text = str(int(value) * 1_000) if column == "funding_timestamp" else _text(value)
            held = state.get(column)
            if held == text or (held is not None and _plain(held) == _plain(text)):
                continue
            if must_be != "any" and (float(text) < 0 or (must_be == "above" and _plain(text) == "0")):
                continue
            state[column] = text
            changed = True
        if not changed:
            return
        get = state.get
        out = self.out
        out.lines.append(
            f"{out.prefix}{self.venue_us or local_us},{out.local(_stamp(local_us))},{get('funding_timestamp', '')},{get('funding_rate', '')},,"
            f"{get('open_interest', '')},{get('last_price', '')},{get('index_price', '')},{get('mark_price', '')}"
        )


class _Trades:
    """`public_trade` rows as `trades` and the lean file, whichever are asked for."""

    def __init__(self, out: _Out | None, lean: _Lean | None) -> None:
        self.out = out
        self.lean = lean

    def take(self, venue: str, local: str, ident: str, side: str, price: str, amount: str) -> None:
        out = self.out
        if out is not None:
            out.lines.append(f"{out.prefix}{venue},{out.local(local)},{ident},{side},{price},{amount}")
        if self.lean is not None:
            self.lean.take(venue, self.lean.local(local), ident, side, price, amount)

    def take_row(self, row: Mapping[str, Any]) -> None:
        venue_us, local_us = _event_stamps(row)
        side = {"Buy": "buy", "Sell": "sell"}.get(str(row.get("side")), "unknown")
        ident = _latin(str(row.get("trade_id") or ""))
        self.take(str(venue_us), _stamp(local_us), ident, side, _text(row.get("price")), _text(row.get("qty")))


def _event_stamps(row: Mapping[str, Any]) -> tuple[int, int]:
    """(`timestamp`, `local_timestamp`) in µs of a row stamped by its event; a
    row the venue did not stamp takes its receive stamp as both."""

    local_us = int(row["local_receive_ts_ns"]) // 1_000
    venue_ns = int(row.get("exchange_ts_ns") or 0) or int(row.get("exchange_system_ts_ns") or 0)
    return (venue_ns // 1_000 if venue_ns else local_us), local_us


def _liquidation(out: _Out, row: Mapping[str, Any]) -> None:
    venue_us, local_us = _event_stamps(row)
    # Tardis states the liquidating order's side: a long is closed by a sell.
    side = {"Buy": "sell", "Sell": "buy"}.get(str(row.get("position_side")), "unknown")
    # Binance states what the order filled at beside its limit, and Tardis writes the first.
    price, amount = _text(row.get("average_price", row.get("bankruptcy_price"))), _text(row.get("qty"))
    out.lines.append(f"{out.prefix}{venue_us},{out.local(_stamp(local_us))},{row.get('liquidation_id') or ''},{side},{price},{amount}")


# ------------------------------------------------------------------ the tape

# The recorder writes a row's keys in its constructor's order without a space
# (`market_tape/schema.py`), so a book or trade line is read by pattern, a block
# of lines at a time, and its numbers never leave their text. A line of any
# other shape (an older tape's sorted keys, a price that is not plain digits)
# is parsed as the JSON it is. A stamp is taken without its nanoseconds. What a
# book's levels hold is not looked at here: a file whose rows then do not add
# up (`_Out.flush`) has the symbol-day read again, every line as JSON.
_LINE = (
    r'(?:\{"kind":"(?:'
    r'orderbook_(s|d)[^"]*","venue":"VENUE","symbol":"SYMBOL","depth":(\d+),'
    r'"local_receive_ts_ns":(\d{16})\d\d\d,"local_receive_mono_ns":[^,]*,'
    r'"exchange_system_ts_ns":(\d{16})\d\d\d,"exchange_engine_ts_ns":(\d{16}|)\d+,'
    r'"bids":\[(?:\["([^a]*)"\])?\],"asks":\[(?:\["([^u]*)"\])?\],'
    r'"update_id":(\d+),"previous_update_id":(\d+),"first_update_id":(\d+),"cross_sequence":[^,]*,"previous_cross_sequence":[^,]*,'
    r'"restart_snapshot":[^,]*,"sequence_gap":(t|f)[^}]*'
    r'|public_trade","venue":"VENUE","symbol":"SYMBOL",'
    r'"local_receive_ts_ns":(\d{16})\d\d\d,"local_receive_mono_ns":[^,]*,"exchange_system_ts_ns":[^,]*,"exchange_ts_ns":(\d{16})\d\d\d,'
    r'"trade_id":"([^"\\\n]*)","price":"([0-9.]+)","qty":"([0-9.]+)","side":"(Buy|Sell)"'
    r')\}|([^\n]*))\n'
)
_KIND = re.compile(r'\{"kind":"([a-z_]+)"').match
#: Bytes of decompressed tape read at once, and rows taken one by one before the files are written on.
READ_BYTES = 1 << 20
READ_ROWS = 10_000


@dataclass(slots=True)
class _Takers:
    """Who takes each kind of row, a book by its depth, and the files they write."""

    outs: Sequence[_Out] = ()
    books: dict[int, Callable[..., None]] = field(default_factory=dict)
    trades: _Trades | None = None
    ticker: Callable[[Mapping[str, Any]], None] | None = None
    liquidations: Callable[[Mapping[str, Any]], None] | None = None

    @property
    def kinds(self) -> set[str]:
        found = set(BOOK_KINDS) if self.books else set()
        for kind, taker in ((KIND_TRADE, self.trades), (KIND_TICKER, self.ticker), (KIND_LIQUIDATION, self.liquidations)):
            if taker is not None:
                found.add(kind)
        return found

    def take(self, row: Mapping[str, Any]) -> None:
        kind = row.get("kind")
        if kind in BOOK_KINDS:
            taker = self.books.get(int(row.get("depth") or 0))
            if taker is not None:
                local = _stamp(int(row["local_receive_ts_ns"]) // 1_000)
                system, engine = (int(row.get(f"exchange_{clock}_ts_ns") or 0) // 1_000 for clock in ("system", "engine"))
                venue = str(system) if system else local
                taker(
                    kind == KIND_BOOK_SNAPSHOT,
                    int(row.get("update_id") or 0),
                    int(row.get("previous_update_id") or 0),
                    int(row.get("first_update_id") or 0),
                    bool(row.get("sequence_gap")),
                    venue,
                    str(engine) if engine else venue,
                    local,
                    _pack(row.get("bids") or ()),
                    _pack(row.get("asks") or ()),
                )
        elif kind == KIND_TRADE and self.trades is not None:
            self.trades.take_row(row)
        elif kind == KIND_TICKER and self.ticker is not None:
            self.ticker(row)
        elif kind == KIND_LIQUIDATION and self.liquidations is not None:
            self.liquidations(row)

    def flush(self) -> None:
        for out in self.outs:
            out.flush()


def _read(source: Source, hour: str, symbol: str, takers: _Takers, *, strict: bool, exact: bool) -> int:
    """Hand one hour of one symbol's rows to their takers, in the tape's order; the rows
    handed over. `exact` reads every line as the JSON it is."""

    members = [member for member in source.hour_members(hour) if member.symbol == symbol]
    rows = 0
    if any(member.path.endswith(BLOCK_SUFFIX) for member in members):
        for row in iter_rows(source, [hour], symbols=[symbol], kinds=sorted(takers.kinds), typed=False, strict=strict):
            takers.take(row)
            rows += 1
            if not rows % READ_ROWS:
                takers.flush()
    else:
        findall = _pattern(source.venue, symbol).findall
        for member in members:
            rows += _read_lines(source, member, _json_lines if exact else findall, takers, strict)
    takers.flush()
    return rows


@lru_cache(maxsize=8)
def _pattern(venue: str, symbol: str) -> re.Pattern[str]:
    return re.compile(_LINE.replace("VENUE", re.escape(_latin(venue))).replace("SYMBOL", re.escape(_latin(symbol))))


def _json_lines(block: str) -> list[tuple[str, ...]]:
    """A block's lines as `_LINE` gives one it does not know: whole, in the last group."""

    nothing = ("",) * 17
    return [(*nothing, line) for line in block.split("\n")[:-1]]


def _blocks(stream: IO[bytes]) -> Iterator[str]:
    """The stream's whole lines, about `READ_BYTES` of them at a time."""

    rest = b""
    while data := stream.read(READ_BYTES):
        end = data.rfind(b"\n") + 1
        if end:
            yield (rest + data[:end]).decode("latin-1")
            rest = data[end:]
        else:
            rest += data
    if rest:
        yield (rest + b"\n").decode("latin-1")


def _read_lines(
    source: Source, member: Member, findall: Callable[[str], list[tuple[str, ...]]], takers: _Takers, strict: bool
) -> int:
    kinds = takers.kinds
    books = {str(depth): taker for depth, taker in takers.books.items()}
    take_trade = takers.trades.take if takers.trades is not None else None
    rows = number = skipped = 0
    first_skip = ""
    with member_stream(member) as stream:
        for block in _blocks(stream):
            for (
                book, depth, local, system, engine, bids, asks, update_id, previous, first, gap,
                trade_local, event, ident, price, amount, side, line,
            ) in findall(block):  # fmt: skip
                number += 1
                if book:
                    taker = books.get(depth)
                    if taker is not None:
                        rows += 1
                        taker(
                            book == "s", update_id, previous, first, gap == "t",
                            system, engine or system, local, bids, asks,
                        )  # fmt: skip
                    elif books:
                        rows += 1
                    continue
                if side:
                    if take_trade is not None:
                        rows += 1
                        take_trade(event, trade_local, ident, "buy" if side == "Buy" else "sell", price, amount)
                    continue
                kind = _KIND(line)
                if (kind is not None and kind[1] not in kinds and line.endswith("}")) or not line.strip():
                    continue
                try:
                    row = fast_loads(line.encode("latin-1"))
                    if not isinstance(row, dict):
                        raise ValueError("a tape line is not an object")
                    if row.get("kind") not in kinds:
                        continue
                    int(row["local_receive_ts_ns"])
                except (KeyError, TypeError, ValueError) as exc:
                    if strict:
                        raise TapeRowError(f"{member.path} line {number}: {type(exc).__name__}: {exc}") from exc
                    source.skipped_rows += 1
                    skipped += 1
                    first_skip = first_skip or f"line {number}: {type(exc).__name__}: {exc}"
                    continue
                takers.take(row)
                rows += 1
            takers.flush()
    if skipped:
        logger.warning("%s: skipped %d unreadable line(s); first at %s", member.path, skipped, first_skip)
    return rows


# ------------------------------------------------------------- the symbol-day


def _file_symbol(symbol: str) -> str:
    return "".join("-" if char in ':\\/?*<>|"' else char for char in symbol.upper())


def _spec_of(venue: str) -> VenueSpec:
    if venue not in VENUES:
        raise ExportError(f"Tardis has no exchange for venue {venue!r}")
    return venue_spec(venue)


def _checked(types: Iterable[str]) -> tuple[str, ...]:
    wanted = tuple(dict.fromkeys(types))
    unknown = [name for name in wanted if name not in COLUMNS]
    if unknown:
        raise ExportError(f"no such type {unknown[0]!r}; types are {', '.join(TYPES)}")
    return wanted


def _suffix(data_type: str) -> str:
    return ".parquet" if data_type == LEAN else ".csv.gz"


def _floor_us(day: str) -> int:
    return int(datetime.fromisoformat(day).replace(tzinfo=timezone.utc).timestamp()) * 1_000_000


def _rule(spec: VenueSpec, depth: int) -> str:
    """The chain of the venue's book of `depth`: beside the diffs a REST
    snapshot bases, such a venue's other books are whole in every push."""

    return CHAIN_WHOLE if spec.book_chain == CHAIN_SNAPSHOT_LANE and depth != spec.tardis_book_depth else spec.book_chain


def _hour_before(day: str) -> str:
    return f"{(date.fromisoformat(day) - timedelta(days=1)).isoformat()}T23"


def export_symbol_day(
    source: Source,
    day: str,
    symbol: str,
    out: Path,
    *,
    hours: Sequence[str] | None = None,
    types: Iterable[str] = DEFAULT_TYPES,
    book_depth: int | None = None,
    strict: bool = False,
    named: str | None = None,
    recorded: Iterable[str] = (),
) -> dict[str, Any]:
    """Write one symbol's day files and return its `exports.jsonl` line, the
    files' receipts under `files`. `named` is Tardis's symbol for it (the
    tape's when left out), `recorded` the types it was recorded for, which get
    an empty file when they hold no row. Nothing is left behind on a failure."""

    skipped = source.skipped_rows
    options: dict[str, Any] = {"hours": hours, "types": types, "book_depth": book_depth, "strict": strict, "named": named, "recorded": recorded}
    try:
        return _symbol_day(source, day, symbol, out, exact=False, **options)
    except _Unplain as exc:
        logger.info("%s %s: read again, every line as JSON: %s", day, symbol, exc)
        source.skipped_rows = skipped
    try:
        return _symbol_day(source, day, symbol, out, exact=True, **options)
    except _Unplain as exc:
        raise ExportError(str(exc)) from exc


def _symbol_day(
    source: Source,
    day: str,
    symbol: str,
    out: Path,
    *,
    exact: bool,
    hours: Sequence[str] | None,
    types: Iterable[str],
    book_depth: int | None,
    strict: bool,
    named: str | None,
    recorded: Iterable[str],
) -> dict[str, Any]:
    spec = _spec_of(source.venue)
    exchange = spec.tardis_exchange
    wanted = _checked(types)
    depth = spec.tardis_book_depth if book_depth is None else int(book_depth)
    held = set(source.hours())
    if hours is None:
        hours = [hour for hour in _hours_of(day) if hour in held]
    named = (named or symbol).upper()
    floor_us = _floor_us(day)

    def file(name: str) -> _Out:
        path = Path(out) / exchange / name / day / f"{_file_symbol(named)}{_suffix(name)}"
        return (_Lean if name == LEAN else _Out)(path, name, _latin(f"{exchange},{named},"), floor_us)

    outs = {name: file(name) for name in wanted}
    takers = _Takers(outs=tuple(outs.values()))
    sinks: list[Sink] = []
    if "incremental_book_L2" in outs:
        sinks.append(_l2_sink(outs["incremental_book_L2"]))
    rebuilt = {BOOK_DEPTHS[name]: outs[name] for name in wanted if name in BOOK_DEPTHS}
    if rebuilt:
        sinks.append(_Rebuilt(rebuilt).take)
    book = _Chain(_rule(spec, depth), sinks) if sinks else None
    if book is not None:
        takers.books[depth] = book.take
    top = _Chain(_rule(spec, 1), [_Top(outs["book_ticker"]).take]) if "book_ticker" in outs and depth != 1 else None
    if top is not None:
        takers.books[1] = top.take
    if "trades" in outs or LEAN in outs:
        lean = outs.get(LEAN)
        takers.trades = _Trades(outs.get("trades"), lean if isinstance(lean, _Lean) else None)
    if "derivative_ticker" in outs:
        takers.ticker = _Ticker(outs["derivative_ticker"]).take
    if "liquidations" in outs:
        liquidations = outs["liquidations"]
        takers.liquidations = lambda row: _liquidation(liquidations, row)
    opening: _Opening | None = None
    skipped_before = source.skipped_rows
    tape_rows = 0
    try:
        before = _hour_before(day)
        if book is not None and not book.whole and hours and hours[0] == f"{day}T00" and before in held:
            opening = _Opening(before, floor_us)
            book.sinks = [opening.take]
            _read(source, before, symbol, _Takers(books={depth: book.take}), strict=strict, exact=exact)
            book.turn_to(sinks, opening)
        for hour in hours:
            tape_rows += _read(source, hour, symbol, takers, strict=strict, exact=exact)
        files = []
        empty = set(recorded)
        for name, writer in outs.items():
            receipt = writer.finish(empty=name in empty)
            if receipt is not None:
                files.append({"path": str(writer.path.relative_to(out)), "exchange": exchange, "day": day, "symbol": named, **receipt})
    except BaseException:
        for writer in outs.values():
            writer.discard()
        raise
    return {
        "day": day,
        "symbol": symbol,
        "exchange": exchange,
        "hours": list(hours),
        "book_depth": depth,
        "types": list(wanted),
        "tape_rows": tape_rows,
        "skipped_rows": source.skipped_rows - skipped_before,
        "opened": opening.stated if opening is not None else None,
        "book_unbased_rows": book.unbased_rows if book is not None else 0,
        "book_stale_snapshots": book.stale_snapshots if book is not None else 0,
        "top_unbased_rows": top.unbased_rows if top is not None else 0,
        "restamped": sum(writer.restamped for writer in outs.values()),
        "files": files,
    }


# ----------------------------------------------------------------- the ledgers


@contextlib.contextmanager
def _locked(directory: Path) -> Iterator[None]:
    """The directory's `.lock` held, as Tardis's reader holds `_plans/.lock` to merge a plan."""

    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _replace(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _object(path: Path) -> dict[str, Any]:
    """A ledger's JSON object, `{}` for a file that is not there; an unreadable one is refused, never written over."""

    try:
        found = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except ValueError as exc:
        raise ExportError(f"{path} is not JSON: {exc}") from exc
    if not isinstance(found, dict):
        raise ExportError(f"{path} is not a JSON object")
    return found


def _append(path: Path, entry: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        if handle.tell():
            with path.open("rb") as written:
                written.seek(-1, os.SEEK_END)
                if written.read(1) != b"\n":
                    handle.write(b"\n")  # a torn last line is ended, not joined
        handle.write((json.dumps(entry, separators=(",", ":"), sort_keys=True) + "\n").encode())
        handle.flush()
        os.fsync(handle.fileno())


def _exports(root: Path) -> list[dict[str, Any]]:
    """The lines of `exports.jsonl`, oldest first; a torn line is no record."""

    found = []
    path = root / "exports.jsonl"
    if path.exists():
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                with contextlib.suppress(ValueError):
                    entry = json.loads(line)
                    if isinstance(entry, dict) and "day" in entry and "symbol" in entry:
                        found.append(entry)
    return found


def _done(entries: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], tuple[tuple[str, ...], set[str]]]:
    """(day, symbol): the hours its last line was cut from, and the types written from those same hours."""

    done: dict[tuple[str, str], tuple[tuple[str, ...], set[str]]] = {}
    for entry in entries:
        key, hours, types = (str(entry["day"]), str(entry["symbol"])), tuple(entry.get("hours") or ()), set(entry.get("types") or ())
        before = done.get(key)
        done[key] = (hours, types | before[1] if before is not None and before[0] == hours else types)
    return done


def _family(data_type: str) -> tuple[str, ...]:
    """The directories that hold one stream of a day: a lean trades file is a `trades` file rewritten."""

    return ("trades", LEAN) if data_type in ("trades", LEAN) else (data_type,)


def _foreign(root: Path, day: str, types: Iterable[str], claimed: set[str]) -> list[str]:
    """Those of `types` whose files or receipt of `day` are there and are not this export's."""

    found = []
    for name in types:
        family = _family(name)
        if claimed & set(family):
            continue
        files = [path for held in family for path in (root / held / day).glob("*") if not path.name.endswith(".part")]
        if files or (root / "_receipts" / family[0] / f"{day}.tsv").exists():
            found.append(name)
    return found


# ------------------------------------------------------------------ the days


@dataclass(frozen=True, slots=True)
class _Recorded:
    """What the recorder's own records say of a day."""

    #: Hours of the 24 no coverage record speaks for.
    unrecorded: tuple[str, ...]
    #: Feed to the symbols a tier held for it at any time of the day.
    symbols: Mapping[str, frozenset[str]]
    #: (symbol, feed): each span it was not recorded faithfully, `[reason, from_us, to_us]`.
    holes: Mapping[tuple[str, str], list[list[Any]]]


def _recorded(source: Source, day: str) -> _Recorded:
    symbols: dict[str, set[str]] = {}
    holes: dict[tuple[str, str], list[list[Any]]] = {}
    spoken: set[str] = set()
    for cell in build_ledger(source, _hours_of(day)).cells:
        if cell.status not in ("complete", "excluded"):
            continue
        spoken.add(cell.hour)
        symbols.setdefault(cell.feed, set()).add(cell.symbol)
        spans = holes.setdefault((cell.symbol, cell.feed), [])
        for reason in cell.reasons:
            start, end = reason.from_ns // 1_000, reason.to_ns // 1_000
            for span in reversed(spans):
                if span[0] == reason.code and span[2] == start:
                    span[2] = end  # one hole over an hour's boundary
                    break
            else:
                spans.append([reason.code, start, end])
    return _Recorded(
        unrecorded=tuple(hour for hour in _hours_of(day) if hour not in spoken),
        symbols={feed: frozenset(names) for feed, names in symbols.items()},
        holes={key: spans for key, spans in holes.items() if spans},
    )


def _feed(data_type: str, depth: int) -> str:
    if data_type == "book_ticker":
        return "book:1"
    if data_type == "incremental_book_L2" or data_type in BOOK_DEPTHS:
        return f"book:{depth}"
    return {"derivative_ticker": "ticker", LEAN: "trades"}.get(data_type, data_type)


def _instruments(source: Source, spec: VenueSpec, hours: Iterable[str]) -> dict[str, dict[str, Any]]:
    """Tape symbol to Tardis's object for it, by the day's instrument tables, the last to name it."""

    found: dict[str, dict[str, Any]] = {}
    if spec.tardis_instruments is not None:
        for table in iter_snapshots(source, hours):
            if table.get("kind") == SNAPSHOT_INSTRUMENTS:
                found.update(spec.tardis_instruments(table.get("rows") or []))
    return found


#: A worker process's own source: opened once, by `_open_worker`.
_WORKER: dict[str, Any] = {}


def _open_worker(spec: str, cache_dir: Path | None, venue: str | None) -> None:
    _WORKER["source"] = open_source(spec, cache_dir=cache_dir, venue=venue)


def _worker_symbol_day(task: dict[str, Any]) -> dict[str, Any]:
    return export_symbol_day(_WORKER["source"], **task)


def _grouped_file(root: Path, exchange: str, data_type: str, day: str, names: Sequence[str]) -> dict[str, Any] | None:
    """`PERPETUALS`: the day files of `names` as one, by `local_timestamp`, a tie
    in the names' order; None when the day has no file of the type."""

    if not names:
        return None

    folder = root / exchange / data_type / day
    paths = [folder / f"{_file_symbol(name)}.csv.gz" for name in names]
    path = folder / f"{GROUPED}.csv.gz"
    part = path.with_name(path.name + ".part")
    turns: list[Path] = []
    rows = 0
    try:
        while len(paths) > MERGE_FILES:
            turn = folder / f".{GROUPED}-{len(turns)}.part"
            turns.append(turn)
            with gzip.GzipFile(filename="", mode="wb", fileobj=turn.open("wb"), compresslevel=1, mtime=0) as handle:
                handle.write(b"\n")
                handle.writelines(line for _, line in heapq.merge(*map(_stamped, paths[:MERGE_FILES]), key=lambda pair: pair[0]))
            # In the place of the files it holds: a tie still falls in the names' order.
            paths = [turn, *paths[MERGE_FILES:]]
        handle_out = _Gzip(part)
        try:
            for _, line in heapq.merge(*map(_stamped, paths), key=lambda pair: pair[0]):
                if not rows:
                    handle_out.write(",".join(COLUMNS[data_type]).encode() + b"\n")
                handle_out.write(line)
                rows += 1
        finally:
            handle_out.close()
        os.replace(part, path)
    finally:
        for turn in (*turns, part):
            turn.unlink(missing_ok=True)
    receipt = _receipt(data_type, handle_out.under.size, handle_out.under.digest.hexdigest(), rows)
    return {"path": str(path.relative_to(root)), "exchange": exchange, "day": day, "symbol": GROUPED, **receipt}


def _stamped(path: Path) -> Iterator[tuple[int, bytes]]:
    with gzip.open(path, "rb") as handle:
        handle.readline()  # the header, or nothing at all
        for line in handle:
            yield int(line.split(b",", 4)[3]), line


class _Days:
    """One run of the export over one source: its days in order, a day's symbols `jobs` at a time."""

    def __init__(
        self,
        spec: str,
        out: Path,
        *,
        cache_dir: Path | None,
        venue: str | None,
        symbols: Iterable[str] | None,
        types: Iterable[str],
        book_depth: int | None,
        jobs: int,
        allow_partial: bool,
        overwrite: bool,
        strict: bool,
        grouped: bool,
    ) -> None:
        self.spec, self.out, self.cache_dir, self.venue = spec, Path(out), cache_dir, venue
        self.source = open_source(spec, cache_dir=cache_dir, venue=venue)
        self.of = _spec_of(self.source.venue)
        self.exchange = self.of.tardis_exchange
        self.root = self.out / self.exchange
        self.types = _checked(types)
        self.symbols = {symbol.upper() for symbol in symbols} if symbols else None
        self.depth = self.of.tardis_book_depth if book_depth is None else int(book_depth)
        self.jobs, self.allow_partial, self.overwrite, self.strict, self.grouped = jobs, allow_partial, overwrite, strict, grouped
        self.held = set(self.source.hours())
        self.pool: ProcessPoolExecutor | None = None

    def hours(self, day: str) -> tuple[str, ...]:
        """The day's hours the source holds; refused where some are missing or not finished, unless a part was asked for."""

        hours = tuple(hour for hour in _hours_of(day) if hour in self.held)
        if self.allow_partial:
            return hours
        unfinished = self.unfinished(hours)
        if len(hours) - len(unfinished) < 24:
            why = "".join(f"; {hour}: {reason}" for hour, reason in unfinished.items())
            raise ExportError(
                f"{self.spec} holds {len(hours) - len(unfinished)} of {day}'s 24 hours finished{why}; "
                "a part of a day is exported only when asked (--allow-partial)"
            )
        return hours

    def unfinished(self, hours: Iterable[str]) -> dict[str, str]:
        """Those of `hours` that may still gain rows, and why (`market_tape.load`, `Source.unfinished`)."""

        return {hour: why for hour in hours if (why := self.source.unfinished(hour))}

    def run(self, days: Iterable[str]) -> list[dict[str, Any]]:
        plan = [(day, self.hours(day)) for day in days]
        try:
            return [entry for day, hours in plan for entry in self.day(day, hours)]
        finally:
            if self.pool is not None:
                self.pool.shutdown(cancel_futures=True)

    def day(self, day: str, hours: tuple[str, ...]) -> list[dict[str, Any]]:
        # Asked before anything of the hours is read. Their rows are written and not
        # accounted for: what is cut of them now is cut again, until they are finished.
        unfinished = self.unfinished(hours)
        finished = tuple(hour for hour in hours if hour not in unfinished)
        tape = sorted({member.symbol for hour in hours for member in self.source.hour_members(hour) if member.symbol != META})
        entries = _exports(self.root)
        types = self._claim(day, entries)
        if not types:
            return []
        recorded = _recorded(self.source, day)
        feeds = {name: _feed(name, self.depth) for name in types}
        # A symbol recorded for a type all day that never pushed still has a file of it, an empty one.
        granted = {name: recorded.symbols.get(feed, frozenset()) for name, feed in feeds.items()}
        symbols = sorted(set(tape).union(*granted.values()))
        if self.symbols is not None:
            symbols = [symbol for symbol in symbols if symbol in self.symbols]
        done = {} if self.overwrite else _done(entries)
        tasks = []
        for symbol in symbols:
            was_hours, was_types = done.get((day, symbol), ((), set()))
            missing = tuple(name for name in types if unfinished or was_hours != finished or name not in was_types)
            if missing:
                tasks.append((symbol, missing))
        instruments = _instruments(self.source, self.of, hours) if tasks else {}
        unnamed = [symbol for symbol, _ in tasks if symbol not in instruments]
        if unnamed and self.of.tardis_instruments is not None:
            logger.warning("%s: no instrument table names %s; spelled as the tape does", day, ", ".join(unnamed[:10]))
        if tasks:
            self._unconfirm(day, types)
        written = []
        arguments = [
            {
                "day": day,
                "symbol": symbol,
                "out": self.out,
                "hours": hours,
                "types": missing,
                "book_depth": self.depth,
                "strict": self.strict,
                "named": str(instruments[symbol]["id"]) if symbol in instruments else None,
                "recorded": tuple(name for name in missing if symbol in granted[name]),
            }
            for symbol, missing in tasks
        ]
        for entry in self._each(arguments):
            holes = {
                name: recorded.holes[(entry["symbol"], feeds[name])]
                for name in entry["types"]
                if (entry["symbol"], feeds[name]) in recorded.holes
            }
            entry |= {"hours": list(finished), "holes": holes, "unrecorded_hours": list(recorded.unrecorded)}
            if unfinished:
                entry["unfinished_hours"] = list(unfinished)
            self._record(entry)
            written.append(entry)
        if self.grouped:
            written += self._group(day, finished, types, instruments, rewrite=bool(tasks))
        self._confirm(day, finished, types, recorded, granted, tape, instruments, unfinished=len(unfinished))
        return written

    def _each(self, arguments: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
        if self.jobs <= 1 or len(arguments) <= 1:
            for task in arguments:
                yield export_symbol_day(self.source, **task)
            return
        if self.pool is None:
            self.pool = ProcessPoolExecutor(
                max_workers=self.jobs, initializer=_open_worker, initargs=(self.spec, self.cache_dir, self.venue)
            )
        # In plan order, so the two ledgers read the same whatever finished first.
        yield from self.pool.map(_worker_symbol_day, arguments)

    def _record(self, entry: dict[str, Any]) -> None:
        for receipt in entry["files"]:
            _append(self.root / "manifest.jsonl", receipt)
        _append(self.root / "exports.jsonl", {**entry, "files": [receipt["path"] for receipt in entry["files"]]})

    def _claim(self, day: str, entries: Iterable[Mapping[str, Any]]) -> tuple[str, ...]:
        """The types of the day this may write, each now claimed. One whose
        files another producer put there is left out and named."""

        path = self.root / "_exports" / f"{day}.json"
        with _locked(path.parent):
            state = _object(path)
            types: dict[str, Any] = dict(state.get("types") or {})
            claimed = set(types) | {name for entry in entries if entry["day"] == day for name in entry.get("types") or ()}
            foreign = _foreign(self.root, day, self.types, claimed)
            if foreign:
                logger.warning(
                    "%s %s: %s there is another producer's; left alone", self.exchange, day, ", ".join(foreign)
                )
            mine = tuple(name for name in self.types if name not in foreign)
            for name in mine:
                types.setdefault(name, {"whole": False, "why": "not finished"})
            if mine:
                _replace(path, json.dumps({"day": day, "types": types}, indent=1, sort_keys=True) + "\n")
        return mine

    def _unconfirm(self, day: str, types: Iterable[str]) -> None:
        """A day about to be written is not whole until it is again."""

        for name in types:
            (self.root / "_receipts" / _family(name)[0] / f"{day}.tsv").unlink(missing_ok=True)

    def _group(
        self, day: str, hours: tuple[str, ...], types: Iterable[str], instruments: Mapping[str, Mapping[str, Any]], *, rewrite: bool
    ) -> list[dict[str, Any]]:
        """The `PERPETUALS` files of the day, over every perpetual exported of it so far."""

        entries = [entry for entry in _exports(self.root) if entry["day"] == day]
        done = _done(entries).get((day, GROUPED), ((), set()))
        wanted = [name for name in types if name in GROUPED_TYPES and (rewrite or done[0] != hours or name not in done[1])]
        files = []
        for name in wanted:
            folder = f"{self.exchange}/{name}/{day}/"
            held = {str(path) for entry in entries if entry["symbol"] != GROUPED for path in entry.get("files") or () if path.startswith(folder)}
            other = {
                _file_symbol(str(info["id"])) for info in instruments.values() if info.get("type") not in (None, "perpetual")
            }
            names = sorted({path[len(folder) : -len(".csv.gz")] for path in held} - other)
            lost = [symbol for symbol in names if not (self.root / name / day / f"{symbol}.csv.gz").is_file()]
            if lost:
                raise ExportError(f"{folder}{lost[0]}.csv.gz is gone since it was exported: {GROUPED} needs every symbol's")
            receipt = _grouped_file(self.out, self.exchange, name, day, names)
            if receipt is not None:
                files.append(receipt)
        if not wanted:
            return []
        entry = {
            "day": day,
            "symbol": GROUPED,
            "exchange": self.exchange,
            "hours": list(hours),
            "types": wanted,
            "restamped": 0,
            "book_unbased_rows": 0,
            "files": files,
        }
        self._record(entry)
        return [entry]

    def _confirm(
        self,
        day: str,
        hours: tuple[str, ...],
        types: Iterable[str],
        recorded: _Recorded,
        granted: Mapping[str, frozenset[str]],
        tape: Sequence[str],
        instruments: Mapping[str, Mapping[str, Any]],
        *,
        unfinished: int,
    ) -> None:
        """The day's plan and, for each type of it that is whole, its receipt."""

        done = _done(entry for entry in _exports(self.root) if entry["day"] == day)
        whole = len(hours) == 24 and not recorded.unrecorded
        if whole:
            if not instruments:
                instruments = _instruments(self.source, self.of, hours)
            listing = {
                name: sorted(str(instruments[symbol]["id"]).upper() if symbol in instruments else symbol for symbol in symbols)
                for name, symbols in granted.items()
            }
            self._plan(day, listing)
        state = {}
        for name in types:
            absent = sorted(
                symbol
                for symbol in granted[name].union(tape)
                if done.get((day, symbol), ((), set()))[0] != hours or name not in done[(day, symbol)][1]
            )
            if len(hours) + unfinished < 24:
                why = f"{24 - len(hours) - unfinished} hours missing"
            elif unfinished:
                why = f"{unfinished} hours not finished"
            elif recorded.unrecorded:
                why = f"{len(recorded.unrecorded)} hours without a coverage record"
            elif absent:
                why = f"{len(absent)} symbols not exported"
            else:
                why = ""
            state[name] = {"whole": not why, "why": why}
            if not why:
                self._receipt(day, name)
        path = self.root / "_exports" / f"{day}.json"
        with _locked(path.parent):
            held = _object(path)
            merged = {**(held.get("types") or {}), **state}
            _replace(path, json.dumps({"day": day, "types": merged}, indent=1, sort_keys=True) + "\n")

    def _plan(self, day: str, listing: Mapping[str, list[str]]) -> None:
        """`_plans/<day>.json` as `research/data/tardis/fetch.py::write_plans` merges one."""

        path = self.root / "_plans" / f"{day}.json"
        with _locked(path.parent):
            merged = {**_object(path), **{name: names for name, names in listing.items() if name != LEAN}}
            if LEAN in listing:
                merged.setdefault("trades", listing[LEAN])
            _replace(path, json.dumps(merged, indent=1, sort_keys=True) + "\n")

    def _receipt(self, day: str, data_type: str) -> None:
        """`_receipts/<type>/<day>.tsv`: `size<TAB>name` of every file of the day."""

        if data_type == "trades":
            return  # its reader looks for the lean files
        folder = self.root / data_type / day
        lines = [f"{path.stat().st_size}\t{path.name}\n" for path in sorted(folder.glob(f"*{_suffix(data_type)}"))]
        if lines:
            _replace(self.root / "_receipts" / _family(data_type)[0] / f"{day}.tsv", "".join(lines))


def export_days(
    spec: str,
    days: Iterable[str],
    out: Path,
    *,
    cache_dir: Path | None = None,
    venue: str | None = None,
    symbols: Iterable[str] | None = None,
    types: Iterable[str] = DEFAULT_TYPES,
    book_depth: int | None = None,
    jobs: int = 1,
    allow_partial: bool = False,
    overwrite: bool = False,
    strict: bool = False,
    grouped: bool = False,
) -> list[dict[str, Any]]:
    """Export every symbol of each day from the source `spec` names
    (`market_tape.load.open_source`), `jobs` symbols at a time, and return the
    symbol-days written. A day missing hours is an `ExportError` before
    anything is written, unless `allow_partial`."""

    return _Days(
        spec,
        out,
        cache_dir=cache_dir,
        venue=venue,
        symbols=symbols,
        types=types,
        book_depth=book_depth,
        jobs=jobs,
        allow_partial=allow_partial,
        overwrite=overwrite,
        strict=strict,
        grouped=grouped,
    ).run(days)


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="market_tape tardis", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source")
    parser.add_argument("--cache", type=Path, default=None, help="local cache for archives read from rclone")
    parser.add_argument("--venue", default=None, help="the source's venue, when neither status.json nor the source name says")
    parser.add_argument("--days", required=True, help="FROM[..TO], days as YYYY-MM-DD, TO exclusive")
    parser.add_argument("--out", type=Path, required=True, help="the Tardis-shaped root to write under")
    parser.add_argument("--symbols", nargs="*", default=None)
    parser.add_argument("--types", nargs="*", default=list(DEFAULT_TYPES), help=f"of {' '.join(TYPES)}; default: {' '.join(DEFAULT_TYPES)}")
    parser.add_argument("--book-depth", type=int, default=None, help="the book incremental_book_L2 is cut from; default: the venue's own (50 Bybit, 1000 Binance)")
    parser.add_argument("--grouped", action="store_true", help=f"also write Tardis's {GROUPED} files; not in a root ec convert reads")
    parser.add_argument("--jobs", type=int, default=1, help="symbols exported at a time, a process each")
    parser.add_argument("--allow-partial", action="store_true", help="export a day the source holds only some hours of")
    parser.add_argument("--overwrite", action="store_true", help="export a symbol-day again though exports.jsonl has it")
    parser.add_argument("--strict", action="store_true", help="refuse a line that does not parse instead of skipping it")
    args = parser.parse_args(argv)
    start, separator, end = args.days.partition("..")
    try:
        written = export_days(
            args.source,
            day_range(start, end if separator else start),
            args.out,
            cache_dir=args.cache,
            venue=args.venue,
            symbols=args.symbols,
            types=args.types,
            book_depth=args.book_depth,
            jobs=args.jobs,
            allow_partial=args.allow_partial,
            overwrite=args.overwrite,
            strict=args.strict,
            grouped=args.grouped,
        )
    except ExportError as exc:
        parser.exit(2, f"market_tape tardis: {exc}\n")
    files = sum(len(entry["files"]) for entry in written)
    rows = sum(int(receipt["rows"]) for entry in written for receipt in entry["files"])
    restamped = sum(int(entry["restamped"]) for entry in written)
    unbased = sum(int(entry["book_unbased_rows"]) for entry in written)
    print(
        f"wrote {files} files, {rows} rows for {len(written)} symbol-days under {args.out} "
        f"(restamped {restamped}, book rows outside a chain {unbased})"
    )
    return 0
