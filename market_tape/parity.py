"""Whether a day we captured says what Tardis's file of the same day says.

Both roots hold Tardis's layout, `<root>/<exchange>/<type>/<day>/<SYMBOL>.csv.gz`:
one written by `market_tape tardis`, the other downloaded. Run it over days
both hold before Tardis ends; a day that passes is a day the capture could
have replaced.

| Type | Compared as |
| --- | --- |
| `trades` | by trade id, then side, price, amount and `timestamp`; a trade without an id by those four, counted. An id of ours Tardis lacks is a trade it lost: counted, never held against us |
| `liquidations` | by `timestamp`, side, price and amount, counted: two equal ones are two |
| `derivative_ticker`, `book_ticker`, `quotes` | the values each venue `timestamp` ended on. A stamp one side lacks is counted apart from a stamp whose values differ |
| `derivative_ticker` of a venue that stamps none, or each connection's for itself (`VenueSpec.ticker_by_content`) | the values of each row, counted. In a stretch cut from a live run, what either side has before the first row both have, and after the last, is the cut's, if it lies within `CLIENT_MARGIN_SECONDS` of the end |
| `incremental_book_L2` | both books rebuilt, snapshot rows of one receipt replacing the book, and their best `levels` a side read every `grid_seconds` of venue time. The messages may differ (another snapshot instant); the book they build may not. Two update speeds do read differently at an instant between two updates |

Numbers are compared as decimals: `1.0500` is `1.05`, and a digit lost is a
difference. Tardis reads each into a double, so a value of ours with more digits
than one carries (OKX's open interest) is compared as the double it is nearest. `missing` is what Tardis has and we lack, `extra`
the reverse, `differ` what both have and state differently; `doubtful` is the part
of `extra` that may be one thing written twice; `missing_hours`
counts the missing by UTC hour, which is where to look for a gap of ours.
`lag_ms` is the median of `local_timestamp - timestamp` of each side, and
`later_ms` the median of ours less theirs over matched trades: how much
further from the venue our host stands.

A file passes when nothing differs, and what is missing and what is doubtful are
each at most `tolerance` of Tardis's rows. A book is compared from the first row of
Tardis's file to the last of either: one of ours that begins later is missing until then. A day opened by Tardis with a file we lack fails, and so
does a pair where either side has no row to compare. The exit is 0 when every
file passes, 1 when one does not, 2 when a root or a file cannot be read.

**Without Tardis's files.** Its client (`tardis-dev` on npm, free, no key) reads the
venue's live streams through the mappers its files are written with.
`tools/tardis_live.mjs` runs it beside a recorder and keeps what it made, one message a
line; given that file in place of a root, `parity` lays it out as Tardis would and
compares the stretch both heard:

```bash
node tools/tardis_live.mjs NODE_MODULES/tardis-dev bybit BTCUSDT,ETHUSDT 1200 theirs.jsonl
market-tape tardis ROOT --days 2027-01-08 --allow-partial --out ours
market-tape parity ours theirs.jsonl --exchange bybit --days 2027-01-08
```

`between`, which that sets, keeps the rows whose venue stamp lies in it: from
`CLIENT_MARGIN_SECONDS` after the client's first message to as long before its
last, and a book is read from the file's start and compared only there. A connection the
client lost is a stretch it did not hear, and is named.
"""

from __future__ import annotations

import gzip
import heapq
import json
import statistics
import tempfile
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import IO, Any

from market_tape.registry import spec_of_exchange
from market_tape.tardis import COLUMNS, day_range

__all__ = ["FileParity", "ParityError", "TYPES", "client_files", "compare", "compare_file"]

#: The types compared when none is named, those the research archive is converted from.
TYPES = ("trades", "derivative_ticker", "liquidations", "incremental_book_L2", "book_ticker")
STAMPED = ("derivative_ticker", "book_ticker", "quotes")
US_PER_HOUR = 3_600_000_000
#: Digits every decimal of which survives a double, which Tardis reads each number into.
DOUBLE_DIGITS = 15
#: Examples of each kind of difference a report names.
EXAMPLES = 5
#: What a client's run is trimmed by at each end: its topics open one after another, and
#: the two sides' last messages are not the same one.
CLIENT_MARGIN_SECONDS = 5.0
#: The day file each of the client's message types is.
CLIENT_TYPES = {
    "trade": "trades",
    "liquidation": "liquidations",
    "derivative_ticker": "derivative_ticker",
    "book_ticker": "book_ticker",
    "book_change": "incremental_book_L2",
}
#: A stretch of venue time in µs, its end exclusive.
Between = tuple[int, int]


class ParityError(RuntimeError):
    """A root or a file that cannot be compared."""


@lru_cache(maxsize=1 << 16)
def number(text: str) -> str:
    """One spelling a decimal: no trailing zeros, no exponent, no sign on zero.
    One with more digits than a double carries is the double's, as Tardis's own is."""

    if not text:
        return ""
    if len(text) > DOUBLE_DIGITS and sum(map(str.isdigit, text.lstrip("-0."))) > DOUBLE_DIGITS:
        text = repr(float(text))
    if "e" in text or "E" in text:
        text = format(Decimal(text), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text


@dataclass(slots=True)
class FileParity:
    """One symbol-day of one type, ours against Tardis's."""

    exchange: str
    type: str
    day: str
    symbol: str
    ours: int = 0
    theirs: int = 0
    matched: int = 0
    missing: int = 0
    extra: int = 0
    differ: int = 0
    doubtful: int = 0
    lag_ms: tuple[float | None, float | None] = (None, None)
    later_ms: float | None = None
    missing_hours: dict[str, int] = field(default_factory=dict)
    examples: list[str] = field(default_factory=list)
    passed: bool = False
    why: str = ""

    def example(self, text: str) -> None:
        if len(self.examples) < EXAMPLES:
            self.examples.append(text)

    def miss(self, timestamp_us: int, count: int = 1) -> None:
        self.missing += count
        hour = f"{timestamp_us // US_PER_HOUR % 24:02d}"
        self.missing_hours[hour] = self.missing_hours.get(hour, 0) + count

    def judge(self, tolerance: float) -> None:
        if not self.theirs and not self.ours:
            self.passed, self.why = True, "both empty"
        elif not self.matched:
            self.why = "nothing in common"
        elif self.differ:
            self.why = f"{self.differ} differ"
        elif self.missing > tolerance * (self.matched + self.missing):
            self.why = f"{self.missing} missing"
        elif self.doubtful > tolerance * (self.matched + self.missing):
            self.why = f"{self.doubtful} of ours that Tardis lacks, and may be repeats"
        else:
            self.passed = True


def _rows(path: Path, data_type: str, between: Between | None = None) -> Iterator[list[str]]:
    """The rows of a day file as cells, those stamped in `between`. An empty file is Tardis's "no data that day"."""

    header = list(COLUMNS[data_type])
    try:
        with gzip.open(path, "rt", encoding="utf-8", newline="\n") as handle:
            first = handle.readline().rstrip("\r\n")
            if not first:
                return
            if first.split(",") != header:
                raise ParityError(f"{path}: header {first!r} is not {data_type}'s")
            width = len(header)
            for line, text in enumerate(handle, 2):
                cells = text.rstrip("\r\n").split(",")
                if len(cells) != width:
                    raise ParityError(f"{path}:{line}: {len(cells)} cells, not {width}")
                if between is None or between[0] <= int(cells[2]) < between[1]:
                    yield cells
    except (OSError, EOFError, UnicodeDecodeError) as exc:
        raise ParityError(f"{path}: {exc}") from exc


def _median(values: Sequence[int]) -> float | None:
    return round(statistics.median(values) / 1_000, 3) if values else None


def _trades(result: FileParity, ours: Path, theirs: Path, between: Between | None) -> None:
    """By id where the row has one; the rest as counted values."""

    held: dict[str, tuple[tuple[str, ...], int]] = {}
    loose: Counter[tuple[str, ...]] = Counter()
    lags: tuple[list[int], list[int]] = ([], [])
    later: list[int] = []
    repeated = 0
    for cells in _rows(ours, result.type, between):
        stamp, local = int(cells[2]), int(cells[3])
        result.ours += 1
        lags[0].append(local - stamp)
        value = (cells[2], cells[5], number(cells[6]), number(cells[7]))
        if not cells[4]:
            loose[value] += 1
        elif cells[4] in held:
            repeated += 1
            result.example(f"ours repeats id {cells[4]}")
        else:
            held[cells[4]] = (value, local)
    # A repeated id is a fault of ours: the converter drops it, a reader of the file does not.
    result.differ += repeated
    seen: set[str] = set()
    for cells in _rows(theirs, result.type, between):
        stamp, local = int(cells[2]), int(cells[3])
        value = (cells[2], cells[5], number(cells[6]), number(cells[7]))
        ident = cells[4]
        if ident and ident in seen:
            continue  # Tardis repeats trades over its own reconnects; the converter keeps the first
        result.theirs += 1
        lags[1].append(local - stamp)
        if not ident:
            if loose[value] > 0:
                loose[value] -= 1
                result.matched += 1
            else:
                result.miss(stamp)
                result.example(f"missing {','.join(value)}")
            continue
        seen.add(ident)
        mine = held.pop(ident, None)
        if mine is None:
            result.miss(stamp)
            result.example(f"missing id {ident} at {stamp}")
            continue
        result.matched += 1
        later.append(mine[1] - local)
        if mine[0] != value:
            result.differ += 1
            result.example(f"id {ident}: ours {','.join(mine[0])}, theirs {','.join(value)}")
    result.doubtful = sum(loose.values())
    result.extra = len(held) + result.doubtful
    result.lag_ms = (_median(lags[0]), _median(lags[1]))
    result.later_ms = _median(later)


def _liquidations(result: FileParity, ours: Path, theirs: Path, between: Between | None) -> None:
    counted: Counter[tuple[str, ...]] = Counter()
    lags: tuple[list[int], list[int]] = ([], [])
    for cells in _rows(ours, result.type, between):
        result.ours += 1
        lags[0].append(int(cells[3]) - int(cells[2]))
        counted[(cells[2], cells[5], number(cells[6]), number(cells[7]))] += 1
    for cells in _rows(theirs, result.type, between):
        result.theirs += 1
        lags[1].append(int(cells[3]) - int(cells[2]))
        value = (cells[2], cells[5], number(cells[6]), number(cells[7]))
        if counted[value] > 0:
            counted[value] -= 1
            result.matched += 1
        else:
            result.miss(int(cells[2]))
            result.example(f"missing {','.join(value)}")
    result.extra = result.doubtful = sum(counted.values())
    result.lag_ms = (_median(lags[0]), _median(lags[1]))


def _by_stamp(path: Path, data_type: str, between: Between | None) -> tuple[dict[int, tuple[str, ...]], int, list[int]]:
    """Venue stamp: the values it ended on; the rows read; each row's lag."""

    state: dict[int, tuple[str, ...]] = {}
    lags: list[int] = []
    rows = 0
    for cells in _rows(path, data_type, between):
        stamp = int(cells[2])
        rows += 1
        lags.append(int(cells[3]) - stamp)
        state[stamp] = tuple(map(number, cells[4:]))
    return state, rows, lags


def _stamped(result: FileParity, ours: Path, theirs: Path, between: Between | None) -> None:
    mine, result.ours, my_lags = _by_stamp(ours, result.type, between)
    their, result.theirs, their_lags = _by_stamp(theirs, result.type, between)
    names = COLUMNS[result.type][4:]
    for stamp, value in their.items():
        held = mine.pop(stamp, None)
        if held is None:
            result.miss(stamp)
            result.example(f"missing stamp {stamp}")
            continue
        result.matched += 1
        if held != value:
            result.differ += 1
            parts = [f"{name} {a or 'none'}/{b or 'none'}" for name, a, b in zip(names, held, value) if a != b]
            result.example(f"at {stamp} ours/theirs: {', '.join(parts)}")
    result.extra = result.doubtful = len(mine)
    result.lag_ms = (_median(my_lags), _median(their_lags))


def _by_content(result: FileParity, ours: Path, theirs: Path, between: Between | None) -> None:
    """Rows whose stamps are not the venue's, by what they say."""

    def read(path: Path) -> list[tuple[int, tuple[str, ...]]]:
        return [(int(cells[2]), tuple(map(number, cells[4:]))) for cells in _rows(path, result.type, between)]

    mine, their = read(ours), read(theirs)
    result.ours, result.theirs = len(mine), len(their)
    if between is not None:
        edge = int(CLIENT_MARGIN_SECONDS * 1e6)
        inner = between[0] + edge, between[1] - edge
        for rows, others in ((mine, {value for _, value in their}), (their, {value for _, value in mine})):
            shared = [at for at, (_, value) in enumerate(rows) if value in others] or [0]
            rows[:] = [
                row for at, row in enumerate(rows) if shared[0] <= at <= shared[-1] or inner[0] <= row[0] < inner[1]
            ]
    held = Counter(value for _, value in mine)
    for stamp, value in their:
        if held[value] > 0:
            held[value] -= 1
            result.matched += 1
        else:
            result.miss(stamp)
            result.example(f"missing at {stamp}: {','.join(value)}")
    result.extra = result.doubtful = sum(held.values())


class _BookFile:
    """A day's L2 file as the book it had built by a venue instant."""

    def __init__(self, path: Path) -> None:
        self.rows = _rows(path, "incremental_book_L2")
        self.read = 0
        self.based = False
        self.first_us: int | None = None
        self.lags: list[int] = []
        self.bids: dict[str, str] = {}
        self.asks: dict[str, str] = {}
        #: The receipt of the snapshot being read; None outside one.
        self._snapshot: str | None = None
        self._next = next(self.rows, None)
        if self._next is not None:
            self.first_us = int(self._next[2])

    @property
    def ended(self) -> bool:
        return self._next is None

    def advance(self, until_us: int) -> None:
        """Take every row up to the first one stamped past `until_us`."""

        cells = self._next
        last: tuple[str, str] | None = None
        while cells is not None and int(cells[2]) <= until_us:
            self.read += 1
            if (cells[2], cells[3]) != last:
                last = (cells[2], cells[3])
                self.lags.append(int(cells[3]) - int(cells[2]))
            snapshot = cells[4] == "true"
            if snapshot and cells[3] != self._snapshot:
                self.bids.clear()
                self.asks.clear()
                self.based = True
            self._snapshot = cells[3] if snapshot else None
            side = self.bids if cells[5] == "bid" else self.asks
            price, amount = number(cells[6]), number(cells[7])
            if amount == "0":
                side.pop(price, None)
            else:
                side[price] = amount
            cells = next(self.rows, None)
        self._next = cells

    def top(self, levels: int) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
        bids = heapq.nlargest(levels, self.bids, key=float)
        asks = heapq.nsmallest(levels, self.asks, key=float)
        return [(price, self.bids[price]) for price in bids], [(price, self.asks[price]) for price in asks]


def _book(result: FileParity, ours: Path, theirs: Path, levels: int, grid_us: int, between: Between | None) -> None:
    mine, their = _BookFile(ours), _BookFile(theirs)
    if their.first_us is not None:
        # From Tardis's first row until both files end: what only one side reached is missing or extra.
        instant = max(their.first_us, between[0] if between else 0) // grid_us * grid_us + grid_us
        while not (mine.ended and their.ended) and (between is None or instant < between[1]):
            mine.advance(instant)
            their.advance(instant)
            if their.based and not mine.based:
                result.miss(instant)
            elif mine.based and not their.based:
                result.extra += 1
            elif mine.based:
                a, b = mine.top(levels), their.top(levels)
                if mine.ended and not their.ended:
                    result.miss(instant)
                elif their.ended and not mine.ended:
                    result.extra += 1
                else:
                    result.matched += 1
                    if a != b:
                        result.differ += 1
                        side, at = next(
                            (name, i)
                            for name, x, y in (("bid", a[0], b[0]), ("ask", a[1], b[1]))
                            for i in range(max(len(x), len(y)))
                            if x[i : i + 1] != y[i : i + 1]
                        )
                        x, y = (a[0], b[0]) if side == "bid" else (a[1], b[1])
                        result.example(f"at {instant} {side} {at + 1}: ours {x[at : at + 1]}, theirs {y[at : at + 1]}")
            instant += grid_us
    result.ours, result.theirs = mine.read, their.read
    result.lag_ms = (_median(mine.lags), _median(their.lags))


def compare_file(
    ours: Path,
    theirs: Path,
    exchange: str,
    data_type: str,
    day: str,
    symbol: str,
    *,
    tolerance: float = 0.0,
    levels: int = 25,
    grid_seconds: float = 10.0,
    between: Between | None = None,
) -> FileParity:
    """One symbol-day of one type, compared. A file only Tardis has fails; one only we have is not asked for."""

    result = FileParity(exchange, data_type, day, symbol)
    relative = Path(exchange) / data_type / day / f"{symbol}.csv.gz"
    left, right = Path(ours) / relative, Path(theirs) / relative
    if not right.is_file():
        raise ParityError(f"{right}: no such file")
    if not left.is_file():
        # A stream that pushed nothing all day leaves no file of ours and an empty one of Tardis's.
        result.theirs = result.missing = sum(1 for _ in _rows(right, data_type, between))
        result.passed = not result.theirs
        result.why = "we have no file" if result.theirs else "both empty"
        return result
    if data_type == "trades":
        _trades(result, left, right, between)
    elif data_type == "liquidations":
        _liquidations(result, left, right, between)
    elif data_type == "incremental_book_L2":
        _book(result, left, right, levels, int(grid_seconds * 1e6), between)
    elif data_type == "derivative_ticker" and (spec := spec_of_exchange(exchange)) is not None and spec.ticker_by_content:
        _by_content(result, left, right, between)
    elif data_type in STAMPED:
        _stamped(result, left, right, between)
    else:
        raise ParityError(f"no comparison for type {data_type!r}")
    result.judge(tolerance)
    return result


def client_files(messages: Path, root: Path, exchange: str) -> tuple[Between, list[str]]:
    """Lay out what Tardis's client made (`tools/tardis_live.mjs`) as its day files under `root`.
    Returns the stretch to compare and what the client says it lost."""

    files: dict[Path, IO[str]] = {}
    first = last = 0
    lost: list[str] = []
    try:
        with Path(messages).open(encoding="utf-8") as handle:
            for line in handle:
                if not line.endswith("\n"):
                    break  # the run was cut off in the middle of it
                made = json.loads(line)
                if made["type"] == "disconnect":
                    lost.append(f"{_iso(made['localTimestamp'])} {' '.join(made.get('symbols') or ['every symbol'])}")
                    continue
                data_type = CLIENT_TYPES[made["type"]]
                stamp, local = made["timestamp"], made["localTimestamp"]
                first, last = first or local, local
                relative = Path(exchange) / data_type / _iso(stamp)[:10] / f"{made['symbol'].upper()}.csv.gz"
                if relative not in files:
                    (root / relative).parent.mkdir(parents=True, exist_ok=True)
                    files[relative] = gzip.open(root / relative, "wt", encoding="utf-8", newline="\n", compresslevel=1)
                    files[relative].write(",".join(COLUMNS[data_type]) + "\n")
                files[relative].writelines(
                    ",".join((exchange, made["symbol"], str(stamp), str(local), *cells)) + "\n"
                    for cells in _client_cells(data_type, made)
                )
    except (OSError, ValueError, KeyError) as exc:
        raise ParityError(f"{messages}: not what tools/tardis_live.mjs writes: {exc!r}") from exc
    finally:
        for file in files.values():
            file.close()
    if not first:
        raise ParityError(f"{messages}: no message in it")
    margin = int(CLIENT_MARGIN_SECONDS * 1e6)
    return (first + margin, last - margin), lost


def _iso(stamp_us: int) -> str:
    return datetime.fromtimestamp(stamp_us / 1e6, timezone.utc).isoformat(timespec="milliseconds")


def _client_cells(data_type: str, made: dict[str, Any]) -> Iterator[tuple[str, ...]]:
    """The cells after `local_timestamp` of the rows one message is, in `COLUMNS`' order."""

    def cells(*names: str) -> tuple[str, ...]:
        return tuple("" if made.get(name) is None else str(made[name]) for name in names)

    if data_type == "incremental_book_L2":
        snapshot = "true" if made["isSnapshot"] else "false"
        for side, levels in (("bid", made["bids"]), ("ask", made["asks"])):
            for level in levels:
                yield snapshot, side, str(level["price"]), str(level["amount"])
    elif data_type == "book_ticker":
        yield cells("askAmount", "askPrice", "bidPrice", "bidAmount")
    elif data_type == "derivative_ticker":
        yield cells(
            "fundingTimestamp", "fundingRate", "predictedFundingRate", "openInterest", "lastPrice", "indexPrice", "markPrice"
        )
    else:
        yield cells("id", "side", "price", "amount")


def _task(arguments: tuple[Any, ...]) -> FileParity:
    *places, options = arguments
    return compare_file(*places, **options)


def compare(
    ours: Path,
    theirs: Path,
    exchange: str,
    days: Iterable[str],
    *,
    types: Sequence[str] = TYPES,
    symbols: Iterable[str] | None = None,
    jobs: int = 1,
    **options: Any,
) -> Iterator[FileParity]:
    """Every file Tardis's root holds of those days and types, in day, type and symbol order."""

    wanted = {symbol.upper() for symbol in symbols} if symbols else None
    plan: list[tuple[Any, ...]] = []
    for day in days:
        for data_type in types:
            folder = Path(theirs) / exchange / data_type / day
            names = sorted(path.name.removesuffix(".csv.gz") for path in folder.glob("*.csv.gz"))
            for symbol in names:
                if wanted is None or symbol in wanted:
                    plan.append((Path(ours), Path(theirs), exchange, data_type, day, symbol, options))
    if not plan:
        raise ParityError(f"{Path(theirs) / exchange}: no file of those days, types and symbols")
    if jobs <= 1:
        yield from map(_task, plan)
        return
    with ProcessPoolExecutor(max_workers=jobs) as pool:
        yield from pool.map(_task, plan)


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="market_tape parity", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("ours", type=Path, help="the root `market_tape tardis` wrote")
    parser.add_argument("theirs", type=Path, help="the root Tardis's files were downloaded to, or a file tools/tardis_live.mjs wrote")
    parser.add_argument("--exchange", required=True, help="Tardis's name for the venue, as the roots' directory has it")
    parser.add_argument("--days", required=True, help="FROM[..TO], days as YYYY-MM-DD, TO exclusive")
    parser.add_argument("--types", nargs="*", default=list(TYPES), help=f"default: {' '.join(TYPES)}")
    parser.add_argument("--symbols", nargs="*", default=None)
    parser.add_argument("--tolerance", type=float, default=0.0, help="the share of Tardis's rows that may be missing (default 0)")
    parser.add_argument("--levels", type=int, default=25, help="book levels a side compared")
    parser.add_argument("--grid-seconds", type=float, default=10.0, help="venue time between two readings of the book")
    parser.add_argument("--jobs", type=int, default=1, help="files compared at a time, a process each")
    parser.add_argument("--json", action="store_true", help="a JSON object a file instead of a line")
    args = parser.parse_args(argv)
    start, separator, end = args.days.partition("..")
    failed = total = 0
    between: Between | None = None
    try:
        with tempfile.TemporaryDirectory(prefix="parity-") as laid_out:
            theirs = args.theirs
            if theirs.is_file():
                between, lost = client_files(theirs, Path(laid_out), args.exchange)
                theirs = Path(laid_out)
                print(f"from {_iso(between[0])} to {_iso(between[1])}, {len(lost)} connections lost by the client")
                for text in lost[:EXAMPLES]:
                    print(f"     {text}")
            for result in compare(
                args.ours, theirs, args.exchange, day_range(start, end if separator else start), types=args.types,
                symbols=args.symbols, jobs=args.jobs, tolerance=args.tolerance, levels=args.levels,
                grid_seconds=args.grid_seconds, between=between,
            ):
                total += 1
                failed += not result.passed
                if args.json:
                    print(json.dumps(asdict(result), separators=(",", ":")), flush=True)
                    continue
                print(
                    f"{'ok  ' if result.passed else 'FAIL'} {result.day} {result.type} {result.symbol}: "
                    f"matched {result.matched}, missing {result.missing}, extra {result.extra}, differ {result.differ}, "
                    f"lag {result.lag_ms[0]}/{result.lag_ms[1]} ms{', ' + result.why if result.why else ''}",
                    flush=True,
                )
                if not result.passed:
                    if result.missing_hours:
                        print(f"     missing by hour: {dict(sorted(result.missing_hours.items()))}")
                    for text in result.examples:
                        print(f"     {text}")
    except (ParityError, ValueError) as exc:
        parser.exit(2, f"market_tape parity: {exc}\n")
    print(f"{total - failed} of {total} files pass")
    return 1 if failed else 0
