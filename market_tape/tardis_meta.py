"""Tardis's metadata, kept going from our own tables once its API no longer answers.

```text
<out>/<exchange>/instruments.json    GET https://api.tardis.dev/v1/instruments/<exchange>
<out>/<exchange>/exchange.json       GET https://api.tardis.dev/v1/exchanges/<exchange>
<out>/<exchange>/_instruments.json   how far the tables are folded in, and what waits for a second table
```

`liquidity-migration` reads the first as dated definitions
(`engine/ec-research/src/convert/instruments.rs`, `ec convert tardis --metadata`;
`research/data/tardis/instruments.py`, `--response`) and the second as the listing of a day
(`research/data/tardis/fetch.py::load_metadata`, `--metadata`). Both are written in the form
Tardis documents (docs.tardis.dev/api/instruments-metadata-api), so neither reader can tell.

**`instruments.json`** is folded from the venue's instrument tables, the ones the recorder writes
into every hour's `_meta`, by the spec's `tardis_instruments`:

| What a table shows | What the answer says |
| --- | --- |
| A symbol it had not, trading | A new object: `availableSince` the table's UTC day |
| Another value of a field of `CHANGES` | A `changes` entry: `until` the table's instant and the value that held before it; the object has the new one. The change itself is up to one table older (`snapshots.cadence`: an hour or a day) |
| A symbol gone, or no longer trading, in two tables running | `active` false, `availableTo` the day after the last table that had it trading. One table is not believed: a venue can answer short |
| A closed symbol trading again | The same object, open: one id is listed once, as Tardis lists it |

`--seed` starts it from Tardis's own last answer, so its history goes on without a break;
`--seed-at` is when that answer was read, and every table up to then is one it already knew.
Where the first table after it differs from the answer in a field of `EXACT`, that is a change,
dated by the table. Where it differs in `underlyingType` or `contractMultiplier`, it is our reading
of the venue against Tardis's: the answer's stands until our own tables show the venue's change.
Contracts of a type our tables never list (Bybit's inverse ones, beside a linear tape) stay as the
seed has them. Fees are the seed's, and the venue's published base tier on a symbol listed since,
as neither venue has them in its table. A null in `changes` is a number the seed did not state.

A later run goes on from the files here, over the tables after the last one folded, and may be
repeated or killed. It refuses an `instruments.json` it did not write, and a table it cannot read.

**`exchange.json`** is the last answer (`--exchange-seed`, or the file here), its `datasets`
extended by the days `market_tape tardis` exported whole (`_exports`): `exportedUntil` moves on a
day at a time and stops at the first day that is not whole; a symbol's `availableTo` is the end
of its last exported day, and its `dataTypes` gain what was written of it. `availableSymbols`
follows `instruments.json`. Channel details, incidents and the rest stay as they were.

The answers of the paid instruments API were never read here: its form is taken from Tardis's
documentation, its client's `InstrumentInfo` type and `liquidity-migration`'s fixture of one.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from market_tape.load import Source, iter_snapshots, open_source
from market_tape.schema import SNAPSHOT_INSTRUMENTS, iso_ms
from market_tape.tardis import (
    COLUMNS,
    GROUPED,
    LEAN,
    ExportError,
    _exports,
    _file_symbol,
    _object,
    _replace,
    _spec_of,
    day_range,
)

__all__ = ["CHANGES", "Fold", "MetadataError", "exchange_answer", "main", "write_metadata"]

logger = logging.getLogger(__name__)

#: The fields whose earlier values Tardis dates in `changes`, those of them that
#: are numbers, and those a venue's table states outright, so that ours and Tardis's compare.
CHANGES = ("priceIncrement", "amountIncrement", "contractMultiplier", "minTradeAmount", "minNotional", "underlyingType", "expiry")
NUMBERS = CHANGES[:5]
EXACT = ("priceIncrement", "amountIncrement", "minTradeAmount", "minNotional", "expiry")
#: Tardis's order of a symbol's `dataTypes`.
DATA_TYPES = (
    "trades",
    "incremental_book_L2",
    "quotes",
    "book_snapshot_5",
    "book_snapshot_25",
    "derivative_ticker",
    "liquidations",
    "book_ticker",
)
MS_PER_DAY = 86_400_000


class MetadataError(ExportError):
    """An answer that cannot be carried on from what is there."""


def _ms(text: Any) -> int:
    """An ISO instant as milliseconds since the epoch."""

    try:
        instant = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError as exc:
        raise MetadataError(f"not an ISO instant: {text!r}") from exc
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=timezone.utc)
    return round(instant.timestamp() * 1_000)


def _day(ms: int) -> int:
    return ms - ms % MS_PER_DAY


def _plain(value: Any) -> Any:
    """A whole float as the integer JSON writes it."""

    return int(value) if isinstance(value, float) and value.is_integer() else value


@dataclass
class Fold:
    """The instruments answer, and where the folding of tables into it stands."""

    #: By the id in capitals, in the answer's order.
    instruments: dict[str, dict[str, Any]] = field(default_factory=dict)
    #: The instant everything here is known to: the seed's, then the last table's.
    through_ms: int = 0
    #: What the last table that listed each id said of the fields of `CHANGES`.
    said: dict[str, dict[str, Any]] = field(default_factory=dict)
    #: Ids missed by the last table: the last instant they were known to trade.
    missed: dict[str, int] = field(default_factory=dict)
    #: The contract types our tables list: what they do not say of another type means nothing.
    contracts: set[str] = field(default_factory=set)
    tables: int = 0
    #: The state of the answer this fold went on from, for a run stopped between its two files.
    before: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def seeded(cls, answer: Any, at_ms: int) -> Fold:
        """From an answer of Tardis's API read at `at_ms`."""

        if not isinstance(answer, list) or not all(isinstance(entry, dict) and entry.get("id") for entry in answer):
            raise MetadataError("the seed is not an array of instruments")
        found: dict[str, dict[str, Any]] = {}
        for entry in answer:
            key = str(entry["id"]).upper()
            if key in found:
                raise MetadataError(f"the seed lists {key} twice")
            found[key] = dict(entry)
        return cls(instruments=found, through_ms=at_ms)

    def take(self, infos: Iterable[Mapping[str, Any]], at_ms: int) -> None:
        """One table's instruments, as the venue listed them at `at_ms`; a table
        no newer than what is folded is one the answer already knows."""

        listed = {str(info["id"]).upper(): info for info in infos}
        if at_ms <= self.through_ms or not listed:
            return
        self.contracts |= {str(info.get("contractType")) for info in listed.values()}
        for key, info in listed.items():
            entry = self.instruments.get(key)
            if entry is None:
                if info["active"]:
                    self.instruments[key] = {**info, "availableSince": iso_ms(_day(at_ms))}
            else:
                self._changed(key, entry, info, at_ms)
                if info["active"]:
                    if "availableTo" in entry or not entry.get("active"):
                        entry.pop("availableTo", None)
                        entry.update({name: info[name] for name in ("listing",) if name in info})
                    entry["active"] = True
            if key in self.instruments:
                self.said[key] = {name: info[name] for name in CHANGES if name in info}
        for key, entry in self.instruments.items():
            if key in listed and listed[key]["active"]:
                self.missed.pop(key, None)
            elif entry.get("active") and str(entry.get("contractType")) in self.contracts:
                last = self.missed.setdefault(key, self.through_ms)
                if last < self.through_ms:
                    del self.missed[key]
                    entry["active"] = False
                    entry["availableTo"] = iso_ms(_day(last) + MS_PER_DAY)
        self.through_ms = at_ms
        self.tables += 1

    def _changed(self, key: str, entry: dict[str, Any], info: Mapping[str, Any], at_ms: int) -> None:
        said = self.said.get(key)
        held: dict[str, Any] = {}
        for name in CHANGES:
            now = info.get(name)
            if said is not None:
                changed = said.get(name) != now
            else:
                changed = now is not None and (name in EXACT or name not in entry)
            if not changed or entry.get(name) == now:
                continue
            if name in entry:
                held[name] = entry[name]
            elif name in NUMBERS:
                held[name] = None  # it held none that we know of
            if now is None:
                entry.pop(name, None)
            else:
                entry[name] = now
        if held:
            entry.setdefault("changes", []).append({"until": iso_ms(at_ms), **held})

    def answer(self, exported: Iterable[str] = ()) -> list[dict[str, Any]]:
        """The API's array. `datasetId` stands on a symbol once a file of it is exported."""

        with_files = set(exported)
        result = []
        for key, entry in self.instruments.items():
            entry = {name: _plain(value) for name, value in entry.items()}
            if "datasetId" not in entry and _file_symbol(key) in with_files:
                entry["datasetId"] = _file_symbol(key)
            if "changes" in entry:
                entry["changes"] = [{name: _plain(value) for name, value in change.items()} for change in entry["changes"]]
            result.append(entry)
        return result

    def state(self, answer: str) -> dict[str, Any]:
        """`_instruments.json`: this fold beside `answer`, the text of the file it goes with."""

        return {
            "sha256": hashlib.sha256(answer.encode()).hexdigest(),
            "through": iso_ms(self.through_ms),
            "contracts": sorted(self.contracts),
            "missed": {key: iso_ms(at) for key, at in sorted(self.missed.items())},
            "said": self.said,
            "before": self.before,
        }

    @classmethod
    def resumed(cls, answer: Path, state: Path) -> Fold:
        """The fold a run before left here."""

        text = answer.read_text(encoding="utf-8")
        digest = hashlib.sha256(text.encode()).hexdigest()
        held = _object(state)
        if held.get("sha256") != digest:
            held = held.get("before") or {}
        if held.get("sha256") != digest:
            raise MetadataError(f"{answer} is not the one this wrote: give it as --seed, with --seed-at, to go on from it")
        fold = cls.seeded(json.loads(text), _ms(held["through"]))
        fold.before = {**held, "before": {}}
        fold.contracts = set(held["contracts"])
        fold.missed = {key: _ms(at) for key, at in held["missed"].items()}
        fold.said = dict(held["said"])
        return fold


def _tables(source: Source, hours: Iterable[str]) -> Iterable[tuple[int, list[dict[str, Any]]]]:
    """(instant in ms, rows) of the instrument tables of those hours, oldest first."""

    for hour in hours:
        found = [table for table in iter_snapshots(source, [hour]) if table.get("kind") == SNAPSHOT_INSTRUMENTS]
        for table in sorted(found, key=lambda table: int(table["recorded_at_ns"])):
            yield int(table["recorded_at_ns"]) // 1_000_000, table.get("rows") or []


# ------------------------------------------------------------ the exchange answer


def _whole_days(root: Path) -> set[str]:
    """The days every type written of is whole (`market_tape.tardis`, `_exports`)."""

    found = set()
    for path in (root / "_exports").glob("????-??-??.json"):
        types = _object(path).get("types") or {}
        if types and all(state.get("whole") for state in types.values()):
            found.add(path.stem)
    return found


def _next(day: str) -> str:
    return (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()


def _midnight(day: str) -> str:
    return f"{day}T00:00:00.000Z"


def exchange_answer(
    base: Mapping[str, Any] | None, exchange: str, root: Path, instruments: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """`base` with the days exported under `root` since; from nothing, the days there alone."""

    whole = _whole_days(root)
    answer: dict[str, Any] = dict(base or {"id": exchange, "name": exchange, "enabled": True, "availableChannels": [], "incidentReports": []})
    if answer.get("id") != exchange:
        raise MetadataError(f"the answer to go on from is of {answer.get('id')!r}, not {exchange!r}")
    datasets: dict[str, Any] = dict(answer.get("datasets") or {"formats": ["csv"], "symbols": []})
    if "exportedUntil" not in datasets:
        if not whole:
            raise MetadataError(f"no day is exported whole under {root}, and no answer of the exchange was given to go on from")
        datasets["exportedFrom"] = datasets["exportedUntil"] = _midnight(min(whole))
    until = str(datasets["exportedUntil"])[:10]
    added = set()
    while until in whole:
        added.add(until)
        until = _next(until)
    datasets["exportedUntil"] = _midnight(until)
    later = sorted(day for day in whole if day > until)
    if later:
        logger.warning("%s: %s is not exported whole; exportedUntil stays there, before %s", exchange, until, ", ".join(later[:5]))

    kinds = {_file_symbol(str(info["id"])): str(info["type"]) for info in instruments} | {GROUPED: "perpetual"}
    symbols = {str(entry["id"]): dict(entry) for entry in datasets.get("symbols") or []}
    for line in _exports(root):
        day = str(line["day"])
        if day not in added:
            continue
        for path in line.get("files") or ():
            _, data_type, _, name = str(path).split("/")
            symbol = name.partition(".csv.gz")[0].removesuffix(".parquet")
            data_type = "trades" if data_type == LEAN else data_type
            entry = symbols.get(symbol)
            if entry is None:
                if symbol not in kinds:
                    logger.warning("%s: no instrument table names %s; left out of the exchange's symbols", exchange, symbol)
                    continue
                entry = symbols[symbol] = {"id": symbol, "type": kinds[symbol], "dataTypes": [], "availableSince": _midnight(day)}
            entry["dataTypes"] = sorted({*entry["dataTypes"], data_type}, key=_type_order)
            entry["availableTo"] = max(str(entry.get("availableTo") or ""), _midnight(_next(day)))
    datasets["symbols"] = list(symbols.values())

    known = {str(entry["id"]).upper(): dict(entry) for entry in answer.get("availableSymbols") or []}
    for info in instruments:
        entry = known.setdefault(str(info["id"]).upper(), {"id": info["id"], "type": info["type"]})
        entry["availableSince"] = info["availableSince"]
        entry.pop("availableTo", None)
        if "availableTo" in info:
            entry["availableTo"] = info["availableTo"]
    answer["availableSymbols"] = list(known.values())
    answer.setdefault("availableSince", datasets["exportedFrom"])
    answer["datasets"] = datasets
    return answer


def _type_order(data_type: str) -> int:
    return DATA_TYPES.index(data_type) if data_type in DATA_TYPES else len(DATA_TYPES)


# ------------------------------------------------------------------- the files


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n"


def _loaded(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise MetadataError(f"{path} is not a readable answer: {exc}") from exc


def write_metadata(
    source: Source,
    out: Path,
    *,
    days: Iterable[str] | None = None,
    seed: Path | None = None,
    seed_at: str | None = None,
    exchange_seed: Path | None = None,
) -> dict[str, Any]:
    """Bring both answers under `out` up to the source's tables and the days
    exported there; a summary of what they say now."""

    spec = _spec_of(source.venue)
    if spec.tardis_instruments is None:
        raise MetadataError(f"the {spec.name} spec reads no instrument table as Tardis's (`tardis_instruments`)")
    if (seed is None) != (seed_at is None):
        raise MetadataError("--seed needs --seed-at, the instant that answer was read, and the other way round")
    root = Path(out) / spec.tardis_exchange
    path, state = root / "instruments.json", root / "_instruments.json"
    if seed is not None:
        fold = Fold.seeded(_loaded(seed), _ms(seed_at))
    elif path.exists():
        fold = Fold.resumed(path, state)
    else:
        fold = Fold()
    hours = source.hours()
    if days is not None:
        wanted = set(days)
        hours = [hour for hour in hours if hour[:10] in wanted]
    # The hour a table was taken in may open before it.
    first = iso_ms(max(0, fold.through_ms))[:13]
    for at_ms, rows in _tables(source, [hour for hour in hours if hour >= first]):
        try:
            infos = spec.tardis_instruments(rows)
        except (KeyError, TypeError, ValueError) as exc:
            raise MetadataError(f"the instrument table of {iso_ms(at_ms)}: {type(exc).__name__}: {exc}") from exc
        fold.take(infos.values(), at_ms)
    if not fold.instruments:
        raise MetadataError(f"{source.venue}: the source holds no instrument table, and no seed was given")

    base = _loaded(exchange_seed) if exchange_seed is not None else _loaded(root / "exchange.json") if (root / "exchange.json").exists() else None
    files = {Path(name).name.partition(".")[0] for line in _exports(root) for name in line.get("files") or ()} - {GROUPED}
    answer = fold.answer(files)
    exchange = exchange_answer(base, spec.tardis_exchange, root, answer) if base is not None or _whole_days(root) else None
    # The state first: it knows the answer it was made from too, so a run
    # stopped between the two goes on from that.
    text = _json(answer)
    _replace(state, json.dumps(fold.state(text), indent=1, sort_keys=True) + "\n")
    _replace(path, text)
    if exchange is not None:
        _replace(root / "exchange.json", _json(exchange))
    return {
        "instruments": len(answer),
        "active": sum(bool(entry.get("active")) for entry in answer),
        "changes": sum(len(entry.get("changes") or ()) for entry in answer),
        "tables": fold.tables,
        "through": iso_ms(fold.through_ms),
        "waiting": sorted(fold.missed),
        "exported_until": exchange["datasets"]["exportedUntil"] if exchange is not None else None,
    }


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(prog="market_tape tardis-meta", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source")
    parser.add_argument("--cache", type=Path, default=None, help="local cache for archives read from rclone")
    parser.add_argument("--venue", default=None, help="the source's venue, when neither status.json nor the source name says")
    parser.add_argument("--out", type=Path, required=True, help="the root `market_tape tardis` writes under")
    parser.add_argument("--days", default=None, help="FROM[..TO], the days whose tables are read, TO exclusive; default: every one not folded yet")
    parser.add_argument("--seed", type=Path, default=None, help="Tardis's last instruments answer, to start again from")
    parser.add_argument("--seed-at", default=None, help="when that answer was read, ISO 8601; tables up to then are not folded")
    parser.add_argument("--exchange-seed", type=Path, default=None, help="Tardis's last exchange answer, to start again from")
    args = parser.parse_args(argv)
    start, separator, end = (args.days or "").partition("..")
    try:
        found = write_metadata(
            open_source(args.source, cache_dir=args.cache, venue=args.venue),
            args.out,
            days=day_range(start, end if separator else start) if args.days else None,
            seed=args.seed,
            seed_at=args.seed_at,
            exchange_seed=args.exchange_seed,
        )
    except ExportError as exc:
        parser.exit(2, f"market_tape tardis-meta: {exc}\n")
    waiting = f"; gone from the last table, not yet closed: {', '.join(found['waiting'][:10])}" if found["waiting"] else ""
    print(
        f"{found['instruments']} instruments ({found['active']} active, {found['changes']} dated changes) through {found['through']}, "
        f"{found['tables']} tables folded in; exported until {found['exported_until'] or 'no whole day'}{waiting}"
    )
    return 0


assert set(DATA_TYPES) == set(COLUMNS) - {LEAN}
