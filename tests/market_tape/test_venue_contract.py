"""The venue contract: every adapter in `registry.VENUES`, held to the one interface the rest of the package reads.

Each venue's frames are `venue_frames/<venue>.jsonl`, and what Tardis's own
client makes of them `<venue>.tardis.jsonl` (`market_tape/venues/README.md`).
A venue without either fails here: none is skipped."""

from __future__ import annotations

import csv
import gzip
import json
import math
import re
import subprocess
from collections import defaultdict
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

import pytest

from market_tape.book import Book, chains
from market_tape.config import ConfigError, Feed, parse_feed
from market_tape.registry import CHAIN_SNAPSHOT_LANE, CHAIN_WHOLE, VENUES, venue_spec
from market_tape.schema import (
    KIND_BOOK_DELTA,
    KIND_BOOK_SNAPSHOT,
    KIND_LIQUIDATION,
    KIND_TICKER,
    KIND_TRADE,
    feed_of_row,
    parse_row,
)
from market_tape.tardis import COLUMNS, export_days
from market_tape.venues import adapter_for

FRAMES = Path(__file__).parent / "venue_frames"
#: Line n of a frames file is received n ms after this: 2026-12-26T12:00:00Z.
RECEIVED_NS = 1_798_286_400_000_000_000
MONO_NS = 5_000_000_000
MS = 1_000_000
DAY = "2026-12-26"
#: Feeds a config may ask any venue for.
COMMON_FEEDS = ("book:full", "book:1", "book:5", "book:50", "book:1000", "trades", "ticker", "liquidations")


@dataclass(frozen=True)
class Line:
    index: int
    frame: str | None = None
    row: dict[str, Any] | None = None
    expect: str = "rows"

    @property
    def received(self) -> tuple[int, int]:
        return RECEIVED_NS + self.index * MS, MONO_NS + self.index * MS


@cache
def story(venue: str) -> tuple[dict[str, Any], tuple[Line, ...]]:
    path = FRAMES / f"{venue}.jsonl"
    assert path.exists(), f"{venue} is in the registry and has no {path.name}"
    tables: dict[str, Any] | None = None
    lines = []
    for index, text in enumerate(path.read_text(encoding="utf-8").splitlines()):
        entry = json.loads(text)
        kinds = [name for name in ("tables", "frame", "row") if name in entry]
        assert len(kinds) == 1 and entry["note"], f"{path.name}:{index + 1} is one of tables, frame and row, with a note"
        assert set(entry) <= {*kinds, "note", "expect", "tardis"}
        if "tables" in entry:
            assert index == 0, "the tables come first"
            tables = entry["tables"]
        else:
            expect = entry.get("expect", "rows")
            assert expect in ("rows", "none", "raises")
            lines.append(Line(index, frame=entry.get("frame"), row=entry.get("row"), expect=expect))
    assert tables is not None and set(tables) == {"instruments", "tickers"}, f"{path.name} opens with the venue's tables"
    return tables, tuple(lines)


def new_adapter(venue: str, *, tables: bool = True) -> Any:
    adapter = adapter_for(venue, market=venue_spec(venue).markets[0])
    take = getattr(adapter, "take_tables", None)
    if tables and callable(take):
        take(story(venue)[0])
    return adapter


def told(venue: str, *, spoil: bool = False) -> list[tuple[Line, list[dict[str, Any]]]]:
    """Every line but the malformed, and the rows it makes, on one adapter. With
    `spoil`, each frame is first met cut short, and the malformed ones too."""

    adapter = new_adapter(venue)
    result = []
    for line in story(venue)[1]:
        wall, mono = line.received
        if line.row is not None:
            result.append((line, [{**line.row, "local_receive_ts_ns": wall}]))
            continue
        assert line.frame is not None
        if spoil:
            broken = [line.frame[: len(line.frame) // 2], line.frame[:-1]]
            if line.expect == "raises":
                broken.append(line.frame)
            for text in broken:
                with pytest.raises(Exception):  # noqa: B017 - the recorder counts whatever it raises
                    adapter.normalize(text, wall, mono)
        if line.expect != "raises":
            result.append((line, adapter.normalize(line.frame, wall, mono)))
    return result


@cache
def rows_of(venue: str) -> tuple[dict[str, Any], ...]:
    return tuple(row for _, rows in told(venue) for row in rows)


def feeds_of(venue: str) -> list[Feed]:
    return [parse_feed(text) for text in sorted({feed_of_row(row) for row in rows_of(venue)})]


@pytest.fixture(params=VENUES)
def venue(request: pytest.FixtureRequest) -> str:
    return str(request.param)


# ------------------------------------------------------------ the adapter


def test_the_spec_builds_the_adapter_it_describes(venue: str) -> None:
    spec = venue_spec(venue)
    for market in spec.markets:
        adapter = adapter_for(venue, market=market)
        assert (adapter.name, adapter.market) == (venue, market)
        assert adapter.ws_url.startswith("wss://") and adapter.rest_url.startswith("https://")
    ours = adapter_for(venue, market=spec.markets[0], ws_url="ws://127.0.0.1:1", rest_url="http://127.0.0.1:2")
    assert (ours.ws_url, ours.rest_url) == ("ws://127.0.0.1:1", "http://127.0.0.1:2")
    with pytest.raises(ConfigError):
        adapter_for(venue, market="no such market")
    cap = adapter.max_topics_per_connection
    assert cap is None or cap > 0


def test_the_frames_show_what_the_venue_publishes(venue: str) -> None:
    spec, rows = venue_spec(venue), rows_of(venue)
    book = [row for row in rows if row.get("depth") == spec.tardis_book_depth]
    snapshots = sum(row["kind"] == KIND_BOOK_SNAPSHOT for row in book)
    if spec.book_chain == CHAIN_WHOLE:
        assert snapshots >= 3 and snapshots == len(book)
    else:
        deltas = [row for row in book if row["kind"] == KIND_BOOK_DELTA]
        assert snapshots >= 1 and len(deltas) >= 2
        assert any(float(size) == 0 for row in deltas for side in ("bids", "asks") for _, size in row[side])
    assert {row["side"] for row in rows if row["kind"] == KIND_TRADE} == {"Buy", "Sell"}
    assert any(row["kind"] == KIND_TICKER for row in rows)
    assert {line.expect for line in story(venue)[1]} == {"rows", "none", "raises"}
    try:
        adapter_for(venue, market=spec.markets[0]).validate_feeds([Feed("liquidations")])
    except ConfigError:
        return
    assert any(row["kind"] == KIND_LIQUIDATION for row in rows), "the venue publishes liquidations; show one"


def test_topics_are_stable_unique_and_need_no_table(venue: str) -> None:
    adapter, feeds = new_adapter(venue), feeds_of(venue)
    symbols = sorted({str(row["symbol"]) for row in rows_of(venue)} | {"ETHUSDT", "SOLUSDT"})
    adapter.validate_feeds(feeds)
    claimed: dict[str, str] = {}
    for symbol in symbols:
        topics = adapter.topics(symbol, feeds)
        assert topics == adapter.topics(symbol, feeds) and len(set(topics)) == len(topics)
        assert all(isinstance(topic, str) and topic for topic in topics)
        # A coverage record is read by an adapter that never saw a table (`market_tape/coverage.py`).
        assert topics == new_adapter(venue, tables=False).topics(symbol, feeds)
        for feed in feeds:
            mine = adapter.topics(symbol, [feed])
            assert mine and set(mine) <= set(topics)
            if feed.name != "book":
                continue
            assert len(mine) == 1
            assert claimed.setdefault(mine[0], f"{symbol} {feed.text}") == f"{symbol} {feed.text}", "two books on one topic"


def test_a_feed_the_venue_does_not_offer_is_refused(venue: str) -> None:
    adapter = new_adapter(venue)
    for feed in [parse_feed(text) for text in COMMON_FEEDS]:
        try:
            adapter.validate_feeds([feed])
        except ConfigError:
            assert feed not in feeds_of(venue)
            continue
        assert adapter.topics("BTCUSDT", [feed]), f"{venue} accepts {feed.text} and names no topic for it"
    for text in ("book:7", "kline:7x"):
        with pytest.raises(ConfigError):
            adapter.validate_feeds([parse_feed(text)])


def test_subscriptions_are_text_the_venue_can_read(venue: str) -> None:
    adapter, feeds = new_adapter(venue), feeds_of(venue)
    topics = [topic for symbol in story_symbols(venue) for topic in adapter.topics(symbol, feeds)]
    topics = list(dict.fromkeys(topics))
    groups = {adapter.connection_group(topic) for topic in topics}
    for group in groups:
        mine = [topic for topic in topics if adapter.connection_group(topic) == group]
        assert adapter.connection_url(mine).startswith("wss://")
        opened, removed = adapter.subscribe_messages(mine), adapter.remove_messages(mine)
        added = adapter.add_messages(mine)
        assert opened and added and removed
        for text in (*opened, *added, *removed):
            assert isinstance(text, str) and isinstance(json.loads(text), dict)
        assert not set(added) & set(removed)
        # Each topic is asked for on its own words: no two are the same request.
        single = [tuple(_without_id(text) for text in adapter.add_messages([topic])) for topic in mine]
        assert all(single) and len(set(single)) == len(single)
    assert adapter.subscribe_messages([]) == adapter.add_messages([]) == adapter.remove_messages([]) == []


def _without_id(text: str) -> str:
    message = json.loads(text)
    message.pop("id", None)
    return json.dumps(message, sort_keys=True)


def story_symbols(venue: str) -> list[str]:
    return sorted({str(row["symbol"]) for row in rows_of(venue)})


def test_a_book_is_anchored_by_what_mends_it(venue: str) -> None:
    spec, adapter = venue_spec(venue), new_adapter(venue)
    topics = adapter.topics("BTCUSDT", feeds_of(venue))
    book = adapter.topics("BTCUSDT", [Feed("book", str(spec.tardis_book_depth))])
    anchored = adapter.anchored_topics(topics)
    assert anchored == [topic for topic in topics if topic in anchored], "a subset, in the order given"
    if spec.book_chain == CHAIN_SNAPSHOT_LANE:
        assert not set(book) & set(anchored)
        assert list(adapter.rest_based_topics(topics)) == book
    elif spec.book_chain != CHAIN_WHOLE:
        assert set(book) <= set(anchored)


# --------------------------------------------------------------- the frames


def test_rows_follow_the_schema(venue: str) -> None:
    spec = venue_spec(venue)
    listed = set(new_adapter(venue).topics("BTCUSDT", feeds_of(venue)))
    assert listed
    for line, rows in told(venue):
        wall, mono = line.received
        assert (line.expect == "none") == (not rows), f"line {line.index + 1} was to give {line.expect}, gave {len(rows)}"
        for row in rows:
            assert json.loads(json.dumps(row)) == row, "a row is what its JSON reads back as"
            typed = parse_row(row)
            assert typed.venue == venue and re.fullmatch(spec.symbol_pattern, typed.symbol)
            assert row["local_receive_ts_ns"] == wall
            assert line.row is not None or row["local_receive_mono_ns"] == mono
            for key in ("exchange_system_ts_ns", "exchange_engine_ts_ns", "exchange_ts_ns"):
                stamp = row.get(key, 0)
                assert type(stamp) is int and (stamp == 0 or abs(stamp - RECEIVED_NS) < 60 * 1_000 * MS), key
            # A ticker alone may come without the venue's time (Hyperliquid stamps none).
            assert row["kind"] == KIND_TICKER or row.get("exchange_ts_ns") or row.get("exchange_system_ts_ns")
            if row["kind"] in (KIND_BOOK_SNAPSHOT, KIND_BOOK_DELTA):
                for price, size in (*row["bids"], *row["asks"]):
                    assert type(price) is str and type(size) is str, "a level keeps the venue's text"
                    assert float(price) > 0 and float(size) >= 0
            elif row["kind"] == KIND_TRADE:
                assert row["trade_id"] and float(row["price"]) > 0 and float(row["qty"]) > 0
            elif row["kind"] == KIND_LIQUIDATION:
                assert float(row["qty"]) > 0 and float(row["bankruptcy_price"]) > 0
            elif row["kind"] == KIND_TICKER:
                assert row["values"]


def test_the_chain_grows_and_the_book_rebuilds(venue: str) -> None:
    spec = venue_spec(venue)
    books: dict[str, Book] = {}
    plain: dict[str, tuple[dict[float, float], dict[float, float]]] = {}
    last: dict[str, int] = {}
    for row in rows_of(venue):
        if row.get("depth") != spec.tardis_book_depth:
            continue
        symbol, snapshot = row["symbol"], row["kind"] == KIND_BOOK_SNAPSHOT
        book = books.setdefault(symbol, Book())
        good = book.apply(parse_row(row))  # type: ignore[arg-type]
        if spec.book_chain == CHAIN_SNAPSHOT_LANE:
            continue
        assert good and not row["sequence_gap"]
        if not snapshot:
            assert chains(spec.book_chain, row["previous_update_id"], row["update_id"], last[symbol])
        assert row["update_id"] > last.get(symbol, -1)
        last[symbol] = row["update_id"]
        sides = plain[symbol] = ({}, {}) if snapshot else plain[symbol]
        for side, changes in zip(sides, (row["bids"], row["asks"])):
            for price, size in changes:
                side[float(price)] = float(size)
    assert books
    for symbol, book in books.items():
        assert book.valid and book.best_bid is not None and book.best_ask is not None
        assert book.best_bid[0] < book.best_ask[0]
        if symbol in plain:
            bids, asks = ({price: size for price, size in side.items() if size > 0} for side in plain[symbol])
            assert book.levels(10_000) == (sorted(bids.items(), reverse=True), sorted(asks.items()))


def test_a_malformed_frame_raises_and_moves_nothing(venue: str) -> None:
    assert [rows for _, rows in told(venue, spoil=True)] == [rows for _, rows in told(venue)]


# --------------------------------------------------------------- the tables


def test_the_tables_name_the_domain(venue: str) -> None:
    spec, adapter, (tables, _) = venue_spec(venue), new_adapter(venue), story(venue)
    listed = adapter.listed_symbols(tables["instruments"], quote=None)
    assert listed and listed == sorted(set(listed))
    assert all(re.fullmatch(spec.symbol_pattern, symbol) for symbol in listed)
    assert set(story_symbols(venue)) <= set(listed)
    excluded = adapter.excluded_listed(tables["instruments"], quote=None)
    assert all(isinstance(label, str) and count > 0 for label, count in excluded.items())
    assert adapter.listed_symbols([], quote=None) == [] and adapter.excluded_listed([], quote=None) == {}
    turnovers, rates = adapter.turnovers(tables["tickers"]), adapter.funding_rates(tables["tickers"])
    assert set(story_symbols(venue)) <= set(turnovers)
    assert all(math.isfinite(value) and value >= 0 for value in turnovers.values())
    assert all(math.isfinite(rate) and abs(rate) < 0.1 for rate in rates.values())


def tardis_ids(venue: str) -> dict[str, str]:
    """Tape symbol to Tardis's id, for the symbols the tables list."""

    spec, (tables, _) = venue_spec(venue), story(venue)
    listed = new_adapter(venue).listed_symbols(tables["instruments"], quote=None)
    if spec.tardis_instruments is None:
        return {symbol: symbol for symbol in listed}
    return {symbol: str(info["id"]) for symbol, info in spec.tardis_instruments(tables["instruments"]).items()}


def test_tardis_instruments_are_one_to_one(venue: str) -> None:
    spec, (tables, _) = venue_spec(venue), story(venue)
    ids = tardis_ids(venue)
    assert set(new_adapter(venue).listed_symbols(tables["instruments"], quote=None)) <= set(ids)
    assert len(set(ids.values())) == len(ids) and all(ids.values())
    if spec.tardis_instruments is None:
        return
    for info in spec.tardis_instruments(tables["instruments"]).values():
        assert info["exchange"] == spec.tardis_exchange and type(info["active"]) is bool
        assert info["priceIncrement"] > 0 and info["amountIncrement"] > 0
        assert json.loads(json.dumps(info)) == info


# --------------------------------------------------------------- the export


def tape_root(venue: str, root: Path) -> Path:
    """A recorder root holding the story's rows and its instrument table."""

    hour = root / DAY / "12"
    by_symbol: dict[str, list[str]] = defaultdict(list)
    for row in rows_of(venue):
        by_symbol[row["symbol"]].append(json.dumps(row, separators=(",", ":")) + "\n")
    files = {hour / symbol / "segment-000000.jsonl": "".join(lines) for symbol, lines in by_symbol.items()}
    for name, rows in story(venue)[0].items():
        payload = {"kind": f"{name}_snapshot", "venue": venue, "recorded_at_ns": RECEIVED_NS, "rows": rows}
        files[hour / "_meta" / f"{name}-20261226T120000Z.json"] = json.dumps(payload) + "\n"
    for path, text in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        subprocess.run(["zstd", "-q", "--rm", str(path)], check=True)
    return root


Row = tuple[Any, ...]


def theirs(venue: str) -> dict[tuple[str, str], list[Row]]:
    """Tardis's reading of the frames, as its files' rows: (type, symbol) to rows."""

    path = FRAMES / f"{venue}.tardis.jsonl"
    assert path.exists(), f"{venue} has no {path.name}: write it with venue_frames/golden.mjs"
    files: dict[tuple[str, str], list[Row]] = defaultdict(list)
    for text in path.read_text(encoding="utf-8").splitlines():
        made = json.loads(text)
        stamps, kind = (made["timestamp"], made["localTimestamp"]), made["type"]

        def take(name: str, *values: Any, made: Any = made, stamps: Row = stamps) -> None:
            files[(name, made["symbol"])].append((*stamps, *values))

        if kind == "book_change":
            flag = "true" if made["isSnapshot"] else "false"
            for side, levels in (("bid", made["bids"]), ("ask", made["asks"])):
                for level in levels:
                    take("incremental_book_L2", flag, side, level["price"], level["amount"])
        elif kind == "book_ticker":
            take("book_ticker", *(made.get(key) for key in ("askAmount", "askPrice", "bidPrice", "bidAmount")))
        elif kind == "trade":
            take("trades", made["id"], made["side"], made["price"], made["amount"])
        elif kind == "liquidation":
            take("liquidations", made.get("id"), made["side"], made["price"], made["amount"])
        else:
            assert kind == "derivative_ticker"
            keys = ("fundingTimestamp", "fundingRate", "predictedFundingRate", "openInterest", "lastPrice", "indexPrice", "markPrice")
            take("derivative_ticker", *(made.get(key) for key in keys))
    return dict(files)


def ours(path: Path) -> list[Row]:
    def value(column: str, text: str) -> Any:
        if text == "":
            return None
        if column in ("id", "side", "is_snapshot"):
            return text
        return int(text) if "timestamp" in column else float(text)

    with gzip.open(path, "rt", newline="") as handle:
        return [
            tuple(value(column, row[column]) for column in row if column not in ("exchange", "symbol"))
            for row in csv.DictReader(handle)
        ]


def test_the_export_says_what_tardis_says(venue: str, tmp_path: Path) -> None:
    spec, ids = venue_spec(venue), tardis_ids(venue)
    written = export_days(
        str(tape_root(venue, tmp_path / "tape")), [DAY], tmp_path / "out", venue=venue, allow_partial=True, strict=True
    )
    receipts = [receipt for entry in written for receipt in entry["files"]]
    assert {entry["symbol"] for entry in written} == set(story_symbols(venue))
    golden = theirs(venue)
    found = {}
    for entry in written:
        for receipt in entry["files"]:
            path = tmp_path / "out" / receipt["path"]
            # Tardis's files say in capitals what its API takes in either case.
            name, symbol = receipt["type"], ids[entry["symbol"]].upper()
            file = re.sub(r'[:\\/?*<>|"]', "-", symbol)
            assert path == tmp_path / "out" / spec.tardis_exchange / name / DAY / f"{file}.csv.gz"
            with gzip.open(path, "rt") as handle:
                assert handle.readline().rstrip("\n").split(",") == list(COLUMNS[name])
                for line in handle:
                    assert line.startswith(f"{spec.tardis_exchange},{symbol},")
            found[(name, symbol)] = ours(path)
    assert receipts and set(found) >= set(golden)
    for key, expected in golden.items():
        assert _comparable(key[0], found[key], expected) == expected, key
    # What Tardis has no file of may only be a book of ours it does not cut one from.
    assert {name for name, _ in set(found) - set(golden)} <= {"book_ticker"}


def _comparable(name: str, rows: list[Row], expected: list[Row]) -> list[Row]:
    """Our rows without what Tardis states nowhere in the file: a column it
    leaves blank throughout, and a row only such a column made."""

    blank = [column for column in range(2, len(rows[0])) if all(row[column] is None for row in expected)]
    kept: list[Row] = []
    for row in rows:
        plain = tuple(None if column in blank else value for column, value in enumerate(row))
        if name == "derivative_ticker" and kept and kept[-1][2:] == plain[2:]:
            continue
        kept.append(plain)
    return kept
