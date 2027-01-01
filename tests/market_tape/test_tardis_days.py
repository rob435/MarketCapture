"""The export's days: how one opens, what is whole and receipted, whose files are whose, and the files Tardis derives."""

from __future__ import annotations

import csv
import gzip
import json
import logging
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

import pytest

from market_tape import tardis
from market_tape.coverage import CoverageFold
from market_tape.load import TapeRowError, open_source
from market_tape.schema import book_row, liquidation_row, ticker_row, trade_row
from market_tape.tardis import COLUMNS, ExportError, export_days, export_symbol_day

DAY, BEFORE = "2026-12-26", "2026-12-25"
DAY_NS = 1_798_243_200_000_000_000
HOUR_NS = 3_600 * 1_000_000_000
MS = 1_000_000
DAY_US = DAY_NS // 1_000
Levels = list[list[str]]


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    subprocess.run(["zstd", "-q", "--rm", str(path)], check=True)


def _lines(rows: Iterable[dict[str, Any]]) -> str:
    return "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in rows)


def _segment(root: Path, symbol: str, rows: Iterable[dict[str, Any]], *, day: str = DAY, hour: int = 0) -> Path:
    _write(root / day / f"{hour:02d}" / symbol / "segment-000000.jsonl", _lines(rows))
    return root


def _book(at_ms: float, snapshot: bool, update_id: int, bids: Levels, asks: Levels, *, symbol: str = "XUSDT", depth: int = 50) -> dict[str, Any]:
    at_ns = DAY_NS + int(at_ms * MS)
    return book_row(
        venue="bybit", symbol=symbol, snapshot=snapshot, depth=depth, local_receive_ts_ns=at_ns, local_receive_mono_ns=1,
        exchange_system_ts_ns=at_ns - 20 * MS, exchange_engine_ts_ns=at_ns - 25 * MS, bids=bids, asks=asks,
        update_id=update_id, previous_update_id=update_id - 1,
    )


def _diff(at_ms: float, first: int, last: int, previous: int, bids: Levels, asks: Levels, *, gap: bool = False) -> dict[str, Any]:
    at_ns = DAY_NS + int(at_ms * MS)
    return book_row(
        venue="binance", symbol="XUSDT", snapshot=False, depth=1000, local_receive_ts_ns=at_ns, local_receive_mono_ns=1,
        exchange_system_ts_ns=at_ns - 5 * MS, exchange_engine_ts_ns=at_ns - 6 * MS, bids=bids, asks=asks,
        update_id=last, previous_update_id=previous, first_update_id=first, sequence_gap=gap,
    )


def _rest(at_ms: float, last: int, bids: Levels, asks: Levels) -> dict[str, Any]:
    at_ns = DAY_NS + int(at_ms * MS)
    return book_row(
        venue="binance", symbol="XUSDT", snapshot=True, depth=1000, local_receive_ts_ns=at_ns,
        exchange_system_ts_ns=at_ns - 50 * MS, exchange_engine_ts_ns=at_ns - 60 * MS, bids=bids, asks=asks,
        update_id=last, previous_update_id=0,
    )


def _trade(at_ms: float, symbol: str, ident: str, price: str = "1.50", side: str = "Buy") -> dict[str, Any]:
    at_ns = DAY_NS + int(at_ms * MS)
    return trade_row(
        venue="bybit", symbol=symbol, local_receive_ts_ns=at_ns, local_receive_mono_ns=1, exchange_system_ts_ns=at_ns - 2 * MS,
        exchange_ts_ns=at_ns - 3 * MS, trade_id=ident, price=price, qty="2", side=side,
    )


def _read(path: Path) -> list[dict[str, str]]:
    with gzip.open(path, "rt", newline="") as handle:
        return list(csv.DictReader(handle))


def _l2(out: Path, exchange: str = "bybit", symbol: str = "XUSDT") -> list[tuple[str, ...]]:
    rows = _read(out / exchange / "incremental_book_L2" / DAY / f"{symbol}.csv.gz")
    return [
        (str(int(row["local_timestamp"]) - DAY_US), str(int(row["timestamp"]) - DAY_US), row["is_snapshot"], row["side"], row["price"], row["amount"])
        for row in rows
    ]


# ------------------------------------------------------------- the day opens


def test_the_book_open_at_midnight_opens_the_day(tmp_path: Path) -> None:
    """The first deltas after 00:00 come before the hourly re-anchor's snapshot,
    and without the book they change were lost: Tardis opens a day with one."""

    root = _segment(
        tmp_path / "bybit-linear",
        "XUSDT",
        [
            _book(-60_000, True, 10, [["100", "1"], ["99", "2"]], [["101", "3"], ["102", "4"]]),
            _book(-50_000, False, 11, [["99", "0"], ["100.5", "7"]], []),
            _book(-40_000, False, 12, [], [["101", "3.5"]]),
        ],
        day=BEFORE,
        hour=23,
    )
    _segment(
        root,
        "XUSDT",
        [
            _book(5, False, 13, [["100", "1.25"]], []),
            _book(900, True, 40, [["100", "9"]], [["101", "9"]]),
            _book(950, False, 41, [["100", "8"]], []),
        ],
    )
    types = ("incremental_book_L2", "quotes")
    (entry,) = export_days(str(root), [DAY], tmp_path / "out", allow_partial=True, types=types)

    assert _l2(tmp_path / "out") == [
        # The book of the last change before midnight, best first, received at midnight.
        ("0", "-40020000", "true", "bid", "100.5", "7"),
        ("0", "-40020000", "true", "bid", "100", "1"),
        ("0", "-40020000", "true", "ask", "101", "3.5"),
        ("0", "-40020000", "true", "ask", "102", "4"),
        ("5000", "-15000", "false", "bid", "100", "1.25"),
        ("900000", "880000", "true", "bid", "100", "9"),
        ("900000", "880000", "true", "ask", "101", "9"),
        ("950000", "930000", "false", "bid", "100", "8"),
    ]
    assert entry["opened"] == {"hour": f"{BEFORE}T23", "timestamp": DAY_US - 40_020_000, "bids": 2, "asks": 2, "left_out": 0}
    assert entry["hours"] == [f"{DAY}T00"] and entry["tape_rows"] == 3 and entry["book_unbased_rows"] == 0
    quotes = _read(tmp_path / "out" / "bybit" / "quotes" / DAY / "XUSDT.csv.gz")
    assert [(row["bid_price"], row["ask_amount"], row["local_timestamp"]) for row in quotes[:2]] == [
        ("100.5", "3.5", str(DAY_US)), ("100", "9", str(DAY_US + 900_000)),
    ]
    (line,) = [json.loads(text) for text in (tmp_path / "out" / "bybit" / "exports.jsonl").read_text().splitlines()]
    assert line["opened"] == entry["opened"]


@pytest.mark.parametrize(
    ("first", "unbased", "rows"),
    [
        # Changes were lost over midnight: the book before it is not the one these change.
        (_book(5, False, 14, [["100", "1.25"]], []), 1, 2),
        # The day opens on a snapshot of its own.
        (_book(5, True, 90, [["100", "1.25"]], []), 0, 3),
    ],
)
def test_a_day_whose_first_row_does_not_go_on_from_the_night_opens_without_it(
    first: dict[str, Any], unbased: int, rows: int, tmp_path: Path
) -> None:
    root = _segment(tmp_path / "bybit-linear", "XUSDT", [_book(-60_000, True, 12, [["100", "1"]], [["101", "3"]])], day=BEFORE, hour=23)
    _segment(root, "XUSDT", [first, _book(900, True, 95, [["100", "9"]], [["101", "9"]])])
    (entry,) = export_days(str(root), [DAY], tmp_path / "out", allow_partial=True, types=["incremental_book_L2"])
    assert entry["opened"] is None and entry["book_unbased_rows"] == unbased
    found = _l2(tmp_path / "out")
    assert len(found) == rows and found[0][0] == ("900000" if unbased else "5000")


def test_a_binance_book_goes_on_over_midnight_and_the_first_rest_book_re_bases_it(tmp_path: Path) -> None:
    root = _segment(
        tmp_path / "binance-usdm",
        "XUSDT",
        [
            _diff(-3_000, 1, 5, 0, [["100", "1"]], [], gap=True),
            _rest(-2_000, 4, [["100", "2"], ["99", "3"]], [["101", "4"]]),
            _diff(-1_000, 6, 9, 5, [["99", "0"]], [["102", "6"]]),
        ],
        day=BEFORE,
        hour=23,
    )
    _segment(
        root,
        "XUSDT",
        [
            _diff(100, 10, 12, 9, [["98", "1"]], []),
            _diff(200, 13, 15, 12, [["97", "1"]], []),
            # The hour's REST book is as of 11, between diffs of both days.
            _rest(300, 11, [["100", "1"], ["98", "1"]], [["101", "4"], ["102", "6"]]),
        ],
    )
    (entry,) = export_days(str(root), [DAY], tmp_path / "out", allow_partial=True, types=["incremental_book_L2"])
    assert _l2(tmp_path / "out", "binance-futures") == [
        ("0", "-1005000", "true", "bid", "100", "1"),
        ("0", "-1005000", "true", "ask", "101", "4"),
        ("0", "-1005000", "true", "ask", "102", "6"),
        ("100000", "95000", "false", "bid", "98", "1"),
        ("200000", "195000", "false", "bid", "97", "1"),
        # Re-based, stamped by the book's own time, the diff past it taken in.
        ("300000", "240000", "true", "bid", "100", "1"),
        ("300000", "240000", "true", "bid", "98", "1"),
        ("300000", "240000", "true", "bid", "97", "1"),
        ("300000", "240000", "true", "ask", "101", "4"),
        ("300000", "240000", "true", "ask", "102", "6"),
    ]
    assert entry["opened"]["bids"] == 1 and entry["book_stale_snapshots"] == 0


def test_no_snapshot_run_is_longer_than_the_converters_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The diffs that would take a REST book past the record follow it as their
    own messages; a book carried over midnight is cut to its best levels, and says so."""

    monkeypatch.setattr(tardis, "SNAPSHOT_LEVELS", 6)
    monkeypatch.setattr(tardis, "OPENING_LEVELS", 2)
    deep = [[str(100 - level), "1"] for level in range(4)]
    root = _segment(tmp_path / "binance-usdm", "XUSDT", [_rest(-2_000, 4, deep, [["101", "4"]]), _diff(-1_000, 4, 5, 3, [], [["101", "5"]])], day=BEFORE, hour=23)
    _segment(
        root,
        "XUSDT",
        [
            _diff(100, 6, 7, 5, [["96", "1"]], []),
            _diff(200, 8, 9, 7, [["95", "1"]], []),
            _rest(300, 6, deep, [["101", "5"]]),
        ],
    )
    (entry,) = export_days(str(root), [DAY], tmp_path / "out", allow_partial=True, types=["incremental_book_L2"])
    assert entry["opened"] == {"hour": f"{BEFORE}T23", "timestamp": DAY_US - 1_005_000, "bids": 2, "asks": 1, "left_out": 2}
    found = _l2(tmp_path / "out", "binance-futures")
    assert [row[2:5] for row in found[:3]] == [("true", "bid", "100"), ("true", "bid", "99"), ("true", "ask", "101")]
    last = [row for row in found if row[0] == "300000"]
    assert [row[2] for row in last] == ["true"] * 6 + ["false"]
    # The diff kept apart keeps its own stamp and is received with the book it follows.
    assert last[-1] == ("300000", "195000", "false", "bid", "95", "1")


# ----------------------------------------------------------- the quick reading


def _export(root: Path, out: Path, **options: Any) -> dict[str, Any]:
    return export_symbol_day(open_source(str(root)), DAY, "XUSDT", out, **options)


def test_levels_that_are_not_plain_text_are_read_again_as_json(tmp_path: Path) -> None:
    """The quick reading takes a level for two pieces of digits; one written
    with an exponent, or as a number, sends the day to the exact one."""

    rows = [
        _book(1, True, 10, [["1E-7", "5"]], [["2e-7", "1.5E+1"]]),
        _book(2, False, 11, [], [["0.0000002", "7"]]),
        _trade(3, "XUSDT", "t1"),
    ]
    rows[1]["asks"] = [["0.0000002", 7], ["0.0000003", 1e-07]]
    root = _segment(tmp_path / "bybit-linear", "XUSDT", rows)
    entry = _export(root, tmp_path / "out", types=("incremental_book_L2", "trades", "quotes"))
    assert [row[3:] for row in _l2(tmp_path / "out")] == [
        ("bid", "0.0000001", "5"), ("ask", "0.0000002", "15"), ("ask", "0.0000002", "7"), ("ask", "0.0000003", "0.0000001"),
    ]
    assert entry["tape_rows"] == 3 and entry["skipped_rows"] == 0
    assert len(_read(tmp_path / "out" / "bybit" / "trades" / DAY / "XUSDT.csv.gz")) == 1
    assert not list(tmp_path.rglob("*.part"))


def test_a_trade_id_that_would_break_its_line_is_refused(tmp_path: Path) -> None:
    root = _segment(tmp_path / "bybit-linear", "XUSDT", [_trade(1, "XUSDT", "a,b")])
    with pytest.raises(ExportError, match="XUSDT.csv.gz: a row of trades"):
        _export(root, tmp_path / "out")
    assert not [path for path in (tmp_path / "out").rglob("*") if path.is_file()]


def test_a_damaged_line_is_counted_once_and_refused_when_asked(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    root = tmp_path / "bybit-linear"
    whole = _lines([_trade(1, "XUSDT", "t1"), _trade(2, "XUSDT", "t2")])
    kline = '{"kind":"kline","venue":"bybit","symbol":"XUSDT","local_receive_ts_ns":1}\n'
    _write(root / DAY / "00" / "XUSDT" / "segment-000000.jsonl", whole[:200] + "\n\n" + kline + whole + '{"kind":"public_trade","venue"')
    with caplog.at_level(logging.WARNING):
        entry = _export(root, tmp_path / "out")
    assert (entry["skipped_rows"], entry["tape_rows"]) == (2, 2)
    assert "skipped 2 unreadable line(s); first at line 1:" in caplog.text
    with pytest.raises(TapeRowError, match="line 1: "):
        _export(root, tmp_path / "again", strict=True)
    assert not [path for path in (tmp_path / "again").rglob("*") if path.is_file()]


def test_a_block_of_lines_may_end_anywhere(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = [_book(1, True, 10, [["1", "5"]], [["2", "6"]])] + [_book(1 + at, False, 10 + at, [["1", str(at)]], []) for at in range(1, 200)]
    root = _segment(tmp_path / "bybit-linear", "XUSDT", rows)
    one = _export(root, tmp_path / "one")
    for size in (7, 512, 4_096):
        monkeypatch.setattr(tardis, "READ_BYTES", size)
        assert _export(root, tmp_path / str(size)) == one


# --------------------------------------------------------- what is whole


FEEDS = ("book:50", "trades", "ticker", "liquidations")


def _topics(symbol: str) -> list[str]:
    return [f"orderbook.50.{symbol}", f"publicTrade.{symbol}", f"tickers.{symbol}", f"allLiquidation.{symbol}"]


def _recorded_day(root: Path, symbols: tuple[str, ...] = ("AUSDT", "XUSDT"), *, covered: range = range(24)) -> Path:
    """A day of a recorder that held `symbols` for four feeds, its trades and
    books pushed at 00:00:01, its connection down for a minute over 05:59:30."""

    fold = CoverageFold(venue="bybit", market="linear", pid=1, started_at_ns=DAY_NS, feeds={"all": FEEDS}, now_ns=DAY_NS)
    fold.members("all", symbols, DAY_NS)
    topics = [topic for symbol in symbols for topic in _topics(symbol)]
    fold.connected(0, "all", topics, DAY_NS)
    for hour in range(24):
        directory = root / DAY / f"{hour:02d}"
        if hour == 5:
            fold.disconnected(0, "all", topics, DAY_NS + 6 * HOUR_NS - 30 * 1_000 * MS)
        if hour == 6:
            fold.connected(0, "all", topics, DAY_NS + 6 * HOUR_NS + 30 * 1_000 * MS)
        record = fold.roll(DAY_NS + (hour + 1) * HOUR_NS)
        if hour in covered:
            _write(directory / "_meta" / f"coverage-{hour:02d}-x.json", json.dumps(record) + "\n")
        else:
            directory.mkdir(parents=True, exist_ok=True)
    for index, symbol in enumerate(symbols):
        _segment(
            root,
            symbol,
            [
                _book(1_000 + index, True, 10, [["100", "1"]], [["101", "3"]], symbol=symbol),
                _trade(1_001 + index, symbol, f"{symbol}-1"),
                ticker_row(
                    venue="bybit", symbol=symbol, local_receive_ts_ns=DAY_NS + 1_002 * MS, exchange_system_ts_ns=DAY_NS + 990 * MS,
                    message_type="snapshot", values={"mark_price": "100.5"},
                ),
            ],
        )
    return root


def test_a_whole_day_is_planned_and_receipted_as_tardis_downloads_are(tmp_path: Path) -> None:
    """`_plans` as `research/data/tardis/fetch.py` writes it, `_receipts` as
    `coverage.py` reads it, and a stream that said nothing as an empty gzip."""

    root = _recorded_day(tmp_path / "bybit-linear")
    types = (*tardis.DEFAULT_TYPES, "trades_lean")
    written = export_days(str(root), [DAY], tmp_path / "out", types=types)
    base = tmp_path / "out" / "bybit"

    assert [entry["symbol"] for entry in written] == ["AUSDT", "XUSDT"]
    both = ["AUSDT", "XUSDT"]
    plan = (base / "_plans" / f"{DAY}.json").read_text()
    assert json.loads(plan) == {"book_ticker": [], "derivative_ticker": both, "incremental_book_L2": both, "liquidations": both, "trades": both}
    assert plan == json.dumps(json.loads(plan), indent=1, sort_keys=True) + "\n"
    for kind, folder in (("trades", "trades_lean"), ("derivative_ticker",) * 2, ("liquidations",) * 2, ("incremental_book_L2",) * 2):
        lines = (base / "_receipts" / kind / f"{DAY}.tsv").read_text().splitlines()
        assert [line.split("\t")[1].partition(".")[0] for line in lines] == both
        for line in lines:  # `coverage.check_day`
            size, name = line.split("\t")
            assert int(size) > 0 and (base / folder / DAY / name).stat().st_size == int(size)
    # The tape holds no `book:1`: nothing of it is planned, written or receipted.
    assert not (base / "book_ticker").exists() and not (base / "_receipts" / "book_ticker").exists()

    silent = base / "liquidations" / DAY / "XUSDT.csv.gz"
    assert gzip.decompress(silent.read_bytes()) == b""
    manifest = {row["path"]: row for row in map(json.loads, (base / "manifest.jsonl").read_text().splitlines())}
    receipt = manifest[f"bybit/liquidations/{DAY}/XUSDT.csv.gz"]
    assert (receipt["rows"], receipt["header"], receipt["bytes"]) == (0, [], silent.stat().st_size)
    assert set(receipt) == {"path", "exchange", "type", "day", "symbol", "bytes", "sha256", "rows", "header"}

    # The minute the connection was down is one hole, stated on every type it cut.
    down = [["shard_disconnected", DAY_US + 21_570_000_000, DAY_US + 21_630_000_000]]
    assert written[0]["holes"] == {name: down for name in types if name != "book_ticker"}
    assert written[0]["unrecorded_hours"] == []
    state = json.loads((base / "_exports" / f"{DAY}.json").read_text())
    assert state["day"] == DAY and all(each == {"whole": True, "why": ""} for each in state["types"].values())
    # Nothing is left to do, and nothing is written again.
    before = {path: path.stat().st_mtime_ns for path in base.rglob("*.gz")}
    assert export_days(str(root), [DAY], tmp_path / "out", types=types) == []
    assert before == {path: path.stat().st_mtime_ns for path in base.rglob("*.gz")}


def test_a_day_that_is_not_whole_has_no_receipt_and_says_why(tmp_path: Path) -> None:
    root = _recorded_day(tmp_path / "bybit-linear")
    base = tmp_path / "out" / "bybit"

    def state() -> dict[str, Any]:
        return json.loads((base / "_exports" / f"{DAY}.json").read_text())["types"]

    # Half its symbols: planned for all, confirmed for none.
    export_days(str(root), [DAY], tmp_path / "out", symbols=["XUSDT"], types=["derivative_ticker"])
    assert state()["derivative_ticker"] == {"whole": False, "why": "1 symbols not exported"}
    assert json.loads((base / "_plans" / f"{DAY}.json").read_text()) == {"derivative_ticker": ["AUSDT", "XUSDT"]}
    assert not (base / "_receipts").exists()
    # The other half, by a later run: whole now. Another type stays its own matter.
    export_days(str(root), [DAY], tmp_path / "out", types=["derivative_ticker"])
    receipt = base / "_receipts" / "derivative_ticker" / f"{DAY}.tsv"
    assert state()["derivative_ticker"]["whole"] and len(receipt.read_text().splitlines()) == 2
    export_days(str(root), [DAY], tmp_path / "out", types=["liquidations"], symbols=["XUSDT"])
    assert receipt.exists() and state()["derivative_ticker"]["whole"] and not state()["liquidations"]["whole"]

    # An hour no record speaks for: whatever was lost in it is not stated, so nothing is confirmed or planned.
    partly = _recorded_day(tmp_path / "partly" / "bybit-linear", covered=range(23))
    (entry, _) = export_days(str(partly), [DAY], tmp_path / "out2", types=["trades_lean"])
    assert entry["unrecorded_hours"] == [f"{DAY}T23"]
    base = tmp_path / "out2" / "bybit"
    assert state()["trades_lean"] == {"whole": False, "why": "1 hours without a coverage record"}
    assert not (base / "_receipts").exists() and not (base / "_plans").exists()


@pytest.mark.parametrize("state", ["being written", "to be rebuilt"])
def test_an_hour_that_may_still_gain_rows_makes_no_day_whole(tmp_path: Path, state: str) -> None:
    """Its coverage record can be down while its segments are open: all 24 hours are
    there, each with its record, and the rows of the last are not."""

    root = _recorded_day(tmp_path / "bybit-linear")
    out = tmp_path / "out"
    base = out / "bybit"
    hour = root / DAY / "23"
    late = [_trade(23 * HOUR_NS / MS + at, "XUSDT", f"late{at}") for at in range(1, 101)]
    _segment(root, "XUSDT", late, hour=23)
    (whole,) = (hour / "XUSDT").iterdir()
    mark = hour / "_meta" / "repair.pending"
    if state == "being written":
        whole.unlink()
        open_segment = hour / "XUSDT" / "segment-000000.jsonl.partial"
        open_segment.write_text(_lines(late[:40]))
    else:
        mark.write_text("{}")

    def trades() -> int:
        return len(_read(base / "trades" / DAY / "XUSDT.csv.gz"))

    with pytest.raises(ExportError, match=f"23 of {DAY}'s 24 hours finished.*{DAY}T23"):
        export_days(str(root), [DAY], out, types=["trades", "trades_lean"])
    assert not (base / "trades").exists()
    # A part asked for is given, and called one: not whole, no receipt, and cut again each time.
    for _ in range(2):
        entries = export_days(str(root), [DAY], out, allow_partial=True, types=["trades", "trades_lean"])
        assert len(entries) == 2 and all(f"{DAY}T23" not in entry["hours"] for entry in entries)
        assert entries[0]["unfinished_hours"] == [f"{DAY}T23"]
        assert trades() == 1 + (40 if state == "being written" else 100)
        said = json.loads((base / "_exports" / f"{DAY}.json").read_text())["types"]["trades_lean"]
        assert said == {"whole": False, "why": "1 hours not finished"} and not (base / "_receipts").exists()
    if state == "being written":
        open_segment.unlink()
        _segment(root, "XUSDT", late, hour=23)
    else:
        mark.unlink()
    export_days(str(root), [DAY], out, types=["trades", "trades_lean"])
    assert trades() == 101 and (base / "_receipts" / "trades" / f"{DAY}.tsv").exists()
    assert export_days(str(root), [DAY], out, types=["trades", "trades_lean"]) == []


def test_an_hour_that_came_late_has_its_days_symbols_cut_again(tmp_path: Path) -> None:
    root = _segment(tmp_path / "bybit-linear", "XUSDT", [_trade(1, "XUSDT", "t1")])
    out = tmp_path / "out"
    export_days(str(root), [DAY], out, allow_partial=True, types=["trades"])
    assert export_days(str(root), [DAY], out, allow_partial=True, types=["trades"]) == []
    _segment(root, "XUSDT", [_trade(HOUR_NS / MS + 1, "XUSDT", "t2")], hour=1)
    (entry,) = export_days(str(root), [DAY], out, allow_partial=True, types=["trades"])
    assert entry["hours"] == [f"{DAY}T00", f"{DAY}T01"]
    assert [row["id"] for row in _read(out / "bybit" / "trades" / DAY / "XUSDT.csv.gz")] == ["t1", "t2"]
    # A type asked for later is cut alone, beside the ones that are there.
    (entry,) = export_days(str(root), [DAY], out, allow_partial=True, types=["trades", "derivative_ticker"])
    assert entry["types"] == ["derivative_ticker"]


# ------------------------------------------------------------ whose day it is


@pytest.mark.parametrize("overwrite", [False, True])
def test_a_day_another_producer_wrote_is_left_alone(overwrite: bool, tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    root = _recorded_day(tmp_path / "bybit-linear")
    base = tmp_path / "out" / "bybit"
    # As a Tardis download leaves them: one type's files, another's lean ones, a third's receipt.
    theirs = {
        base / "derivative_ticker" / DAY / "XUSDT.csv.gz": b"theirs",
        base / "trades_lean" / DAY / "AUSDT.parquet": b"theirs too",
        base / "_receipts" / "liquidations" / f"{DAY}.tsv": b"6\tXUSDT.csv.gz\n",
    }
    for path, held in theirs.items():
        path.parent.mkdir(parents=True)
        path.write_bytes(held)
    types = ("incremental_book_L2", "trades", "derivative_ticker", "liquidations")
    with caplog.at_level(logging.WARNING):
        written = export_days(str(root), [DAY], tmp_path / "out", types=types, overwrite=overwrite)
    assert f"bybit {DAY}: trades, derivative_ticker, liquidations there is another producer's; left alone" in caplog.text
    assert [entry["types"] for entry in written] == [["incremental_book_L2"]] * 2
    assert {path: path.read_bytes() for path in theirs} == theirs
    assert not (base / "trades").exists() and not (base / "liquidations").exists()
    assert set(json.loads((base / "_exports" / f"{DAY}.json").read_text())["types"]) == {"incremental_book_L2"}


def test_a_run_that_was_killed_leaves_a_day_that_is_still_ours(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A file is there before the line that names it: the claim, made first, says whose it is."""

    root = _recorded_day(tmp_path / "bybit-linear")

    def killed(self: Any, entry: Any) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(tardis._Days, "_record", killed)
        with pytest.raises(KeyboardInterrupt):
            export_days(str(root), [DAY], tmp_path / "out", types=["trades"])
    base = tmp_path / "out" / "bybit"
    assert list((base / "trades").rglob("*.csv.gz")) and not (base / "exports.jsonl").exists()
    assert len(export_days(str(root), [DAY], tmp_path / "out", types=["trades"])) == 2


def test_an_overwritten_day_is_not_confirmed_while_it_is_written(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _recorded_day(tmp_path / "bybit-linear")
    receipt = tmp_path / "out" / "bybit" / "_receipts" / "derivative_ticker" / f"{DAY}.tsv"
    export_days(str(root), [DAY], tmp_path / "out", types=["derivative_ticker"])
    held = receipt.read_text()
    seen: list[bool] = []
    record = tardis._Days._record
    monkeypatch.setattr(tardis._Days, "_record", lambda self, entry: (seen.append(receipt.exists()), record(self, entry))[1])
    export_days(str(root), [DAY], tmp_path / "out", types=["derivative_ticker"], overwrite=True)
    assert seen == [False, False] and receipt.read_text() == held


# ------------------------------------------------------------ the other files


@pytest.mark.parametrize("fan", [200, 2])
def test_the_grouped_file_holds_every_perpetual_in_receive_order(fan: int, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(tardis, "MERGE_FILES", fan)
    root = tmp_path / "bybit-linear"
    for index, symbol in enumerate(("AUSDT", "BUSDT", "CUSDT", "DUSDT", "BTC-26MAR27")):
        rows = [_trade(at * 10 + index, symbol, f"{symbol}-{at}") for at in range(5)] + [_trade(100, symbol, f"{symbol}-tie")]
        if symbol == "AUSDT":
            rows.append(
                liquidation_row(
                    venue="bybit", symbol=symbol, local_receive_ts_ns=DAY_NS + 200 * MS, exchange_system_ts_ns=1, exchange_ts_ns=DAY_NS,
                    position_side="Sell", qty="3", bankruptcy_price="9.90",
                )
            )
        _segment(root, symbol, rows)
    listed = [
        {
            "symbol": symbol, "contractType": kind, "status": "Trading", "baseCoin": "A", "quoteCoin": "USDT", "settleCoin": "USDT",
            "priceFilter": {"tickSize": "1"}, "lotSizeFilter": {"qtyStep": "1", "minOrderQty": "1"},
        }
        for symbol, kind in (("AUSDT", "LinearPerpetual"), ("BTC-26MAR27", "LinearFutures"))
    ]
    _write(root / DAY / "00" / "_meta" / "instruments-x.json", json.dumps({"kind": "instruments_snapshot", "recorded_at_ns": 1, "rows": listed}) + "\n")
    options: dict[str, Any] = {"allow_partial": True, "types": ["trades", "liquidations", "incremental_book_L2"], "grouped": True}
    written = export_days(str(root), [DAY], tmp_path / "out", **options)

    folder = tmp_path / "out" / "bybit" / "trades" / DAY
    grouped = _read(folder / "PERPETUALS.csv.gz")
    single = [row for symbol in ("AUSDT", "BUSDT", "CUSDT", "DUSDT") for row in _read(folder / f"{symbol}.csv.gz")]
    # A dated future is no perpetual; rows of one stamp stand in the symbols' order.
    assert grouped == sorted(single, key=lambda row: int(row["local_timestamp"]))
    assert len(grouped) == 24 and list(grouped[0]) == list(COLUMNS["trades"])
    assert written[-1]["symbol"] == "PERPETUALS" and [each["type"] for each in written[-1]["files"]] == ["trades", "liquidations"]
    assert len(_read(tmp_path / "out" / "bybit" / "liquidations" / DAY / "PERPETUALS.csv.gz")) == 1
    assert not list(tmp_path.rglob("*.part")) and not (tmp_path / "out" / "bybit" / "incremental_book_L2").exists()
    assert export_days(str(root), [DAY], tmp_path / "out", **options) == []


def test_the_lean_file_is_the_trades_file_without_its_names(tmp_path: Path) -> None:
    pl = pytest.importorskip("polars")
    rows = [_trade(1, "XUSDT", "t1", "1.50"), _trade(2, "XUSDT", "t2", "1.75", "Sell"), _trade(3, "XUSDT", "t1", "1.50"), _trade(4, "XUSDT", ""), _trade(5, "XUSDT", "")]
    root = _segment(tmp_path / "bybit-linear", "XUSDT", rows)
    entry = _export(root, tmp_path / "out", types=("trades", "trades_lean"))
    frame = pl.read_parquet(tmp_path / "out" / "bybit" / "trades_lean" / DAY / "XUSDT.parquet")
    assert dict(frame.schema) == {"timestamp": pl.Int64, "local_timestamp": pl.Int64, "buy": pl.Boolean, "price": pl.Float64, "amount": pl.Float64}
    # A trade id's first row alone, and rows without one all kept: `research/data/tardis/lean.py`.
    assert frame.rows() == [
        (DAY_US - 2_000, DAY_US + 1_000, True, 1.5, 2.0),
        (DAY_US - 1_000, DAY_US + 2_000, False, 1.75, 2.0),
        (DAY_US + 1_000, DAY_US + 4_000, True, 1.5, 2.0),
        (DAY_US + 2_000, DAY_US + 5_000, True, 1.5, 2.0),
    ]
    assert [(each["type"], each["rows"]) for each in entry["files"]] == [("trades", 5), ("trades_lean", 4)]


def test_the_rebuilt_books_follow_the_levels_they_track(tmp_path: Path) -> None:
    """A row where one of the best five changed and none where only a deeper
    one did, or where a size was written another way; the book_snapshot_25 row
    each time any did."""

    bids = [[f"{100 - level}", "1"] for level in range(8)]
    rows = [
        _book(1, True, 10, bids, [["101", "1"]]),
        _book(2, False, 11, [["94", "2"]], []),  # the seventh
        _book(3, False, 12, [["96", "0"]], []),  # the fifth goes, the sixth moves up
        _book(4, False, 13, [["100", "1.0"]], []),  # no change of size
        _book(5, False, 14, [["100.5", "4"], ["100.5", "0"]], []),  # there and gone within a message
        _book(6, False, 15, [], [["101", "0"]]),
    ]
    root = _segment(tmp_path / "bybit-linear", "XUSDT", rows)
    _export(root, tmp_path / "out", types=("book_snapshot_5", "book_snapshot_25", "quotes"))

    def stamps(name: str) -> list[int]:
        return [(int(row["local_timestamp"]) - DAY_US) // 1_000 for row in _read(tmp_path / "out" / "bybit" / name / DAY / "XUSDT.csv.gz")]

    assert stamps("book_snapshot_5") == [1, 3, 6]
    assert stamps("book_snapshot_25") == [1, 2, 3, 6]
    assert stamps("quotes") == [1, 6]
    (first, second, third) = _read(tmp_path / "out" / "bybit" / "book_snapshot_5" / DAY / "XUSDT.csv.gz")
    assert list(first) == list(COLUMNS["book_snapshot_5"]) and len(COLUMNS["book_snapshot_25"]) == 104
    assert (first["asks[0].price"], first["bids[4].price"], first["asks[1].price"]) == ("101", "96", "")
    assert second["bids[4].price"] == "95" and (third["asks[0].price"], third["bids[0].amount"]) == ("", "1")


def test_a_day_is_the_24_hours_of_its_date() -> None:
    assert datetime.fromisoformat(DAY) - timedelta(days=1) == datetime.fromisoformat(BEFORE)
    assert tardis._floor_us(DAY) == DAY_US and tardis._hour_before(DAY) == f"{BEFORE}T23"
