"""`market_tape.parity`: a day of ours against Tardis's file of it."""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import pytest

from market_tape.parity import ParityError, client_files, compare, compare_file, main, number
from market_tape.tardis import COLUMNS

DAY = "2026-12-01"
T0 = 1_796_083_200_000_000  # 2026-12-01T00:00:00Z in µs


def write(root: Path, data_type: str, rows: list[str], symbol: str = "BTCUSDT", header: str | None = None) -> None:
    path = root / "bybit" / data_type / DAY / f"{symbol}.csv.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = header if header is not None else ",".join(COLUMNS[data_type])
    body = "".join(f"bybit,{symbol},{row}\n" for row in rows)
    path.write_bytes(gzip.compress(f"{text}\n{body}".encode() if text else b""))


def trade(ident: str, at: int = 0, price: str = "1.5", amount: str = "2", side: str = "buy", late: int = 40) -> str:
    return f"{T0 + at},{T0 + at + late * 1000},{ident},{side},{price},{amount}"


def one(tmp_path: Path, data_type: str, ours: list[str], theirs: list[str], **options):
    write(tmp_path / "ours", data_type, ours)
    write(tmp_path / "theirs", data_type, theirs)
    return compare_file(tmp_path / "ours", tmp_path / "theirs", "bybit", data_type, DAY, "BTCUSDT", **options)


def test_numbers_are_compared_as_decimals() -> None:
    assert number("1.0500") == number("1.05") == "1.05"
    assert number("100") == "100" and number("100.0") == "100"
    assert number("1e-7") == number("0.0000001")
    assert number("-0.0") == "0" and number("") == ""
    assert number("0.123456789012345") != number("0.123456789012346")
    # What a double holds of it is all Tardis can state.
    assert number("0.12345678901234567891") == number("0.12345678901234568")
    assert number("5278431.390000000000001") == "5278431.39"


def test_equal_trades_pass_whatever_their_spelling_and_receipt(tmp_path: Path) -> None:
    ours = [trade("a", late=45), trade("b", 10, price="1.50")]
    result = one(tmp_path, "trades", ours, [trade("a"), trade("b", 10)])
    assert result.passed and (result.matched, result.missing, result.extra, result.differ) == (2, 0, 0, 0)
    assert result.later_ms == 2.5 and result.lag_ms == (42.5, 40.0)


def test_a_missing_trade_fails_and_names_its_hour(tmp_path: Path) -> None:
    late = 5 * 3_600_000_000
    theirs = [trade("a"), trade("b", late), trade("b", late)]
    result = one(tmp_path, "trades", [trade("a"), trade("c")], theirs)
    assert not result.passed and result.why == "1 missing"
    assert (result.theirs, result.missing, result.extra, result.missing_hours) == (2, 1, 1, {"05": 1})
    assert one(tmp_path, "trades", [trade("a")], theirs, tolerance=0.5).passed


def test_a_different_value_or_a_repeated_id_of_ours_fails_at_any_tolerance(tmp_path: Path) -> None:
    assert one(tmp_path, "trades", [trade("a", price="1.51")], [trade("a")], tolerance=1.0).why == "1 differ"
    assert one(tmp_path, "trades", [trade("a"), trade("a")], [trade("a")], tolerance=1.0).why == "1 differ"


def test_equal_liquidations_are_counted(tmp_path: Path) -> None:
    result = one(tmp_path, "liquidations", [trade("")], [trade(""), trade("")])
    assert (result.matched, result.missing, result.passed) == (1, 1, False)


def test_a_ticker_is_compared_by_what_each_stamp_ended_on(tmp_path: Path) -> None:
    def row(at: int, oi: str) -> str:
        return f"{T0 + at},{T0 + at + 9},{T0},0.0001,,{oi},1,1,1"

    assert one(tmp_path, "derivative_ticker", [row(1, "4"), row(1, "5")], [row(1, "5.0")]).passed
    result = one(tmp_path, "derivative_ticker", [row(1, "5")], [row(1, "6")])
    assert result.why == "1 differ" and "open_interest 5/6" in result.examples[0]


def book(at: int, snapshot: bool, *levels: tuple[str, str, str]) -> list[str]:
    flag = "true" if snapshot else "false"
    return [f"{T0 + at},{T0 + at + 5},{flag},{side},{price},{amount}" for side, price, amount in levels]


def test_books_are_compared_by_the_book_they_build(tmp_path: Path) -> None:
    base = book(0, True, ("bid", "9", "1"), ("bid", "8", "1"), ("ask", "10", "1"))
    split = [*base, *book(1, False, ("bid", "9", "0")), *book(2, False, ("bid", "8", "3")), *book(30_000_000, False, ("ask", "11", "1"))]
    joined = [*base, *book(2, False, ("bid", "9", "0"), ("bid", "8", "3.0")), *book(30_000_000, False, ("ask", "11", "1"))]
    result = one(tmp_path, "incremental_book_L2", split, joined)
    assert result.passed and result.matched >= 3 and result.differ == 0

    lost = [*base, *book(2, False, ("bid", "8", "3")), *book(30_000_000, False, ("ask", "11", "1"))]
    result = one(tmp_path, "incremental_book_L2", lost, joined)
    assert not result.passed and result.differ == result.matched and "bid 1" in result.examples[0]


def test_a_snapshot_replaces_the_book(tmp_path: Path) -> None:
    last = book(2, True, ("bid", "8", "1"))
    theirs = [*book(0, True, ("bid", "9", "1")), *book(1, False, ("bid", "7", "1")), *last]
    assert one(tmp_path, "incremental_book_L2", last, theirs).passed
    # Two snapshots with nothing between them are two books, not one.
    assert one(tmp_path, "incremental_book_L2", last, [*book(1, True, ("bid", "9", "1")), *last]).passed


def test_our_book_ending_early_is_missing(tmp_path: Path) -> None:
    base = book(0, True, ("bid", "9", "1"))
    result = one(tmp_path, "incremental_book_L2", base, [*base, *book(60_000_000, False, ("bid", "8", "1"))])
    assert result.missing > 0 and not result.passed


def test_a_file_we_lack_fails_unless_tardis_s_is_empty(tmp_path: Path) -> None:
    write(tmp_path / "theirs", "trades", [trade("a")])
    (result,) = compare(tmp_path / "ours", tmp_path / "theirs", "bybit", [DAY], types=["trades"])
    assert not result.passed and result.why == "we have no file"
    write(tmp_path / "theirs", "trades", [], header="")
    (result,) = compare(tmp_path / "ours", tmp_path / "theirs", "bybit", [DAY], types=["trades"])
    assert result.passed and result.why == "both empty"


def test_a_malformed_file_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ParityError, match="header"):
        write(tmp_path / "ours", "trades", [], header="a,b")
        write(tmp_path / "theirs", "trades", [trade("a")])
        list(compare(tmp_path / "ours", tmp_path / "theirs", "bybit", [DAY], types=["trades"]))
    with pytest.raises(ParityError, match="cells"):
        one(tmp_path, "trades", ["1,2"], [trade("a")])
    with pytest.raises(ParityError, match="no file"):
        list(compare(tmp_path, tmp_path / "theirs", "okex-swap", [DAY]))


def test_the_command_exits_by_the_verdict(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    write(tmp_path / "ours", "trades", [trade("a")])
    write(tmp_path / "theirs", "trades", [trade("a")])
    arguments = [str(tmp_path / "ours"), str(tmp_path / "theirs"), "--exchange", "bybit", "--days", DAY, "--types", "trades"]
    assert main(arguments) == 0
    write(tmp_path / "theirs", "trades", [trade("a"), trade("b")], symbol="ETHUSDT")
    assert main([*arguments, "--jobs", "2"]) == 1
    assert "1 of 2 files pass" in capsys.readouterr().out
    with pytest.raises(SystemExit) as refused:
        main([*arguments[:-1], "nonsense"])
    assert refused.value.code == 2


def test_a_book_of_ours_with_no_row_in_it_is_missing_all_of_tardiss(tmp_path: Path) -> None:
    def level(at: int, bid: str) -> str:
        return f"{T0 + at * 1_000_000},{T0 + at * 1_000_000},true,bid,1.5,{bid}"

    result = one(tmp_path, "incremental_book_L2", [], [level(1, "3"), level(25, "4")])
    assert not result.passed and (result.matched, result.missing, result.theirs) == (0, 3, 2)
    assert one(tmp_path, "incremental_book_L2", [], []).why == "both empty"


def test_a_ticker_no_stamp_of_which_is_the_venues_is_compared_by_what_it_says(tmp_path: Path) -> None:
    """Bitget's connections each stamp it, and Hyperliquid's has none but the receiver's."""

    def row(at: int, last: str) -> str:
        return f"{T0 + at},{T0 + at},{T0},0.0001,,5,{last},1,1"

    def compared(ours: list[str], theirs: list[str], **options: Any) -> Any:
        for side, rows in (("ours", ours), ("theirs", theirs)):
            path = tmp_path / side / "bitget-futures" / "derivative_ticker" / DAY / "BTCUSDT.csv.gz"
            path.parent.mkdir(parents=True, exist_ok=True)
            head = ",".join(COLUMNS["derivative_ticker"])
            path.write_bytes(gzip.compress("".join([head + "\n", *(f"bitget-futures,BTCUSDT,{line}\n" for line in rows)]).encode()))
        return compare_file(tmp_path / "ours", tmp_path / "theirs", "bitget-futures", "derivative_ticker", DAY, "BTCUSDT", **options)

    theirs = [row(1, "7"), row(10, "8"), row(20, "7"), row(30, "9")]
    assert compared([row(2, "7"), row(9, "8.0"), row(23, "7"), row(30, "9")], theirs).passed
    short = compared([row(2, "7"), row(9, "8"), row(30, "9")], theirs)
    assert (short.why, short.matched, short.extra) == ("1 missing", 3, 0)
    # A stretch of a live run: the rows at its ends may be on one side alone; one inside may not.
    between = (T0, T0 + 100)
    assert compared([row(9, "8"), row(23, "7"), row(31, "9"), row(40, "10")], [row(1, "6"), *theirs[1:]], between=between).passed
    assert compared([row(2, "7"), row(23, "7"), row(31, "9")], theirs, between=between).why == "1 missing"
    # A feed of ours that died part-way is no matter of ends.
    minute = 60 * 1_000_000
    hour = [row(at * minute, str(at)) for at in range(1, 41)]
    died = compared(hour[:10], hour, between=(T0, T0 + 41 * minute))
    assert (died.why, died.matched) == ("30 missing", 10)


# ------------------------------------------------- Tardis's client, run live


SECOND = 1_000_000


def heard(path: Path, *messages: dict[str, Any], tail: str = "") -> Path:
    """A run of tools/tardis_live.mjs, each message received 40 ms after its stamp."""

    path.write_text(
        "".join(
            json.dumps({"symbol": "BTCUSDT", "exchange": "bybit", "localTimestamp": message["timestamp"] + 40_000, **message}) + "\n"
            for message in messages
        )
        + tail
    )
    return path


def client_trade(at: float, ident: str) -> dict[str, Any]:
    return {"type": "trade", "timestamp": T0 + int(at * SECOND), "id": ident, "price": 1.5, "amount": 2, "side": "buy"}


def client_book(at: float, snapshot: bool, bid: float) -> dict[str, Any]:
    levels = [{"price": 1.5, "amount": bid}]
    return {"type": "book_change", "timestamp": T0 + int(at * SECOND), "isSnapshot": snapshot, "bids": levels, "asks": []}


def test_a_live_run_of_tardiss_client_is_compared_over_what_both_heard(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def level(at: float, snapshot: str, bid: str) -> str:
        return f"{T0 + int(at * SECOND)},{T0 + int(at * SECOND) + 9},{snapshot},bid,1.5,{bid}"

    # The client came at 100 s and left at 160 s. What it has of its first and last moments,
    # and what we have of the time around them, is neither side's fault.
    theirs = heard(
        tmp_path / "theirs.jsonl",
        client_book(100, True, 3),
        client_trade(101, "a list from before the recorder's"),
        {"type": "liquidation", "timestamp": T0 + 120 * SECOND, "price": 1e-7, "amount": 4, "side": "sell"},
        client_trade(120, "b"),
        client_book(130, False, 7),
        {"type": "disconnect", "timestamp": T0 + 131 * SECOND, "symbols": ["BTCUSDT"]},
        client_trade(160, "the last"),
        tail='{"type":"trade","sym',
    )
    ours = tmp_path / "ours"
    write(ours, "trades", [trade("ours before", 90 * SECOND), trade("b", 120 * SECOND)])
    write(ours, "liquidations", [f"{T0 + 120 * SECOND},{T0 + 120 * SECOND + 9},,sell,0.0000001,4"])
    write(ours, "incremental_book_L2", [level(1, "true", "3"), level(130, "false", "7"), level(170, "false", "9")])
    arguments = [str(ours), str(theirs), "--exchange", "bybit", "--days", DAY]
    code = main(arguments)
    said = capsys.readouterr().out
    assert code == 0, said
    assert "from 2026-12-01T00:01:45.040+00:00 to 2026-12-01T00:02:35.040+00:00, 1 connections lost by the client" in said
    assert "trades BTCUSDT: matched 1, missing 0, extra 0" in said and "3 of 3 files pass" in said

    write(ours, "trades", [trade("ours before", 90 * SECOND)])
    write(ours, "incremental_book_L2", [level(1, "true", "3")])
    assert main(arguments) == 1
    said = capsys.readouterr().out
    assert "missing id b" in said and "bid 1: ours [('1.5', '3')], theirs [('1.5', '7')]" in said


def test_a_file_that_is_no_run_of_the_client_is_refused(tmp_path: Path) -> None:
    for text in ("", "timestamp,price\n", '{"type":"book_snapshot","timestamp":1}\n'):
        path = tmp_path / "theirs.jsonl"
        path.write_text(text)
        with pytest.raises(ParityError):
            client_files(path, tmp_path / "out", "bybit")
