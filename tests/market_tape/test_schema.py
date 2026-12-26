"""The row contract: what each constructor writes, and what the reader gets back."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from market_tape.blocks import BlockReader, BlockWriter
from market_tape.schema import (
    SCHEMA_VERSION,
    BookRow,
    KlineRow,
    LiquidationRow,
    SchemaError,
    TickerRow,
    TradeRow,
    book_row,
    iso_ms,
    kept_number,
    kline_row,
    liquidation_row,
    parse_row,
    table_number,
    ticker_row,
    trade_row,
)

BLOCK_FIXTURES = Path(__file__).resolve().parent / "fixtures" / "blocks"


def test_a_trade_round_trips_and_refuses_an_unknown_side() -> None:
    raw = trade_row(
        venue="bybit",
        symbol="AGIUSDT",
        local_receive_ts_ns=1_800_000_000_040_000_000,
        exchange_ts_ns=1_800_000_000_039_000_000,
        trade_id="one",
        price=0.0011,
        qty=100,
        side="Buy",
    )

    row = parse_row(raw)
    assert isinstance(row, TradeRow)
    assert (row.side, row.trade_id, row.price, row.qty) == ("Buy", "one", 0.0011, 100.0)

    with pytest.raises(SchemaError):
        trade_row(
            venue="bybit",
            symbol="AGIUSDT",
            local_receive_ts_ns=1,
            exchange_ts_ns=1,
            trade_id="one",
            price=1.0,
            qty=1.0,
            side="buy",
        )
    with pytest.raises(SchemaError):
        parse_row(dict(raw, side="Short"))


def test_a_ticker_round_trips_and_refuses_a_value_outside_the_contract() -> None:
    raw = ticker_row(
        venue="bybit",
        symbol="AGIUSDT",
        local_receive_ts_ns=1_800_000_000_010_000_000,
        exchange_system_ts_ns=1_800_000_000_000_000_000,
        message_type="delta",
        values={"mark_price": 0.00105, "next_funding_time_ms": 1_800_003_600_000},
        cross_sequence=42,
    )

    row = parse_row(raw)
    assert isinstance(row, TickerRow)
    assert row.message_type == "delta"
    assert row.cross_sequence == 42
    assert row.values == {"mark_price": 0.00105, "next_funding_time_ms": 1_800_003_600_000}
    assert isinstance(row.values["next_funding_time_ms"], int)

    with pytest.raises(SchemaError):
        ticker_row(
            venue="bybit",
            symbol="AGIUSDT",
            local_receive_ts_ns=1,
            exchange_system_ts_ns=1,
            message_type="delta",
            values={"basis": 1.0},
        )
    with pytest.raises(SchemaError):
        parse_row(dict(raw, values={"basis": 1.0}))
    with pytest.raises(SchemaError):
        parse_row(dict(raw, values=None))


def test_a_row_needs_a_kind_a_venue_a_symbol_and_a_receive_clock() -> None:
    base = {"kind": "public_trade", "venue": "bybit", "symbol": "AGIUSDT", "local_receive_ts_ns": 1, "side": "Buy"}
    with pytest.raises(SchemaError, match="unknown row kind"):
        parse_row(dict(base, kind="open_interest"))
    with pytest.raises(SchemaError, match="lacks a venue"):
        parse_row({key: value for key, value in base.items() if key != "venue"})
    with pytest.raises(SchemaError, match="lacks a symbol"):
        parse_row({key: value for key, value in base.items() if key != "symbol"})
    with pytest.raises(SchemaError, match="lacks local_receive_ts_ns"):
        parse_row({key: value for key, value in base.items() if key != "local_receive_ts_ns"})


@pytest.mark.parametrize(
    ("kind", "fields", "dropped"),
    [
        ("public_trade", {"side": "Buy", "price": 1.5, "qty": 2.0}, "price"),
        ("public_trade", {"side": "Buy", "price": 1.5, "qty": 2.0}, "qty"),
        ("liquidation", {"position_side": "Sell", "qty": 2.0, "bankruptcy_price": 1.5}, "bankruptcy_price"),
        ("kline", {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0, "turnover": 4.0}, "low"),
        ("funding_settlement", {"funding_time_ms": 1, "funding_rate": 0.0001}, "funding_rate"),
        ("account_ratio", {"ts_ms": 1, "period": "5min", "buy_ratio": 0.6, "sell_ratio": 0.4}, "sell_ratio"),
        ("top_account_ratio", {"ts_ms": 1, "period": "5min", "buy_ratio": 0.6, "sell_ratio": 0.4}, "buy_ratio"),
        ("top_position_ratio", {"ts_ms": 1, "period": "5min", "buy_ratio": 0.6, "sell_ratio": 0.4}, "sell_ratio"),
        ("taker_volume", {"ts_ms": 1, "period": "5min", "buy_volume": 6.0, "sell_volume": 4.0}, "buy_volume"),
    ],
)
def test_a_number_a_row_always_carries_is_never_read_as_zero(kind: str, fields: dict, dropped: str) -> None:
    """A trade without a price once read as a print at 0.0, which `bars` took
    as the minute's low; the row is the tape's fault and is refused."""

    base = {"kind": kind, "venue": "bybit", "symbol": "AGIUSDT", "local_receive_ts_ns": 1, **fields}
    parse_row(base)
    with pytest.raises(SchemaError, match=f"lacks {dropped}"):
        parse_row({key: value for key, value in base.items() if key != dropped})
    for unreadable in ("x", float("nan"), float("inf")):
        with pytest.raises(SchemaError, match=dropped):
            parse_row(dict(base, **{dropped: unreadable}))


def test_an_unreadable_ticker_value_is_a_schema_error() -> None:
    base = {"kind": "ticker", "venue": "bybit", "symbol": "AGIUSDT", "local_receive_ts_ns": 1}
    with pytest.raises(SchemaError, match="mark_price"):
        parse_row(dict(base, values={"mark_price": "x"}))
    with pytest.raises(SchemaError, match="next_funding_time_ms"):
        parse_row(dict(base, values={"next_funding_time_ms": "soon"}))


def test_a_settled_funding_payment_and_an_account_ratio_bucket_round_trip() -> None:
    from market_tape.schema import (
        KIND_ACCOUNT_RATIO,
        KIND_FUNDING,
        AccountRatioRow,
        FundingRow,
        account_ratio_row,
        feed_of_row,
        funding_row,
    )

    funding = funding_row(
        venue="bybit",
        symbol="AGIUSDT",
        local_receive_ts_ns=1_800_000_180_000_000_000,
        funding_time_ms=1_800_000_000_000,
        funding_rate=-0.00031,
    )
    assert funding["kind"] == KIND_FUNDING and feed_of_row(funding) == "funding"
    row = parse_row(funding)
    assert isinstance(row, FundingRow)
    assert (row.symbol, row.funding_time_ms, row.funding_rate) == ("AGIUSDT", 1_800_000_000_000, -0.00031)
    assert row.kind == KIND_FUNDING

    ratio = account_ratio_row(
        venue="bybit",
        symbol="AGIUSDT",
        local_receive_ts_ns=1_800_000_180_000_000_000,
        period="5min",
        ts_ms=1_800_000_000_000,
        buy_ratio=0.62,
        sell_ratio=0.38,
    )
    assert ratio["kind"] == KIND_ACCOUNT_RATIO and feed_of_row(ratio) == "account_ratio"
    row = parse_row(ratio)
    assert isinstance(row, AccountRatioRow)
    assert (row.period, row.ts_ms, row.buy_ratio, row.sell_ratio) == ("5min", 1_800_000_000_000, 0.62, 0.38)
    # Both stamps are the venue's and required: a row without one is not a row.
    with pytest.raises(SchemaError):
        parse_row({k: v for k, v in funding.items() if k != "funding_time_ms"})
    with pytest.raises(SchemaError):
        parse_row({k: v for k, v in ratio.items() if k != "ts_ms"})


def test_the_top_trader_ratios_and_taker_volume_round_trip_each_as_its_own_feed() -> None:
    """Binance's three further statistics: two ratios with the account ratio's
    fields, and a volume pair. Each kind is its own feed and its own typed row,
    so a reader telling them apart by type never takes one for another."""

    from market_tape.schema import (
        LANE_ROW_TYPES,
        AccountRatioRow,
        TakerVolumeRow,
        TopAccountRatioRow,
        TopPositionRatioRow,
        account_ratio_row,
        feed_of_row,
        taker_volume_row,
        top_account_ratio_row,
        top_position_ratio_row,
    )

    common = {"venue": "binance", "symbol": "BTCUSDT", "local_receive_ts_ns": 1_800_000_180_000_000_000, "period": "5min"}
    rows = [
        (account_ratio_row(**common, ts_ms=1_800_000_000_000, buy_ratio=0.6, sell_ratio=0.4), AccountRatioRow),
        (top_account_ratio_row(**common, ts_ms=1_800_000_000_000, buy_ratio=0.55, sell_ratio=0.45), TopAccountRatioRow),
        (top_position_ratio_row(**common, ts_ms=1_800_000_000_000, buy_ratio=0.7, sell_ratio=0.3), TopPositionRatioRow),
        (taker_volume_row(**common, ts_ms=1_800_000_000_000, buy_volume=387.33, sell_volume=420.1), TakerVolumeRow),
    ]
    assert [raw["kind"] for raw, _ in rows] == ["account_ratio", "top_account_ratio", "top_position_ratio", "taker_volume"]
    for raw, typed in rows:
        assert feed_of_row(raw) == raw["kind"]
        row = parse_row(raw)
        assert type(row) is typed and row.kind == raw["kind"] and isinstance(row, LANE_ROW_TYPES)
        assert (row.venue, row.symbol, row.period, row.ts_ms) == ("binance", "BTCUSDT", "5min", 1_800_000_000_000)
        with pytest.raises(SchemaError, match="ts_ms"):
            parse_row({key: value for key, value in raw.items() if key != "ts_ms"})
    taker = parse_row(rows[3][0])
    assert isinstance(taker, TakerVolumeRow) and (taker.buy_volume, taker.sell_volume) == (387.33, 420.1)
    assert set(rows[3][0]) == {"kind", "venue", "symbol", "local_receive_ts_ns", "period", "ts_ms", "buy_volume", "sell_volume"}


def test_the_ticker_carries_the_venues_trailing_marks() -> None:
    raw = ticker_row(
        venue="bybit",
        symbol="AGIUSDT",
        local_receive_ts_ns=1,
        exchange_system_ts_ns=1,
        message_type="snapshot",
        values={"prev_price_1h": 0.9, "prev_price_24h": 0.8, "high_price_24h": 1.2, "low_price_24h": 0.7},
    )
    row = parse_row(raw)
    assert isinstance(row, TickerRow)
    assert row.values == {"prev_price_1h": 0.9, "prev_price_24h": 0.8, "high_price_24h": 1.2, "low_price_24h": 0.7}


def test_both_host_clocks_and_the_trade_send_stamp_round_trip_and_read_as_zero_on_older_rows() -> None:
    """Every stream row may carry the host's monotonic clock beside its wall
    clock, and a trade row the send stamp of the message that carried it; a row
    written before either existed reads both as 0, never as missing."""

    stamped = trade_row(
        venue="bybit",
        symbol="AGIUSDT",
        local_receive_ts_ns=1_800_000_000_010_000_000,
        local_receive_mono_ns=987_654_321,
        exchange_system_ts_ns=1_800_000_000_009_000_000,
        exchange_ts_ns=1_800_000_000_007_000_000,
        trade_id="one",
        price=0.0011,
        qty=100,
        side="Buy",
    )
    trade = parse_row(stamped)
    assert isinstance(trade, TradeRow)
    assert trade.local_receive_mono_ns == 987_654_321
    assert trade.exchange_system_ts_ns == 1_800_000_000_009_000_000
    assert trade.exchange_ts_ns == 1_800_000_000_007_000_000

    older = dict(stamped)
    del older["local_receive_mono_ns"]
    del older["exchange_system_ts_ns"]
    trade = parse_row(older)
    assert isinstance(trade, TradeRow)
    assert trade.local_receive_mono_ns == 0 and trade.exchange_system_ts_ns == 0

    book = book_row(
        venue="bybit",
        symbol="AGIUSDT",
        snapshot=False,
        depth=50,
        local_receive_ts_ns=1_800_000_000_010_000_000,
        local_receive_mono_ns=5,
        exchange_system_ts_ns=1_800_000_000_000_000_000,
        exchange_engine_ts_ns=1_799_999_999_999_000_000,
        bids=[],
        asks=[["0.0011", "30"]],
        update_id=2,
        previous_update_id=1,
    )
    parsed = parse_row(book)
    assert isinstance(parsed, BookRow) and parsed.local_receive_mono_ns == 5
    ticker = parse_row(
        ticker_row(
            venue="bybit",
            symbol="AGIUSDT",
            local_receive_ts_ns=1,
            local_receive_mono_ns=6,
            exchange_system_ts_ns=1,
            message_type="delta",
            values={"last_price": 1.0},
        ),
    )
    assert isinstance(ticker, TickerRow) and ticker.local_receive_mono_ns == 6
    liquidation = parse_row(
        liquidation_row(
            venue="bybit",
            symbol="AGIUSDT",
            local_receive_ts_ns=1,
            local_receive_mono_ns=7,
            exchange_system_ts_ns=1,
            exchange_ts_ns=1,
            position_side="Sell",
            qty=1.0,
            bankruptcy_price=1.0,
        ),
    )
    assert isinstance(liquidation, LiquidationRow) and liquidation.local_receive_mono_ns == 7
    kline = parse_row(
        kline_row(
            venue="bybit",
            symbol="AGIUSDT",
            interval="1",
            local_receive_ts_ns=1,
            local_receive_mono_ns=8,
            exchange_system_ts_ns=1,
            start_ms=0,
            end_ms=60_000,
            open=1,
            high=1,
            low=1,
            close=1,
            volume=1,
            turnover=1,
            confirmed=True,
        ),
    )
    assert isinstance(kline, KlineRow) and kline.local_receive_mono_ns == 8


#: Longer than a double holds, with trailing zeros a double drops.
LONG_PRICE, LONG_SIZE = "0.12345678901234567890", "12345678901234567.500"


def _numbered(price: object, size: object) -> list[dict]:
    """A trade, a ticker and a liquidation holding the same two numbers."""

    clocks = {"venue": "bybit", "symbol": "AGIUSDT", "local_receive_ts_ns": 2_000, "exchange_system_ts_ns": 1_000}
    return [
        trade_row(**clocks, exchange_ts_ns=1_000, trade_id="one", price=price, qty=size, side="Buy"),
        ticker_row(
            **clocks,
            message_type="delta",
            values={"mark_price": price, "open_interest": size, "next_funding_time_ms": 1_800_003_600_000},
        ),
        liquidation_row(**clocks, exchange_ts_ns=1_000, position_side="Sell", qty=size, bankruptcy_price=price),
    ]


def _held(rows: list[dict]) -> list[tuple[object, object]]:
    trade, ticker, liquidation = rows
    values = ticker["values"]
    return [
        (trade["price"], trade["qty"]),
        (values["mark_price"], values["open_interest"]),
        (liquidation["bankruptcy_price"], liquidation["qty"]),
    ]


def test_the_venues_decimal_text_is_kept_and_typed_as_a_float() -> None:
    assert SCHEMA_VERSION == 3
    rows = json.loads(json.dumps(_numbered(LONG_PRICE, LONG_SIZE)))
    assert _held(rows) == [(LONG_PRICE, LONG_SIZE)] * 3

    trade, ticker, liquidation = map(parse_row, rows)
    assert isinstance(trade, TradeRow) and isinstance(ticker, TickerRow) and isinstance(liquidation, LiquidationRow)
    price, size = float(LONG_PRICE), float(LONG_SIZE)
    assert (trade.price, trade.qty) == (price, size)
    assert ticker.values == {"mark_price": price, "open_interest": size, "next_funding_time_ms": 1_800_003_600_000}
    assert (liquidation.bankruptcy_price, liquidation.qty) == (price, size)


def test_a_row_of_an_older_schema_reads_as_the_new_one_does() -> None:
    """Schema 1 and 2 held numbers where schema 3 holds text."""

    older, newer = _numbered(0.0011, 100.0), _numbered("0.0011", "100.0")
    assert _held(older) == [(0.0011, 100.0)] * 3
    assert [parse_row(row) for row in older] == [parse_row(row) for row in newer]


@pytest.mark.parametrize("value", ["", "x", None, "nan", "inf", float("nan"), float("-inf")])
def test_a_value_that_is_no_finite_number_is_never_kept(value: object) -> None:
    with pytest.raises(SchemaError, match="price"):
        kept_number(value, "price")
    with pytest.raises(SchemaError, match="price"):
        table_number(value, "price")
    with pytest.raises(SchemaError, match="price"):
        _numbered(value, "1")


def test_a_tables_text_becomes_the_number_a_json_answer_states() -> None:
    assert [json.dumps(table_number(text, "tick")) for text in ("0.10", "5.000", "1e-3", "100")] == ["0.1", "5", "0.001", "100"]


def test_a_time_in_milliseconds_is_written_as_iso_text() -> None:
    assert [iso_ms(ms) for ms in (0, 1_800_000_000_007)] == ["1970-01-01T00:00:00.000Z", "2027-01-15T08:00:00.007Z"]


@pytest.mark.parametrize("codec", ["none", "zstd"])
def test_a_block_file_gives_back_each_number_as_the_row_held_it(tmp_path: Path, codec: str) -> None:
    """Text comes back digit for digit and a number as a number, side by side in one block."""

    rows = _numbered(LONG_PRICE, LONG_SIZE) + _numbered(0.0011, 100.0) + _numbered("1e-7", "0")
    path = tmp_path / "segment-000000.lmtb"
    writer = BlockWriter(path, venue="bybit", symbol="AGIUSDT", codec=codec)
    for row in rows:
        writer.append(row)
    writer.close()
    with BlockReader(path) as reader:
        assert reader.header["schema"] == SCHEMA_VERSION
        read = [row for _, row in reader.rows()]
        assert json.dumps(read) == json.dumps(rows)
        assert [row for _, row in reader.rows(typed=True)] == [parse_row(row) for row in rows]


def test_a_block_file_written_before_the_text_was_kept_still_reads() -> None:
    kinds = set()
    for path in sorted(BLOCK_FIXTURES.rglob("*.lmtb")):
        assert path.read_bytes()[8] == 1, "the fixture is a file of the first version"
        with BlockReader(path) as reader:
            for _, row in reader.rows():
                kinds.add(row["kind"])
                if row["kind"] == "public_trade":
                    assert isinstance(row["price"], float) and isinstance(row["qty"], float)
                parse_row(row)
    assert {"public_trade", "ticker"} <= kinds
