"""Tardis's two metadata answers, carried on from our own instrument tables and exported days."""

from __future__ import annotations

import json
import logging
import subprocess
from pathlib import Path
from typing import Any

import pytest

from market_tape import tardis_meta
from market_tape.load import open_source
from market_tape.schema import iso_ms
from market_tape.tardis_meta import MetadataError, main, write_metadata

HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS
#: 2026-12-20T00:00:00Z.
T = 1_797_724_800_000


def _listed(symbol: str, tick: str = "0.01", **changed: Any) -> dict[str, Any]:
    lot = {"qtyStep": "0.1", "minOrderQty": "0.1", "minNotionalValue": "5"}
    for name in tuple(changed):
        if name in lot:
            lot[name] = changed.pop(name)
    return {
        "symbol": symbol, "contractType": "LinearPerpetual", "status": "Trading", "baseCoin": symbol[:-4], "quoteCoin": "USDT",
        "settleCoin": "USDT", "launchTime": "1700209664000", "deliveryTime": "0", "symbolType": "",
        "priceFilter": {"tickSize": tick}, "lotSizeFilter": lot, **changed,
    }


def _table(root: Path, at_ms: int, rows: list[dict[str, Any]]) -> None:
    """An hour's `_meta` as the recorder leaves it: the instrument table beside the tickers'."""

    stamp = iso_ms(at_ms)
    directory = root / stamp[:10] / stamp[11:13] / "_meta"
    directory.mkdir(parents=True, exist_ok=True)
    for name, held in (("instruments", rows), ("tickers", [{"symbol": "X"}])):
        payload = {"kind": f"{name}_snapshot", "venue": "bybit", "market": "linear", "schema": 3, "recorded_at_ns": at_ms * 1_000_000, "rows": held}
        path = directory / f"{name}-{at_ms}.json"
        path.write_text(json.dumps(payload) + "\n")
        subprocess.run(["zstd", "-q", "--rm", str(path)], check=True)


def _source(root: Path) -> Any:
    return open_source(str(root), venue="bybit")


def _answer(out: Path) -> dict[str, dict[str, Any]]:
    entries = json.loads((out / "bybit" / "instruments.json").read_text())
    assert isinstance(entries, list) and len({entry["id"] for entry in entries}) == len(entries)
    return {entry["id"]: entry for entry in entries}


#: Tardis's own, the shape of its documented sample.
SEED = [
    {
        "id": "AAAUSDT", "datasetId": "AAAUSDT", "exchange": "bybit", "type": "perpetual", "active": True,
        "availableSince": "2022-05-01T00:00:00.000Z", "baseCurrency": "AAA", "quoteCurrency": "USDT",
        "priceIncrement": 0.01, "amountIncrement": 1, "minTradeAmount": 1, "makerFee": 0.0001, "takerFee": 0.0006, "inverse": False,
        "contractType": "linear_perpetual", "contractMultiplier": 1000, "listing": "2022-05-01T06:00:00.000Z",
        "settlementCurrency": "USDT", "underlyingType": "pre_market",
        "changes": [{"until": "2023-01-01T08:00:00.000Z", "priceIncrement": 0.1}],
    },
    {
        "id": "GONEUSDT", "datasetId": "GONEUSDT", "exchange": "bybit", "type": "perpetual", "active": False,
        "availableSince": "2021-01-01T00:00:00.000Z", "availableTo": "2024-05-01T00:00:00.000Z", "baseCurrency": "GONE",
        "quoteCurrency": "USDT", "priceIncrement": 0.005, "amountIncrement": 0.1, "minTradeAmount": 0.1, "makerFee": 0.0001,
        "takerFee": 0.0006, "contractType": "linear_perpetual", "contractMultiplier": 1, "settlementCurrency": "USDT",
    },
    {
        "id": "BTCUSD", "datasetId": "BTCUSD", "exchange": "bybit", "type": "perpetual", "active": True,
        "availableSince": "2019-11-07T00:00:00.000Z", "baseCurrency": "BTC", "quoteCurrency": "USD", "priceIncrement": 0.5,
        "amountIncrement": 1, "minTradeAmount": 1, "makerFee": 0.0001, "takerFee": 0.0006, "inverse": True,
        "contractType": "inverse_perpetual", "contractMultiplier": 1, "settlementCurrency": "BTC",
    },
]


def test_the_seeds_history_goes_on_without_a_break(tmp_path: Path) -> None:
    """The seed was read at 02:30 of a day whose tables we have from the start:
    those before it are known to it, those after it carry it on."""

    root, out, seed = tmp_path / "tape", tmp_path / "out", tmp_path / "seed.json"
    seed.write_text(json.dumps(SEED))
    aaa = _listed("AAAUSDT", qtyStep="1", minOrderQty="1")
    _table(root, T + 1 * HOUR_MS, [_listed("AAAUSDT", "0.5", qtyStep="1", minOrderQty="1")])  # older than the seed: not folded
    _table(root, T + 3 * HOUR_MS, [aaa])
    _table(root, T + 4 * HOUR_MS, [_listed("AAAUSDT", "0.001", qtyStep="1", minOrderQty="1"), _listed("NEWUSDT", "0.02")])
    found = write_metadata(_source(root), out, seed=seed, seed_at=iso_ms(T + 5 * HOUR_MS // 2))
    assert (found["tables"], found["through"], found["waiting"]) == (2, "2026-12-20T04:00:00.000Z", [])

    answer = _answer(out)
    assert answer["AAAUSDT"] == {
        # What the table does not state, or states in other words, stays Tardis's:
        # its fees, its multiplier, its asset class.
        **SEED[0],
        "priceIncrement": 0.001,
        "minNotional": 5,
        "changes": [
            {"until": "2023-01-01T08:00:00.000Z", "priceIncrement": 0.1},
            # The seed stated no least value: before this table it is not known.
            {"until": "2026-12-20T03:00:00.000Z", "minNotional": None},
            {"until": "2026-12-20T04:00:00.000Z", "priceIncrement": 0.01},
        ],
    }
    assert answer["GONEUSDT"] == SEED[1] and answer["BTCUSD"] == SEED[2]
    assert answer["NEWUSDT"] == {
        "id": "NEWUSDT", "exchange": "bybit", "type": "perpetual", "active": True, "availableSince": "2026-12-20T00:00:00.000Z",
        "baseCurrency": "NEW", "quoteCurrency": "USDT", "priceIncrement": 0.02, "amountIncrement": 0.1, "minTradeAmount": 0.1,
        "minNotional": 5, "makerFee": 0.0002, "takerFee": 0.00055, "inverse": False, "contractType": "linear_perpetual",
        "contractMultiplier": 1, "listing": "2023-11-17T08:27:44.000Z", "settlementCurrency": "USDT", "underlyingType": "native",
    }


def test_a_symbol_closes_when_two_tables_miss_it_and_opens_again_as_itself(tmp_path: Path) -> None:
    root, out = tmp_path / "tape", tmp_path / "out"
    both = [_listed("AAAUSDT"), _listed("BBBUSDT")]

    def fold(at_ms: int, rows: list[dict[str, Any]]) -> dict[str, Any]:
        _table(root, at_ms, rows)
        return write_metadata(_source(root), out)

    fold(T, both)
    # One short answer is not a delisting, whichever run reads it.
    assert fold(T + DAY_MS - HOUR_MS, [_listed("AAAUSDT")])["waiting"] == ["BBBUSDT"]
    assert fold(T + DAY_MS, both)["waiting"] == []
    assert _answer(out)["BBBUSDT"]["active"] and "availableTo" not in _answer(out)["BBBUSDT"]

    assert fold(T + DAY_MS + 9 * HOUR_MS, [_listed("AAAUSDT"), _listed("BBBUSDT", status="Settling")])["waiting"] == ["BBBUSDT"]
    assert _answer(out)["BBBUSDT"]["active"]
    assert fold(T + DAY_MS + 10 * HOUR_MS, [_listed("AAAUSDT")])["waiting"] == []
    closed = _answer(out)["BBBUSDT"]
    # Its last day is the last table's that had it trading; the end is the next midnight.
    assert closed["active"] is False and closed["availableTo"] == "2026-12-22T00:00:00.000Z"
    assert closed["availableSince"] == "2026-12-20T00:00:00.000Z" and "changes" not in closed

    fold(T + 9 * DAY_MS, [_listed("AAAUSDT"), _listed("BBBUSDT", "0.5", launchTime="1798500000000")])
    again = _answer(out)["BBBUSDT"]
    assert again["active"] and "availableTo" not in again and again["listing"] == "2026-12-28T23:20:00.000Z"
    assert again["changes"] == [{"until": "2026-12-29T00:00:00.000Z", "priceIncrement": 0.01}] and again["priceIncrement"] == 0.5


def test_what_our_own_tables_show_changing_is_dated_word_or_number(tmp_path: Path) -> None:
    root, out = tmp_path / "tape", tmp_path / "out"
    _table(root, T, [_listed("AAAUSDT", symbolType="stock")])
    _table(root, T + HOUR_MS, [_listed("AAAUSDT", deliveryTime=str(T + 3 * DAY_MS))])
    _table(root, T + 2 * HOUR_MS, [_listed("AAAUSDT", deliveryTime=str(T + 4 * DAY_MS), minOrderQty="0.2")])
    write_metadata(_source(root), out)
    entry = _answer(out)["AAAUSDT"]
    assert (entry["underlyingType"], entry["expiry"], entry["minTradeAmount"]) == ("native", "2026-12-24T00:00:00.000Z", 0.2)
    assert entry["changes"] == [
        {"until": "2026-12-20T01:00:00.000Z", "underlyingType": "equity"},
        {"until": "2026-12-20T02:00:00.000Z", "minTradeAmount": 0.1, "expiry": "2026-12-23T00:00:00.000Z"},
    ]


def test_a_run_goes_on_from_the_last_repeats_itself_and_survives_a_stop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root, out = tmp_path / "tape", tmp_path / "out"
    path = out / "bybit" / "instruments.json"
    _table(root, T, [_listed("AAAUSDT")])
    write_metadata(_source(root), out)
    first = path.read_bytes()
    assert write_metadata(_source(root), out)["tables"] == 0 and path.read_bytes() == first

    _table(root, T + HOUR_MS, [_listed("AAAUSDT", "0.5")])
    replace = tardis_meta._replace

    def stopped(target: Path, text: str) -> None:
        if target == path:
            raise KeyboardInterrupt
        replace(target, text)

    with monkeypatch.context() as patched:
        patched.setattr(tardis_meta, "_replace", stopped)
        with pytest.raises(KeyboardInterrupt):
            write_metadata(_source(root), out)
    assert path.read_bytes() == first
    assert write_metadata(_source(root), out)["tables"] == 1
    assert _answer(out)["AAAUSDT"]["changes"] == [{"until": "2026-12-20T01:00:00.000Z", "priceIncrement": 0.01}]

    # Someone else's answer in its place is neither folded onto nor written over.
    path.write_text(json.dumps(SEED))
    with pytest.raises(MetadataError, match="not the one this wrote: give it as --seed"):
        write_metadata(_source(root), out)
    assert json.loads(path.read_text()) == SEED


def test_what_cannot_be_read_is_refused(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    root, out = tmp_path / "tape", tmp_path / "out"
    _table(root, T, [_listed("AAAUSDT", "")])
    with pytest.raises(MetadataError, match="instrument table of 2026-12-20T00:00:00.000Z: SchemaError: AAAUSDT tickSize is not a number"):
        write_metadata(_source(root), out)
    seed = tmp_path / "seed.json"
    seed.write_text('{"code":100,"message":"key"}')
    with pytest.raises(MetadataError, match="not an array of instruments"):
        write_metadata(_source(root), out, seed=seed, seed_at="2026-12-19")
    with pytest.raises(SystemExit) as refused:
        main([str(root), "--venue", "bybit", "--out", str(out), "--seed", str(seed)])
    assert refused.value.code == 2 and "--seed needs --seed-at" in capsys.readouterr().err
    assert not out.exists()


# ------------------------------------------------------------ the exchange answer


EXCHANGE = {
    "id": "bybit", "name": "Bybit Derivatives", "enabled": True, "availableSince": "2019-11-07T00:00:00.000Z",
    "availableChannels": ["publicTrade"],
    "availableSymbols": [
        {"id": "AAAUSDT", "type": "perpetual", "availableSince": "2022-05-01T00:00:00.000Z"},
        {"id": "OLD-26JUN26", "type": "future", "availableSince": "2026-01-01T00:00:00.000Z", "availableTo": "2026-06-27T00:00:00.000Z"},
    ],
    "channelDetails": [{"name": "publicTrade"}],
    "datasets": {
        "formats": ["csv"], "exportedFrom": "2019-11-07T00:00:00.000Z", "exportedUntil": "2026-12-20T00:00:00.000Z",
        "symbols": [
            {"id": "PERPETUALS", "type": "perpetual", "dataTypes": ["trades"], "availableSince": "2019-11-07T00:00:00.000Z", "availableTo": "2026-12-20T00:00:00.000Z"},
            {"id": "AAAUSDT", "type": "perpetual", "dataTypes": ["trades", "liquidations"], "availableSince": "2022-05-01T00:00:00.000Z", "availableTo": "2026-12-20T00:00:00.000Z"},
            {"id": "BBBUSDT", "type": "perpetual", "dataTypes": ["trades"], "availableSince": "2023-05-01T00:00:00.000Z", "availableTo": "2026-12-20T00:00:00.000Z"},
        ],
    },
    "incidentReports": [],
}


def _exported(out: Path, day: str, files: dict[str, tuple[str, ...]], *, whole: bool = True) -> None:
    """What `market_tape tardis` leaves of a day it exported."""

    root = out / "bybit"
    (root / "_exports").mkdir(parents=True, exist_ok=True)
    kinds = sorted({kind for names in files.values() for kind in names})
    state = {"day": day, "types": {kind: {"whole": whole, "why": ""} for kind in kinds}}
    (root / "_exports" / f"{day}.json").write_text(json.dumps(state))
    with (root / "exports.jsonl").open("a") as handle:
        for symbol, names in files.items():
            paths = [f"bybit/{kind}/{day}/{symbol}.{'parquet' if kind == 'trades_lean' else 'csv.gz'}" for kind in names]
            handle.write(json.dumps({"day": day, "symbol": symbol, "files": paths, "types": list(names), "hours": []}) + "\n")


def test_the_exchange_answer_moves_on_a_whole_day_at_a_time(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    root, out, seed = tmp_path / "tape", tmp_path / "out", tmp_path / "exchange.json"
    seed.write_text(json.dumps(EXCHANGE))
    _table(root, T + HOUR_MS, [_listed("AAAUSDT"), _listed("NEWUSDT")])
    _exported(out, "2026-12-20", {"AAAUSDT": ("trades_lean", "derivative_ticker"), "NEWUSDT": ("incremental_book_L2",)})
    _exported(out, "2026-12-21", {"AAAUSDT": ("derivative_ticker",)})
    _exported(out, "2026-12-22", {"AAAUSDT": ("derivative_ticker",)}, whole=False)
    _exported(out, "2026-12-23", {"AAAUSDT": ("book_ticker",), "NEWUSDT": ("trades",)})
    with caplog.at_level(logging.WARNING):
        assert main([str(root), "--venue", "bybit", "--out", str(out), "--exchange-seed", str(seed)]) == 0
    assert "2026-12-22 is not exported whole; exportedUntil stays there, before 2026-12-23" in caplog.text

    answer = json.loads((out / "bybit" / "exchange.json").read_text())
    assert list(answer) == list(EXCHANGE)
    assert {key: answer[key] for key in ("name", "channelDetails", "availableChannels", "incidentReports")} == {
        key: EXCHANGE[key] for key in ("name", "channelDetails", "availableChannels", "incidentReports")
    }
    assert answer["datasets"]["exportedFrom"] == "2019-11-07T00:00:00.000Z"
    assert answer["datasets"]["exportedUntil"] == "2026-12-22T00:00:00.000Z"
    grouped, aaa, bbb, new = answer["datasets"]["symbols"]
    assert grouped == EXCHANGE["datasets"]["symbols"][0] and bbb == EXCHANGE["datasets"]["symbols"][2]  # type: ignore[index]
    assert aaa["dataTypes"] == ["trades", "derivative_ticker", "liquidations"] and aaa["availableTo"] == "2026-12-22T00:00:00.000Z"
    assert new == {
        "id": "NEWUSDT", "type": "perpetual", "dataTypes": ["incremental_book_L2"],
        "availableSince": "2026-12-20T00:00:00.000Z", "availableTo": "2026-12-21T00:00:00.000Z",
    }
    assert [entry["id"] for entry in answer["availableSymbols"]] == ["AAAUSDT", "OLD-26JUN26", "NEWUSDT"]
    # A file of it exported, a symbol has the name its datasets go by.
    assert _answer(out)["NEWUSDT"]["datasetId"] == "NEWUSDT"

    # The day that was missing comes, and the next run goes on over it.
    _exported(out, "2026-12-22", {"AAAUSDT": ("derivative_ticker",)})
    write_metadata(_source(root), out)
    again = json.loads((out / "bybit" / "exchange.json").read_text())["datasets"]
    assert again["exportedUntil"] == "2026-12-24T00:00:00.000Z"
    assert again["symbols"][1]["dataTypes"] == ["trades", "derivative_ticker", "liquidations", "book_ticker"]
    assert again["symbols"][3]["dataTypes"] == ["trades", "incremental_book_L2"]


def test_binance_ids_are_spelled_as_tardis_spells_them(tmp_path: Path) -> None:
    root, out = tmp_path / "tape", tmp_path / "out"
    listed = {
        "symbol": "BTCUSDT", "contractType": "PERPETUAL", "deliveryDate": 4133404800000, "onboardDate": 1569398400000, "status": "TRADING",
        "baseAsset": "BTC", "quoteAsset": "USDT", "marginAsset": "USDT", "underlyingType": "COIN",
        "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}, {"filterType": "LOT_SIZE", "minQty": "0.001", "stepSize": "0.001"}],
    }
    _table(root, T, [listed])
    write_metadata(open_source(str(root), venue="binance"), out)
    (entry,) = json.loads((out / "binance-futures" / "instruments.json").read_text())
    assert (entry["id"], entry["exchange"], entry["priceIncrement"]) == ("btcusdt", "binance-futures", 0.1)
