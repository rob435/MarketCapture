"""The normalizers and the export held to Tardis's own client.

`fixtures/tardis_oracle/<venue>.frames.jsonl` is one connection's story in the
venue's own frames, with the REST answers its lanes read (`rest`) and a
reconnect (`restart`); `local_us` is when each arrived, from the day's first
instant. `<venue>.golden.json` is what tardis-dev's mappers, and its rebuilt
books with crossed levels removed, make of the same frames
(`made_with` names the release). The package itself is never committed: to make a golden file
again, feed the frames to `normalizeBookChanges`, `normalizeBookTickers`,
`normalizeTrades`, `normalizeDerivativeTickers` and `normalizeLiquidations` of
an unpacked `tardis-dev`, a `rest` answer as its raw feed spells one
(`<symbol>@depthSnapshot`, `<symbol>@openInterest`), `reset` at a `restart`.

Tardis passes every number through a double, so values are compared as
doubles; what our files say beyond one is held to the frames' own text."""

from __future__ import annotations

import csv
import gzip
import json
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest

from market_tape.blocks import convert_hours
from market_tape.load import open_source
from market_tape.schema import SCHEMA_VERSION
from market_tape.tardis import COLUMNS, TYPES, export_days
from market_tape.venues import adapter_for, binance

ORACLE = Path(__file__).parent / "fixtures" / "tardis_oracle"
DAY = "2026-12-26"
DAY_NS = 1_798_243_200_000_000_000
#: Venue: its tape's name and Tardis's exchange.
VENUES = {"bybit": ("bybit-linear", "bybit"), "binance": ("binance-usdm", "binance-futures")}
CUT = tuple(name for name in TYPES if name != "trades_lean")


def _story(venue: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in (ORACLE / f"{venue}.frames.jsonl").read_text(encoding="utf-8").splitlines()]


def _rows(venue: str, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The story as the recorder writes it: one adapter, its lanes' answers among the frames."""

    adapter: Any = adapter_for(venue, market=VENUES[venue][0].partition("-")[2])
    rows: list[dict[str, Any]] = []
    for entry in _story(venue):
        if entry.get("restart"):
            adapter.chain_reset([f"btcusdt@{binance.DIFF_SUFFIX}"])
            continue
        received = DAY_NS + entry["local_us"] * 1_000 + 123  # a stamp's nanoseconds are cut, never rounded
        if "frame" in entry:
            rows += adapter.normalize(entry["frame"], received, 1)
        elif entry["rest"] == "depth":
            rows.append(adapter.depth_snapshots.snapshot_row(entry["symbol"], json.loads(entry["answer"]), received))
        else:
            answer = json.loads(entry["answer"])
            monkeypatch.setattr(binance, "fetch_open_interest", lambda base, symbol, answer=answer: (answer, None))
            rows.append({**adapter.open_interest_row(entry["symbol"]), "local_receive_ts_ns": received})
    return rows


def _tape(root: Path, rows: list[dict[str, Any]]) -> Path:
    by_symbol: dict[str, list[str]] = {}
    for row in rows:
        by_symbol.setdefault(row["symbol"], []).append(json.dumps(row, separators=(",", ":")) + "\n")
    for symbol, lines in by_symbol.items():
        path = root / DAY / "00" / symbol / "segment-000000.jsonl"
        path.parent.mkdir(parents=True)
        path.write_text("".join(lines), encoding="utf-8")
        subprocess.run(["zstd", "-q", "--rm", str(path)], check=True)
    return root


def _cells(out: Path, exchange: str, name: str) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for path in sorted((out / exchange / name / DAY).glob("*.csv.gz")):
        with gzip.open(path, "rt", newline="") as handle:
            assert handle.readline().rstrip("\n").split(",") == list(COLUMNS[name])
            rows += csv.DictReader(handle, fieldnames=list(COLUMNS[name]))
    return rows


def _value(column: str, text: str) -> Any:
    if text == "":
        return None
    if column == "is_snapshot":
        return {"true": True, "false": False}[text]
    if column in ("exchange", "symbol", "id", "side"):
        return text
    return int(text) if "timestamp" in column else float(text)


@pytest.fixture(params=sorted(VENUES))
def venue(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.mark.parametrize("tape", ["json", "blocks", "sorted keys"])
def test_every_type_says_what_tardis_makes_of_the_same_frames(
    venue: str, tape: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    name, exchange = VENUES[venue]
    rows = _rows(venue, monkeypatch)
    if tape == "sorted keys":  # as an older recorder wrote them, which no line pattern knows
        rows = [dict(sorted(row.items())) for row in rows]
    root = _tape(tmp_path / name, rows)
    if tape == "blocks":
        converted = tmp_path / "blocks" / name
        convert_hours(open_source(str(root)), [f"{DAY}T00"], converted)
        root = converted
    export_days(str(root), [DAY], tmp_path / "out", types=CUT, allow_partial=True, strict=True, venue=venue)

    golden = json.loads((ORACLE / f"{venue}.golden.json").read_text(encoding="utf-8"))
    assert golden.pop("made_with").startswith("tardis-dev ")
    assert set(golden) == set(CUT)
    for kind, expected in golden.items():
        found = [[_value(column, cell) for column, cell in row.items()] for row in _cells(tmp_path / "out", exchange, kind)]
        # Our files are a symbol each, Tardis's rows here in the order the frames came.
        assert found == sorted(expected, key=lambda row: row[1]), kind
        assert expected, f"the frames show no {kind}"


def test_no_digit_the_venue_wrote_is_lost_or_made_up(venue: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every price, size, rate and interest in the files is, character for
    character, a number of the frames: two of them no double can hold, which
    Tardis's own files round."""

    name, exchange = VENUES[venue]
    export_days(str(_tape(tmp_path / name, _rows(venue, monkeypatch))), [DAY], tmp_path / "out", types=CUT, allow_partial=True)
    texts = set()
    for entry in _story(venue):
        texts |= set(re.findall(r'"(-?[0-9]+(?:\.[0-9]+)?)"', entry.get("frame") or entry.get("answer") or ""))
    seen = set()
    for kind in CUT:
        for row in _cells(tmp_path / "out", exchange, kind):
            for column, cell in row.items():
                if cell and "timestamp" not in column and column not in ("exchange", "symbol", "id", "side", "is_snapshot"):
                    assert cell in texts, (kind, column, cell)
                    seen.add(cell)
    if venue == "bybit":
        assert {"9007199254740993", "1.234567890123456789", "1234567890123456.789", "-0.00000015"} <= seen


def test_the_tape_the_export_reads_is_the_schema_that_keeps_text(venue: str, monkeypatch: pytest.MonkeyPatch) -> None:
    assert SCHEMA_VERSION == 3
    for row in _rows(venue, monkeypatch):
        for key in ("price", "qty", "bankruptcy_price"):
            assert key not in row or type(row[key]) is str
        for key, value in (row.get("values") or {}).items():
            assert type(value) is (int if key == "next_funding_time_ms" else float if key == "open_interest_value" and venue == "binance" else str)
