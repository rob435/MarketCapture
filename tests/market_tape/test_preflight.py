"""`market-tape preflight`, run whole: its own dials, reader process, shards and lanes against a local venue."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from market_tape import preflight
from market_tape.__main__ import main
from tests.market_tape import fake_rclone
from tests.market_tape.fake_bybit import FakeBybit

ALL_FEEDS = ("book:50", "trades", "ticker", "liquidations", "funding", "account_ratio")
NAMED = '{ kind = "symbols", symbols = ["BTCUSDT", "ETHUSDT"] }'
#: `chronyc -c tracking`, as chrony 4.5 writes it.
TRACKING = "D8EF230C,time4.google.com,2,1798786800.1,0.000012,-0.000003,0.000020,-7.1,0.001,0.02,0.0011,0.0002,64.5,{leap}"

Run = Callable[..., tuple[int, dict[str, tuple[str, str]]]]


@pytest.fixture
def run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> Run:
    """`preflight` of a config with these arguments: its exit code, and each check's verdict and reason by name."""

    tools = tmp_path / "tools"
    tools.mkdir()
    chronyc(tools, "Normal")
    monkeypatch.setenv("PATH", f"{tools}{os.pathsep}{os.environ['PATH']}")

    def run(config: Path, *arguments: str, seconds: str = "3") -> tuple[int, dict[str, tuple[str, str]]]:
        root = ("--root", str(tmp_path / "root"))
        code = main(["preflight", "--config", str(config), *root, "--seconds", seconds, "--json", *arguments])
        told = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        return code, {check["check"]: (check["verdict"], check["said"]) for check in told}

    return run


def chronyc(directory: Path, leap: str) -> None:
    tool = directory / "chronyc"
    tool.write_text(f"#!/bin/sh\necho '{TRACKING.format(leap=leap)}'\n", encoding="utf-8")
    tool.chmod(0o755)


@pytest.fixture
def venue() -> Iterator[FakeBybit]:
    with FakeBybit() as venue:
        yield venue


def failing(checks: dict[str, tuple[str, str]]) -> dict[str, str]:
    return {name: said for name, (verdict, said) in checks.items() if verdict == "FAIL"}


def test_a_host_that_can_record_passes_every_check_and_keeps_nothing_of_it(
    tmp_path: Path, run: Run, venue: FakeBybit
) -> None:
    code, checks = run(venue.config(tmp_path / "capture.toml", feeds=ALL_FEEDS))

    assert code == 0 and {verdict for verdict, _ in checks.values()} == {"ok"}, checks
    assert "holds 3" in checks["universe crypto"][1]
    for feed in ALL_FEEDS:
        said = checks[f"feed crypto:{feed}"][1]
        assert "accepted" in said if feed == "liquidations" else "BTCUSDT and ETHUSDT" in said, feed
    # The two busiest of the domain were asked for, and the busier stock outside it was not.
    assert {topic.rpartition(".")[2] for topic in venue.asked} == {"BTCUSDT", "ETHUSDT"}
    assert "time4.google.com" in checks["clock daemon"][1]
    assert not (tmp_path / "root").exists()


@pytest.mark.parametrize("status", [403, 451])
def test_a_venue_that_refuses_the_region_is_told_as_that_and_what_it_costs(tmp_path: Path, run: Run, status: int) -> None:
    with FakeBybit(rest_status=status) as venue:
        code, checks = run(venue.config(tmp_path / "listed.toml"))
        verdict, said = checks["venue tables"]
        assert code == 1 and verdict == "FAIL"
        assert f"HTTP {status}" in said and "refuses this host's region" in said and "`listed` universe then records nothing" in said
        assert checks["universe crypto"][0] == "FAIL" and checks["feeds"][0] == "FAIL"
        assert checks["websocket"][0] == "ok", "the streams are asked for whatever the tables said"

        # Names need no table: the streams flow, and only what REST serves is lost.
        code, checks = run(venue.config(tmp_path / "named.toml", universe=NAMED))
        assert code == 0 and checks["venue tables"][0] == "WARN" and "region" in checks["venue tables"][1]
        assert checks["feed crypto:book:50"][0] == "ok"
        code, checks = run(venue.config(tmp_path / "lane.toml", universe=NAMED, feeds=("trades", "funding")))
        assert code == 1 and list(failing(checks)) == ["feed crypto:funding"]


def test_a_refused_subscribe_fails_its_own_feed_even_one_that_is_often_silent(tmp_path: Path, run: Run) -> None:
    with FakeBybit(refuse=("allLiquidation.",)) as venue:
        code, checks = run(venue.config(tmp_path / "capture.toml", feeds=ALL_FEEDS))
    # Bybit refuses the whole request a bad topic is in: the rest are asked for again, alone.
    assert code == 1 and list(failing(checks)) == ["feed crypto:liquidations"]
    assert "refused" in failing(checks)["feed crypto:liquidations"] and "handler not found" in failing(checks)["feed crypto:liquidations"]


def test_a_silent_feed_the_venue_never_answered_for_fails(tmp_path: Path, run: Run) -> None:
    with FakeBybit(deaf=("allLiquidation.",)) as venue:
        code, checks = run(venue.config(tmp_path / "capture.toml", feeds=("trades", "liquidations")))
    assert code == 1 and list(failing(checks)) == ["feed crypto:liquidations"]
    assert "never answered" in failing(checks)["feed crypto:liquidations"]


def test_a_feed_that_is_accepted_and_brings_nothing_fails(tmp_path: Path, run: Run) -> None:
    with FakeBybit(silent=("publicTrade.",)) as venue:
        code, checks = run(venue.config(tmp_path / "capture.toml", feeds=ALL_FEEDS))
    assert code == 1 and list(failing(checks)) == ["feed crypto:trades"]
    assert "accepted the subscribe" in failing(checks)["feed crypto:trades"]


def test_a_book_whose_changes_come_without_a_whole_one_fails(tmp_path: Path, run: Run) -> None:
    with FakeBybit(unbased=("orderbook.",)) as venue:
        code, checks = run(venue.config(tmp_path / "capture.toml"))
    assert code == 1 and list(failing(checks)) == ["feed crypto:book:50"]
    assert "no whole book" in failing(checks)["feed crypto:book:50"]


def test_a_symbol_that_brings_nothing_beside_one_that_does_is_a_warning(tmp_path: Path, run: Run) -> None:
    with FakeBybit(silent=("publicTrade.ETHUSDT",)) as venue:
        code, checks = run(venue.config(tmp_path / "capture.toml"))
    verdict, said = checks["feed crypto:trades"]
    assert code == 0 and verdict == "WARN" and "none of ETHUSDT" in said


def test_a_venue_whose_streams_cannot_be_reached_fails_before_any_feed_is_waited_for(tmp_path: Path, run: Run) -> None:
    with FakeBybit() as venue:
        config = venue.config(tmp_path / "capture.toml")
        venue.down()
        code, checks = run(config, seconds="60")
    assert code == 1 and list(failing(checks)) == ["websocket"]
    assert not [name for name in checks if name.startswith("feed")]


@pytest.mark.parametrize(
    "ahead_ms, verdict, said",
    [(5_000, "FAIL", "behind"), (-5_000, "FAIL", "ahead"), (60, "WARN", "behind")],
)
def test_the_hosts_clock_is_read_against_the_venues(
    tmp_path: Path, run: Run, ahead_ms: int, verdict: str, said: str
) -> None:
    with FakeBybit(ahead_ms=ahead_ms) as venue:
        code, checks = run(venue.config(tmp_path / "capture.toml"))
    assert checks["venue clock"][0] == verdict and said in checks["venue clock"][1]
    assert code == (verdict == "FAIL")


def test_a_clock_daemon_that_follows_nothing_fails_and_none_at_all_warns(
    tmp_path: Path, run: Run, venue: FakeBybit, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = venue.config(tmp_path / "capture.toml")
    chronyc(tmp_path / "tools", "Not synchronised")
    code, checks = run(config)
    assert code == 1 and list(failing(checks)) == ["clock daemon"]

    for name in ("chronyc", "timedatectl"):
        (tmp_path / "tools" / name).write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        (tmp_path / "tools" / name).chmod(0o755)
    code, checks = run(config)
    assert code == 0 and checks["clock daemon"][0] == "WARN"


def test_a_root_that_cannot_be_written_or_is_too_small_fails(tmp_path: Path, run: Run, venue: FakeBybit) -> None:
    config = venue.config(tmp_path / "capture.toml", storage="max_disk_gb = 1000000\nmin_free_disk_gb = 12")
    code, checks = run(config)
    assert code == 1 and "1000012.0 GB" in failing(checks)["disk"] and "max_disk_gb" in failing(checks)["disk"]

    (tmp_path / "root").write_text("a file where the root should be", encoding="utf-8")
    code, checks = run(venue.config(tmp_path / "capture.toml"))
    assert code == 1 and "cannot be written" in failing(checks)["disk"]


def test_what_the_tape_already_holds_is_room_it_has(
    tmp_path: Path, run: Run, venue: FakeBybit, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = venue.config(tmp_path / "capture.toml", storage="max_disk_gb = 2.5\nmin_free_disk_gb = 0.25")
    monkeypatch.setattr(preflight.shutil, "disk_usage", lambda _path: shutil._ntuple_diskusage(0, 0, 1024**3))
    code, checks = run(config)
    assert code == 1 and "can have 1.0 GB" in failing(checks)["disk"]
    segment = tmp_path / "root" / "2027-01-01" / "00" / "BTCUSDT" / "segment-000000.jsonl.zst"
    segment.parent.mkdir(parents=True)
    segment.touch()
    os.truncate(segment, 2 * 1024**3)
    code, checks = run(config)
    assert code == 0 and "can have 3.0 GB" in checks["disk"][1]


def test_a_recorder_cannot_start_without_zstd(
    tmp_path: Path, run: Run, venue: FakeBybit, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PATH", str(tmp_path / "tools"))
    code, checks = run(venue.config(tmp_path / "capture.toml"))
    assert code == 1 and list(failing(checks)) == ["zstd"] and "apt install zstd" in failing(checks)["zstd"]


# ---------------------------------------------------------------- the remote


@pytest.fixture
def box(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A remote `box:` that already holds an hour."""

    monkeypatch.setenv("RCLONE_BIN", str(fake_rclone.install(tmp_path)))
    monkeypatch.setenv("RCLONE_CONFIG", str(tmp_path / "rclone.conf"))
    monkeypatch.setenv("FAKE_REMOTE_DIR", str(tmp_path / "remote"))
    monkeypatch.setenv("FAKE_RCLONE_LOG", str(tmp_path / "rclone.log"))
    (tmp_path / "rclone.conf").write_text("[box]\ntype = sftp\n", encoding="utf-8")
    held = tmp_path / "remote" / "market-tape" / "held.tar"
    held.parent.mkdir(parents=True)
    held.write_text("an hour", encoding="utf-8")
    return held


def remote(capsys: pytest.CaptureFixture[str]) -> tuple[int, str]:
    code = main(["preflight", "--remote", "box:market-tape"])
    return code, capsys.readouterr().out


def test_a_remote_that_takes_hashes_and_deletes_passes_and_is_left_as_it_was(
    tmp_path: Path, box: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, said = remote(capsys)
    assert code == 0 and said.startswith("ok") and "MD5" in said
    assert [path.name for path in box.parent.iterdir()] == ["held.tar"]
    calls = [line.split()[:2] for line in (tmp_path / "rclone.log").read_text().splitlines()]
    deleted = [target for verb, target in calls if verb == "deletefile"]
    assert len(deleted) == 1 and deleted[0].startswith("box:market-tape/market-tape-preflight-")


@pytest.mark.parametrize(
    "knob, value, why",
    [
        ("FAKE_RCLONE_CORRUPT", "1", "not what was sent"),
        ("FAKE_RCLONE_NO_HASH", "1", "no MD5"),
        ("FAKE_RCLONE_REFUSE", "copyto", "unable to authenticate"),
        ("FAKE_RCLONE_REFUSE", "lsjson", "unable to authenticate"),
        ("FAKE_RCLONE_REFUSE", "deletefile", "was left there"),
    ],
)
def test_a_remote_pack_could_not_prove_fails_and_keeps_no_scratch_object(
    box: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, knob: str, value: str, why: str
) -> None:
    monkeypatch.setenv(knob, value)
    code, said = remote(capsys)
    assert code == 1 and said.startswith("FAIL") and why in said
    left = {path.name for path in box.parent.iterdir()} - {"held.tar"}
    assert not left or value == "deletefile" and left.pop() in said


def test_a_host_without_rclone_or_its_config_is_told_which(
    tmp_path: Path, box: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "rclone.conf").unlink()
    code, said = remote(capsys)
    assert code == 1 and "rclone.conf is missing" in said
    monkeypatch.setenv("RCLONE_BIN", str(tmp_path / "nowhere"))
    code, said = remote(capsys)
    assert code == 1 and "apt install rclone" in said


def test_preflight_needs_something_to_check(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as refused:
        main(["preflight"])
    assert refused.value.code == 2


def test_a_config_this_venue_cannot_record_fails_as_the_recorder_would_refuse_it(
    tmp_path: Path, run: Run, venue: FakeBybit
) -> None:
    code, checks = run(venue.config(tmp_path / "capture.toml", feeds=("book:7",)))
    assert code == 1 and "book levels" in failing(checks)["config"]


# --------------------------------------------------------------- once it runs


@pytest.fixture
def record(tmp_path: Path) -> Iterator[Callable[[Path], subprocess.Popen[bytes]]]:
    """Start the real recorder of a config on the root `run` checks."""

    started: list[subprocess.Popen[bytes]] = []

    def start(config: Path) -> subprocess.Popen[bytes]:
        repo = str(Path(preflight.__file__).resolve().parents[1])
        command = [sys.executable, "-m", "market_tape", "record", "--config", str(config), "--root", str(tmp_path / "root")]
        env = {**os.environ, "PYTHONPATH": repo}
        started.append(subprocess.Popen(command, env=env, stderr=subprocess.DEVNULL, start_new_session=True))
        return started[-1]

    yield start
    for process in started:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(10.0)


def test_a_recorder_that_runs_is_proven_by_what_it_writes_and_one_that_is_gone_is_not(
    tmp_path: Path, run: Run, venue: FakeBybit, record: Callable[[Path], subprocess.Popen[bytes]]
) -> None:
    config = venue.config(tmp_path / "capture.toml")
    code, checks = run(config, "--running", seconds="0.5")
    assert code == 1 and "no status.json" in failing(checks)["recording"]

    process = record(config)
    code, checks = run(config, "--running", seconds="20")
    assert code == 0 and "0 dropped" in checks["recording"][1], checks
    process.send_signal(signal.SIGTERM)
    assert process.wait(30.0) == 0

    # Its last status is whole, recent, and nobody's.
    code, checks = run(config, "--running", seconds="0.5")
    assert code == 1 and "gone" in failing(checks)["recording"]


def test_a_recorder_that_lands_no_row_is_not_proven(
    tmp_path: Path, run: Run, record: Callable[[Path], subprocess.Popen[bytes]]
) -> None:
    with FakeBybit(silent=("orderbook.",)) as venue:
        books = venue.config(tmp_path / "books.toml", feeds=("book:50",))
        record(books)
        code, checks = run(books, "--running", seconds="3")
        assert code == 1 and "no row" in failing(checks)["recording"]
