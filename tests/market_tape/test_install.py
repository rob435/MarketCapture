"""`deploy/install.sh`: its dry run as it is, and the whole of it on a host that is
a directory: its paths moved there, the commands that want root or Ubuntu stood in
for, and the recorder, the preflight and the units its own."""

from __future__ import annotations

import os
import re
import shutil
import signal
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.market_tape import fake_rclone
from tests.market_tape.fake_bybit import FakeBybit

REPO = Path(__file__).resolve().parents[2]
INSTALL = REPO / "deploy" / "install.sh"
GIT = str(shutil.which("git"))
#: What each stand-in does, past saying that it was called.
TOOLS = {
    "apt-get": "",
    "useradd": "",
    "chronyc": "echo D8EF230C,time4.google.com,2,1798786800.1,0.000012,0,0,0,0,0,0,0,64,Normal",
    "dpkg-query": "echo installed",
    "git": f'exec {GIT} "$@"',
    "install": 'kept=(); while (($#)); do case $1 in -o | -g) shift ;; *) kept+=("$1") ;; esac; shift; done; exec /usr/bin/install "${kept[@]}"',
    "runuser": 'while [[ $1 != -- ]]; do shift; done; shift; exec "$@"',
    "ssh-keygen": 'for key; do :; done; echo private >"$key"; echo "ssh-ed25519 THE-KEY" >"$key.pub"',
    "systemctl": f'exec {sys.executable} {REPO}/tests/market_tape/fake_systemctl.py "$@"',
}
CHANGES = ("apt-get", "useradd", "install", "ssh-keygen", "runuser")


class Host:
    """The directory, and what runs in it."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.home = directory / "opt"
        self.conf = directory / "etc"
        self.state = directory / "var"
        self.units = directory / "units"
        self.log = directory / "commands.log"
        self.env = {
            **os.environ,
            "PATH": f"{directory / 'tools'}{os.pathsep}{os.environ['PATH']}",
            "PYTHONPATH": str(REPO),
            "FAKE_UNITS": str(self.units),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            **{f"GIT_{who}_{what}": "host@localhost" for who in ("AUTHOR", "COMMITTER") for what in ("NAME", "EMAIL")},
            "RCLONE_BIN": str(fake_rclone.install(directory)),
            "FAKE_REMOTE_DIR": str(directory / "remote"),
            "FAKE_RCLONE_LOG": str(directory / "rclone.log"),
        }
        for made in (self.units, directory / "tools", directory / "remote"):
            made.mkdir()
        for name, does in TOOLS.items():
            self.tool(name, does)

    def tool(self, name: str, does: str) -> None:
        path = self.directory / "tools" / name
        path.write_text(f'#!/usr/bin/env bash\nprintf "%s\\n" "{name} $*" >>{self.log}\n{does}\n', encoding="utf-8")
        path.chmod(0o755)

    def version(self, name: str) -> None:
        """Check out a version whose units are not the last one's."""

        for unit in (self.home / "deploy" / "systemd").iterdir():
            unit.write_text(f"{unit.read_text(encoding='utf-8')}# version {name}\n", encoding="utf-8")
        for arguments in (("add", "deploy/systemd"), ("commit", "--quiet", "--message", name)):
            subprocess.run([GIT, "-C", str(self.home), *arguments], env=self.env, check=True)

    def moved(self, text: str) -> str:
        for there, here in (
            ("/opt/market-capture", self.home),
            ("/etc/market-capture", self.conf),
            ("/var/lib/market-capture", self.state),
            ("/etc/systemd/system", self.units),
            ("/etc/chrony/chrony.conf", self.directory / "chrony.conf"),
            ("/etc/os-release", self.directory / "os-release"),
        ):
            text = text.replace(there, str(here))
        return text.replace("EUID == 0", "0 == 0")

    def check_out(self) -> None:
        """The repository at its place on the host, with a venv that is this test's Python."""

        for path in (REPO / "deploy").rglob("*"):
            if path.is_file():
                copy = self.home / "deploy" / path.relative_to(REPO / "deploy")
                copy.parent.mkdir(parents=True, exist_ok=True)
                copy.write_text(self.moved(path.read_text(encoding="utf-8")), encoding="utf-8")
                copy.chmod(path.stat().st_mode)
        subprocess.run([GIT, "init", "--quiet", str(self.home)], env=self.env, check=True)
        self.version("one")
        (self.directory / "os-release").write_text('ID=ubuntu\nVERSION_ID="24.04"\n', encoding="utf-8")
        python = self.home / ".venv" / "bin" / "python"
        python.parent.mkdir(parents=True)
        python.write_text(f'#!/usr/bin/env bash\n[[ ${{2-}} != pip ]] || exit 0\nexec {sys.executable} "$@"\n', encoding="utf-8")
        python.chmod(0o755)

    def install(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        command = [str(self.home / "deploy" / "install.sh"), *arguments]
        return subprocess.run(command, env=self.env, capture_output=True, text=True, timeout=90)

    def pid(self, unit: str) -> int | None:
        path = self.units / f"{unit}.pid"
        return int(path.read_text()) if path.exists() else None

    def setting(self, name: str) -> str:
        """One of the pack unit's, as the script's drop-in has it."""

        lines = (self.units / "market-tape-pack.service.d" / "tapes.conf").read_text(encoding="utf-8").splitlines()
        (found,) = [line for line in lines if name in line]
        return found

    def enabled(self) -> set[str]:
        return {path.name for path in self.units.glob("*.wants/*")}


@pytest.fixture
def host(tmp_path: Path) -> Iterator[Host]:
    host = Host(tmp_path)
    yield host
    for path in host.units.glob("*.pid"):
        try:
            os.killpg(int(path.read_text()), signal.SIGKILL)
        except ProcessLookupError:
            pass


def left(done: subprocess.CompletedProcess[str]) -> list[str]:
    return [line.removeprefix("left for you: ") for line in done.stdout.splitlines() if line.startswith("left for you: ")]


def test_a_dry_run_shows_every_step_in_order_and_takes_none(host: Host, tmp_path: Path) -> None:
    (tmp_path / "install.sh").write_text(host.moved(INSTALL.read_text(encoding="utf-8")), encoding="utf-8")
    shutil.copytree(REPO / "deploy" / "capture", tmp_path / "deploy" / "capture")
    script = tmp_path / "deploy" / "install.sh"
    (tmp_path / "install.sh").rename(script)
    host.tool("dpkg-query", "exit 1")
    done = subprocess.run(
        ["bash", str(script), "--dry-run", "--start", "--tapes", "bybit-linear,okx-swap"],
        env=host.env, capture_output=True, text=True, timeout=30,
    )
    assert done.returncode == 0, done.stderr

    steps = [
        "git clone",
        "apt-get install -yq git ca-certificates python3-venv zstd chrony rclone openssh-client",
        "-m venv",
        "pip install",
        "systemctl restart chrony",
        "useradd",
        f"{host.conf}/rclone.conf",
        "ssh-keygen",
        f"preflight --config {host.home}/deploy/capture/bybit-linear.toml --root {host.state}/bybit-linear",
        f"preflight --config {host.home}/deploy/capture/okx-swap.toml --root {host.state}/okx-swap",
        f'RECORDERS=--status bybit={host.state}/bybit-linear/status.json --status okx={host.state}/okx-swap/status.json"',
        f'TAPES=--tape bybit-linear={host.state}/bybit-linear --tape okx-swap={host.state}/okx-swap"',
        "REMOTE_BASE=storagebox:market-tape",
        "systemctl daemon-reload",
        "systemctl enable market-capture-bybit.service",
        "systemctl enable market-capture@okx-swap.service",
        "systemctl restart market-capture-bybit.service market-capture@okx-swap.service",
        f"--root {host.state}/bybit-linear --running",
        "preflight --remote storagebox:market-tape",
        "systemctl enable --now market-tape-pack.timer",
        "nothing was done",
    ]
    at = 0
    for wanted in steps:
        found = done.stdout.find(wanted, at)
        assert found >= 0, f"{wanted!r} is not there, or not after the step before it:\n{done.stdout}"
        at = found
    called = {line.split()[0] for line in host.log.read_text().splitlines()}
    assert called.isdisjoint(CHANGES), called
    assert not any(path.exists() for path in (host.home, host.conf, host.state)) and not list(host.units.iterdir())


def test_a_host_goes_from_nothing_to_rows_and_what_does_not_pass_is_not_started(host: Host) -> None:
    host.check_out()
    bybit = "market-capture-bybit.service"
    with FakeBybit() as venue, FakeBybit() as gone:
        venue.config(host.home / "deploy/capture/bybit-linear.toml")
        gone.config(host.home / "deploy/capture/okx-swap.toml")
        gone.down()

        # The store has not been given the key yet, and one of the two venues cannot be reached.
        host.env["FAKE_RCLONE_REFUSE"] = "copyto"
        done = host.install("--tapes", "bybit-linear,okx-swap", "--start")
        assert done.returncode == 1, done.stdout + done.stderr
        assert host.enabled() == {bybit, "market-tape-metrics.timer"}
        assert host.pid(bybit) is not None and host.pid("market-capture@okx-swap.service") is None
        assert "ok   recording:" in done.stdout and "FAIL websocket" in done.stdout
        told = left(done)
        assert told[0].startswith("okx-swap is not recorded") and "still the example" in told[1] and "THE-KEY" in told[2]
        assert list(host.state.glob("bybit-linear/*/*/BTCUSDT/segment-*")), "rows are on the disk"

        # A person does what was left, and runs it again: nothing of theirs is overwritten, and no recorder restarted.
        del host.env["FAKE_RCLONE_REFUSE"]
        (host.conf / "rclone.conf").write_text("[storagebox]\ntype = sftp\nhost = theirs\n", encoding="utf-8")
        key, running = (host.conf / "storagebox_ed25519").stat().st_mtime_ns, host.pid(bybit)
        done = host.install("--tapes", "bybit-linear", "--start")
        assert done.returncode == 0 and left(done) == [], done.stdout + done.stderr
        assert host.enabled() == {bybit, "market-tape-metrics.timer", "market-tape-pack.timer"}
        assert "theirs" in (host.conf / "rclone.conf").read_text() and (host.conf / "storagebox_ed25519").stat().st_mtime_ns == key
        assert host.pid(bybit) == running
        drop_in = (host.units / "market-tape-pack.service.d" / "tapes.conf").read_text()
        assert f'Environment="TAPES=--tape bybit-linear={host.state}/bybit-linear"' in drop_in and "okx" not in drop_in
        assert f"ReadWritePaths=-{host.state}/bybit-linear" in drop_in, "a tape the unit does not name is read-only to it"

        # The next version is taken up by the recorder that runs, and only when asked to.
        host.version("two")
        done = host.install("--tapes", "bybit-linear")
        assert done.returncode == 0 and host.pid(bybit) == running and "not started on this version" in done.stdout
        done = host.install("--tapes", "bybit-linear", "--start")
        assert done.returncode == 0 and host.pid(bybit) != running and "ok   recording:" in done.stdout

        # One it would now leave out of the packing is not left to record unshipped.
        done = host.install("--tapes", "okx-swap", "--start")
        assert done.returncode == 1 and bybit in done.stderr and "never ship" in done.stderr


def test_a_recorder_that_runs_outlives_a_version_that_fails_its_preflight(host: Host) -> None:
    host.check_out()
    bybit = "market-capture-bybit.service"
    with FakeBybit() as venue:
        venue.config(host.home / "deploy/capture/bybit-linear.toml")
        assert host.install("--tapes", "bybit-linear", "--start", "--no-remote").returncode == 0
        running = host.pid(bybit)
        host.version("two")
        venue.config(host.home / "deploy/capture/bybit-linear.toml", feeds=("book:7",))
        done = host.install("--tapes", "bybit-linear", "--start", "--no-remote")
    assert done.returncode == 1 and "goes on as it was started" in left(done)[0]
    assert host.pid(bybit) == running and "market-tape-pack.timer" not in host.enabled()
    assert not (host.conf / "rclone.conf").exists()


@pytest.fixture
def recordable(host: Host) -> Iterator[Host]:
    """One whose Bybit tape passes its preflight, and whose remote takes what it is given."""

    host.check_out()
    with FakeBybit() as venue:
        venue.config(host.home / "deploy/capture/bybit-linear.toml")
        yield host


def notes(done: subprocess.CompletedProcess[str]) -> list[str]:
    return [line.removeprefix("note: ") for line in done.stdout.splitlines() if line.startswith("note: ")]


def test_a_run_that_names_no_remote_ships_to_the_one_the_last_run_named(recordable: Host) -> None:
    host = recordable
    assert host.install("--tapes", "bybit-linear").returncode == 0
    assert host.setting("REMOTE_BASE") == 'Environment="REMOTE_BASE=storagebox:market-tape"'
    assert host.install("--tapes", "bybit-linear", "--remote-base", "theirs:deep/tape").returncode == 0
    done = host.install("--tapes", "bybit-linear")
    assert done.returncode == 0 and host.setting("REMOTE_BASE") == 'Environment="REMOTE_BASE=theirs:deep/tape"'
    assert "ok   remote: theirs:deep/tape" in done.stdout
    # A while without shipping is no reason to forget where to.
    assert host.install("--tapes", "bybit-linear", "--no-remote").returncode == 0
    assert host.install("--tapes", "bybit-linear").returncode == 0
    assert host.setting("REMOTE_BASE") == 'Environment="REMOTE_BASE=theirs:deep/tape"'


def test_what_a_person_wrote_into_a_unit_is_kept_beside_it_and_said(recordable: Host) -> None:
    host = recordable
    shipped = host.home / "deploy" / "systemd"
    shutil.copytree(shipped, host.units, dirs_exist_ok=True)
    pack = host.units / "market-tape-pack.service"
    by_hand = pack.read_text(encoding="utf-8").replace("--remote-base ${REMOTE_BASE}", "--remote-base theirs:deep/tape")
    by_hand = re.sub(r"--keep-hours \S+", "--keep-hours 72", by_hand)
    pack.write_text(by_hand, encoding="utf-8")
    host.version("two")

    done = host.install("--tapes", "bybit-linear")
    assert done.returncode == 0, done.stdout + done.stderr
    # The other units were another version's as it was shipped: replaced, and nothing to say.
    (said,) = [note for note in notes(done) if ".edited" in note]
    assert said.startswith("market-tape-pack.service was edited") and "systemctl edit market-tape-pack.service" in said
    assert [path.name for path in host.units.glob("*.edited*")] == ["market-tape-pack.service.edited"]
    assert (host.units / "market-tape-pack.service.edited").read_text(encoding="utf-8") == by_hand
    assert pack.read_text(encoding="utf-8") == (shipped / pack.name).read_text(encoding="utf-8")
    # Where the hours already are is not for a note to mend.
    assert host.setting("REMOTE_BASE") == 'Environment="REMOTE_BASE=theirs:deep/tape"'

    assert not [note for note in notes(host.install("--tapes", "bybit-linear")) if ".edited" in note], "said once"
    pack.write_text("edited again", encoding="utf-8")
    assert [note for note in notes(host.install("--tapes", "bybit-linear")) if ".edited" in note]
    kept = {path.read_text(encoding="utf-8") for path in host.units.glob("*.edited*")}
    assert kept == {by_hand, "edited again"}


def test_a_tape_no_longer_recorded_goes_on_being_shipped(recordable: Host) -> None:
    host = recordable
    for root, holds in (("okx-swap", "manifest.jsonl"), ("receipts", "pack.last-success")):
        (host.state / root).mkdir(parents=True)
        (host.state / root / holds).touch()
    assert host.install("--tapes", "bybit-linear").returncode == 0
    tapes = f"--tape bybit-linear={host.state}/bybit-linear --tape okx-swap={host.state}/okx-swap"
    assert host.setting("TAPES") == f'Environment="TAPES={tapes}"'
    assert host.setting("ReadWritePaths") == f"ReadWritePaths=-{host.state}/bybit-linear -{host.state}/okx-swap"
    sampled = (host.units / "market-tape-metrics.service.d" / "tapes.conf").read_text(encoding="utf-8")
    assert "okx" not in sampled, "a recorder that is not there is sampled as absent every minute"


def test_a_python_too_old_is_said_with_what_to_do(host: Host) -> None:
    host.check_out()
    shutil.rmtree(host.home / ".venv")
    for name in ("python3", *(f"python3.{minor}" for minor in range(11, 15))):
        host.tool(name, "exit 1")
    done = host.install("--tapes", "bybit-linear")
    assert done.returncode == 1 and "3.10" in done.stderr and "deadsnakes" in done.stderr


@pytest.mark.parametrize("arguments", [(), ("--tapes", "no-such-tape"), ("--tape", "bybit-linear")])
def test_a_wrong_call_changes_nothing(host: Host, arguments: tuple[str, ...]) -> None:
    host.check_out()
    done = host.install(*arguments)
    assert done.returncode == 2 and done.stderr.startswith("install.sh: ")
    assert not host.log.exists() and not host.conf.exists()
