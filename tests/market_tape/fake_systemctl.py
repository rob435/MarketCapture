"""A stand-in systemctl for `deploy/install.sh`'s tests: units as files under `$FAKE_UNITS`, recorders as processes.

`enable` links a unit into the `.wants` its `WantedBy` names, `restart` runs the
unit's own `ExecStart` with a `NOTIFY_SOCKET` and, as `Type=notify` does, returns
once it has said `READY=1`; its process is in `$FAKE_UNITS/<unit>.pid`.
`is-active` asks that process, and every other verb or unit does nothing.
"""

from __future__ import annotations

import os
import re
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

UNITS = Path(os.environ["FAKE_UNITS"])


def _text(unit: str) -> str:
    """The unit file, a template's instance filled in and its continued lines joined."""

    name, _, instance = unit.removesuffix(".service").partition("@")
    path = UNITS / (f"{name}@.service" if instance else unit)
    return path.read_text(encoding="utf-8").replace("\\\n", " ").replace("%i", instance)


def _setting(unit: str, name: str) -> str:
    found = re.search(rf"^{name}=(.*)$", _text(unit), re.MULTILINE)
    assert found is not None, f"{unit} has no {name}"
    return found[1]


def _pid(unit: str) -> int | None:
    try:
        pid = int((UNITS / f"{unit}.pid").read_text())
        os.kill(pid, 0)
    except (FileNotFoundError, ProcessLookupError):
        return None
    # Nobody reaps the recorder of a test that restarts it.
    return None if Path(f"/proc/{pid}/stat").read_text().rpartition(") ")[2].startswith("Z") else pid


def _restart(unit: str) -> None:
    running = _pid(unit)
    if running is not None:
        os.kill(running, signal.SIGTERM)
        while _pid(unit) is not None:
            time.sleep(0.05)
    assert _setting(unit, "Type") == "notify"
    # A socket's path has 107 characters, which a test's own directory may be most of.
    with tempfile.TemporaryDirectory() as short, socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notified:
        address = f"{short}/notify"
        notified.bind(address)
        notified.settimeout(30.0)
        process = subprocess.Popen(
            shlex.split(_setting(unit, "ExecStart")),
            cwd=_setting(unit, "WorkingDirectory"),
            env={**os.environ, "NOTIFY_SOCKET": address},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        (UNITS / f"{unit}.pid").write_text(str(process.pid))
        assert notified.recv(64) == b"READY=1"


def main(argv: list[str]) -> int:
    verb, *units = [argument for argument in argv if not argument.startswith("-")]
    if verb == "is-active":
        return 0 if _pid(units[0]) is not None else 3
    if verb == "enable":
        for unit in units:
            wants = UNITS / f"{_setting(unit, 'WantedBy')}.wants"
            wants.mkdir(exist_ok=True)
            (wants / unit).unlink(missing_ok=True)
            (wants / unit).symlink_to(UNITS / unit)
    if verb == "restart":
        for unit in units:
            if unit.startswith("market-capture"):
                _restart(unit)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
