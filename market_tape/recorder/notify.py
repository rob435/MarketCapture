"""What the recorder tells the service manager: systemd's `sd_notify`, over the
datagram socket `$NOTIFY_SOCKET` names. Run by hand there is none, and nothing is said.

| Said | When |
| --- | --- |
| `READY=1` | the writer and the reader run, the venue's tables have been asked for once, and every shard is being opened: no answer is waited for |
| `WATCHDOG=1` | after a maintenance tick, if the writer and the reader have each moved since the last (`market_tape/recorder/core.py::Recorder::_moving`) |
| `STOPPING=1` | a stop begins; the drain that follows is `TimeoutStopSec`'s |

A hung maintainer says nothing either, and is restarted with the rest. A venue
that is down, a disk that is full and a queue that is draining all leave the
writer and the reader moving: a restart mends none of them. The unit's
`WatchdogSec` says how long a silence may last, and why; a config whose
`status_interval_seconds` is not well inside it is refused
(`market_tape/config.py::STATUS_INTERVAL_MAX_SECONDS`).
"""

from __future__ import annotations

import logging
import os
import socket


def notify(state: str) -> None:
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):  # Linux's abstract names, as systemd spells one
        address = "\0" + address[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
            sender.sendto(state.encode(), address)
    except OSError as exc:  # the tape goes on, heard or not
        logging.warning("could not tell the service manager %s: %s", state, exc)
