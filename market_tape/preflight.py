"""Whether a capture can run on this host, asked before one does: `market-tape preflight`.

```text
preflight --config FILE [--root DIR] [--remote REMOTE:PATH] [--seconds N]   what the recorder of FILE needs here
preflight --remote REMOTE:PATH                                              the remote alone, as `pack` uses it
preflight --config FILE [--root DIR] --running [--seconds N]                a recorder already runs: prove it writes
```

One line a check, `ok`, `WARN` or `FAIL` and why, with what to do about it; a
JSON object a line with `--json`. Exit 1 on any `FAIL`. What an adapter or
rclone says meanwhile goes to stderr. Nothing of it is kept: not the root, if
it is not there yet, nor the object put on the remote.

| Check | `FAIL` | `WARN` |
| --- | --- | --- |
| `config` | the venue cannot record it, as `check` says | |
| `zstd`, `orjson` | no zstd: no recorder starts | no orjson: the writer parses slower |
| `disk` | the root cannot be written, or its filesystem cannot give the tape `max_disk_gb` over `min_free_disk_gb`, what it already holds counted | |
| `clock daemon` | chrony or timedatectl says the clock follows nothing | neither is there to say |
| `venue tables` | its REST tables do not answer and a tier's universe is read from them | they do not, and every tier names its symbols |
| `universe <tier>` | it holds no symbol. A live kind may hold none yet | |
| `websocket` | an endpoint does not open: one line each | |
| `kernel stamps` | | `SO_TIMESTAMPNS` is refused: a stamp is then the read's |
| `feed <tier>:<feed>` | the venue refused it, or nothing of it made a row within `--seconds` | one of its symbols brought none |
| `frames` | | one came that the adapter could not read |
| `venue clock` | receipt and the venue's stamps are over `CLOCK_WRONG_MS` apart | frames arrive before they were sent |
| `remote` | it does not take a file, state its size and MD5 as `pack` asks for them, and delete it | |

What is dialled is what the recorder would dial, by the same code: the
adapter names the endpoint and the messages, `reader.open_link` opens it, and
then the reader process, a shard a connection and the adapter's lanes carry the
feeds of each tier's `LIQUID_SYMBOLS` busiest symbols until every one has
brought a row or the time is up. A book counts from its first whole one, its
changes alone being no book. A feed of `QUIET_FEEDS` may bring
nothing for hours, so the venue's taking the subscribe is enough of it.

`--running` starts nothing: it reads the root's `status.json` until two of one
living recorder's show frames coming, every connection open and rows written,
and fails if it has dropped any.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import logging
import os
import queue
import re
import shutil
import statistics
import subprocess
import tempfile
import threading
import time
import urllib.error
import uuid
from collections.abc import Generator, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from websockets.exceptions import InvalidStatus

from market_tape.config import CaptureConfig, ConfigError, Feed, RawSettings, load_config
from market_tape.jsonfast import FAST
from market_tape.pack import Rclone, rclone_binary, rclone_config
from market_tape.reader import EVENT, open_link
from market_tape.recorder.core import Recorder
from market_tape.recorder.shard import Shard, shard_topics
from market_tape.schema import KIND_BOOK_DELTA, feed_of_row
from market_tape.venues import VenueAdapter

OK, WARN, FAIL = "ok", "WARN", "FAIL"
LIQUID_SYMBOLS = 2
PROBE_SECONDS = 20.0
#: `--running` gives a recorder this many status intervals: the first status is
#: written as it starts, and a whole universe's subscribes take some of the rest.
RUNNING_INTERVALS = 6
QUIET_FEEDS = ("liquidations",)
#: How venues answer an address they do not serve: a CDN's 403, a 451, or another status and the words.
REGION_STATUSES = (403, 451)
REGION_WORDS = re.compile(r"restricted (jurisdiction|location|region)|from your country", re.IGNORECASE)
#: The path from the farthest venue is a few hundred ms, and a block venue's stamp a second old: past this it is the clock.
CLOCK_WRONG_MS = 2_000.0
TOOL_TIMEOUT_SECONDS = 10.0
#: An rclone call here carries a few bytes; `pack`'s own deadlines are for tars.
REMOTE_TIMEOUT_SECONDS = 120.0
GB = 1024**3


@dataclass(frozen=True, slots=True)
class Check:
    name: str
    verdict: str
    said: str

    def line(self) -> str:
        return f"{self.verdict:<5}{self.name}: {self.said}"


# --------------------------------------------------------------------- the host


def tools() -> Iterator[Check]:
    zstd = shutil.which("zstd")
    if zstd:
        yield Check("zstd", OK, zstd)
    else:
        yield Check("zstd", FAIL, "not on PATH, and no recorder starts without it: apt install zstd")
    if FAST:
        yield Check("orjson", OK, "present")
    else:
        yield Check("orjson", WARN, "absent, so the writer parses several times slower: pip install 'market-capture[fast]'")


def disk(root: Path, config: CaptureConfig) -> Check:
    there = next(path for path in (root, *root.parents) if path.exists())
    try:
        with tempfile.TemporaryFile(dir=there) as scratch:
            scratch.write(b"market-tape preflight")
            scratch.flush()
    except OSError as exc:
        return Check("disk", FAIL, f"{root} cannot be written: {exc.strerror}; give it to the recorder's user")
    held = 0
    for directory, _, names in os.walk(root):
        for name in names:
            try:
                held += os.stat(os.path.join(directory, name)).st_size
            except FileNotFoundError:  # a recorder or `pack` on this root took it
                continue
    wanted, floor = config.storage.max_disk_gb, config.storage.min_free_disk_gb
    room = (shutil.disk_usage(there).free + held) / GB
    said = f"{root} can have {room:.1f} GB, and max_disk_gb {wanted:g} over min_free_disk_gb {floor:g} is {wanted + floor:.1f} GB"
    if room < wanted + floor:
        return Check("disk", FAIL, f"{said}: lower max_disk_gb, or find a larger disk")
    return Check("disk", OK, said)


def _ask(*command: str) -> str | None:
    """A tool's answer; None where it is not there or has none."""

    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=TOOL_TIMEOUT_SECONDS)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout.strip() if done.returncode == 0 else None


def clock_daemon() -> Check:
    name = "clock daemon"
    lost = "the clock follows no server, and every row is stamped by it: see that chrony runs (systemctl status chrony) and that `chronyc sources` marks a server with *; NTP needs UDP 123 out"
    tracking = _ask("chronyc", "-c", "tracking")
    if tracking:
        # refid, server, stratum, reference time, offset in seconds, ..., leap status
        fields = tracking.split(",")
        if fields[-1] == "Not synchronised":
            return Check(name, FAIL, lost)
        return Check(name, OK, f"chrony follows {fields[1] or fields[0]}, {abs(float(fields[4])) * 1e6:.0f} us off it")
    synchronized = _ask("timedatectl", "show", "--property=NTPSynchronized", "--value")
    if synchronized == "yes":
        return Check(name, OK, "timedatectl says the clock is synchronised")
    if synchronized == "no":
        return Check(name, FAIL, lost)
    return Check(name, WARN, "neither chrony nor timedatectl answers, so nothing says the clock is right: apt install chrony")


# -------------------------------------------------------------------- the venue


@dataclass
class Want:
    """One symbol's feed of one tier, and how many rows it has brought: a book's
    changes apart, which are no book without a whole one before them."""

    tier: str
    symbol: str
    feed: Feed
    #: The stream topics that carry it; none when a lane polls for it.
    topics: list[str]
    rows: int = 0
    changes: int = 0

    def hear(self, row: Mapping[str, Any]) -> None:
        # Open interest is polled into a ticker row.
        polled = row.get("message_type") == "poll"
        mine = self.feed.name == "open_interest" if polled else feed_of_row(row) == self.feed.text
        if mine and row["symbol"] == self.symbol:
            if row["kind"] == KIND_BOOK_DELTA:
                self.changes += 1
            else:
                self.rows += 1


@dataclass
class Heard:
    """What a probe's connections and lanes brought."""

    subscribed: set[str] = field(default_factory=set)
    frames: int = 0
    unreadable: int = 0
    first_unreadable: str = ""
    #: Receipt less the venue's own stamp, in ms, over the rows of its streams.
    skews_ms: list[float] = field(default_factory=list)


def refusal(exc: BaseException) -> tuple[str, bool]:
    """What a venue said instead of answering, and whether that is that it does not serve this host's region."""

    if isinstance(exc, urllib.error.HTTPError):
        status, body = exc.code, exc.read()
    elif isinstance(exc, InvalidStatus):
        status, body = exc.response.status_code, bytes(exc.response.body or b"")
    else:
        return str(exc) or type(exc).__name__, False
    words = " ".join(body.decode(errors="replace").split())
    if status in REGION_STATUSES or REGION_WORDS.search(words):
        return f"HTTP {status}, the venue refuses this host's region or address", True
    return f"HTTP {status} {words[:200]}".rstrip(), False


def _named(names: Iterable[str]) -> str:
    return " and ".join(names)


def venue(config: CaptureConfig, seconds: float) -> Iterator[Check]:
    """Everything asked of the venue, by a recorder that is never run: it
    resolves the tiers, plans the topics and holds the reader, and its root is a
    temporary directory."""

    with tempfile.TemporaryDirectory(prefix="market-tape-preflight-") as scratch:
        # No journal and no second link: neither asks the venue for anything else.
        plain = dataclasses.replace(config, raw=RawSettings(enabled=False), redundancy=1)
        try:
            recorder = Recorder(plain, root=Path(scratch))
        except (ConfigError, OSError) as exc:
            yield Check("config", FAIL, f"{config.source_path}: {exc}")
            return
        adapter = recorder.adapter
        try:
            tables = adapter.fetch_tables()
        except Exception as exc:  # whatever a venue answers instead
            tables = {}
            why, region = refusal(exc)
            said = f"{adapter.rest_url} gives none: {why}"
            if all(tier.universe.kind in ("symbols", "file") for tier in config.tiers):
                lost = "The named symbols' streams need none, but the tape gets no instrument table and no feed of the REST API"
                yield Check("venue tables", WARN, f"{said}. {lost}")
            else:
                mend = (
                    'use a host the venue serves, or name the symbols (kind = "symbols")'
                    if region
                    else "the recorder asks again every status interval; run this again in a minute"
                )
                yield Check("venue tables", FAIL, f"{said}. A `listed` universe then records nothing: {mend}")
        else:
            counts = " and ".join(f"{len(rows)} {name}" for name, rows in tables.items())
            yield Check("venue tables", OK, f"{adapter.rest_url} gives {counts}")

        turnovers = adapter.turnovers(tables.get("tickers") or [])
        resolved = recorder.resolve_tiers(time.time_ns(), tables)
        probed: dict[str, list[str]] = {}
        for tier in config.tiers:
            symbols, kind = resolved[tier.name], tier.universe.kind
            name = f"universe {tier.name}"
            if symbols:
                yield Check(name, OK, f"`{kind}` holds {len(symbols)}")
            elif tier.universe.live and tables:
                yield Check(name, OK, f"none yet: `{kind}` takes them off the ticker stream as they qualify")
                # Its feeds are still to be proven, on names it could take.
                symbols = adapter.listed_symbols(tables["instruments"], quote=tier.universe.quote)
            else:
                yield Check(name, FAIL, f"`{kind}` holds no symbol, so this tier records nothing")
            probed[tier.name] = sorted(symbols, key=lambda symbol: (-turnovers.get(symbol, 0.0), symbol))[:LIQUID_SYMBOLS]

        topics, feeds_by_symbol = recorder.plan_topics(probed, shed=())
        planned = [topic for mine in topics.values() for topic in mine]
        chunks = shard_topics(planned, config.topics_per_connection, adapter.connection_group)
        opened = yield from _dial(adapter, chunks or [[]])
        if not opened:
            return
        if not feeds_by_symbol:
            yield Check("feeds", FAIL, "none was tried: no tier has a symbol to ask for")
            return
        wants = [
            Want(tier.name, symbol, feed, adapter.topics(symbol, (feed,)))
            for tier in config.tiers
            for feed in tier.feeds
            for symbol in probed[tier.name]
        ]
        heard = _listen(recorder, chunks, feeds_by_symbol, wants, seconds)
        for tier in config.tiers:
            for feed in tier.feeds:
                mine = [want for want in wants if want.tier == tier.name and want.feed == feed]
                if mine:
                    yield _feed_check(f"feed {tier.name}:{feed.text}", mine, heard, adapter, seconds)
        if heard.unreadable:
            said = f"{heard.unreadable} of {heard.frames} could not be read, the first: {heard.first_unreadable}"
            yield Check("frames", WARN, f"{said}. The raw journal keeps them, and the tape has no row of them")
        yield _clock_check(heard.skews_ms)


def _dial(adapter: VenueAdapter, chunks: list[list[str]]) -> Generator[Check, None, bool]:
    """Each endpoint the topics need, opened once and closed; returns whether all did."""

    opened = True
    stamps: set[bool] = set()
    urls: dict[str, None] = {}
    for chunk in chunks:
        try:
            urls[adapter.connection_url(chunk)] = None
        except ConnectionError as exc:  # an adapter that must read its tables first
            opened = False
            yield Check("websocket", FAIL, str(exc))
    for url in urls:
        started = time.monotonic()
        try:
            link = open_link(url)
        except Exception as exc:  # whatever TCP, TLS or the handshake met
            opened = False
            unreached = ". The recorder dials it directly, past any HTTP proxy" if isinstance(exc, OSError) else ""
            yield Check("websocket", FAIL, f"{url} does not open: {refusal(exc)[0]}{unreached}")
            continue
        link.sock.close()
        stamps.add(link.stamps)
        yield Check("websocket", OK, f"{url} opens in {(time.monotonic() - started) * 1e3:.0f} ms")
    if stamps == {True}:
        yield Check("kernel stamps", OK, "SO_TIMESTAMPNS is on: a row is stamped as the kernel received it")
    elif stamps:
        yield Check("kernel stamps", WARN, "SO_TIMESTAMPNS is refused here: a row is stamped as it was read, late by any wait; record on Linux")
    return opened


def _listen(
    recorder: Recorder,
    chunks: list[list[str]],
    feeds_by_symbol: Mapping[str, tuple[Feed, ...]],
    wants: list[Want],
    seconds: float,
) -> Heard:
    """Carry the topics as the recorder does and read what comes, until every feed is settled or the time is up."""

    adapter, heard = recorder.adapter, Heard()
    shards = [
        Shard(
            index=index,
            tier="preflight",
            topics=chunk,
            adapter=adapter,
            reader=recorder.reader,
            pacer=recorder.pacer,
            on_frame=lambda _received_ns, _count: None,
            on_overrun=lambda _shard, _count: None,
            on_subscribed=lambda _shard, topics: heard.subscribed.update(topics),
        )
        for index, chunk in enumerate(chunks)
    ]
    lanes_stop = threading.Event()
    lanes: list[threading.Thread] = []
    recorder.reader.start()
    try:
        for shard in shards:
            shard.start()
        lanes = adapter.start_lanes(feeds_by_symbol, recorder.emit, lanes_stop)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline and not all(want.rows or _granted(want, heard, adapter) for want in wants):
            try:
                items = recorder.frames.get_batch(timeout=0.2)
            except queue.Empty:
                items = []
            for item in items:
                for row in _rows(adapter, item, heard):
                    for want in wants:
                        want.hear(row)
            for shard in shards:
                shard.ask_again(len(shard.topics))  # one bad topic refuses all that were asked for with it
    finally:
        lanes_stop.set()
        for shard in shards:
            shard.close()
        for shard in shards:
            shard.join()
        recorder.reader.close(timeout=0.0)
        for lane in lanes:
            lane.join(TOOL_TIMEOUT_SECONDS)
    return heard


def _rows(adapter: VenueAdapter, item: Any, heard: Heard) -> list[dict[str, Any]]:
    """The rows of one item of the capture queue: a frame's, normalized, or a lane's."""

    if not isinstance(item, bytes):
        return item[1] if item[0] == "rows" else []
    heard.frames += 1
    _, _, _, received_ns, mono_ns = EVENT.unpack_from(item)
    try:
        rows = adapter.normalize(item[EVENT.size :], received_ns, mono_ns)
    except Exception as exc:  # as the writer counts it
        heard.unreadable += 1
        heard.first_unreadable = heard.first_unreadable or f"{type(exc).__name__}: {exc}"
        return []
    stamps = [row.get("exchange_system_ts_ns") or row.get("exchange_ts_ns") for row in rows]
    heard.skews_ms.extend((received_ns - stamp) / 1e6 for stamp in stamps if stamp)
    return rows


def _granted(want: Want, heard: Heard, adapter: Any) -> bool:
    """Whether a feed that is often silent is as good as proven: asked for, and not refused or unanswered."""

    return want.feed.name in QUIET_FEEDS and all(
        topic in heard.subscribed and topic not in adapter.asked.topics for topic in want.topics
    )


def _feed_check(name: str, wants: list[Want], heard: Heard, adapter: Any, seconds: float) -> Check:
    asked = adapter.asked.topics
    topics = [topic for want in wants for topic in want.topics]
    refused = [topic for topic in topics if topic in asked and asked[topic].refused]
    if refused:
        return Check(name, FAIL, f"the venue refused {_named(dict.fromkeys(refused))}: {adapter.asked.last_refusal}")
    came = [want.symbol for want in wants if want.rows]
    silent = [want.symbol for want in wants if not want.rows]
    if not silent:
        return Check(name, OK, f"rows of {_named(came)}")
    if all(_granted(want, heard, adapter) for want in wants if not want.rows):
        return Check(name, OK, "accepted; it is often silent, and is not waited for")
    if came:
        return Check(name, WARN, f"rows of {_named(came)}, and none of {_named(silent)} in {seconds:g} s: is it still traded?")
    if not topics:
        why = "it comes from the venue's REST API, which gave none"
    elif any(want.changes for want in wants):
        why = "its changes come, and no whole book to apply them to"
    elif not heard.subscribed.issuperset(topics):
        why = "its connection never carried the subscribe"
    elif any(topic in asked for topic in topics):
        why = "the venue never answered the subscribe"
    else:
        why = "though the venue accepted the subscribe; a thin name may need a longer --seconds"
    return Check(name, FAIL, f"no row of {_named(silent)} in {seconds:g} s: {why}")


def _clock_check(skews_ms: list[float]) -> Check:
    name = "venue clock"
    if not skews_ms:
        return Check(name, WARN, "nothing came that carries the venue's stamp, so only the clock daemon speaks for this host's clock")
    least, middle = min(skews_ms), statistics.median(skews_ms)
    said = f"rows are received {middle:.0f} ms after the venue's stamp at the median and {least:.1f} ms at the least, the path included"
    if abs(least) > CLOCK_WRONG_MS:
        side = "behind" if least < 0 else "ahead"
        return Check(name, FAIL, f"{said}: this host's clock is {side} by about that; set it (chronyc makestep)")
    if least < 0:
        return Check(name, WARN, f"{said}: this host's clock is behind the venue's by that much at least")
    return Check(name, OK, said)


# ------------------------------------------------------------------- the remote


def _why(exc: subprocess.SubprocessError) -> str:
    """What rclone said last, which is what ended it."""

    if isinstance(exc, subprocess.CalledProcessError):
        return ((exc.stderr or "").strip().splitlines() or [f"rclone exited {exc.returncode}"])[-1]
    return f"rclone took over {REMOTE_TIMEOUT_SECONDS:g} s"


def remote(destination: str) -> Check:
    """Put a small object of its own name on the remote, read back what `pack` proves an hour by, and delete it."""

    rclone = Rclone(rclone_binary(), rclone_config())
    if shutil.which(rclone.binary) is None:
        return Check("remote", FAIL, f"{rclone.binary} is not there: apt install rclone")
    if not rclone.config.exists():
        return Check("remote", FAIL, f"{rclone.config} is missing: deploy/rclone.conf.example says what it holds")
    destination = destination.rstrip("/")
    name = f"market-tape-preflight-{uuid.uuid4().hex}"
    target = f"{destination}/{name}"
    body = b"market-tape preflight: safe to delete\n"
    sent = (hashlib.md5(body).hexdigest(), len(body))  # noqa: S324 - what the remote reports
    with tempfile.TemporaryDirectory() as directory:
        local = Path(directory) / name
        local.write_bytes(body)
        try:
            rclone.run("copyto", str(local), target, "--retries", "1", "--contimeout", "20s", capture=True, timeout=REMOTE_TIMEOUT_SECONDS)
        except subprocess.SubprocessError as exc:
            return Check("remote", FAIL, f"{destination} takes no file: {_why(exc)}")
    wrong = ""
    try:
        held = rclone.remote_listing(destination, [name]).get(name, (None, None))
        if held == (None, len(body)):
            wrong = "it states no MD5 of a file, which is what proves an upload: set md5sum_command in rclone.conf"
        elif held != sent:
            wrong = f"it holds md5={held[0]} size={held[1]}, not what was sent: md5={sent[0]} size={sent[1]}"
    except subprocess.SubprocessError as exc:
        wrong = f"it cannot be listed: {_why(exc)}"
    try:
        rclone.run("deletefile", target, capture=True, timeout=REMOTE_TIMEOUT_SECONDS)
    except subprocess.SubprocessError as exc:
        wrong = (wrong and f"{wrong}; and ") + f"{target} could not be deleted and was left there: {_why(exc)}"
    if wrong:
        return Check("remote", FAIL, f"{destination}: {wrong}")
    return Check("remote", OK, f"{destination} took a file, stated its size and MD5, and deleted it")


# ----------------------------------------------------------- a recorder that runs


def running(config: CaptureConfig, root: Path, seconds: float) -> Check:
    """Watch `root`'s `status.json` until a living recorder's shows a capture, or the time is up."""

    deadline = time.monotonic() + seconds
    #: The first status seen of the recorder that runs: what it has done since is what it does.
    first: dict[str, Any] = {"pid": None}
    while True:
        why = f"there is no status.json under {root}"
        if (root / "status.json").exists():
            status = json.loads((root / "status.json").read_bytes())
            if status["pid"] != first["pid"]:
                first = status
            why = _unproven(config, first, status)
            if not why:
                return _recording_check(first, status)
        if time.monotonic() >= deadline:
            return Check("recording", FAIL, f"not proven in {seconds:g} s: {why}; its log says more (journalctl -u its unit)")
        time.sleep(min(1.0, config.storage.status_interval_seconds))


def _lives(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # another user's, and there
        return True
    return True


def _unproven(config: CaptureConfig, first: Mapping[str, Any], status: Mapping[str, Any]) -> str:
    """What a recorder's two statuses do not show yet; empty once they show a capture."""

    if not _lives(status["pid"]):
        return f"the recorder that wrote status.json (process {status['pid']}) is gone"
    if status["recorded_at_ns"] <= first["recorded_at_ns"]:
        return "status.json has not been written again"
    if status["received_frames"] <= first["received_frames"]:
        return "no frame has come between its last two statuses"
    connected = sum(bool(shard["connected"]) for shard in status["shards"])
    if connected < len(status["shards"]):
        return f"{connected} of {len(status['shards'])} connections are open"
    quiet = all(feed.name in QUIET_FEEDS for tier in config.tiers for feed in tier.feeds)
    if not status["written_rows"] and not quiet:
        return f"{status['received_frames']} frames came and no row was written"
    return ""


def _recording_check(first: Mapping[str, Any], status: Mapping[str, Any]) -> Check:
    took = (status["recorded_at_ns"] - status["started_at_ns"]) / 1e9
    lost = status["dropped_frames"] + status["disk_dropped_frames"]
    said = (
        f"{status['received_frames']} frames and {status['written_rows']} rows in {took:.0f} s over {len(status['shards'])} "
        f"connections, {status['received_frames'] - first['received_frames']} of the frames since the status before; {lost} dropped"
    )
    if lost:
        why = "the disk is full" if status["disk_dropped_frames"] else "the writer is behind the venue: see queue_wait in status.json"
        return Check("recording", FAIL, f"{said}: {why}")
    if status["malformed_frames"]:
        return Check("recording", WARN, f"{said}, {status['malformed_frames']} that could not be read")
    return Check("recording", OK, said)


def checks(args: argparse.Namespace) -> Iterator[Check]:
    if args.config is not None:
        try:
            config = load_config(args.config)
            root = args.root or config.storage.root
            if root is None:
                raise ConfigError("the recorder needs a storage root: storage.root in the config or --root")
            if args.running:
                yield running(config, root, args.seconds or RUNNING_INTERVALS * config.storage.status_interval_seconds)
                return
        except (ConfigError, OSError, ValueError) as exc:
            yield Check("config", FAIL, f"{args.config}: {exc}")
            return
        yield from tools()
        yield disk(root, config)
        yield clock_daemon()
        yield from venue(config, args.seconds or PROBE_SECONDS)
    if args.remote is not None:
        yield remote(args.remote)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="market_tape preflight", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=None, help="the capture config to run here")
    parser.add_argument("--root", type=Path, default=None, help="storage root; overrides storage.root")
    parser.add_argument("--remote", default=None, metavar="REMOTE:PATH", help="the rclone folder `pack` is to ship to")
    parser.add_argument(
        "--seconds", type=float, default=None,
        help=f"how long a feed has to bring a row (default {PROBE_SECONDS:g}), or a running recorder to prove itself "
        f"(default {RUNNING_INTERVALS} status intervals)",
    )
    parser.add_argument("--running", action="store_true", help="a recorder already runs on the root: prove that it writes")
    parser.add_argument("--json", action="store_true", help="a JSON object a check instead of a line")
    args = parser.parse_args(argv)
    if args.config is None and (args.remote is None or args.running):
        parser.error("name a --config, or a --remote alone")
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
    failed = False
    for check in checks(args):
        failed = failed or check.verdict == FAIL
        said = {"check": check.name, "verdict": check.verdict, "said": check.said}
        print(json.dumps(said) if args.json else check.line(), flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
