"""Rebuild finished hours of tape from the raw journal, through the venue's adapter as it is now.

```text
python -m market_tape renormalize SOURCE --hours FROM[..TO] [--out ROOT] [--ledger PATH] [--force] [--json]
```

The journal (`market_tape/raw.py`) holds every frame the reader read, whatever
became of it after. This runs an hour of it through the adapter, the book
accounting and the segment writer the recorder runs, in the order the recorder
met it, lane rows, book-chain resets and the venue's tables in their places. Where
the recorder read every topic over two links, both links' frames are merged here
by the code that merged them there (`market_tape/recorder/links.py`). An hour the recorder
wrote whole comes back the same, byte for byte: every symbol's rows, in the
same order, with the same stamps (split over segment files by the size cap
alone, where a stop or an hour's quiet end may have split them once more). An
hour that lost frames to an overrun, a full disk, a killed recorder or a frame
the normalizer could not take comes back with them, and an hour written by a
normalizer since fixed comes back as the fixed one writes it.

An adapter carries its books' chains across hours, so the hour before is run
first and thrown away: every topic is taken again once an hour, and leaves that
one in the state the recorder had. A recorder that began within the span
begins with an adapter of its own, as it did.

The rebuilt hour replaces the old one whole: it is built beside the tape
(`<root>/.rebuild`), changes places with the hour's directory in one rename,
and is receipted in `manifest.jsonl`; until its receipts are down the hour holds
`_meta/repair.pending`, which keeps it from packing, and the next holder of the
root finishes what a crash cut short. The hour's venue tables stay. Its
coverage records are written again, one a recorder as before, and say what is
true of the rebuilt tape:

| Field | In a rebuilt hour |
| --- | --- |
| `overruns` | none: the frames the queue had no room for are on the tape |
| `disconnects` | as recorded, and each connection the journal saw end, from its last frame to the next one's open |
| `book_gaps` | read off the rebuilt rows |
| `disk_blocked` | the spans the journal itself is missing frames of, for want of disk or by damage |
| `counts` | the frames and rows of the rebuilt hour; `dropped_frames` those missing from the journal, and lane rows the lane was told to ask for again |
| `window` | a killed recorder's ends with its journal |
| `rebuilt` | when, from how many frames, how many of them the normalizer could not take, the lane rows refused, and what the record said before |

A journal that is missing frames of the hour, or does not go back far enough
to know its books, may hold less than the tape does. Such an hour is replaced
only when the rebuild has more rows to give back than it lacks, unless
`--force`. An hour `market_tape pack` has shipped is refused: the box holds it
as it was. `--out ROOT` writes it to another root instead (name it after the
tape, `.../bybit-linear`, so it says its venue), and is the only way for a
source that is not a recorder root. A root whose recorder is running is refused:
the recorder rebuilds its own hours (`market_tape/recorder/repair.py`).

The exit status is 0 when every hour was rebuilt, 1 when one was left as it
was, 2 for a source, root or argument that cannot be used.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import hashlib
import json
import logging
import os
import shutil
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from market_tape import raw
from market_tape.config import CaptureConfig, ConfigError, parse_config
from market_tape.coverage import CoverageFold
from market_tape.jsonfast import loads
from market_tape.load import META, HostRoot, Source, SourceError, hour_range, iter_coverage, iter_rows, open_source
from market_tape.pack import SHIPPED_NAME
from market_tape.recorder.books import BookTopics
from market_tape.recorder.links import Links, twin_adapter
from market_tape.schema import KIND_BOOK_DELTA, KIND_BOOK_SNAPSHOT
from market_tape.storage import (
    META_DIRECTORY,
    REBUILD_DIRECTORY,
    REPAIR_MARK,
    ZSTD_TIMEOUT_SECONDS,
    ActiveSegment,
    ClosedSegment,
    Compressor,
    CoverageRecords,
    Manifest,
    SegmentWriter,
    adopt_owner,
    atomic_json,
    lock_root,
    read_receipts,
    read_repair_mark,
    repair_marks,
    segment_receipt,
    sync_directory,
    unlock_root,
)
from market_tape.venues import VenueAdapter, adapter_for

__all__ = ["RebuildError", "Rebuilt", "build", "finish_installs", "install", "rebuild_hour", "repair_root"]

logger = logging.getLogger(__name__)

#: A symbol's rows are compressed each time this many bytes of them stand raw,
#: a zstd frame of its own: an hour of a whole venue never does.
SPILL_BYTES = 2 * 1024 * 1024
#: What `build` leaves beside the rebuilt hour for `install`.
RESULT_NAME = "rebuilt.json"
HOUR_NS = raw.HOUR_NS


class RebuildError(RuntimeError):
    """An hour that cannot be rebuilt, and why."""


# ------------------------------------------------------------- the segments


class _Compressing:
    """A segment's file: rows gather raw in its `.partial` and go to its archive
    a zstd frame at a time, so the raw half stays under `SPILL_BYTES`. The
    archive is opened as each goes: one file a symbol is open, as the recorder holds."""

    def __init__(self, path: Path, rows: Any) -> None:
        self.path = path
        self.rows = rows
        self.output = path.with_suffix("").with_suffix(".jsonl.zst")
        self.temporary = self.output.with_suffix(".zst.tmp")
        self.hasher = hashlib.sha256()
        self.held = 0
        self.closed = False

    def write(self, payload: bytes) -> int:
        self.rows.write(payload)
        self.held += len(payload)
        if self.held >= SPILL_BYTES:
            self.spill()
        return len(payload)

    def spill(self) -> None:
        if not self.held:
            return
        self.rows.flush()
        done = subprocess.run(
            ["zstd", "-q", "-3", "-T1", "-c", "--", str(self.path)], capture_output=True, timeout=ZSTD_TIMEOUT_SECONDS
        )
        if done.returncode != 0:
            raise RebuildError(f"zstd exit {done.returncode} on {self.path}: {done.stderr.decode(errors='replace').strip()}")
        with self.temporary.open("ab") as archive:
            archive.write(done.stdout)
        self.hasher.update(done.stdout)
        self.rows.seek(0)
        self.rows.truncate()
        self.held = 0

    def finish(self) -> str:
        """Close the archive, verified, under its name; its SHA-256."""

        self.spill()
        self.rows.close()
        self.closed = True
        with self.temporary.open("rb") as archive:
            os.fsync(archive.fileno())
        command = ["zstd", "-q", "-t", "--", str(self.temporary)]
        checked = subprocess.run(command, capture_output=True, timeout=ZSTD_TIMEOUT_SECONDS)
        if checked.returncode != 0:
            raise RebuildError(f"zstd could not read back {self.temporary}: {checked.stderr.decode(errors='replace').strip()}")
        os.replace(self.temporary, self.output)
        self.path.unlink()
        return self.hasher.hexdigest()


class _StagedWriter(SegmentWriter):
    """`SegmentWriter` for an hour being rebuilt: the same rows in the same
    segments, each closed straight to its archive. Nothing of a stage is synced
    until its archive is whole; one a crash cuts short is thrown away."""

    def __init__(self, stage: Path, max_bytes: int, buffer_bytes: int) -> None:
        super().__init__(stage, max_bytes, 1 << 62, buffer_bytes)
        self.receipts: list[dict[str, Any]] = []

    def _open(self, symbol: str, day: str, hour: str) -> ActiveSegment:
        segment = super()._open(symbol, day, hour)
        segment.handle = _Compressing(segment.path, segment.handle)
        return segment

    def _close(self, symbol: str) -> ClosedSegment:
        segment = self.active.pop(symbol)
        digest = segment.handle.finish()
        closed = ClosedSegment(
            segment.handle.output,
            segment.symbol,
            segment.day,
            segment.hour,
            segment.records,
            segment.first_receive_ns,
            segment.last_receive_ns,
        )
        self.receipts.append(segment_receipt(closed, self.root, closed.path, digest))
        return closed

    def close(self) -> list[ClosedSegment]:
        """Every open segment closed; what a full disk refuses is the rebuild's failure."""

        return [self._close(symbol) for symbol in list(self.active)]


# ----------------------------------------------------------------- the hour


class Loose:
    """Counts, by symbol, the book changes that follow no book: a flagged gap
    and every change after it until the book's next whole one."""

    def __init__(self) -> None:
        self.rows: dict[str, int] = {}
        self.broken: set[tuple[str, Any]] = set()

    def take(self, row: Mapping[str, Any]) -> None:
        kind = row.get("kind")
        if kind == KIND_BOOK_DELTA:
            book = (str(row.get("symbol") or "").upper(), row.get("depth"))
            if row.get("sequence_gap"):
                self.broken.add(book)
            if book in self.broken:
                self.rows[book[0]] = self.rows.get(book[0], 0) + 1
        elif kind == KIND_BOOK_SNAPSHOT and self.broken:
            self.broken.discard((str(row.get("symbol") or "").upper(), row.get("depth")))


@dataclass
class Rebuilt:
    """One hour rebuilt, in its stage."""

    hour: str
    #: The stage: `<stage>/<day>/<HH>` is the hour's directory to be.
    stage: Path
    receipts: list[dict[str, Any]] = field(default_factory=list)
    #: Each recorder's coverage record, as rewritten.
    coverage: list[dict[str, Any]] = field(default_factory=list)
    frames: int = 0
    malformed_frames: int = 0
    lost_frames: int = 0
    #: Why the journal may hold less than the recorder wrote; empty when it holds all of the hour.
    missing: list[str] = field(default_factory=list)
    #: Of `rows`, the book changes no reader can apply, by symbol (`Loose`).
    loose: dict[str, int] = field(default_factory=dict)

    @property
    def rows(self) -> int:
        return sum(self.records().values())

    def records(self) -> dict[str, int]:
        """Rows by symbol."""

        found: dict[str, int] = {}
        for receipt in self.receipts:
            if receipt["kind"] == "segment_compressed":
                found[receipt["symbol"]] = found.get(receipt["symbol"], 0) + receipt["records"]
        return found


@dataclass
class _Recorder:
    """One recorder's part of the hour, as the journal tells it."""

    started_ns: int
    about: dict[str, Any]
    config: CaptureConfig
    adapter: VenueAdapter
    books: BookTopics
    fold: CoverageFold
    #: Both links of every topic as one tape, where the recorder read two.
    links: Links | None = None
    frames: int = 0
    malformed_frames: int = 0
    rows: int = 0
    refused_rows: int = 0
    lost_frames: int = 0
    lost: list[raw.Loss] = field(default_factory=list)
    #: The connections: which shard each was, and the spans each shard had none.
    shard_of: dict[int, Any] = field(default_factory=dict)
    down_from: dict[Any, int] = field(default_factory=dict)
    down: list[tuple[Any, int, int]] = field(default_factory=list)
    last_ns: int = 0
    #: When each shard's first connection the journal knows of opened.
    first_open: dict[Any, int] = field(default_factory=dict)
    seen: set[int] = field(default_factory=set)
    whole: bool = True

    def opened(self, link: int, shard: Any, now_ns: int) -> None:
        self.shard_of[link] = shard
        self.first_open.setdefault(shard, now_ns)
        since = self.down_from.pop(shard, None)
        if since is not None:
            self.down.append((shard, since, now_ns))

    def ended(self, link: int, now_ns: int) -> None:
        shard = self.shard_of.pop(link, None)
        # A connection already replaced ends nothing.
        if shard is not None and shard not in self.shard_of.values():
            self.down_from.setdefault(shard, now_ns)


class _Rebuild:
    def __init__(self, hour: str, stage: Path, config: CaptureConfig | None) -> None:
        self.hour = hour
        self.start_ns, self.end_ns = raw.hour_span(hour)
        self.stage = stage
        self.given_config = config
        self.writer: _StagedWriter | None = None
        self.receipts: list[dict[str, Any]] = []
        self.recorders: list[_Recorder] = []
        #: Symbols whose rows have moved on to the next hour: a row of theirs
        #: behind that one is stamped with it, as `SegmentWriter.append` does.
        self.moved_on: set[str] = set()
        self.loose = Loose()

    # ---------------------------------------------------------- the replay

    def run(self, source: Source, warm_from_ns: int) -> None:
        hours = [raw.hour_name(ns) for ns in range(warm_from_ns, self.end_ns + 1, HOUR_NS)]
        for found in raw.replay(source, hours, start_ns=warm_from_ns, end_ns=self.end_ns):
            if type(found) is list:
                self._items(found)
            elif isinstance(found, raw.RecorderStart):
                self._begin(found, warm_from_ns)
            elif isinstance(found, raw.LinkEvent):
                self._link(found)
            elif isinstance(found, raw.Loss):
                self._loss(found)
            elif isinstance(found, raw.ReplayEnd):
                self._end(found)
        self._let_go()
        self._close_segments()

    def _begin(self, start: raw.RecorderStart, warm_from_ns: int) -> None:
        self._let_go()
        self._close_segments()
        config = self.given_config
        if config is None:
            config = _configured(start.about, self.hour)
        adapter = adapter_for(
            config.venue.name, market=config.venue.market, ws_url=config.venue.ws_url, rest_url=config.venue.rest_url
        )
        # As many links as its journal has, whatever `--config` says of others.
        stated = (start.about.get("config") or {}).get("connection") or {}
        adapters = [adapter]
        if int(stated.get("redundancy", 1)) > 1:
            adapters.append(twin_adapter(adapter))
        for one in adapters:
            configure = getattr(one, "configure", None)
            if callable(configure):
                configure(config)
        fold = CoverageFold(
            venue=adapter.name,
            market=adapter.market,
            pid=int(start.about.get("pid") or 0),
            started_at_ns=start.started_ns,
            feeds={tier.name: tuple(feed.text for feed in tier.feeds) for tier in config.tiers},
            now_ns=max(start.started_ns, warm_from_ns),
        )
        self.writer = _StagedWriter(
            self.stage, int(config.storage.segment_max_mb * 1024**2), int(config.storage.segment_buffer_kb * 1024)
        )
        self.recorders.append(
            _Recorder(
                start.started_ns,
                start.about,
                config,
                adapter,
                BookTopics(adapter),
                fold,
                Links(adapters, hourly=config.reanchor_each_hour) if len(adapters) > 1 else None,
            )
        )

    def _let_go(self) -> None:
        """The recorder at hand is done: what its merge still holds, it wrote as it stopped."""

        if self.recorders and self.recorders[-1].links is not None:
            self._merged(self.recorders[-1], self.recorders[-1].links.close())

    def _merged(self, recorder: _Recorder, rows: Iterable[dict[str, Any]]) -> None:
        for row in rows:
            self._row(recorder, row, row["local_receive_ts_ns"])

    def _close_segments(self) -> None:
        if self.writer is not None:
            self.writer.close()
            self.receipts.extend(self.writer.receipts)
            self.writer = None
        self.moved_on.clear()

    def _items(self, items: list[Any]) -> None:
        recorder = self.recorders[-1]
        links = recorder.links
        normalize = recorder.adapter.normalize
        unpack = raw.EVENT.unpack_from
        head = raw.EVENT.size
        start_ns, end_ns = self.start_ns, self.end_ns
        for item in items:
            if type(item) is bytes:
                _, _, link, wall_ns, mono_ns = unpack(item)
                inside = start_ns <= wall_ns < end_ns
                if inside:
                    recorder.frames += 1
                try:
                    if links is not None:
                        payload = item[head:]
                        if links.repeat(link, payload, mono_ns) is None:
                            self._merged(recorder, links.take(link, payload, wall_ns, mono_ns)[1])
                        continue
                    for row in normalize(item[head:], wall_ns, mono_ns):
                        self._row(recorder, row, wall_ns)
                except (RebuildError, OSError):
                    raise
                except Exception as exc:  # as the recorder does: a frame it cannot take costs itself
                    if inside:
                        recorder.malformed_frames += 1
                        if recorder.malformed_frames == 1:
                            logger.warning("%s: a frame stamped %d cannot be normalized: %s", self.hour, wall_ns, exc)
                continue
            kind, wall_ns, body = item
            if kind == raw.LINK:
                if links is not None:
                    self._merged(recorder, links.event(loads(body), wall_ns))
                continue
            if kind == raw.TABLES and links is not None:
                links.take_tables(loads(body))
                continue
            if kind in (raw.RESET, raw.TABLES):
                hook = getattr(recorder.adapter, "chain_reset" if kind == raw.RESET else "take_tables", None)
                if callable(hook):
                    hook(loads(body))
                continue
            rows = loads(body)
            if kind == raw.REFUSED:
                if start_ns <= wall_ns < end_ns:
                    recorder.refused_rows += len(rows)
                continue
            if links is not None:
                self._merged(recorder, links.lane(wall_ns))
            for row in rows:
                self._row(recorder, row, wall_ns)

    def _row(self, recorder: _Recorder, row: dict[str, Any], received_ns: int) -> None:
        if received_ns >= self.start_ns and recorder.fold.hour_end_ns <= self.start_ns:
            recorder.fold.roll(self.start_ns)
        recorder.books.account(row, received_ns, recorder.fold)
        writer = self.writer
        assert writer is not None
        stamp = int(row.get("local_receive_ts_ns") or 0)
        symbol = str(row.get("symbol") or "").upper()
        if stamp < self.start_ns and symbol not in writer.active:
            return  # the hour before's: read for the state it leaves
        if stamp >= self.end_ns:
            self.moved_on.add(symbol)
        if symbol in self.moved_on:
            return
        writer.append(row)
        self.loose.take(row)
        recorder.rows += 1

    # ------------------------------------------------- what else it says

    def _link(self, event: raw.LinkEvent) -> None:
        recorder = self.recorders[-1]
        if event.kind in (raw.OPENED, raw.ABOUT):
            # Every file's first block names the connections open again.
            if event.link not in recorder.seen:
                recorder.seen.add(event.link)
                asked = json.loads(event.body)
                recorder.opened(event.link, asked.get("shard"), event.a)
                if recorder.links is not None:
                    recorder.links.legs.setdefault(event.link, int(asked.get("leg") or 0))
                    if event.kind == raw.OPENED:
                        recorder.links.new.add(event.link)
        elif event.kind in (raw.ENDED, raw.DROPPED):
            # Of one dropped, its messages were read to the newest dropped; the socket closed on the ones behind it.
            ended_ns = event.a if event.kind == raw.ENDED else event.b
            recorder.ended(event.link, ended_ns)
            if recorder.links is not None:
                self._merged(recorder, recorder.links.ended(event.link, ended_ns))

    def _loss(self, loss: raw.Loss) -> None:
        recorder = self.recorders[-1]
        recorder.lost.append(loss)
        if loss.to_ns >= self.start_ns and loss.from_ns < self.end_ns:
            recorder.lost_frames += loss.frames or 0

    def _end(self, end: raw.ReplayEnd) -> None:
        recorder = self.recorders[-1]
        recorder.last_ns = max(recorder.last_ns, end.last_ns)
        if not end.whole:
            recorder.whole = False
            for link in list(recorder.shard_of):
                recorder.ended(link, end.last_ns)

    # --------------------------------------------------------- the account

    def missing(self, records: Iterable[Mapping[str, Any]]) -> list[str]:
        """Why the journal may hold less of the hour than the recorder wrote."""

        found = []
        known = {recorder.started_ns for recorder in self.recorders}
        for record in records:
            if int(record["started_at_ns"]) not in known:
                found.append("a recorder of the hour kept no journal")
        for recorder in self.recorders:
            if recorder.last_ns < self.start_ns:
                continue  # it ended before the hour: nothing of it reaches in
            for loss in recorder.lost:
                if loss.frames != 0 and loss.from_ns < self.end_ns:
                    found.append(loss.why)
            if not recorder.whole:
                found.append("a reader was killed, and what it had read last is not in its journal")
        return sorted(set(found))

    def coverage(self, records: Iterable[Mapping[str, Any]], accounts: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
        by_start = {int(record["started_at_ns"]): record for record in records}
        left = {int(account["started_at_ns"]): account for account in accounts}
        found = [dict(record) for started, record in by_start.items() if started not in {r.started_ns for r in self.recorders}]
        for recorder in self.recorders:
            record = by_start.get(recorder.started_ns)
            killed = record is None
            if record is None:
                window_to = min(max(recorder.last_ns, self.start_ns), self.end_ns)
                window_from = max(recorder.started_ns, self.start_ns)
                if window_to <= window_from:
                    continue  # its journal does not reach the hour
                record = self._unsaid(recorder, left.get(recorder.started_ns), window_from, window_to)
            found.append(self._rewritten(recorder, record, killed))
        return found

    def _unsaid(
        self, recorder: _Recorder, account: Mapping[str, Any] | None, window_from: int, window_to: int
    ) -> dict[str, Any]:
        """The record a killed recorder never wrote: its last account of itself
        carried to its journal's end; without one, the symbols it has rows of."""

        if recorder.fold.hour_end_ns <= self.start_ns:
            recorder.fold.roll(self.start_ns)
        record = recorder.fold.close(window_to)
        if account is None:
            symbols = {receipt["symbol"] for receipt in self.receipts}
            for tier in record["tiers"]:
                tier["members"] = {symbol: [[window_from, window_to]] for symbol in sorted(symbols)}
        else:
            told_to = int(account["window"]["to_ns"])

            def carried(spans: Iterable[Sequence[int]]) -> list[list[int]]:
                """The spans within this window, one still open as the account was given open to its end."""

                kept = []
                for start, end in spans:
                    end = window_to if end >= told_to else min(end, window_to)
                    if end > max(start, window_from):
                        kept.append([max(start, window_from), end])
                return kept

            record["tiers"] = [
                {**tier, "members": {name: spans for name, given in tier["members"].items() if (spans := carried(given))}}
                for tier in account["tiers"]
            ]
            record["shards"] = account["shards"]
            record["shed"] = [
                {**shed, "from_ns": span[0], "to_ns": span[1]}
                for shed in account["shed"]
                for span in carried([[shed["from_ns"], shed["to_ns"]]])
            ]
        record["window"] = {"from_ns": window_from, "to_ns": window_to}
        return record

    def _rewritten(self, recorder: _Recorder, record: Mapping[str, Any], killed: bool) -> dict[str, Any]:
        window_from, window_to = int(record["window"]["from_ns"]), int(record["window"]["to_ns"])
        fold = recorder.fold
        if fold.hour_end_ns <= self.start_ns:
            fold.roll(self.start_ns)
        payload = dict(record)
        payload["recorded_at_ns"] = time.time_ns()
        payload["overruns"] = []
        payload["book_gaps"] = [gap for gap in fold.close(window_to)["book_gaps"] if gap["from_ns"] < window_to]
        shards = {shard["index"]: shard for shard in record.get("shards") or []}
        disconnects = [dict(span) for span in record.get("disconnects") or []]
        down = [*recorder.down, *((shard, since, window_to) for shard, since in recorder.down_from.items())]
        if killed:
            # No record says so: a shard had no connection before its first.
            down.extend((shard, window_from, recorder.first_open.get(shard, window_to)) for shard in shards)
        for shard, since, until in down:
            since, until = max(since, window_from), min(until, window_to)
            if until > since and shard in shards:
                named = {name: shards[shard][name] for name in ("tier", "leg", "topics") if name in shards[shard]}
                named["shard"] = shard
                disconnects.append({**named, "from_ns": since, "to_ns": until})
        payload["disconnects"] = sorted(disconnects, key=lambda span: (span["from_ns"], span["shard"]))
        payload["disk_blocked"] = [
            [max(loss.from_ns, window_from), min(max(loss.to_ns, loss.from_ns + 1), window_to)]
            for loss in recorder.lost
            if loss.to_ns >= window_from and loss.from_ns < window_to and loss.frames != 0
        ]
        payload["counts"] = {
            "received_frames": recorder.frames + recorder.lost_frames,
            "written_rows": recorder.rows,
            "dropped_frames": recorder.lost_frames + recorder.refused_rows,
            "disk_dropped_frames": 0,
        }
        payload["rebuilt"] = {
            "at_ns": payload["recorded_at_ns"],
            "frames": recorder.frames,
            "malformed_frames": recorder.malformed_frames,
            "refused_rows": recorder.refused_rows,
            "missing": [loss.why for loss in recorder.lost],
            "before": None
            if killed
            else {
                name: record.get(name) for name in ("counts", "overruns", "disk_blocked", "book_gaps", "recorded_at_ns", "rebuilt")
            },
        }
        return payload


def _configured(about: Mapping[str, Any], hour: str) -> CaptureConfig:
    table = about.get("config")
    if not isinstance(table, Mapping):
        raise RebuildError(f"{hour}: the journal does not say what its recorder was configured with")
    return parse_config(table, base_dir=Path.cwd())


def _warm_from(source: Source, start_ns: int, started_ns: int, config: CaptureConfig) -> int:
    """Where to begin so every book is as the recorder had it at `start_ns`: an
    hour back when every topic is taken again each hour, else as far back as
    the journal goes; and there, when the hour's first recorder began in it."""

    if started_ns >= start_ns:
        return start_ns
    warm = start_ns - HOUR_NS
    if not config.reanchor_each_hour:
        while source.raw_members(raw.hour_name(warm - HOUR_NS)):
            warm -= HOUR_NS
    return warm


def rebuild_hour(
    source: Source,
    hour: str,
    stage: Path,
    *,
    accounts: Iterable[Mapping[str, Any]] = (),
    config: CaptureConfig | None = None,
) -> Rebuilt:
    """Rebuild `hour` under `stage` from `source`'s journal: its segments,
    receipted, and its coverage records. `accounts` are killed recorders' own
    (`storage.mark_repair`); `config` overrides what the journal says the
    recorder ran with. Nothing of the source changes."""

    start_ns, end_ns = raw.hour_span(hour)
    if time.time_ns() < end_ns:
        raise RebuildError(f"{hour} is not over")
    files = [file for file in raw.journal_files(source, [hour, raw.hour_name(end_ns)]) if file.within(start_ns, end_ns)]
    if not any(file.name.stream == raw.FRAMES_STREAM for file in files):
        raise RebuildError(f"{hour}: the source holds no raw journal of it")
    if stage.exists():
        shutil.rmtree(stage)
    stage.mkdir(parents=True)
    rebuild = _Rebuild(hour, stage, config)
    first = config or _configured(raw.first_about(files), hour)
    rebuild.run(source, _warm_from(source, start_ns, files[0].name.started_ns, first))
    records = list(iter_coverage(source, [hour]))
    rebuilt = Rebuilt(
        hour=hour,
        stage=stage,
        receipts=rebuild.receipts,
        frames=sum(recorder.frames for recorder in rebuild.recorders),
        malformed_frames=sum(recorder.malformed_frames for recorder in rebuild.recorders),
        lost_frames=sum(recorder.lost_frames for recorder in rebuild.recorders),
        missing=rebuild.missing(records),
        loose=rebuild.loose.rows,
        coverage=rebuild.coverage(records, accounts),
    )
    day, _, name = hour.partition("T")
    (stage / day / name / META_DIRECTORY).mkdir(parents=True, exist_ok=True)
    collected = _Receipts()
    writer = CoverageRecords(stage, collected)
    for payload in rebuilt.coverage:
        writer.write(payload)
    rebuilt.receipts = rebuilt.receipts + collected.rows
    return rebuilt


class _Receipts(Manifest):
    """A manifest's rows kept in hand: a stage has none of its own."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def extend(self, rows: Iterable[Mapping[str, Any]]) -> None:
        self.rows.extend(dict(row) for row in rows)


def held_records(source: Source, hour: str) -> dict[str, int]:
    """The rows the source's tape holds of an hour, by symbol, as its receipts state them."""

    found: dict[str, int] = {}
    for path, receipt in source.hour_manifest(hour).items():
        symbol = path.split("/", 1)[0]
        if symbol != META:
            found[symbol] = found.get(symbol, 0) + int(receipt.get("records") or 0)
    return found


def held_loose(source: Source, hour: str) -> dict[str, int]:
    """`Loose` over the tape the source holds of an hour: a read of its books."""

    loose = Loose()
    for row in iter_rows(source, [hour], kinds=(KIND_BOOK_SNAPSHOT, KIND_BOOK_DELTA), typed=False):
        loose.take(row)
    return loose.rows


def usable(records: Mapping[str, int], loose: Mapping[str, int]) -> dict[str, int]:
    return {symbol: count - loose.get(symbol, 0) for symbol, count in records.items()}


def worse(rebuilt: Rebuilt, held: Mapping[str, int]) -> str | None:
    """Why the hour should stay as it is: a journal missing part of it gives
    back no more than it lacks, counted in rows a reader can use (`usable`, as
    `held` is). A rebuild that gains nothing is no reason to touch the tape: the
    part it lacks may be what its first books stood on. None when the rebuilt
    hour is the better one."""

    if not rebuilt.missing:
        return None
    records = usable(rebuilt.records(), rebuilt.loose)
    gained = sum(max(0, count - held.get(symbol, 0)) for symbol, count in records.items())
    lacking = sum(max(0, count - records.get(symbol, 0)) for symbol, count in held.items())
    if gained > lacking:
        return None
    return (
        f"the journal is missing part of it ({'; '.join(rebuilt.missing)}): "
        f"{lacking} usable rows fewer, {gained} more than the tape has"
    )


# --------------------------------------------------------------- the change


def _swap(new: Path, old: Path) -> None:
    """`new` and `old` change names, in one step where the kernel can (Linux's
    `renameat2`); elsewhere in three, which `finish_installs` completes."""

    try:
        renameat2 = ctypes.CDLL(None, use_errno=True).renameat2
    except (OSError, AttributeError):
        renameat2 = None
    if renameat2 is not None:
        at_cwd, exchange = -100, 2
        if renameat2(at_cwd, os.fsencode(new), at_cwd, os.fsencode(old), exchange) == 0:
            return
        code = ctypes.get_errno()
        if code not in (errno.EINVAL, errno.ENOSYS, errno.ENOTSUP):
            raise OSError(code, os.strerror(code), str(old))
    aside = new.with_name(f"{new.name}.aside")
    os.rename(old, aside)
    os.rename(new, old)
    os.rename(aside, new)


def _adopt_tree(directory: Path) -> None:
    for parent, _, names in os.walk(directory):
        adopt_owner(Path(parent))
        for name in names:
            adopt_owner(Path(parent) / name)


def install(root: Path, manifest: Manifest, hour: str, stage: Path, receipts: Iterable[Mapping[str, Any]]) -> None:
    """Put a stage's hour in the place of the root's, whole, and receipt it.

    The caller holds the root, and nothing of the hour is open or waiting to be
    compressed. The hour's venue tables come along. From the change of
    places until the receipts are down the hour's mark carries them, for
    `finish_installs`."""

    day, _, name = hour.partition("T")
    new, old = stage / day / name, root / day / name
    (old / META_DIRECTORY).mkdir(parents=True, exist_ok=True)
    held = read_receipts(manifest.path)
    rows: list[dict[str, Any]] = [dict(row) for row in receipts]
    replaced = {row["path"] for row in rows}
    for path in sorted(old.rglob("*")):
        if not path.is_file() or path.name == REPAIR_MARK:
            continue
        relative = path.relative_to(old)
        if relative.parts[0] == META_DIRECTORY and not path.name.startswith("coverage-"):
            os.link(path, new / relative)
        elif str(path.relative_to(root)) not in replaced:
            receipt = held.get(str(path.relative_to(root))) or {}
            gone = {"kind": "segment_deleted", "recorded_at_ns": time.time_ns(), "path": str(path.relative_to(root))}
            rows.insert(0, {**gone, "compressed_bytes": receipt.get("compressed_bytes"), "reason": "rebuilt"})
    atomic_json(new / META_DIRECTORY / REPAIR_MARK, {"installed": rows})
    _adopt_tree(new)
    for directory in {path.parent for path in new.rglob("*")} | {new}:
        sync_directory(directory)
    _swap(new, old)
    sync_directory(old.parent)
    _finish_install(root, manifest, old, rows)
    shutil.rmtree(stage, ignore_errors=True)


def _finish_install(root: Path, manifest: Manifest, directory: Path, rows: Iterable[Mapping[str, Any]]) -> None:
    manifest.extend(rows)
    (directory / META_DIRECTORY / REPAIR_MARK).unlink()
    sync_directory(directory / META_DIRECTORY)


def finish_installs(root: Path, manifest: Manifest) -> None:
    """Complete what a crash cut short, for whoever holds the root: an hour that
    changed places gets its receipts, and every stage is thrown away."""

    for stage in sorted((root / REBUILD_DIRECTORY).glob("*")) if (root / REBUILD_DIRECTORY).is_dir() else []:
        for aside in stage.glob("*/*.aside"):
            # Only a kernel without the one-step change leaves one, with the hour's own name free or taken.
            home = root / aside.parent.name / aside.name.removesuffix(".aside")
            if not home.exists():
                os.rename(aside, home)
        shutil.rmtree(stage, ignore_errors=True)
    for day, hour in repair_marks(root):
        directory = root / day / hour
        mark = read_repair_mark(directory / META_DIRECTORY / REPAIR_MARK) or {}
        if "installed" in mark:
            _finish_install(root, manifest, directory, mark["installed"])


def unmark(root: Path, day: str, hour: str) -> None:
    """The hour stays as it is, and may pack."""

    mark = root / day / hour / META_DIRECTORY / REPAIR_MARK
    mark.unlink(missing_ok=True)
    for directory in (mark.parent, mark.parent.parent, mark.parent.parent.parent):
        with contextlib.suppress(OSError):  # held files, as an hour with a tape does
            directory.rmdir()


def stage_of(root: Path, hour: str) -> Path:
    return root / REBUILD_DIRECTORY / hour


def build(root: Path, hour: str, *, force: bool = False, config: CaptureConfig | None = None) -> dict[str, Any]:
    """Rebuild an hour of a recorder root in its stage, and judge it against
    the tape: the result `install_built` installs or refuses, also left in the
    stage as `RESULT_NAME` for a caller in another process."""

    source = HostRoot(root)
    day, _, name = hour.partition("T")
    mark = read_repair_mark(root / day / name / META_DIRECTORY / REPAIR_MARK) or {}
    stage = stage_of(root, hour)
    if not force and hour in shipped_hours(root):
        # Another tape here than the one shipped would be known to nobody, and go with the window.
        stage.mkdir(parents=True, exist_ok=True)
        shipped: dict[str, Any] = {"hour": hour, "refused": "it has shipped; `renormalize --out` rebuilds it under another root"}
        atomic_json(stage / RESULT_NAME, shipped)
        return shipped
    rebuilt = rebuild_hour(source, hour, stage, accounts=mark.get("recorders") or (), config=config)
    refused = None
    if not force and rebuilt.missing:
        refused = worse(rebuilt, usable(held_records(source, hour), held_loose(source, hour)))
    result = {
        "hour": hour,
        "refused": refused,
        "frames": rebuilt.frames,
        "rows": rebuilt.rows,
        "malformed_frames": rebuilt.malformed_frames,
        "lost_frames": rebuilt.lost_frames,
        "missing": rebuilt.missing,
        "receipts": rebuilt.receipts,
    }
    atomic_json(rebuilt.stage / RESULT_NAME, result)
    return result


def install_built(root: Path, manifest: Manifest, result: Mapping[str, Any]) -> bool:
    """Install what `build` made; False, the stage gone, when it refused."""

    stage = stage_of(root, result["hour"])
    if result["refused"]:
        shutil.rmtree(stage, ignore_errors=True)
        return False
    install(root, manifest, result["hour"], stage, result["receipts"])
    return True


# ------------------------------------------------------------ shipped hours


def shipped_hours(root: Path, ledger: Path | None = None) -> set[str]:
    """The hours `market_tape pack` has shipped from this root: as it noted
    under the root, as the root's receipts say of the ones it has deleted, and
    as its own ledger says when given."""

    found: set[str] = set()
    for path in (root / SHIPPED_NAME, ledger):
        if path is None or (path is not ledger and not path.exists()):
            continue
        for line in path.read_text(encoding="utf-8").splitlines():
            row = json.loads(line) if line.strip() else {}
            name = str(row.get("name") or "")
            if name.endswith("Z") and (path is not ledger or row.get("tape") in (None, root.name)):
                found.add(name[:-1])
    manifest = root / "manifest.jsonl"
    if manifest.exists():
        with manifest.open("rb") as handle:
            for raw_line in handle:
                if b'"shipped"' not in raw_line:
                    continue
                with contextlib.suppress(ValueError):
                    row = json.loads(raw_line)
                    if row.get("kind") == "segment_deleted" and row.get("reason") == "shipped":
                        day, hour = str(row["path"]).split("/")[:2]
                        found.add(f"{day}T{hour}")
    return found


# --------------------------------------------------------------- idle roots


def repair_root(root: Path, manifest: Manifest, *, now: float) -> dict[str, int]:
    """Rebuild every finished hour marked for repair, for a caller that holds an
    idle root (`market_tape pack`): an hour that cannot be, or whose journal has
    no more to give, stays as it is. Its mark goes either way."""

    from market_tape.recorder.journal import adopt_killed

    finish_installs(root, manifest)
    adopt_killed(root)
    counts = {"repaired": 0, "kept": 0}
    for day, name in repair_marks(root):
        hour = f"{day}T{name}"
        if now < raw.hour_span(hour)[1] / 1e9:
            continue
        try:
            done = install_built(root, manifest, build(root, hour))
        except Exception as exc:  # one hour that cannot be rebuilt holds back no other, nor the tape
            logger.error("%s stays as it is: %s: %s", hour, type(exc).__name__, exc)
            shutil.rmtree(stage_of(root, hour), ignore_errors=True)
            done = False
        if not done:
            unmark(root, day, name)
        counts["repaired" if done else "kept"] += 1
    return counts


# --------------------------------------------------------------- the verb


def _rebuild_into(source: Source, hour: str, out: Path, manifest: Manifest, *, config: CaptureConfig | None) -> dict[str, Any]:
    """The hour rebuilt under another root, with the source's venue tables."""

    stage = stage_of(out, hour)
    rebuilt = rebuild_hour(source, hour, stage, config=config)
    day, _, name = hour.partition("T")
    receipts = source.hour_manifest(hour)
    for member in source.hour_members(hour):
        if member.symbol != META or member.path.rsplit("/", 1)[-1].startswith("coverage-"):
            continue
        with contextlib.closing(member.binary()) as stored, (stage / day / name / member.path).open("xb") as copy:
            shutil.copyfileobj(stored, copy)
            copy.flush()
            os.fsync(copy.fileno())
        receipt = {key: value for key, value in (receipts.get(member.path) or {}).items() if value is not None}
        path = f"{day}/{name}/{member.path}"
        rebuilt.receipts.append({"kind": "snapshot_compressed", "day": day, "hour": name, **receipt, "path": path})
    result = {
        "hour": hour,
        "refused": None,
        "frames": rebuilt.frames,
        "rows": rebuilt.rows,
        "malformed_frames": rebuilt.malformed_frames,
        "lost_frames": rebuilt.lost_frames,
        "missing": rebuilt.missing,
    }
    install(out, manifest, hour, stage, rebuilt.receipts)
    return result


def main(argv: Sequence[str] | None = None) -> int:
    import argparse

    from market_tape.config import load_config
    from market_tape.recorder.journal import adopt_killed

    parser = argparse.ArgumentParser(
        prog="market_tape renormalize", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("source")
    parser.add_argument("--cache", type=Path, default=None, help="local cache for archives read from rclone")
    parser.add_argument("--venue", default=None, help="the source's venue, when neither status.json nor the source name says")
    parser.add_argument("--hours", required=True, help="FROM[..TO], hours as YYYY-MM-DDTHH, TO exclusive")
    parser.add_argument("--out", type=Path, default=None, help="write the hours to this root, and leave the source as it is")
    parser.add_argument("--config", type=Path, default=None, help="the recorder's config, instead of the one its journal states")
    parser.add_argument("--ledger", type=Path, default=None, help="also refuse the hours this `pack` ledger says are shipped")
    parser.add_argument("--force", action="store_true", help="replace an hour whose journal is missing part of it all the same")
    parser.add_argument("--json", action="store_true", help="one JSON line an hour")
    # How a recorder has an hour built beside itself: `RESULT_NAME` in the stage, nothing installed.
    parser.add_argument("--build-only", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    start, separator, end = args.hours.partition("..")
    root = Path(args.source)
    failures = (RuntimeError, OSError, subprocess.SubprocessError, raw.JournalError)
    held: int | None = None
    try:
        hours = hour_range(start, end if separator else start)
        config = load_config(args.config) if args.config is not None else None
        if args.build_only:
            os.nice(19)
            for hour in hours:
                build(root, hour, force=args.force, config=config)
            return 0
        source = open_source(args.source, cache_dir=args.cache, venue=args.venue)
        target = args.out if args.out is not None else root
        if args.out is None and not isinstance(source, HostRoot):
            raise SourceError(f"{args.source} is not a recorder root; name another one to write to with --out")
        if args.out is not None and args.out.resolve() == root.resolve():
            raise SourceError("--out names the source itself")
        target.mkdir(parents=True, exist_ok=True)
        held = lock_root(target)
        if held is None:
            raise SourceError(f"a recorder holds {target}: it rebuilds its own hours; stop it, or write to another root with --out")
        manifest = Manifest(target)
        finish_installs(target, manifest)
        if args.out is None:
            # What a stopped recorder left raw, first: the hour is judged by its receipts.
            compressor = Compressor(target, manifest)
            compressor.start()
            compressor.close()
            adopt_killed(target)
        shipped = shipped_hours(root, args.ledger) if args.out is None else set()
    except (ConfigError, ValueError, *failures) as exc:
        parser.exit(2, f"market_tape renormalize: {exc}\n")
    left = 0
    try:
        for hour in hours:
            try:
                if hour in shipped:
                    raise RebuildError(f"{hour} is shipped: the box holds it as it was; write it to another root with --out")
                if args.out is not None:
                    result = _rebuild_into(source, hour, target, manifest, config=config)
                else:
                    result = build(target, hour, force=args.force, config=config)
                    install_built(target, manifest, result)
                    if result["refused"]:
                        raise RebuildError(f"{hour} stays as it is: {result['refused']}")
            except (ConfigError, *failures) as exc:
                left += 1
                shutil.rmtree(stage_of(target, hour), ignore_errors=True)
                print(json.dumps({"hour": hour, "refused": str(exc)}) if args.json else f"{exc}")
                continue
            told = {name: value for name, value in result.items() if name not in ("receipts", "refused")}
            if args.json:
                print(json.dumps(told, sort_keys=True))
            else:
                missing = f"; the journal is missing part of it: {'; '.join(told['missing'])}" if told["missing"] else ""
                print(
                    f"{hour} rebuilt under {target}: {told['rows']} rows from {told['frames']} frames, "
                    f"{told['malformed_frames']} the normalizer could not take{missing}"
                )
    finally:
        manifest.close()
        unlock_root(held)
    return 1 if left else 0


if __name__ == "__main__":
    raise SystemExit(main())
