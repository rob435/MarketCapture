"""The recorder itself: one venue's tiers resolved, subscribed, and written as the tape.

`Recorder` owns the parts (`market_tape/recorder/`) and the threads that run
them: it resolves each tier's universe (`resolve_tiers`) and plans the union
of the tiers' feeds as venue topics, each claimed once (`plan_topics`); it
keeps every tier's shards carrying exactly its plan (`_reconcile_tier`); the
writer turns every queued frame into rows on `storage.SegmentWriter`; the
resyncer re-subscribes gapped book topics; the maintainer writes
`status.json`, re-resolves the universes, steps the budget, re-anchors
each hour and tells systemd's watchdog the recorder lives
(`market_tape/recorder/notify.py`); the meta writer takes the venue tables and the hourly coverage
records; the pruner runs retention.

A run holds `<root>/.recorder.lock` from before the compressor starts until
after the last status write, so a second recorder on one root refuses to
start rather than race this one's raw files; `market_tape pack` takes the
same lock and finishes the raw segments only on a root no recorder holds.

Retention and the `_meta` writes have their own threads because
`status.json` is this unit's heartbeat: the maintainer writes it every
`status_interval_seconds`, a pass over a tape holding days of hours across
hundreds of symbols takes longer than the watchdog's freshness limit, and a
table snapshot or coverage record is a REST read or a zstd run and several
fsyncs, each of which waits behind every dirty page the writer has on the
filesystem.

With `[raw]` on, the raw journal has everything the venue sent before any of
this does: the reader writes its frames, and here the lanes' rows go in as they
are queued (`market_tape/recorder/journal.py`). An hour that loses frames on the
way to the tape is marked as it does, and rebuilt from the journal once it is
over (`market_tape/recorder/repair.py`).

With `connection.redundancy = 2` every topic is planned twice, once a leg, on
shards of their own, and the writer merges what the two bring
(`market_tape/recorder/links.py`). The recorder never takes both links of a topic down
itself: the first leg is re-anchored in the first half of an hour and the second
in the second, each only while the other is up (`_reanchor`); two connections of
one age, which a venue that ends them at 24 hours would end together, are set
apart by re-opening one (`_part_ages`); and a link in its backoff is hurried when
the other drops.
"""

from __future__ import annotations

import contextlib
import ctypes
import faulthandler
import functools
import json
import logging
import os
import queue
import shutil
import signal
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from market_tape import reader
from market_tape.raw import hour_span
from market_tape.config import (
    DEFAULT_STICKY_HOURS,
    RANKED_KINDS,
    CaptureConfig,
    ConfigError,
    Feed,
    Tier,
    Universe,
    load_symbol_file,
    validate_symbols,
)
from market_tape.coverage import CoverageFold
from market_tape.jsonfast import FAST as FAST_JSON
from market_tape.recorder.books import BookTopics
from market_tape.recorder.budget import BudgetController
from market_tape.recorder.clocks import CLOCK_FEEDS, ClockWindow, Quantiles
from market_tape.merge import Side
from market_tape.recorder import links as link_events
from market_tape.recorder.intake import ReaderProcess, RemoteLink
from market_tape.recorder.journal import RecorderJournal, adopt_killed
from market_tape.recorder.links import Links, twin_adapter
from market_tape.recorder.live import LiveState, Sample, SymbolLive
from market_tape.recorder.meter import ByteMeter
from market_tape.recorder.notify import notify
from market_tape.recorder.queue import CHAIN_RESET, LANES, LINK_EVENT, FrameQueue, Overrun, Place, QueueItem
from market_tape.recorder.repair import Repairs
from market_tape.recorder.shard import LIVE_MESSAGE_SPACING_SECONDS, Pacer, Shard, shard_topics
from market_tape.registry import venue_spec
from market_tape.renormalize import finish_installs
from market_tape.schema import (
    KIND_BOOK_DELTA,
    KIND_BOOK_SNAPSHOT,
    KIND_TICKER,
    SCHEMA_VERSION,
    feed_of_row,
)
from market_tape.storage import (
    Compressor,
    CoverageRecords,
    Manifest,
    Retention,
    SegmentWriter,
    Snapshots,
    atomic_json,
    lock_root,
    unlock_root,
    utc_day_hour,
)
from market_tape.venues import VenueAdapter, adapter_for, validate_config


#: The writer's sleep when it finds the queue empty. It polls rather than
#: waits on the queue, and long enough to find a batch of hundreds: the same
#: frames cost the writer five times the CPU taken twenty at a time as
#: taken a thousand at a time, and frames carry the reader's stamps, so this
#: delays the disk and never the tape's clocks.
WRITE_IDLE_SECONDS = 0.05
#: A frame the writer cannot record is counted every time and logged at most this often.
MALFORMED_LOG_SECONDS = 60.0
#: How far behind the newest frame of an overrun its oldest can be: what the
#: reader holds a link's frames for, and a pass.
OVERRUN_SPAN_NS = int((reader.QUEUE_PUT_TIMEOUT_SECONDS + 1.0) * 1e9)
_UNPACK_EVENT = reader.EVENT.unpack_from
_EVENT_BYTES = reader.EVENT.size
_NO_ROW: Mapping[str, Any] = {}
#: How soon the main thread acts on a stop signal its handler marked.
SIGNAL_POLL_SECONDS = 0.2
#: Book topics re-anchored per maintenance tick, across every shard. The
#: hourly pass is spread rather than sent at once: a few hundred symbols
#: re-subscribing in one breath is a burst of snapshots and a burst of
#: missing deltas. At 80 a tick and a 30-second tick, 1,000 topics take about
#: seven minutes of the hour.
REANCHOR_TOPICS_PER_TICK = 80
#: With two links a topic: when in the hour the second leg's turn to re-anchor
#: comes, and when a shard whose topics' other link has been down all hour
#: re-anchors alone, for a round trip's changes, as a single link does.
SECOND_LEG_TURN_NS = 30 * 60 * 1_000_000_000
REANCHOR_ALONE_NS = 50 * 60 * 1_000_000_000
#: Two links of a topic opened closer together than this are set apart, once both have lived it.
LINK_AGES_APART_SECONDS = 300.0
#: Seconds between routine retention passes, on the pruner thread. This is the
#: housekeeping cadence only: `min_free_disk_gb` is free space on the whole
#: filesystem, which anything sharing it can cross, and every second the
#: recorder is under that floor is thrown-away tape. So a maintenance tick that
#: finds the disk unwritable sets `prune_now` and the pruner runs at once
#: instead of sleeping out the rest of this interval.
RETENTION_INTERVAL_SECONDS = 300.0


def _quoted(symbol: str, quote: str) -> bool:
    """Whether a tape symbol is a perpetual's in `quote`, by its shape alone:
    `BTCUSDT`, or `BTC-USDT-SWAP`, whose quote is its second part."""

    parts = symbol.split("-")
    return parts[1] == quote if len(parts) == 3 else symbol.isalnum() and symbol.endswith(quote)


def _malloc_trim() -> Callable[[int], int] | None:
    """glibc's `malloc_trim`; None under a C library without one."""

    try:
        trim = ctypes.CDLL(None).malloc_trim
    except (OSError, AttributeError):
        return None
    trim.argtypes = [ctypes.c_size_t]
    trim.restype = ctypes.c_int
    return trim


#: glibc returns a thread's arena to the kernel only from its top, so what a
#: backlog left free in the middle (the intake's megabyte reads, every frame
#: over pymalloc's 512 B) stays resident until trimmed. pymalloc's own
#: arenas are not glibc's, and a trim leaves them.
MALLOC_TRIM = _malloc_trim()


class Recorder:
    def __init__(self, config: CaptureConfig, *, root: Path | None = None, adapter: VenueAdapter | None = None) -> None:
        self.config = config
        self.adapter = adapter or adapter_for(
            config.venue.name, market=config.venue.market, ws_url=config.venue.ws_url, rest_url=config.venue.rest_url
        )
        validate_config(self.adapter, config)
        #: An adapter a leg: the first also runs the lanes and reads the tables.
        per_minute = getattr(self.adapter, "messages_per_minute", None)
        self.pacer = Pacer(per_minute) if per_minute else None
        #: Topics one maintenance tick re-subscribes: with a paced venue, two messages
        #: each that fill at most half the tick, which also writes the heartbeat.
        self.topics_per_tick = REANCHOR_TOPICS_PER_TICK
        if self.pacer is not None:
            fits = config.storage.status_interval_seconds / self.pacer.interval / 4
            self.topics_per_tick = max(1, min(REANCHOR_TOPICS_PER_TICK, int(fits)))
        self.adapters = (self.adapter, *(twin_adapter(self.adapter) for _ in range(config.redundancy - 1)))
        for one in self.adapters:
            configure = getattr(one, "configure", None)
            if callable(configure):
                configure(config)
        #: Both links of every topic as one tape, the writer thread's; None with one link.
        self.links = Links(self.adapters, hourly=config.reanchor_each_hour) if config.redundancy > 1 else None
        resolved_root = root or config.storage.root
        if resolved_root is None:
            raise ConfigError("the recorder needs a storage root: storage.root in the config or --root")
        self.root = resolved_root.resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        storage = config.storage
        self.manifest = Manifest(self.root)
        self.writer = SegmentWriter(
            self.root,
            max_bytes=int(storage.segment_max_mb * 1024**2),
            fsync_every=storage.fsync_every_records,
            buffer_bytes=int(storage.segment_buffer_kb * 1024),
        )
        self.compressor = Compressor(
            self.root, self.manifest, backlog_max_bytes=int(storage.compress_backlog_max_mb * 1024**2)
        )
        self.retention = Retention(
            self.root,
            self.manifest,
            retention_days=storage.retention_days,
            max_bytes=int(storage.max_disk_gb * 1024**3),
            min_free_bytes=int(storage.min_free_disk_gb * 1024**3),
            journal_keep_hours=config.raw.keep_hours,
            journal_max_bytes=int(config.raw.max_gb * 1024**3),
        )
        self.snapshots = Snapshots(
            self.root,
            self.manifest,
            venue=self.adapter.name,
            market=self.adapter.market,
            source=self.adapter.rest_url,
            cadence=config.snapshot_cadence,
        )
        self.coverage_records = CoverageRecords(self.root, self.manifest)
        self.frames: FrameQueue = FrameQueue(storage.queue_frames, int(storage.queue_max_mb * 1024**2))
        self.reader = ReaderProcess(self.frames)
        self.stop = threading.Event()
        # Set by the SIGTERM/SIGINT handler, which takes no lock (`_install_signals`).
        self.signalled = False
        # Set to run a retention pass before the next routine interval, and on
        # shutdown so the pruner's wait is not what a stop waits out.
        self.prune_now = threading.Event()
        # The `_meta` writes the maintainer hands off, in order; None stops the thread.
        self.meta_jobs: queue.Queue[Callable[[], None] | None] = queue.Queue()
        # A table take is queued or under way: a tick that finds the tables
        # still due does not queue another.
        self.taking_tables = False
        # Book topics whose stream lost continuity, waiting to be re-subscribed;
        # the ones whose re-subscribe has not yet brought a snapshot back; and
        # the ones a snapshot has based at all.
        self.resync_now = threading.Event()
        self.resync_lock = threading.Lock()
        self.resync_pending: list[str] = []
        #: The same for a topic of one leg: that link's changes no longer serve the book, and the other's do.
        self.resync_legs: list[tuple[str, int]] = []
        self.resync_outstanding: set[str] = set()
        self.book_based: set[str] = set()
        self.static_symbols: dict[str, tuple[str, ...]] = {}
        for tier in config.tiers:
            if tier.universe.kind == "symbols":
                self.static_symbols[tier.name] = tier.universe.symbols
            elif tier.universe.kind == "file":
                assert tier.universe.path is not None
                symbols = validate_symbols(
                    load_symbol_file(tier.universe.path), venue_spec(config.venue.name).symbol_pattern
                )
                if not symbols:
                    raise ConfigError(f"tier {tier.name!r}: {tier.universe.path} names no symbols")
                self.static_symbols[tier.name] = symbols
        self.tables: dict[str, list[dict[str, Any]]] | None = None
        self.live = LiveState(history_ns=int(config.history_hours * 3600 * 1e9 * 1.25))
        # When this process began recording. The watchdog measures silence and
        # socket loss from here, so a recorder younger than its silence limit
        # does not read as a dead venue.
        self.started_at_ns = time.time_ns()
        self.coverage = CoverageFold(
            venue=self.adapter.name,
            market=self.adapter.market,
            pid=os.getpid(),
            started_at_ns=self.started_at_ns,
            feeds={tier.name: tuple(feed.text for feed in tier.feeds) for tier in config.tiers},
            now_ns=self.started_at_ns,
        )
        #: The recorder's end of the raw journal; None with `raw.enabled = false`.
        self.journal: RecorderJournal | None = None
        if config.raw.enabled:
            self.journal = RecorderJournal(
                self.root, config, pid=os.getpid(), started_at_ns=self.started_at_ns, submit=self.compressor.submit
            )
        self.repairs = Repairs(self.root, self.manifest, settled=self._settled, room=self._room_above_floor)
        #: The end of the last hour whose coverage record was handed off and written, or refused.
        self.recorded_to_ns = 0
        self.meter = ByteMeter(self.started_at_ns)
        self.budget = BudgetController(config.budget, self.meter)
        self.members: dict[str, set[str]] = {tier.name: set() for tier in config.tiers}
        self.qualified_ns: dict[str, dict[str, int]] = {tier.name: {} for tier in config.tiers}
        self.tier_symbols: dict[str, list[str]] = {tier.name: [] for tier in config.tiers}
        self.tier_topics: dict[str, list[str]] = {tier.name: [] for tier in config.tiers}
        self.tier_shards: dict[str, list[Shard]] = {tier.name: [] for tier in config.tiers}
        self.feeds_by_symbol: dict[str, tuple[Feed, ...]] = {}
        self.book_topics = BookTopics(self.adapter)
        self._feed_keys: dict[tuple[Any, ...], str] = {}
        self._tier_keys: dict[str, str] = {}
        self._meter_keys: dict[tuple[str, ...], tuple[str, ...]] = {}
        self.lanes: list[threading.Thread] = []
        self.lane_stop = threading.Event()
        self.shard_lock = threading.Lock()
        self.next_shard_index = 0
        self.received_frames = 0
        self.written_rows = 0
        self.dropped_frames = 0
        self.disk_dropped_frames = 0
        #: Frames the writer took and could not record: they did not parse, or
        #: made a row the writer refused.
        self.malformed_frames = 0
        self.malformed_logged_at = float("-inf")
        self.last_receive_ns = 0
        self.last_written_receive_ns = 0
        #: The writer's passes over the queue, empty or not; and what `_moving` last saw.
        self.writer_passes = 0
        self.seen_moving = ((0, 0), 0)
        self.disk_blocked = False
        self.snapshot_failures = 0
        self.clock = ClockWindow()
        #: Per feed class (`CLOCK_FEEDS`): receipt less the venue's send stamp,
        #: and the venue's send stamp less its engine's.
        self.feed_clocks: dict[str, tuple[Quantiles, Quantiles]] = {}
        self.queue_wait = ClockWindow(prefix="wait")
        self.clock_lock = threading.Lock()
        self.worker = threading.Thread(target=self._write_loop, name="tape-writer", daemon=True)
        self.maintainer = threading.Thread(target=self._maintenance_loop, name="tape-maintenance", daemon=True)
        self.meta = threading.Thread(target=self._meta_loop, name="tape-meta", daemon=True)
        self.pruner = threading.Thread(target=self._retention_loop, name="tape-retention", daemon=True)
        self.resyncer = threading.Thread(target=self._resync_loop, name="tape-resync", daemon=True)

    # ------------------------------------------------------------ lifecycle

    def run(self) -> None:
        root_lock = lock_root(self.root)
        if root_lock is None:
            # `Restart=always`: a second recorder on one root shows as a crash
            # loop, which is what it is.
            raise RuntimeError(f"another recorder holds {self.root}")
        self._take_over(finish_installs, self.root, self.manifest)
        self.compressor.start()
        self._take_over(adopt_killed, self.root)
        self.worker.start()
        self._install_signals()
        if self.links is not None:
            self.reader.on_link = self._on_link
        if self.journal is None:
            self.reader.start()
        else:
            self.journal.start()
            self.reader.start(
                self.journal.request(),
                started_ns=self.started_at_ns,
                on_journal=self.journal.on_reader,
                on_reader_gone=self._on_reader_gone,
            )
        self._refresh(time.time_ns(), restart=False)
        self._reconcile_shards()
        self._start_lanes()
        self.meta.start()
        notify("READY=1")
        self.maintainer.start()
        self.pruner.start()
        self.resyncer.start()
        self.repairs.start()
        try:
            while not self.signalled and not self.stop.wait(SIGNAL_POLL_SECONDS):
                pass
        finally:
            self.stop.set()
            notify("STOPPING=1")
            self.prune_now.set()
            self.resync_now.set()
            self.lane_stop.set()
            for shard in self._all_shards():
                shard.close()
            for shard in self._all_shards():
                shard.join()
            self.reader.close()
            for lane in self.lanes:
                lane.join(10.0)
            if self.journal is not None:
                self.journal.close()
            self.repairs.close()
            self.maintainer.join()
            self.meta_jobs.put(None)
            self.meta.join()
            # A pass mid-walk only unlinks whole compressed files, so shutdown
            # does not wait the length of one out.
            self.pruner.join(10.0)
            self.resyncer.join(10.0)
            self.frames.put(None)
            self.worker.join()
            # The open segments close raw, and the compressor stops after the
            # one in hand: compressing an hour's open segments here held a
            # restart for two minutes of tape. The next start's recovery, or
            # `market_tape pack` on an idle root, compresses them.
            self.writer.close()
            self.compressor.close(drain=False)
            self._close_coverage(time.time_ns())
            if self.journal is not None:
                self.journal.ended()
            self._write_status()
            # A pruner the join above gave up on may still be rewriting the
            # manifest; the next holder of the root appends to it.
            self.manifest.close()
            unlock_root(root_lock)

    @staticmethod
    def _take_over(step: Callable[..., object], *arguments: Any) -> None:
        """What a recorder before this one left to be finished. A disk that
        refuses it leaves it to the next start: this one records either way."""

        try:
            step(*arguments)
        except OSError as exc:
            logging.error("could not finish what the last recorder left: %s", exc)

    def _install_signals(self) -> None:
        # Python runs a handler on the main thread between two bytecodes, so
        # one can land inside that thread's own `stop.set()` or `stop.wait()`,
        # which hold the event's non-reentrant lock: a stop rarely comes alone
        # (`timeout` then its process group, a unit's stop to every process, a
        # second Ctrl-C). The handler only marks the stop; `run` sets the event.
        def stop(_signum: int, _frame: Any) -> None:
            self.signalled = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)

    def _all_shards(self) -> list[Shard]:
        with self.shard_lock:
            return [shard for tier in self.config.tiers for shard in self.tier_shards[tier.name]]

    def _new_shard(self, tier: str, topics: list[str], leg: int = 0) -> Shard:
        with self.shard_lock:
            index = self.next_shard_index
            self.next_shard_index += 1
        shard = Shard(
            index=index,
            tier=tier,
            topics=list(topics),
            adapter=self.adapters[leg],
            reader=self.reader,
            leg=leg,
            on_frame=self._on_frame,
            on_overrun=self._on_overrun,
            on_connect=self._on_shard_connect,
            on_disconnect=self._on_shard_disconnect,
            on_reset=self._on_chain_reset,
            pacer=self.pacer,
            on_dark=self._on_dark,
            on_subscribed=self._on_subscribed,
        )
        if self.links is not None:
            shard.on_take = self._on_take
            shard.avoid = lambda: [twin.address for twin in self._twins(shard) if twin.connected]
        day, hour = utc_day_hour(time.time_ns())
        shard.mark_anchored(f"{day}T{hour}")
        # A shard carries nothing until its socket is open, and the coverage
        # record says so from here rather than from the first failure.
        self._on_shard_disconnect(shard)
        shard.start()
        return shard

    def _reconcile_shards(self) -> None:
        for tier in self.config.tiers:
            self._reconcile_tier(tier.name, self.tier_topics[tier.name])

    def _reconcile_tier(self, tier: str, desired: list[str]) -> None:
        """Make the tier's shards carry exactly `desired`, keeping every topic on
        the connection it already has, filling free room, opening new shards only
        for what does not fit, and closing shards left with nothing. With two
        links a topic, each leg's shards carry all of `desired`."""

        shards = list(self.tier_shards[tier])
        kept = [
            shard
            for leg in range(len(self.adapters))
            for shard in self._reconcile_leg(tier, leg, [shard for shard in shards if shard.leg == leg], desired)
        ]
        with self.shard_lock:
            self.tier_shards[tier] = kept
        for shard in shards:
            if shard not in kept:
                shard.join()

    def _reconcile_leg(self, tier: str, leg: int, shards: list[Shard], desired: list[str]) -> list[Shard]:
        wanted = set(desired)
        room = self.config.topics_per_connection
        group = self.adapter.connection_group
        plans: list[list[str]] = [[topic for topic in shard.topics if topic in wanted] for shard in shards]
        placed = {topic for plan in plans for topic in plan}
        leftover = [topic for topic in desired if topic not in placed]
        for shard, plan in zip(shards, plans):
            anchor = plan[0] if plan else (shard.topics[0] if shard.topics else None)
            if anchor is None:
                continue
            mine = group(anchor)
            take = [topic for topic in leftover if group(topic) == mine][: max(0, room - len(plan))]
            plan.extend(take)
            taken = set(take)
            leftover = [topic for topic in leftover if topic not in taken]
        kept: list[Shard] = []
        for shard, plan in zip(shards, plans):
            if plan:
                shard.update(plan)
                kept.append(shard)
            else:
                # Its topics moved to another connection; the disconnect this
                # shard's thread reports on the way out must not name them.
                shard.topics = []
                shard.close()
        for chunk in shard_topics(leftover, room, group):
            kept.append(self._new_shard(tier, chunk, leg) if leg else self._new_shard(tier, chunk))
        return kept

    def _twins(self, shard: Shard) -> list[Shard]:
        """The other leg's shards that carry any of this one's topics."""

        topics = set(shard.topics)
        return [other for other in self._all_shards() if other.leg != shard.leg and not topics.isdisjoint(other.topics)]

    def _start_lanes(self) -> None:
        self.lane_stop = threading.Event()
        self.lanes = list(self.adapter.start_lanes(self.feeds_by_symbol, self.emit, self.lane_stop))

    def _restart_lanes(self) -> None:
        self.lane_stop.set()
        for lane in self.lanes:
            lane.join(10.0)
        self._start_lanes()

    def _on_frame(self, received_ns: int, count: int = 1) -> None:
        self.received_frames += count
        self.last_receive_ns = received_ns

    def _on_overrun(self, shard: "Shard | None" = None, frames: int = 1) -> None:
        self.dropped_frames += frames
        if shard is not None:
            self.coverage.overrun(shard.index, time.time_ns())
            self._lost(shard.last_message_ns, "the capture queue overran", span_ns=OVERRUN_SPAN_NS)

    def _lost(self, received_ns: int, why: str, *, span_ns: int = 0) -> None:
        """Frames the reader read will not reach the tape: the journal has them, and their hour is to be rebuilt."""

        if self.journal is not None and received_ns > 0:
            self.repairs.mark(received_ns, why, span_ns=span_ns)

    def _on_reader_gone(self, launch: int) -> None:
        assert self.journal is not None
        self._to_meta(functools.partial(self.journal.on_reader_gone, launch))

    def _on_chain_reset(self, place: Place, topics: list[str]) -> None:
        if self.journal is not None:
            self.journal.chain_reset(place, time.time_ns(), topics)

    def _on_link(self, link: RemoteLink, opened: bool, wall_ns: int, mono_ns: int) -> None:
        self._say_link(link_events.OPEN if opened else link_events.END, link, link.shard.leg, wall_ns, mono_ns)
        if not opened:
            self._link_dropped(link.shard)

    def _on_take(self, shard: Shard, link: RemoteLink, topics: list[str], take: bool) -> None:
        event = link_events.TAKE if take else link_events.LEAVE
        self._say_link(event, link, shard.leg, time.time_ns(), time.monotonic_ns(), topics=list(topics))

    def _say_link(self, event: str, link: RemoteLink, leg: int, wall_ns: int, mono_ns: int, **more: Any) -> None:
        """Tell the merge what became of a connection, in its place among the frames, and the journal where that is."""

        said = {"event": event, "link": link.ident, "leg": leg, "mono_ns": mono_ns, **more}
        place = self.frames.push((LINK_EVENT, said, wall_ns, LANES, 0))
        if self.journal is not None:
            self.journal.link_event(place, wall_ns, said)

    def _link_dropped(self, shard: Shard) -> None:
        """A topic's other link is all there is now: one waiting to reconnect goes
        at once, and a book that was to be based by this one is by the other."""

        for twin in self._twins(shard):
            if not twin.connected:
                twin.hurry()
        with self.resync_lock:
            owed = [topic for topic in shard.topics if topic in self.resync_outstanding and topic not in self.resync_pending]
            self.resync_pending.extend(owed)
        if owed:
            self.resync_now.set()

    def _on_shard_connect(self, shard: Shard) -> None:
        """The socket is open, and carries nothing yet: a topic that joined the shard meanwhile is dark too."""

        self.coverage.disconnected(shard.index, shard.tier, list(shard.topics), time.time_ns(), leg=shard.leg)

    def _on_subscribed(self, shard: Shard, topics: list[str]) -> None:
        self.coverage.subscribed(shard.index, topics, time.time_ns())

    def _on_dark(self, shard: Shard, topics: list[str], since_ns: int) -> None:
        self.coverage.dark(shard.index, shard.tier, topics, since_ns, leg=shard.leg)

    def _on_shard_disconnect(self, shard: Shard) -> None:
        self.coverage.disconnected(shard.index, shard.tier, list(shard.topics), time.time_ns(), leg=shard.leg)

    def emit(self, row: Mapping[str, Any]) -> bool:
        """Hand an already normalized row to the writer: what a side lane built.
        Returns whether it was queued; a full queue drops it as an overrun,
        and a lane that must have the row (a book snapshot) asks again."""

        received = int(row.get("local_receive_ts_ns") or time.time_ns())
        self._on_frame(received)
        rows = [dict(row)]
        taken = True
        try:
            place = self.frames.put_batch([("rows", rows, received, LANES, 0)], timeout=0.0)
        except Overrun as exc:
            place, taken = exc.place, False
            self._on_overrun()
        if self.journal is not None:
            self.journal.lane_rows(place, received, rows, taken=taken)
        return taken

    # ------------------------------------------------------------- universe

    def resolve_tiers(
        self, now_ns: int, tables: Mapping[str, list[dict[str, Any]]] | None = None
    ) -> dict[str, list[str]]:
        """Each tier's symbols, in config order. With `tables` given they seed the
        live state first; otherwise the last snapshot and the ticker stream decide."""

        if tables is not None:
            self.tables = dict(tables)
            self._seed_live(tables)
        instruments = list((self.tables or {}).get("instruments") or [])
        live, baseline = self.live.view()
        listed_cache: dict[str | None, list[str]] = {}

        def listed(quote: str | None) -> list[str]:
            if quote not in listed_cache:
                listed_cache[quote] = self.adapter.listed_symbols(instruments, quote=quote) if instruments else []
            return listed_cache[quote]

        def allowed(quote: str | None) -> set[str]:
            if instruments:
                return set(listed(quote))
            # No instrument table yet: the ticker stream is all there is. It
            # carries every symbol the venue streams, so the tier's own quote
            # filter has to be applied by shape here — without it a cold start
            # widens the deep tiers past the quote they asked for and records
            # names like WLDUSDC and ADAUSD_PERP off a USDT universe.
            if quote is None:
                return set(live)
            return {symbol for symbol in live if _quoted(symbol, quote)}

        resolved: dict[str, list[str]] = {}
        for tier in self.config.tiers:
            universe = tier.universe
            if universe.kind in ("symbols", "file"):
                symbols = set(self.static_symbols[tier.name])
            elif universe.kind == "listed":
                symbols = set(listed(universe.quote))
            elif universe.kind in RANKED_KINDS:
                symbols = self._ranked(tier, now_ns, live, allowed(universe.quote))
            else:
                symbols = self._sticky(
                    tier, now_ns, live, baseline, allowed(universe.quote), instruments_known=bool(instruments)
                )
            excluded: set[str] = set()
            for name in universe.exclude_tiers:
                excluded.update(resolved.get(name, []))
            resolved[tier.name] = sorted(symbols - excluded)
        return resolved

    def _ranked(self, tier: Tier, now_ns: int, live: Mapping[str, SymbolLive], allowed: set[str]) -> set[str]:
        universe = tier.universe

        def measure(state: SymbolLive) -> float | None:
            if universe.kind == "top_turnover":
                return state.turnover_24h
            return None if state.price_change_24h is None else abs(state.price_change_24h)

        scored = {symbol: measure(live[symbol]) for symbol in allowed if symbol in live}
        ranked = sorted(
            (symbol for symbol, score in scored.items() if score is not None),
            key=lambda symbol: (-(scored[symbol] or 0.0), symbol),
        )
        rank = {symbol: position + 1 for position, symbol in enumerate(ranked)}
        leave = max(universe.leave_top, universe.top)
        current = self.members[tier.name]
        members = {
            symbol
            for symbol, position in rank.items()
            if position <= universe.top or (symbol in current and position <= leave)
        }
        # The time floor: a name that ranked inside `top` keeps its place for
        # sticky_hours after the last time it did, however far it has fallen.
        stamps = self.qualified_ns[tier.name]
        sticky_ns = int((universe.sticky_hours or 0.0) * 3600 * 1e9)
        if sticky_ns:
            for symbol, position in rank.items():
                if position <= universe.top:
                    stamps[symbol] = now_ns
            for symbol in list(stamps):
                if now_ns - stamps[symbol] >= sticky_ns or symbol not in allowed:
                    del stamps[symbol]
            members |= set(stamps)
        self.members[tier.name] = members
        return members

    def _sticky(
        self,
        tier: Tier,
        now_ns: int,
        live: Mapping[str, SymbolLive],
        baseline: Mapping[str, float],
        allowed: set[str],
        *,
        instruments_known: bool,
    ) -> set[str]:
        universe = tier.universe
        stamps = self.qualified_ns[tier.name]
        window_ns = int(universe.window_hours * 3600 * 1e9)
        for symbol in allowed:
            state = live.get(symbol)
            if state is None:
                continue
            if universe.kind == "funding_below":
                qualifies = state.funding_rate is not None and state.funding_rate * 10_000.0 <= -universe.threshold_bp
            elif universe.kind == "funding_above":
                qualifies = state.funding_rate is not None and state.funding_rate * 10_000.0 >= universe.threshold_bp
            elif universe.kind == "turnover_surge":
                base = baseline.get(symbol)
                qualifies = (
                    state.turnover_24h is not None
                    and base is not None
                    and base > 0.0
                    and state.turnover_24h >= universe.ratio * base
                )
            elif universe.kind == "price_move":
                qualifies = state.price_change_24h is not None and abs(state.price_change_24h) >= universe.pct
            else:
                qualifies = self._windowed(universe, state, self.live.earlier(symbol, now_ns - window_ns), window_ns)
            if qualifies:
                stamps[symbol] = now_ns
        hours = DEFAULT_STICKY_HOURS if universe.sticky_hours is None else universe.sticky_hours
        sticky_ns = int(hours * 3600 * 1e9)
        for symbol in list(stamps):
            if now_ns - stamps[symbol] >= sticky_ns or (instruments_known and symbol not in allowed):
                del stamps[symbol]
        members = set(stamps)
        self.members[tier.name] = members
        return members

    @staticmethod
    def _windowed(universe: Universe, now: SymbolLive, then: Sample | None, window_ns: int) -> bool:
        """The windowed kinds compare the live reading with the sample one window back."""

        if then is None:
            return False
        if universe.kind == "price_burst":
            if now.price is None or then.price is None or then.price <= 0.0:
                return False
            return abs(now.price / then.price - 1.0) >= universe.pct
        if universe.kind == "oi_change":
            if now.open_interest is None or then.open_interest is None or then.open_interest <= 0.0:
                return False
            return abs(now.open_interest / then.open_interest - 1.0) >= universe.pct
        # volume_burst: the growth of the rolling 24h turnover over the window is
        # what the window traded beyond the same window a day earlier.
        if now.turnover_24h is None or then.turnover_24h is None or now.turnover_24h <= 0.0:
            return False
        average_window = now.turnover_24h * window_ns / (24 * 3600 * 1e9)
        return now.turnover_24h - then.turnover_24h >= universe.ratio * average_window

    def _seed_live(self, tables: Mapping[str, list[dict[str, Any]]]) -> None:
        tickers = list(tables.get("tickers") or [])
        self.live.seed(self.adapter.funding_rates(tickers), self.adapter.turnovers(tickers))

    def plan_topics(
        self, resolved: Mapping[str, list[str]], shed: Iterable[tuple[str, str]] | None = None
    ) -> tuple[dict[str, list[str]], dict[str, tuple[Feed, ...]]]:
        """Topics per tier with each venue topic claimed once, and each symbol's
        union of feeds for the side lanes. `shed` names tier:feed pairs to leave out."""

        left_out = set(self.budget.shed_active if shed is None else shed)
        claimed: set[str] = set()
        topics: dict[str, list[str]] = {}
        feeds: dict[str, set[Feed]] = {}
        for tier in self.config.tiers:
            active = tuple(feed for feed in tier.feeds if (tier.name, feed.text) not in left_out)
            mine: list[str] = []
            for symbol in resolved.get(tier.name, []):
                feeds.setdefault(symbol, set()).update(active)
                for topic in self.adapter.topics(symbol, active):
                    if topic in claimed:
                        continue
                    claimed.add(topic)
                    mine.append(topic)
            topics[tier.name] = mine
        return topics, {symbol: tuple(sorted(found, key=lambda feed: feed.text)) for symbol, found in feeds.items()}

    def _take_tables(self, now_ns: int, *, first: bool) -> None:
        try:
            tables = self.adapter.fetch_tables()
            if self.journal is not None and callable(getattr(self.adapter, "take_tables", None)):
                # An adapter that reads its frames by a table: whoever reads them again needs it.
                self.journal.tables(self.frames.place(), time.time_ns(), tables)
            for twin in self.adapters[1:]:
                take_tables = getattr(twin, "take_tables", None)
                if callable(take_tables):
                    take_tables(tables)
            self.snapshots.write(now_ns, tables)
            self.tables = tables
            self._seed_live(tables)
            self._log_listed(tables)
        except Exception as exc:  # the venue's REST is optional to the tape
            self.snapshot_failures += 1
            logging.warning("venue tables unavailable; keeping the last universe: %s", exc)
            if first:
                # Hold the snapshot clock so the next maintenance pass tries
                # again instead of waiting a whole cadence.
                self.snapshots.last_key = None
        finally:
            self.taking_tables = False

    def _log_listed(self, tables: Mapping[str, list[dict[str, Any]]]) -> None:
        instruments = list(tables.get("instruments") or [])
        quotes: list[str | None] = [
            quote for quote in sorted({tier.universe.quote for tier in self.config.tiers if tier.universe.quote})
        ]
        if not quotes:
            quotes.append(None)
        for quote in quotes:
            listed = len(self.adapter.listed_symbols(instruments, quote=quote))
            excluded = self.adapter.excluded_listed(instruments, quote=quote)
            logging.info(
                "venue tables: %d %s perpetuals in the domain; outside it %s",
                listed,
                quote or "all-quote",
                " ".join(f"{label or '(blank)'}={count}" for label, count in excluded.items()) or "none",
            )

    def _refresh(self, now_ns: int, *, restart: bool) -> None:
        """Take the tables if due, then re-resolve every tier; with `restart`
        the live connections and lanes follow the new plan. Once the meta
        thread runs the take is its job, and the plan picks the tables up on
        the tick after they land."""

        if self.snapshots.due(now_ns) and not self.taking_tables:
            self.taking_tables = True
            self._to_meta(functools.partial(self._take_tables, now_ns, first=self.tables is None))
        self._replan(now_ns, apply=restart)

    def _replan(self, now_ns: int, *, apply: bool) -> list[str]:
        resolved = self.resolve_tiers(now_ns)
        topics, feeds_by_symbol = self.plan_topics(resolved)
        changed: list[str] = []
        for tier in self.config.tiers:
            if topics[tier.name] != self.tier_topics[tier.name]:
                changed.append(tier.name)
                logging.info(
                    "tier %s: %d symbols, %d topics (was %d symbols)",
                    tier.name,
                    len(resolved[tier.name]),
                    len(topics[tier.name]),
                    len(self.tier_symbols[tier.name]),
                )
            self.tier_symbols[tier.name] = resolved[tier.name]
            self.tier_topics[tier.name] = topics[tier.name]
            self.coverage.members(tier.name, resolved[tier.name], now_ns)
        lanes_changed = feeds_by_symbol != self.feeds_by_symbol
        self.feeds_by_symbol = feeds_by_symbol
        if apply:
            for name in changed:
                self._reconcile_tier(name, self.tier_topics[name])
            if lanes_changed:
                self._restart_lanes()
        return changed

    # -------------------------------------------------------------- writing

    @staticmethod
    def feed_class(rows: list[dict[str, Any]]) -> str:
        if not rows:
            return "control"
        return feed_of_row(rows[0]) or "other"

    def _write_loop(self) -> None:
        next_roll_ns = time.monotonic_ns() + 10_000_000_000
        while True:
            self.writer_passes += 1
            now_ns = time.monotonic_ns()
            if now_ns >= next_roll_ns:
                self._roll_idle()
                next_roll_ns = now_ns + 10_000_000_000
            try:
                items = self.frames.get_batch(max_items=1000, timeout=0.0)
            except queue.Empty:
                if self.links is not None:
                    self._let_go(self.links.idle(now_ns))
                # Polled, not woken: a wake per intake tick costs the writer
                # more than the tick's frames do.
                time.sleep(WRITE_IDLE_SECONDS)
                continue
            # The batch's readings, folded into the windows once per batch
            # rather than a call per frame.
            waits: list[float] = []
            skews: list[float] = []
            # Per `CLOCK_FEEDS` row kind: its skews, its venue lags, and the
            # field its venue lag is read from.
            clocks: dict[Any, tuple[list[float], list[float], str]] = {
                kind: ([], [], engine) for kind, (_, engine) in CLOCK_FEEDS.items()
            }
            batch_meters: dict[Any, int] = defaultdict(int)
            now_mono_ns = time.monotonic_ns()
            last_received_ns = 0
            stopping = False
            for item in items:
                if item is None:
                    stopping = True
                    break
                last_received_ns = self._write_item(item, now_mono_ns, waits, skews, batch_meters, clocks)
            if waits or skews:
                with self.clock_lock:
                    self.queue_wait.take_all(waits)
                    self.clock.take_all(skews)
                    for kind, (wire, venue, _) in clocks.items():
                        if not wire:
                            continue
                        feed = CLOCK_FEEDS[kind][0]
                        held = self.feed_clocks.get(feed)
                        if held is None:
                            held = self.feed_clocks[feed] = (Quantiles(), Quantiles())
                        held[0].take_all(wire)
                        held[1].take_all(venue)
            if self.links is not None:
                for keys in [keys for keys in batch_meters if type(keys) is tuple]:
                    count = batch_meters.pop(keys)
                    for key in keys:
                        batch_meters[key] += count
                if self.links.merger.asks:
                    self._resync_legs(self.links.asks())
            if batch_meters and last_received_ns:
                # Every item's bytes are under its tier's key, so "all" is their sum.
                received = sum(count for key, count in batch_meters.items() if key.startswith("tier:"))
                self.meter.add_batch({"all": received, **batch_meters}, last_received_ns)
            if last_received_ns:
                self.last_written_receive_ns = last_received_ns
            if stopping:
                if self.links is not None:
                    self._let_go(self.links.close())
                return

    def _tier_key(self, tier: str) -> str:
        """`tier:<tier>`, built once per tier."""

        key = self._tier_keys[tier] = f"tier:{tier}"
        return key

    def _feed_key(self, tier: str, rows: list[dict[str, Any]]) -> str:
        """`feed:<tier>:<feed class>`, built once per tier and row shape."""

        first = rows[0] if rows else _NO_ROW
        shape = (tier, first.get("kind"), first.get("depth") or first.get("interval"))
        key = self._feed_keys.get(shape)
        if key is None:
            key = self._feed_keys[shape] = f"feed:{tier}:{self.feed_class(rows)}"
        return key

    def _side_meters(self, side: Side, link: int) -> tuple[str, ...]:
        """The keys the frames of one link's stream are metered under, as one: `_write_loop` takes them apart."""

        tier = self.reader.tiers.get(link, "")
        keys: tuple[str, ...] = f"tier:{tier}", f"leg:{side.leg.index}", self._feed_key(tier, side.stream.like)
        # One object for all the streams alike in it, which stays in the caches.
        side.meters = keys = self._meter_keys.setdefault(keys, keys)
        return keys

    def _link_meters(self, link: int) -> tuple[str, ...]:
        """The same of a link's frame that makes no row."""

        assert self.links is not None
        tier = self.reader.tiers.get(link, "")
        return f"tier:{tier}", f"leg:{self.links.legs[link]}", self._feed_key(tier, [])

    def _write_item(
        self,
        item: QueueItem,
        now_mono_ns: int,
        waits: list[float],
        skews: list[float],
        batch_meters: dict[Any, int],
        clocks: dict[Any, tuple[list[float], list[float], str]],
    ) -> int:
        """One queued frame or lane row set onto the tape: written whole, or
        counted on exactly one of `disk_dropped_frames` and `malformed_frames`.
        Returns the item's receive stamp.

        The inbound allowance (`budget.monthly_gb`) counts what the venue sent
        whether or not the disk took it; the per-feed split needs the rows."""

        payload: Any
        ident = 0
        # This runs for every frame: nearly every one is a reader's event with
        # one row that touches no book account.
        links = self.links if not self.disk_blocked else None
        #: Of a frame of two links, metered as a whole once its rows are known: what is not yet.
        owed = 0
        if isinstance(item, bytes):
            count, _, ident, received_ns, mono_ns = _UNPACK_EVENT(item)
            payload = item[_EVENT_BYTES:]
            frame = True
            if links is None:
                tier = self.reader.tiers.get(ident, "")
            else:
                # Every other frame is one the tape has from the other link: counted, and done with.
                side = links.repeat(ident, payload, mono_ns)
                if side is not None:
                    batch_meters[side.meters or self._side_meters(side, ident)] += count
                    return received_ns
                owed = count
        else:
            kind, payload, received_ns, tier, mono_ns = item
            if kind == CHAIN_RESET:
                self._reset_chains(payload)
                return received_ns
            if kind == LINK_EVENT:
                assert self.links is not None
                self._let_go(self.links.event(payload, received_ns))
                return received_ns
            frame = kind == "frame"
            count = len(payload)
        if not owed:
            tier_key = self._tier_keys.get(tier) or self._tier_key(tier)
            if frame:
                batch_meters[tier_key] += count
        if self.disk_blocked:
            self.disk_dropped_frames += 1
            self._lost(received_ns, "the disk was full")
            return received_ns
        try:
            if owed:
                said, rows = links.take(ident, payload, received_ns, mono_ns)  # type: ignore[union-attr]
                side = links.merger.side if said else None  # type: ignore[union-attr]
                batch_meters[side.meters or self._side_meters(side, ident) if side is not None else self._link_meters(ident)] += owed
                owed = 0
                if rows and mono_ns:
                    waits.append((now_mono_ns - mono_ns) / 1e6)
            else:
                if frame:
                    rows = said = self.adapter.normalize(payload, received_ns, mono_ns)
                    if mono_ns:
                        waits.append((now_mono_ns - mono_ns) / 1e6)
                else:
                    rows = said = payload
                    count = sum(len(json.dumps(row, separators=(",", ":"))) for row in rows)
                    batch_meters[tier_key] += count
                    if links is not None:
                        rows = [*links.lane(received_ns), *rows]
                batch_meters[self._feed_key(tier, said)] += count
            append = self.writer.append
            row_ns = received_ns
            for row in rows:
                row_kind = row.get("kind")
                if rows is not said:
                    row_ns = row["local_receive_ts_ns"]  # a row held for the other link was received before this frame
                # A clean delta, which is most of the tape, never reaches the
                # book bookkeeping, and nor does a book the adapter neither
                # anchors nor re-bases from REST (Binance's whole-book `book:1`
                # to `book:20` snapshots, found uncached once). A book row is its
                # frame's only row, so each is noted before its frame's append.
                if row_kind == KIND_BOOK_DELTA:
                    noted = row.get("sequence_gap")
                else:
                    noted = row_kind == KIND_BOOK_SNAPSHOT
                if noted and self.book_topics.of(row) is not None:
                    self._note_books([row], row_ns)
                closed = append(row)
                if closed:
                    for segment in closed:
                        self.compressor.submit(segment)
                self.written_rows += 1
                if row_kind == KIND_TICKER:
                    self.live.observe(str(row.get("symbol")), row.get("values") or {}, row_ns)
                stamp = row.get("exchange_system_ts_ns")
                if stamp:
                    skew_ms = (row_ns - stamp) / 1e6
                    skews.append(skew_ms)
                    clocked = clocks.get(row_kind)
                    if clocked is not None:
                        clocked[0].append(skew_ms)
                        engine = row.get(clocked[2])
                        if engine:
                            clocked[1].append((stamp - engine) / 1e6)
        except OSError as exc:
            self.disk_dropped_frames += 1
            self._disk_refused(received_ns, exc)
        except Exception:  # one malformed frame cannot stop the tape
            self.malformed_frames += 1
            if owed:
                batch_meters[self._link_meters(ident)] += owed
            now = time.monotonic()
            if now - self.malformed_logged_at >= MALFORMED_LOG_SECONDS:
                self.malformed_logged_at = now
                logging.exception("could not record a frame (%d since start)", self.malformed_frames)
        return received_ns

    def _disk_refused(self, received_ns: int, exc: OSError) -> None:
        first = not self.disk_blocked
        self.disk_blocked = True
        self._lost(received_ns, "the disk was full")
        if first:
            self.coverage.disk_blocked(True, time.time_ns())
            self.prune_now.set()
            logging.error("capture storage blocked; frames will be counted but not written: %s", exc)

    def _let_go(self, rows: list[dict[str, Any]]) -> None:
        """Rows the merge held, to write where no frame brings them: a link
        ended, or their time was up. Each one's frame has been counted."""

        assert self.links is not None
        if self.links.merger.asks:
            self._resync_legs(self.links.asks())
        for row in rows:
            row_ns = row["local_receive_ts_ns"]
            if self.disk_blocked:
                self._lost(row_ns, "the disk was full")
                continue
            try:
                self._note_books([row], row_ns)
                for segment in self.writer.append(row):
                    self.compressor.submit(segment)
                self.written_rows += 1
                if row["kind"] == KIND_TICKER:
                    self.live.observe(str(row["symbol"]), row["values"], row_ns)
            except OSError as exc:
                self._disk_refused(row_ns, exc)
            except Exception:  # one row cannot stop the tape
                logging.exception("could not record a held row")

    def _resync_legs(self, asks: list[tuple[str, int]]) -> None:
        with self.resync_lock:
            self.resync_legs.extend(asks)
        self.resync_now.set()

    def _note_books(self, rows: list[dict[str, Any]], received_ns: int) -> None:
        """Queue a re-subscribe for every book topic whose deltas lost continuity,
        and drop the one a snapshot has just re-based."""

        for row in rows:
            found = self.book_topics.account(row, received_ns, self.coverage)
            if found is None:
                continue
            topic, based = found
            if based:
                with self.resync_lock:
                    self.book_based.add(topic)
                    self.resync_outstanding.discard(topic)
                continue
            if topic in self.book_topics.rest_based:
                # The adapter's REST lane re-bases it; a subscribe brings no snapshot.
                # Its own frames tell it so where they show the gap; the merged tape's
                # may be between the other link's.
                rebase = getattr(self.adapter, "rebase_book", None) if self.links is not None else None
                if callable(rebase):
                    rebase(row)
                continue
            with self.resync_lock:
                # A topic no snapshot has based yet is waiting for the one its
                # subscription brings, which lands without a re-subscribe and
                # flags the deltas until it does.
                if topic in self.resync_outstanding or topic not in self.book_based:
                    continue
                self.resync_outstanding.add(topic)
                self.resync_pending.append(topic)
            self.resync_now.set()

    def _reset_chains(self, topics: list[str]) -> None:
        """A shard's queued `CHAIN_RESET`, on the writer thread where the
        adapter keeps its chains."""

        reset = getattr(self.adapter, "chain_reset", None)
        if not callable(reset):
            return
        try:
            reset(topics)
        except Exception:  # a hook's failure must not stop the tape
            logging.exception("could not reset %d book chains", len(topics))

    def _effective_stream_ns(self) -> int:
        """The stream timestamp storage should pace its rolls by.

        If the queue is draining, the tape's cursor is the timestamp of the rows
        just written, not the host's wall clock. Using wall clock across an hour
        boundary while backlog is draining would close segments before their
        hour's rows finish arriving, opening tiny fragments on every tick.
        """
        if self.last_written_receive_ns <= 0:
            return 0
        if not self.frames.empty():
            return self.last_written_receive_ns
        now_ns = time.time_ns()
        if now_ns - self.last_written_receive_ns > 5_000_000_000:
            return now_ns
        return self.last_written_receive_ns

    def _roll_idle(self) -> None:
        stream_ns = self._effective_stream_ns()
        if stream_ns <= 0:
            return
        try:
            for segment in self.writer.roll_idle(stream_ns):
                self.compressor.submit(segment)
        except Exception as exc:  # the writer thread is the tape; a segment still open is retried
            logging.error("could not close an idle segment: %s", exc)
        self.writer.release_cache()

    # ---------------------------------------------------------- maintenance

    def _retention_loop(self) -> None:
        while not self.stop.is_set():
            # A pass that deleted and left the gate shut is owed a successor
            # now, not at the next wake: `_maintenance` arms `prune_now` on a
            # blocked tick, which is a whole `status_interval_seconds` of
            # thrown-away tape, and `_write_loop` never reaches an append to
            # fail on. The retry ends on the pass that deletes nothing, so a
            # disk filled by something other than tape is walked once rather
            # than spun on.
            owed = True
            # What this burst has already unlinked. `prune` reads free space
            # from the kernel, and a successor is owed precisely because the
            # kernel disagreed with what the previous pass unlinked, so an
            # uncredited retry re-derives the same deficit and deletes it
            # again — every few hundred milliseconds, until a floor held by
            # something other than tape has cost the whole tape.
            credit = 0
            while owed and not self.stop.is_set():
                owed = self._retention_pass(free_credit=credit)
                credit += self.retention.last_freed_bytes
            self.prune_now.wait(RETENTION_INTERVAL_SECONDS)
            self.prune_now.clear()

    def _retention_pass(self, free_credit: int = 0) -> bool:
        """One retention pass, on its own thread. A failed pass is the next
        pass's problem: this thread must outlive an unlinkable file.

        Returns whether this pass is owed a successor: it deleted, and the
        writer is still blocked.
        """

        try:
            deleted = self.retention.prune(free_credit=free_credit)
        except OSError as exc:
            logging.error("tape retention pass failed: %s", exc)
            return False
        if not deleted:
            return False
        logging.info("retention removed %d tape files", len(deleted))
        if not self.disk_blocked:
            return False
        # `disk_blocked` gates every frame in `_write_loop`, and the pass that
        # frees room is the only thing that can end the block, so it is what
        # opens the gate. Leaving that to `_maintenance` costs a full
        # `status_interval_seconds` of tape on a disk that already has space.
        #
        # `prune` stops on free space counted from the sizes it unlinked;
        # `writable()` reads the kernel's. The two disagree while the
        # filesystem is still releasing blocks, so a pass can delete, believe
        # it reached the floor, and still leave the gate shut.
        if not self.retention.writable():
            return True
        self.disk_blocked = False
        self.coverage.disk_blocked(False, time.time_ns())
        logging.info("capture storage unblocked; writing resumed")
        return False

    def _meta_loop(self) -> None:
        while (job := self.meta_jobs.get()) is not None:
            job()

    def _to_meta(self, job: Callable[[], None]) -> None:
        """Hand a `_meta` write to its thread; before that thread starts and
        after it stops, the caller runs it. Each job catches its own failure,
        so the thread outlives a refused write."""

        if self.meta.is_alive():
            self.meta_jobs.put(job)
        else:
            job()

    def _resync_loop(self) -> None:
        while not self.stop.is_set():
            self.resync_now.wait()
            self.resync_now.clear()
            if self.stop.is_set():
                return
            self._resync_books()

    def _resync_books(self) -> None:
        """Re-subscribe the queued book topics, one round trip each.

        The hourly re-anchor is the only other thing that re-bases a book, so
        a topic that gapped at the start of an hour would otherwise be
        recorded as deltas against a book nothing can rebuild. One
        re-subscribe is outstanding per topic: the snapshot it brings back is
        what allows the next one.
        """

        while not self.stop.is_set():
            with self.resync_lock:
                one_leg = self.resync_legs.pop(0) if self.resync_legs else None
                if one_leg is None and not self.resync_pending:
                    return
                topic = one_leg[0] if one_leg is not None else self.resync_pending.pop(0)
            shard = self._shard_for(topic, None if one_leg is None else one_leg[1])
            if one_leg is not None:
                # The other link's changes carry the book meanwhile; this one is of no use until it is taken again.
                if shard is not None and shard.resync_book(topic):
                    logging.info("re-subscribed %s on link %d, whose changes no longer applied", topic, one_leg[1] + 1)
                time.sleep(LIVE_MESSAGE_SPACING_SECONDS)
                continue
            if shard is None or not shard.resync_book(topic):
                with self.resync_lock:
                    self.resync_outstanding.discard(topic)
                continue
            logging.info("re-subscribed %s after a sequence gap", topic)
            with self.resync_lock:
                more = bool(self.resync_pending)
            if more:
                time.sleep(LIVE_MESSAGE_SPACING_SECONDS)

    def _shard_for(self, topic: str, leg: int | None = None) -> Shard | None:
        """The shard that carries `topic`, on `leg` where one is named; of two, one that is connected."""

        found = [shard for shard in self._all_shards() if topic in shard.topics and leg in (None, shard.leg)]
        return next((shard for shard in found if shard.connected), found[0] if found else None)

    def _maintenance_loop(self) -> None:
        while not self.stop.is_set():
            # A full disk refuses the coverage roll and the status write, and
            # the tick is also the only thing that re-reads free space and
            # wakes the pruner: a tick that raised out of this loop left the
            # process running with no heartbeat and the gate shut for good.
            try:
                self._maintenance()
            except Exception:  # the next tick is what reopens the gate
                logging.exception("capture maintenance tick failed")
            if self._moving() and not self.stop.is_set():
                notify("WATCHDOG=1")
            self.stop.wait(self.config.storage.status_interval_seconds)

    def _moving(self) -> bool:
        """Whether the writer and the reader have each moved since the last call.

        The writer passes over the queue whether or not there is anything in
        it, and within a pass its rows count. The reader tells of its journal
        every `reader.JOURNAL_STATUS_SECONDS`, whatever the venue sends; with
        no journal a silent venue and a stuck reader look alike, and its
        process being there is all that is asked."""

        before, self.seen_moving = self.seen_moving, ((self.writer_passes, self.written_rows), self.reader.chunks)
        wrote, read = (now != then for now, then in zip(self.seen_moving, before))
        return self.worker.is_alive() and wrote and self.reader.running() and (read or self.journal is None)

    def _maintenance(self) -> None:
        blocked = not self.retention.writable()
        # Under the free floor every frame is counted and thrown away, so the
        # only thing that frees room runs on every blocked tick, not just the
        # crossing. A credited burst ends on the pass that finds no deficit
        # left, which is the ordinary exit whenever the kernel released the
        # unlinked blocks and another writer on the filesystem took them: the
        # gate is still shut, the tape still holds hours nobody needs, and
        # nothing else wakes the pruner for a whole
        # `RETENTION_INTERVAL_SECONDS`. A pass while blocked is not a repeat
        # of the last one — the tape is not growing, but free space moves
        # under it. The tick itself stays O(1); the pruner owns the walk.
        if blocked:
            self.prune_now.set()
        self.disk_blocked = blocked
        now_ns = time.time_ns()
        self.coverage.disk_blocked(blocked, now_ns)
        if self.stop.is_set():
            return
        self._refresh(now_ns, restart=True)
        if self.budget.step(now_ns):
            self._replan(now_ns, apply=True)
        self.coverage.shed(self.budget.shed_active, now_ns)
        self._reanchor(now_ns)
        self._ask_again()
        if self.links is not None:
            self._part_ages()
        self._roll_coverage(now_ns)
        self._write_status()
        if self.journal is not None:
            self.journal.tick(now_ns, self.coverage.close(now_ns), self.last_written_receive_ns)
        if MALLOC_TRIM is not None:
            MALLOC_TRIM(0)

    def _roll_coverage(self, now_ns: int) -> None:
        """Write the coverage record of every hour the clock has left behind."""

        self.coverage.note_shards([shard.coverage() for shard in self._all_shards()])
        self.coverage.note_counts(
            received_frames=self.received_frames,
            written_rows=self.written_rows,
            dropped_frames=self.dropped_frames,
            disk_dropped_frames=self.disk_dropped_frames,
            merge_faults=self.links.faults if self.links is not None else 0,
        )
        while now_ns >= self.coverage.hour_end_ns:
            self._to_meta(functools.partial(self._write_coverage, self.coverage.roll(self.coverage.hour_end_ns)))

    def _close_coverage(self, now_ns: int) -> None:
        """The shutdown path: the hours the clock left behind, then the part of
        this one that was recorded."""

        self._roll_coverage(now_ns)
        self._write_coverage(self.coverage.close(now_ns))

    def _write_coverage(self, payload: Mapping[str, Any]) -> None:
        try:
            self.coverage_records.write(payload)
        except Exception as exc:  # the tape outranks its own account of itself
            logging.warning("could not write the coverage record for %s: %s", payload.get("hour"), exc)
        self.recorded_to_ns = max(self.recorded_to_ns, int(payload["window"]["to_ns"]))

    def _settled(self, day: str, hour: str) -> bool:
        """Whether nothing of a finished hour is still on its way to the tape:
        the writer is past it, and this recorder's own record of it is down."""

        ended_ns = hour_span(f"{day}T{hour}")[1]
        written = self.frames.empty() or self.last_written_receive_ns >= ended_ns
        written = written and (self.links is None or not self.links.holding)
        return written and (self.started_at_ns >= ended_ns or self.recorded_to_ns >= ended_ns)

    def _room_above_floor(self) -> int:
        return shutil.disk_usage(self.root).free - self.retention.min_free_bytes

    def _reanchor(self, now_ns: int) -> None:
        """Once an hour, re-subscribe every shard's books and tickers so each
        hour of tape opens with a whole book and a whole ticker per symbol.

        The hour is the archive's unit — one directory, one uploaded tar — so
        anchoring on the hour is what makes a single tar replayable. The pass
        is spread over maintenance ticks, `topics_per_tick` topics at
        a time, so a thousand topics take about seven minutes rather than
        re-subscribing at once.

        With two links a topic, each leg takes its turn, in its own half of the
        hour. The tape takes its whole books from the first turn that brings
        them; the second keeps that link's own adapter based, and a rebuild of the
        next hour begins from it.
        """

        if not self.config.reanchor_each_hour:
            return
        day, hour = utc_day_hour(now_ns)
        this_hour = f"{day}T{hour}"
        budget = self.topics_per_tick
        sent = 0
        for shard in self._all_shards():
            if budget <= 0:
                break
            # A shard that is not connected re-anchors by connecting.
            if shard.reanchored(this_hour) or not shard.connected:
                continue
            if self.links is not None and not self._may_reanchor(shard, this_hour, now_ns):
                continue
            moved = shard.reanchor(this_hour, budget)
            budget -= moved
            sent += moved
        if sent:
            logging.info("re-anchored %d book and ticker topics for %s", sent, this_hour)

    def _ask_again(self) -> None:
        """Account for the topics a venue has not granted, and ask for them again."""

        budget = self.topics_per_tick
        for shard in self._all_shards():
            budget -= shard.ask_again(budget)

    def _may_reanchor(self, shard: Shard, this_hour: str, now_ns: int) -> bool:
        """Whether re-subscribing this shard's topics leaves each of them a link."""

        into_hour = now_ns % (3_600 * 1_000_000_000)
        if shard.leg and into_hour < SECOND_LEG_TURN_NS:
            return False
        twins = self._twins(shard)
        if twins and all(twin.connected for twin in twins):
            return True
        # Alone all hour: the hour's whole books are worth a round trip's changes, once.
        return into_hour >= REANCHOR_ALONE_NS and not any(twin.reanchored(this_hour) for twin in twins)

    def _part_ages(self) -> None:
        """Set one pair of links of one age apart, a tick at a time: a venue ends
        each connection at an age of its own choosing (Binance's 24 hours)."""

        now = time.monotonic()
        for shard in self._all_shards():
            if not shard.leg or not shard.connected or now - shard.opened_at < LINK_AGES_APART_SECONDS:
                continue
            twins = self._twins(shard)
            if not twins or not all(twin.connected for twin in twins):
                continue
            if any(
                abs(twin.opened_at - shard.opened_at) < LINK_AGES_APART_SECONDS <= now - twin.opened_at for twin in twins
            ):
                logging.info("re-opening shard %d, as old as its topics' other link", shard.index)
                shard.recycle()
                return

    def _links_status(self, now_ns: int) -> dict[str, Any]:
        """Each leg's connections and rows, and how many topics have both links up."""

        status: dict[str, Any] = {"links": len(self.adapters)}
        if self.links is None:
            return status
        up: dict[str, int] = {}
        legs: list[dict[str, Any]] = []
        for leg in self.links.merger.status():
            shards = [shard for shard in self._all_shards() if shard.leg == leg["leg"]]
            for shard in shards:
                for topic in shard.topics:
                    up[topic] = up.get(topic, 0) + shard.connected
            legs.append(
                {
                    **leg,
                    "shards": len(shards),
                    "connected": sum(shard.connected for shard in shards),
                    "reconnects": sum(shard.reconnects for shard in shards),
                    "received_24h": self.meter.last_day(f"leg:{leg['leg']}", now_ns),
                }
            )
        counts = list(up.values())
        status["legs"] = legs
        status["topics"] = {"both": counts.count(2), "one": counts.count(1), "none": counts.count(0)}
        status["holding"] = len(self.links.merger.holds)
        status["merge_faults"] = self.links.faults
        return status

    def _queue_wait_status(self) -> dict[str, Any]:
        with self.clock_lock:
            window, self.queue_wait = self.queue_wait, ClockWindow(prefix="wait")
        return window.status()

    def _clock_status(self) -> dict[str, Any]:
        """The window since the last status write, and a fresh one for the next:
        receipt less the venue's send stamp over every stamped row, and per
        feed class its median and 99th percentile (`skew_*`) beside the
        venue's own lag from its engine's stamp to its send stamp (`venue_*`)."""

        with self.clock_lock:
            window, self.clock = self.clock, ClockWindow()
            feeds, self.feed_clocks = self.feed_clocks, {}
        status = window.status()
        status["feeds"] = {
            feed: {
                "samples": wire.samples,
                "skew_p50_ms": wire.quantile(0.5),
                "skew_p99_ms": wire.quantile(0.99),
                "venue_p50_ms": venue.quantile(0.5),
                "venue_p99_ms": venue.quantile(0.99),
            }
            for feed, (wire, venue) in sorted(feeds.items())
        }
        return status

    def tier_status(self, tier: Tier) -> dict[str, Any]:
        symbols = self.tier_symbols[tier.name]
        status: dict[str, Any] = {
            "name": tier.name,
            "universe": tier.universe.kind,
            "live": tier.universe.live,
            "feeds": [feed.text for feed in tier.feeds],
            "shed": [feed for name, feed in self.budget.shed_active if name == tier.name],
            "symbols": len(symbols),
            "topics": len(self.tier_topics[tier.name]),
        }
        if len(symbols) <= 64:
            status["names"] = list(symbols)
        return status

    def bytes_status(self, now_ns: int) -> dict[str, Any]:
        return {
            "received_total": self.meter.totals.get("all", 0),
            "received_24h": self.meter.last_day("all", now_ns),
            "by_feed_24h": {key[len("feed:") :]: self.meter.last_day(key, now_ns) for key in self.meter.keys("feed:")},
        }

    def _raw_status(self) -> dict[str, Any]:
        """The raw journal: whether `pack` is to ship it, what each stream has
        kept, lost and has waiting (`raw.Journal.status`), and the repairs."""

        settings = self.config.raw
        status: dict[str, Any] = {"enabled": settings.enabled, "ship": settings.ship, "repairs": self.repairs.status()}
        if self.journal is not None:
            status.update(self.journal.status())
        return status

    def _write_status(self) -> None:
        now_ns = time.time_ns()
        budget = self.budget.status()
        compressor = self.compressor.status()
        redundancy = self._links_status(now_ns)
        payload = {
            "kind": "forward_capture_status",
            "schema_version": SCHEMA_VERSION,
            "pid": os.getpid(),
            "reader_pid": self.reader.pid,
            "venue": self.adapter.name,
            "market": self.adapter.market,
            "config": str(self.config.source_path) if self.config.source_path else None,
            "started_at_ns": self.started_at_ns,
            "recorded_at_ns": now_ns,
            "status_interval_seconds": self.config.storage.status_interval_seconds,
            "tiers": [self.tier_status(tier) for tier in self.config.tiers],
            "shards": [shard.status() for shard in self._all_shards()],
            "redundancy": redundancy,
            "lanes": len(self.lanes),
            "bytes": self.bytes_status(now_ns),
            "budget": budget,
            "received_frames": self.received_frames,
            "written_rows": self.written_rows,
            "dropped_frames": self.dropped_frames,
            "disk_dropped_frames": self.disk_dropped_frames,
            "malformed_frames": self.malformed_frames,
            "last_receive_ns": self.last_receive_ns,
            "last_snapshot_ns": self.snapshots.last_ns,
            "snapshot_failures": self.snapshot_failures,
            "queued_frames": self.frames.qsize(),
            "queue_capacity": self.config.storage.queue_frames,
            "queued_bytes": self.frames.queued_bytes,
            "queue_byte_capacity": self.frames.max_bytes,
            "disk_blocked": self.disk_blocked,
            "free_disk_bytes": shutil.disk_usage(self.root).free,
            "compressor": compressor,
            "clock": self._clock_status(),
            "queue_wait": self._queue_wait_status(),
            "fast_json": FAST_JSON,
            "raw": self._raw_status(),
        }
        lane_status = getattr(self.adapter, "lane_status", None)
        if callable(lane_status):
            try:
                payload["lanes_status"] = lane_status()
                if self.links is not None:
                    # Lighter's says there how its own link's subscribes were answered.
                    redundancy["legs"][1]["lanes_status"] = self.adapters[1].lane_status()  # type: ignore[attr-defined]
            except Exception as exc:  # the status file outranks one lane's account of itself
                payload["lanes_status"] = {"error": str(exc)[:200]}
        atomic_json(self.root / "status.json", payload)
        logging.info(
            "capture status frames=%d rows=%d dropped=%d disk_dropped=%d malformed=%d queued=%d queued_bytes=%d "
            "disk_blocked=%s compress_pending=%d compress_failed=%d compress_deferred=%d projected_gb=%s tiers=%s",
            self.received_frames,
            self.written_rows,
            self.dropped_frames,
            self.disk_dropped_frames,
            self.malformed_frames,
            self.frames.qsize(),
            self.frames.queued_bytes,
            self.disk_blocked,
            compressor["pending"],
            compressor["failed"],
            compressor["deferred"],
            budget["projected_month_gb"],
            " ".join(f"{name}:{len(symbols)}" for name, symbols in self.tier_symbols.items()),
        )


def run(config: CaptureConfig, *, root: Path | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # The watchdog ends a hung recorder with SIGABRT: where each thread stood goes to the log first,
    # where there is one (a closed stderr has nowhere to put it).
    with contextlib.suppress(RuntimeError, ValueError, OSError):
        faulthandler.enable()
    Recorder(config, root=root).run()
    return 0
