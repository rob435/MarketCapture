"""The recorder's end of the raw journal (`market_tape/raw.py`).

The reader journals what it reads; here is the rest. What the side lanes hand
the writer goes to a stream of the recorder's own, `rows`, each item with its
place in the capture queue, so a rebuild puts it back where the writer met it;
so do the venue's tables, for an adapter that needs one to read a frame, and,
where a topic rides two connections, what becomes of each of them.
What the reader says of its journal is kept for `status.json`, and every file
either closes goes to the compressor.

`_raw/running-<started_ns>.json` is this recorder's account of the hour it is
in, rewritten every status interval: what its coverage record would say were
the hour to end now, and how far the writer has written. A clean stop writes
the record and removes the file. A file whose recorder is gone is a killed
recorder's, and the only word on what it was recording: the next to hold the
root (`adopt_killed`) marks the hours it left unfinished for repair, with that
account in the mark.
"""

from __future__ import annotations

import json
import logging
import threading
from pathlib import Path
from typing import Any, Callable, Mapping

from market_tape import raw
from market_tape.config import CaptureConfig, config_table
from market_tape.jsonfast import dumps_line
from market_tape.recorder import links
from market_tape.recorder.queue import Place
from market_tape.storage import (
    ClosedSegment,
    adopt_owner,
    atomic_json,
    journal_segment,
    mark_repair,
    recover_journal,
    utc_day_hour,
)

RUNNING_PREFIX = "running-"
#: Past an hour's turn this long, the hour before's `rows` file is closed (`raw.HOUR_GRACE_SECONDS`).
HOUR_SETTLE_NS = 10 * 1_000_000_000


class RecorderJournal:
    """One recorder's `rows` stream, and what it knows of its readers' `frames`."""

    def __init__(
        self,
        root: Path,
        config: CaptureConfig,
        *,
        pid: int,
        started_at_ns: int,
        submit: Callable[[ClosedSegment], object],
    ) -> None:
        self.root = root
        self.started_at_ns = started_at_ns
        self.submit = submit
        self.about = {
            "venue": config.venue.name,
            "market": config.venue.market,
            "pid": pid,
            "started_at_ns": started_at_ns,
            "config": config_table(config),
        }
        self.min_free_bytes = int(config.storage.min_free_disk_gb * 1024**3)
        self.rows = raw.Journal(
            root,
            stream=raw.ROWS_STREAM,
            run=raw.run_name(started_at_ns, 0),
            about=self.about,
            min_free_bytes=self.min_free_bytes,
        )
        #: `raw.Journal` takes one owner; the lanes, the shards and the tick share it.
        self.lock = threading.Lock()
        self.reader_status: dict[str, Any] | None = None
        #: What every `rows` file and every hour states again: the tables last
        #: taken, and the connections open with what each carries.
        self.tables_event = b""
        self.links: dict[int, tuple[int, dict[str, None]]] = {}
        #: The hour whose `rows` files hold it, once there is any.
        self.standing_hour = 0
        #: The journals of readers that exited, as each last stood.
        self.past_records = self.past_bytes = self.past_lost_records = self.past_lost_bytes = 0
        self.running = root / raw.DIRECTORY / f"{RUNNING_PREFIX}{started_at_ns}.json"

    def start(self) -> None:
        self.rows.start()

    def request(self) -> dict[str, Any]:
        """The reader's `journal` command, but for the run (`ReaderProcess.start`)."""

        return {"root": str(self.root), "about": self.about, "min_free_bytes": self.min_free_bytes}

    # ----------------------------------------------------------- the readers

    def on_reader(self, note: Mapping[str, Any]) -> None:
        """A reader's `JOURNAL` event."""

        status = note["status"]
        if self.reader_status is not None and self.reader_status["run"] != status["run"]:
            self.past_records += self.reader_status["records"]
            self.past_bytes += self.reader_status["bytes"]
            self.past_lost_records += self.reader_status["lost_records"]
            self.past_lost_bytes += self.reader_status["lost_bytes"]
        self.reader_status = status
        for closed in note["closed"]:
            self.submit(journal_segment(self.root, self.root / closed["path"], closed))

    def on_reader_gone(self, launch: int) -> None:
        """Close what a reader that is no more left open."""

        run = raw.run_name(self.started_at_ns, launch)
        for path in (self.root / raw.DIRECTORY).glob(f"*/*/{raw.FRAMES_STREAM}-{run}-*{raw.SUFFIX}.partial"):
            try:
                segment = recover_journal(path, self.root)
            except (OSError, ValueError) as exc:  # the next start's recovery meets it again
                logging.error("could not close the exited reader's journal file %s: %s", path, exc)
                continue
            if segment is not None:
                self.submit(segment)

    # ------------------------------------------------------------- the lanes

    def lane_rows(self, place: Place, received_ns: int, rows: list[dict[str, Any]], *, taken: bool) -> None:
        self._put(raw.ROWS if taken else raw.REFUSED, place, received_ns, rows, records=len(rows))

    def chain_reset(self, place: Place, received_ns: int, topics: list[str]) -> None:
        self._put(raw.RESET, place, received_ns, topics, records=0)

    def tables(self, place: Place, received_ns: int, tables: Mapping[str, Any]) -> None:
        """What `VenueAdapter.fetch_tables` answered, for an adapter with a `take_tables`."""

        payload = self._put(raw.TABLES, place, received_ns, tables, records=0)
        with self.lock:
            self.tables_event = payload
            self._restate(place, received_ns)
        self.standing_hour = received_ns // raw.HOUR_NS

    def link_event(self, place: Place, received_ns: int, said: Mapping[str, Any]) -> None:
        """One of `market_tape/recorder/links.py`'s events."""

        self._put(raw.LINK, place, received_ns, said, records=0)
        with self.lock:
            link, topics = said["link"], said.get("topics") or ()
            before = {ident: len(carried) for ident, (_, carried) in self.links.items()}
            if said["event"] == links.END:
                self.links.pop(link, None)
            else:
                carried = self.links.setdefault(link, (said["leg"], {}))[1]
                for topic in topics:
                    if said["event"] == links.LEAVE:
                        carried.pop(topic, None)
                    else:
                        carried[topic] = None
            if before != {ident: len(carried) for ident, (_, carried) in self.links.items()}:
                self._restate(place, received_ns)

    def _restate(self, place: Place, received_ns: int) -> None:
        """Under `lock`: make `standing` say what is so now."""

        payload = self.tables_event
        if self.links:
            said = {"event": links.STAND, "links": [[link, leg, list(topics)] for link, (leg, topics) in self.links.items()]}
            payload += self._event(raw.LINK, place, received_ns, dumps_line(said))
        self.rows.standing = payload

    @staticmethod
    def _event(kind: int, place: Place, received_ns: int, body: bytes) -> bytes:
        return raw.event(kind, place.launch, received_ns, place.position, raw.ORDINAL.pack(place.ordinal) + body)

    def _put(self, kind: int, place: Place, received_ns: int, said: Any, *, records: int) -> bytes:
        try:
            body = dumps_line(said)
        except (TypeError, ValueError) as exc:
            # The writer cannot take it either, and counts it: a lane outlives a row that is no JSON.
            logging.error("a lane's item is no JSON, and is not in the raw journal: %s", exc)
            return b""
        payload = self._event(kind, place, received_ns, body)
        with self.lock:
            self.rows.put((payload,), records=records, position=0, first_ns=received_ns, last_ns=received_ns)
        return payload

    def _state_standing(self, now_ns: int) -> None:
        """Every hour's journal holds what its frames are read by, whether or not a lane says anything in it."""

        hour = (now_ns - HOUR_SETTLE_NS) // raw.HOUR_NS
        if self.rows.standing and hour > self.standing_hour:
            self.standing_hour = hour
            with self.lock:
                self.rows.put((self.rows.standing,), records=0, position=0, first_ns=now_ns, last_ns=now_ns)

    # -------------------------------------------------------------- the tick

    def tick(self, now_ns: int, coverage: Mapping[str, Any], written_ns: int) -> None:
        """Say what a killed recorder would leave unsaid, and pass on the files closed."""

        self._submit_closed()
        self._state_standing(now_ns)
        self.running.parent.mkdir(exist_ok=True)
        atomic_json(self.running, {**self.about, "written_ns": written_ns, "coverage": coverage})

    def _submit_closed(self) -> None:
        while self.rows.closed:
            closed = self.rows.closed.popleft()
            self.submit(journal_segment(self.root, self.root / closed["path"], closed))

    def close(self) -> None:
        """The lanes and the shards are done."""

        with self.lock:
            self.rows.close("stopped")
        self._submit_closed()

    def ended(self) -> None:
        """The hour's coverage record is written: a clean stop leaves no account."""

        self.running.unlink(missing_ok=True)

    def status(self) -> dict[str, Any]:
        frames = dict(self.reader_status or {})
        for name, past in (
            ("records", self.past_records),
            ("bytes", self.past_bytes),
            ("lost_records", self.past_lost_records),
            ("lost_bytes", self.past_lost_bytes),
        ):
            frames[name] = frames.get(name, 0) + past
        return {"frames": frames, "rows": self.rows.status()}


def adopt_killed(root: Path) -> list[tuple[str, str]]:
    """Mark for repair the hours a killed recorder left unfinished, for whoever
    holds the root: from the one its writer was writing to the last one its
    journal reaches. Returns them."""

    marked: list[tuple[str, str]] = []
    for path in sorted((root / raw.DIRECTORY).glob(f"{RUNNING_PREFIX}*.json")):
        try:
            account = json.loads(path.read_bytes())
            coverage = account["coverage"]
            started_ns = int(account["started_at_ns"])
            hours = [int(coverage["hour_span"]["from_ns"])]
            if account["written_ns"]:
                hours.append(int(account["written_ns"]))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            logging.error("a killed recorder's account cannot be read, and its hours are not repaired: %s: %s", path, exc)
            path.unlink(missing_ok=True)
            continue
        first = utc_day_hour(min(hours))
        # The journal's hours, by its files' own directories.
        journal = (root / raw.DIRECTORY).glob(f"*/*/*-{started_ns}-*{raw.SUFFIX}*")
        for day, hour in sorted({(file.parts[-3], file.parts[-2]) for file in journal}):
            if (day, hour) >= first:
                mark_repair(root, day, hour, "the recorder was killed", recorder=coverage)
                adopt_owner(root / day)
                marked.append((day, hour))
        path.unlink(missing_ok=True)
    return marked
