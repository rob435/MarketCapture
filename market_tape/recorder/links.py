"""Both links of every topic as one tape: what the writer runs, and a rebuild after it.

With `connection.redundancy = 2` a topic rides a connection on each of two legs.
`Links` holds an adapter a leg, since a book's chain and a venue's replayed
prints are one connection's, and the merge of what they make
(`market_tape/merge.py`). The recorder's writer and `market_tape/renormalize.py`
hand it the same items in the same order, and get the same rows.

Which connections are open and what each carries reaches it as events
(`recorder/queue.py`, `LINK_EVENT`), queued among the frames where they
happened and journalled with that place (`market_tape/raw.py`, `LINK`), each a
JSON object with `event`, `link`, `leg`, `mono_ns` and, where it names any, `topics`:

| `event` | Is |
| --- | --- |
| `open`, `end` | the connection opened; it is gone, and every frame it brought is ahead of this |
| `take` | a subscribe of `topics` is about to go out on it |
| `leave` | an unsubscribe of `topics` is, for good |
| `stand` | in the journal alone, once a file and once an hour: `links`, every open connection as `[link, leg, topics]` |

**A frame the other link brought first, byte for byte,** mostly is one whose rows
are written and need nothing but to be counted. `Links` then leaves it unread,
which is what keeps two links from costing the writer twice one. That leaves the
second link's adapter behind, so it is done only where that cannot matter: for a
change of a `consecutive` book, whose ids the merge reads for itself, and for
every frame of an adapter that says its rows need nothing but their frame
(`rows_stand_alone = True`; a change's `sequence_gap` and `previous_*` aside).

**A fault in the merge ends neither the writer nor a rebuild.** What it held goes
out if it still can, and a fresh merge goes on with the connections the old one
knew (`faults` counts them, in `status.json` and the hour's coverage record).
It no longer knows what the slower link has yet to repeat, so rows of that
moment may be on the tape twice.
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Iterable, Mapping

from market_tape.config import Feed
from market_tape.merge import Merger, Rows, Side, Topics
from market_tape.registry import CHAIN_CONSECUTIVE, book_chain, venue_spec
from market_tape.schema import KIND_BOOK_DELTA, feed_of_row
from market_tape.venues import VenueAdapter

OPEN, TAKE, LEAVE, END, STAND = "open", "take", "leave", "end", "stand"
#: The writer finds the queue empty while rows wait for a link: how far past
#: their time it lets them go, so no frame still on its way was stamped before it.
IDLE_MARGIN_NS = 1_000_000_000
#: The frames one link brought that are remembered whole for the other, twice
#: this at most: a tenth of a second at the least on the busiest venue, in a
#: megabyte. The rows of one forgotten are still known (`market_tape/merge.py`).
FRAMES_REMEMBERED = 2_048

Row = dict[str, Any]


def twin_adapter(adapter: VenueAdapter) -> VenueAdapter:
    """An adapter of the same venue, for the other leg's frames."""

    build: Any = type(adapter)
    return build(market=adapter.market, ws_url=adapter.ws_url, rest_url=adapter.rest_url)


class Links:
    def __init__(self, adapters: Iterable[VenueAdapter], *, hourly: bool) -> None:
        self.adapters = tuple(adapters)
        self.normalizers = tuple(adapter.normalize for adapter in self.adapters)
        first = self.adapters[0]
        self.merger = Merger(book_chain(first.name), self._topics, hourly=hourly)
        #: Each connection's leg, past its end: a rebuild may meet one before its `stand`.
        self.legs: dict[int, int] = {}
        #: For a journal that lost the recorder's events and kept the reader's word:
        #: connections it saw open, and the ones that brought a frame with no event of theirs.
        self.new: set[int] = set()
        self.unsaid: set[int] = set()
        #: Whether every frame an adapter reads stands alone, or a consecutive book's changes do.
        self.alone = all(getattr(adapter, "rows_stand_alone", False) for adapter in self.adapters)
        self.changes_alone = self.alone or self.merger.chain == CHAIN_CONSECUTIVE
        #: By payload, a frame one link brought first and the other has yet to
        #: bring: its rows' stream, and what the stream's `again` takes.
        self.brought: dict[bytes, tuple[Any, Any]] = {}
        self.brought_before: dict[bytes, tuple[Any, Any]] = {}
        #: How far the wall clock stood ahead of the monotonic one at the last
        #: frame read: what a lane's row, which has the wall clock alone, is timed by.
        self.ahead_ns: int | None = None
        #: Times the merge failed and was begun afresh.
        self.faults = 0
        #: Rows let go where none can be handed back: the next frame's go out behind them.
        self.owed: list[Row] = []

    def _topics(self, row: Row) -> Topics:
        adapter = self.adapters[0]
        name, _, arg = feed_of_row(row).partition(":")
        names = adapter.topics(row["symbol"], (Feed(name, arg or None),))
        based = getattr(adapter, "rest_based_topics", None)
        return Topics(
            tuple(names),
            bool(adapter.anchored_topics(names)),
            callable(based) and bool(based(names)),
            venue_spec(adapter.name).ticker_stamped_by_connection,
        )

    def _guarded(self, step: Callable[..., list[Row]], *arguments: Any) -> list[Row]:
        try:
            return step(*arguments)
        except Exception:
            return self._afresh()

    def _afresh(self) -> list[Row]:
        """Called as a fault is handled: what the merge held, and another in its place."""

        self.faults += 1
        logging.exception("the merge of two links failed (%d since start) and begins afresh", self.faults)
        failed = self.merger
        try:
            rows = failed.flush()
        except Exception:  # what it held is lost with it
            rows = []
        self.merger = Merger(failed.chain, self._topics, hourly=failed.hourly)
        self.merger.asks = failed.asks
        for ident, link in failed.open.items():
            self.merger.known(ident, link.leg.index, None if link.any else list(link.topics))
        self.brought, self.brought_before = {}, {}
        return rows

    # -------------------------------------------------------------- frames

    def repeat(self, link: int, payload: bytes, mono_ns: int) -> Side | None:
        """The place of `link` in its stream, where the frame is one the other
        link brought first and is hereby dealt with; None for one to `take`."""

        found = self.brought.pop(payload, None)
        if found is None:
            # Empty for the most part: the other link has brought them all since.
            found = self.brought_before.pop(payload, None) if self.brought_before else None
            if found is None:
                return None
        if mono_ns >= self.merger.due:
            return None  # something held has waited long enough, and goes out ahead of it
        stream, written = found
        try:
            return stream.again(link, written)
        except Exception:
            self.owed += self._afresh()
            return None

    def take(self, link: int, payload: bytes, wall_ns: int, mono_ns: int) -> tuple[list[Row], list[Row]]:
        """Any other frame: the rows its own leg's adapter makes of it, which
        is what it is metered by, and the rows to write now."""

        self.ahead_ns = wall_ns - mono_ns
        merger = self.merger
        leg = self.legs[link]
        early: list[Row] = []
        if self.owed:
            early, self.owed = self.owed, []
        if link not in merger.open:
            merger.known(link, leg, new_ns=mono_ns if link in self.new else None)
            self.unsaid.add(link)
        if mono_ns >= merger.due:
            early += self._guarded(merger.expire, mono_ns)
            merger = self.merger
        rows = self.normalizers[leg](payload, wall_ns, mono_ns)
        try:
            out = merger.take(link, rows, mono_ns)
        except Exception:
            return rows, [*early, *self._afresh(), *rows]
        if out is rows and self.changes_alone and rows:
            # Every row of it written as it came: remembered for when the other link brings it.
            side = merger.side
            assert side is not None
            stream = side.stream
            brought = self.brought
            if len(rows) == 1:
                if self.alone or rows[0]["kind"] == KIND_BOOK_DELTA:
                    brought[payload] = stream, stream.written
            elif isinstance(stream, Rows) and self.alone and all(row["symbol"] == rows[0]["symbol"] for row in rows):
                brought[payload] = stream, [stream.key(row) for row in rows]
            if len(brought) >= FRAMES_REMEMBERED:
                self.brought_before, self.brought = brought, {}
        return rows, [*early, *out] if early else out

    # ----------------------------------------------------- everything else

    def event(self, said: Mapping[str, Any], wall_ns: int) -> list[Row]:
        """What becomes of the tape as a connection opens, subscribes or ends."""

        return self._guarded(self._event, said, wall_ns)

    def _event(self, said: Mapping[str, Any], wall_ns: int) -> list[Row]:
        merger = self.merger
        if said["event"] == STAND:
            for link, leg, topics in said["links"]:
                self.legs[link] = leg
                self.unsaid.discard(link)
                merger.known(link, leg, topics)
            return []
        link, mono_ns = said["link"], said["mono_ns"]
        self.legs[link] = said["leg"]
        self.unsaid.discard(link)
        rows = merger.expire(mono_ns) if mono_ns >= merger.due else []
        if said["event"] == OPEN:
            merger.opened(link, said["leg"])
        elif said["event"] == END:
            rows += merger.ended(link, mono_ns)
        elif said["event"] == LEAVE:
            rows += merger.left(link, said["topics"], mono_ns)
        elif said["event"] == TAKE:
            self._reset_chains(self.adapters[said["leg"]], said["topics"])
            merger.taking(link, said["topics"], wall_ns, mono_ns)
        else:
            raise ValueError(f"no such link event: {said['event']!r}")
        return rows

    def ended(self, link: int, wall_ns: int) -> list[Row]:
        """The reader's word that a connection is gone, for one the recorder's events do not tell of."""

        if link not in self.unsaid or self.ahead_ns is None:
            return []
        return self.event({"event": END, "link": link, "leg": self.legs[link], "mono_ns": wall_ns - self.ahead_ns}, wall_ns)

    @staticmethod
    def _reset_chains(adapter: VenueAdapter, topics: list[str]) -> None:
        based, reset = getattr(adapter, "rest_based_topics", None), getattr(adapter, "chain_reset", None)
        if callable(based) and callable(reset) and (chains := based(topics)):
            reset(chains)

    def lane(self, wall_ns: int) -> list[Row]:
        """What has waited long enough as a lane's row, received at `wall_ns`, comes to be written."""

        if self.ahead_ns is None or wall_ns - self.ahead_ns < self.merger.due:
            return []
        return self._guarded(self.merger.expire, wall_ns - self.ahead_ns)

    def idle(self, mono_ns: int) -> list[Row]:
        """The same with nothing coming in."""

        mono_ns -= IDLE_MARGIN_NS
        return self._guarded(self.merger.expire, mono_ns) if mono_ns >= self.merger.due else []

    def close(self) -> list[Row]:
        owed, self.owed = self.owed, []
        return [*owed, *self._guarded(self.merger.flush)]

    def take_tables(self, tables: Mapping[str, Any]) -> None:
        """The venue's tables, for the adapters that read frames by them."""

        for adapter in self.adapters:
            hook = getattr(adapter, "take_tables", None)
            if callable(hook):
                hook(tables)

    # -------------------------------------------------------------- status

    @property
    def holding(self) -> bool:
        return bool(self.merger.holds)

    def asks(self) -> list[tuple[str, int]]:
        """Topics to be subscribed again on one leg, once each."""

        asks, self.merger.asks = self.merger.asks, []
        return asks

