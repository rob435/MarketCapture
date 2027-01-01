"""Two connections of one topic, one tape.

With `connection.redundancy = 2` every topic rides two connections, one a leg,
and each leg's frames are normalized by an adapter of its own. `Merger` takes
the rows of both as they arrive and gives back the rows one connection that
never dropped would have brought: the first copy of each venue message, once,
in the venue's order. It is a pure function of what it is given, in the order
it is given it: no clock, no file, no thread. The recorder's writer and a
rebuild of the hour (`market_tape/recorder/links.py`) both call it on the same
items, so both write the same rows.

The rule is the row's, never the venue's name:

| Rows | Are the same message when | Come next when |
| --- | --- | --- |
| a book of changes, and any a subscribe anchors | the update id is not past the book's | its ids chain onto the book (`market_tape/registry.py`, `book_chain`), whichever link has it |
| a trade | the trade id is (its time, side, price and size where it has none) | the link that has it is level with the tape |
| any other book, whole in every push | the update id is (the venue's stamp where it has none) | likewise |
| a ticker, a liquidation, a candle | the venue's stamp and the content are, as often as one link says it: two equal liquidations in a push are two. Where no stamp tells a ticker (`VenueSpec.ticker_by_content`): the content is | likewise |

**Level with the tape.** A connection delivers in order and without a hole from
its subscribe on, so everything it brings after a row the tape already has is
next. What a newly subscribed link brings before such a row is held while
another link of the topic is open: that one still owes the rows between the two.
A held row waits `HOLD_SECONDS` at most, and not at all once no other link is open.

**A gap in a book** is only one that every open link has passed. Until then the
rows ahead of it are held for the link that is behind. A subscription's whole
book is not on one perfect link's tape, so it is dropped while the chain holds
and re-bases the book when the chain is broken. A change is flagged
`sequence_gap` for what the merged tape lacks, not for what its link lacked;
`previous_update_id` and `previous_cross_sequence` name the merged book's own
row before, on a venue that names none itself.

**The hour's anchor.** One re-subscribed book or ticker an hour is written, so
the hour replays alone. From the subscribe until its answer the topic's rows
from every link are held, then written up to the answer's place, the answer, and
the rest: a round trip's delay on the tape, and no change lost. Bybit answers with
a book some changes older than what it had sent, and sends those changes again:
what is held goes first, then that book and them, so the tape holds them twice,
each time in a whole chain.

**A flagged change of a link** (`sequence_gap` from its adapter) still serves
the merged book when its ids say why it was flagged: they name a row that link
never had. One flagged though its ids follow may lack levels its adapter could
not name, so it serves no book, and `asks` has that link's topic taken again.
Where ids are one apart (`consecutive`) they alone say what follows, and a change
must say by itself what it changes.

What is written keeps the receive stamp of its first arrival; the segment writer
moves it forward where it lands behind a later one. A whole book older than the
tape's last is not written: it would take a reader back.

Memory. A row one link has brought and the other has not is remembered by its
key until the other brings it, `MEMORY_SECONDS` at least and twice that at most,
and `2 * MEMORY_ROWS` of a stream at most: about 200 bytes each, so a
connection's bursts cost kilobytes and a leg that is down costs what the other
brings in half a minute. Rows are held whole for `HOLD_SECONDS` at most.

What this cannot do. A row no link delivered is lost. A row the venue left out
of one open connection is a gap only a book's ids show, and only a book waits
for the other link's copy; any other row's lands where it arrives. A link that
lags the other by more than `HOLD_SECONDS` while that one reconnects may land
its rows late. One that lags by more than the memory is taken to repeat what the
other brought, by the venue's stamps; a ticker without one (Hyperliquid's) is
then written twice. A venue that cuts its book's changes differently for each
connection (Lighter does, Hyperliquid now and then) has chains that meet only by chance:
the tape follows one link, and when that one drops, the other's book is taken
again, a round trip of changes. A ticker known by its content alone, that one link
missed and that comes back word for word within `SEAM_NS` of the tape's last, is
taken for the copy still owed.

Measured on 2027-01-01, about a minute of two links each: Bybit, Binance and OKX
send both the same messages (OKX 14,705 trades of 14,705). So do Bitget and
Hyperliquid but for 2 % of `books1`, `bbo` and contexts, which each connection
thins for itself. Lighter sends both the same prints, cuts the book for each
apart (1 % of its updates end at the same id) and samples its ticker for each.
Bitget and Lighter stamp a ticker by connection. A `redundancy.legs[].only` in `status.json` that keeps
growing while both are up says a venue has changed.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Mapping
from typing import Any, NamedTuple

from market_tape.registry import CHAIN_CONSECUTIVE, CHAIN_SNAPSHOT_LANE
from market_tape.schema import KIND_BOOK_DELTA, KIND_BOOK_SNAPSHOT, KIND_KLINE, KIND_LIQUIDATION, KIND_TICKER, KIND_TRADE

__all__ = ["HOLD_SECONDS", "MEMORY_ROWS", "MEMORY_SECONDS", "Book", "Merger", "Rows", "Side", "Topics"]

#: How long a row waits for the link that may still owe the one before it. The
#: two links' lags differ by milliseconds, seconds on a venue's worst days.
HOLD_SECONDS = 5.0
#: How long a row only one link has brought is remembered, at least, and how
#: many of one stream are, past which the oldest go sooner.
MEMORY_SECONDS = 15.0
MEMORY_ROWS = 4_096
#: A book whose ids went back is a venue restart only when its stamp is this far
#: past the book's: a whole book may be a little older than the changes beside it.
RESTART_NS = 1_000_000_000
#: An hour's whole ticker takes its place once the other link has brought
#: anything the venue sent this much later: what that link still owes is behind it.
SEAM_NS = 50_000_000

HOUR_NS = 3_600 * 1_000_000_000
_HOLD_NS = int(HOLD_SECONDS * 1e9)
_MEMORY_NS = int(MEMORY_SECONDS * 1e9)
_NEVER = 1 << 63

Row = dict[str, Any]


class Topics(NamedTuple):
    """What the venue calls a row's stream: its topics, and whether a subscribe
    anchors them (`VenueAdapter.anchored_topics`) or a REST lane does (`rest_based_topics`);
    and whether the venue's tickers are known by content alone (`VenueSpec.ticker_by_content`)."""

    names: tuple[str, ...]
    anchored: bool
    rest_based: bool
    by_content: bool = False


class Leg:
    """One of a topic's two connections, whichever connection that is now."""

    __slots__ = ("index", "sign", "first", "repeats")

    def __init__(self, index: int) -> None:
        self.index = index
        #: What a row of this leg adds to its key's account (`Rows.seen`).
        self.sign = -1 if index else 1
        #: Rows this leg brought first, and rows it brought that the tape had.
        self.first = 0
        self.repeats = 0


class Link:
    """One open connection."""

    __slots__ = ("ident", "leg", "topics", "any", "since", "sides")

    def __init__(self, ident: int, leg: Leg) -> None:
        self.ident = ident
        self.leg = leg
        #: The topics it carries: when each was last subscribed (monotonic), how many
        #: answers that makes, and whether it had the topic before; None for one it
        #: carried before anything here was known.
        self.topics: dict[str, tuple[int, int, bool] | None] = {}
        #: Nobody said what it carries: it is taken to carry any topic, all of them
        #: subscribed as `since` has it where it is known to be a new one.
        self.any = False
        self.since: tuple[int, int, bool] | None = None
        #: Its place in each stream it has brought a row of, by the stream's `what` and then symbol.
        self.sides: dict[Any, dict[str, Side]] = defaultdict(dict)

    def carries(self, names: Iterable[str]) -> bool:
        return self.any or any(name in self.topics for name in names)

    def subscribed(self, names: Iterable[str]) -> tuple[int, int, bool] | None:
        """What `topics` says of the last of `names` it subscribed."""

        return max((found for found in map(self.topics.get, names) if found is not None), default=self.since)


class Held:
    """A row that waits for its place."""

    __slots__ = ("row", "key", "mono", "previous", "snapshot", "own", "epoch", "usable")

    def __init__(
        self, row: Row, key: Any, mono: int, previous: int = 0, snapshot: bool = False, own: bool = False, epoch: int = 0, usable: bool = True
    ) -> None:
        self.row = row
        #: The key in a `Rows`; the update id in a `Book`.
        self.key = key
        self.mono = mono
        self.previous = previous
        self.snapshot = snapshot
        #: The whole book a subscribe of ours brought, rather than one the venue sent of itself.
        self.own = own
        self.epoch = epoch
        self.usable = usable


class Side:
    """One connection's place in one stream."""

    __slots__ = (
        "stream", "leg", "link", "live", "held", "due", "level", "level_from", "fresh_until",
        "meters", "slow", "position", "stamp", "sent", "at", "epoch", "unsure", "flagged", "usable", "asked",
    )

    def __init__(self, stream: Rows | Book, link: Link) -> None:
        self.stream = stream
        self.leg = link.leg
        self.link = link
        self.live = True
        self.held: deque[Held] = deque()
        #: Whole books or tickers its subscribes have yet to bring.
        self.due = 0
        #: In a `Rows`: every row it brings is the next or a repeat.
        self.level = True
        #: Before this it cannot be: a topic taken again on an open link has a hole ahead of it.
        self.level_from = 0
        #: Until when a link just subscribed may be ahead of rows another still owes.
        self.fresh_until = 0
        #: The caller's: what it counts this link's frames of this stream under.
        self.meters: Any = None
        # In a `Book`: the id of the last row received and the numbering it belongs
        # to; the newest stamp among rows that were held; while some are, the
        # `(numbering, id)` of the last one that was written, dropped or a repeat;
        # and `Book.sent`, of the whole books this link has brought.
        self.position: int | None = None
        self.stamp = 0
        self.at: tuple[int, int | None] = (0, None)
        self.sent = (0, -1, 0)
        self.epoch = 0
        #: It is unsure or flagged: each of its rows goes the long way.
        self.slow = True
        #: No row has shown yet that its numbering is the book's.
        self.unsure = True
        #: Its adapter flags its changes; whether they serve all the same; the topic was asked for again.
        self.flagged = False
        self.usable = True
        self.asked = False


def _event_stamp(row: Mapping[str, Any]) -> int:
    return row["exchange_ts_ns"] or row["exchange_system_ts_ns"]


# A key of several parts is their 64-bit hash: one number a row to keep, and to
# let go of, where a ticker's values are a dozen objects gone from the caches.


def _trade_key(row: Mapping[str, Any]) -> int:
    return hash((_event_stamp(row), row["side"], row["price"], row["qty"]))


def _liquidation_key(row: Mapping[str, Any]) -> int:
    return hash((_event_stamp(row), row["position_side"], row["qty"], row["bankruptcy_price"]))


def _ticker_key(row: Mapping[str, Any]) -> int:
    values = row["values"]
    return hash((row["exchange_system_ts_ns"], row["cross_sequence"], *values, *values.values()))


def _ticker_content(row: Mapping[str, Any]) -> int:
    values = row["values"]
    return hash((row["cross_sequence"], *values, *values.values()))


def _kline_key(row: Mapping[str, Any]) -> int:
    return hash((row["exchange_system_ts_ns"], row["start_ms"], row["confirmed"], row["close"], row["volume"]))


def _book_stamp(row: Mapping[str, Any]) -> int:
    return row["exchange_engine_ts_ns"] or row["exchange_system_ts_ns"]


#: By row kind: the venue's own id, if it has one, and what makes two rows one
#: message where that is blank; the venue's stamp, and the one for where that is
#: 0; and whether each row is a fact of its own. A ticker or a whole book is a
#: state: a late one would take a reader back to values since replaced.
_KINDS: Mapping[str, tuple[str, Callable[[Mapping[str, Any]], int], tuple[str, str], bool]] = {
    KIND_TRADE: ("trade_id", _trade_key, ("exchange_system_ts_ns", "exchange_ts_ns"), True),
    KIND_LIQUIDATION: ("", _liquidation_key, ("exchange_system_ts_ns", "exchange_ts_ns"), True),
    KIND_TICKER: ("", _ticker_key, ("exchange_system_ts_ns", "exchange_system_ts_ns"), False),
    KIND_KLINE: ("", _kline_key, ("exchange_system_ts_ns", "exchange_system_ts_ns"), False),
    KIND_BOOK_SNAPSHOT: ("update_id", _book_stamp, ("exchange_engine_ts_ns", "exchange_system_ts_ns"), False),
}


class Rows:
    """Rows that say nothing of the row before: every kind but a book of changes."""

    __slots__ = (
        "merger", "what", "symbol", "names", "id_field", "content", "stamped", "unstamped", "facts", "anchored", "book", "sides", "seen", "older", "turn_at",
        "floor", "floor_next", "begun", "tail", "order", "tail_order", "tail_mono",
        "anchor_hour", "awaited", "awaited_until", "answer", "waiting", "holding", "written", "like", "by_content", "said",
    )

    def __init__(self, merger: Merger, ident: tuple[Any, str], names: tuple[str, ...], kind: str, anchored: bool, by_content: bool) -> None:
        self.merger = merger
        self.what, self.symbol = ident
        self.names = names
        self.id_field, self.content, (self.stamped, self.unstamped), self.facts = _KINDS[kind]
        self.by_content = by_content and kind == KIND_TICKER
        #: What the last row written says, where that is all a row is known by.
        self.said: Any = None
        if self.by_content:
            self.content = _ticker_content
        #: A subscribe brings the whole ticker, and one an hour is written.
        self.anchored = anchored and kind == KIND_TICKER
        self.book = kind == KIND_BOOK_SNAPSHOT
        self.sides: dict[int, Side] = {}
        #: By key, how many more times leg 0 has brought a row than leg 1; level is
        #: forgotten. Two generations, so a key is kept one whole turn at least.
        self.seen: dict[Any, int] = {}
        self.older: dict[Any, int] = {}
        self.turn_at = 0
        #: The newest venue stamp written before `older` began, and before `seen` did.
        self.floor = 0
        self.floor_next = 0
        #: The last row written, by what is asked of it: its venue stamp, its place
        #: in the venue's order where a state has one, its receive stamps. Not the
        #: row: one a stream, freed long after the caches let go of it, costs more than the merge.
        self.begun = False
        self.tail = 0
        self.order = "update_id" if self.book else "cross_sequence" if kind == KIND_TICKER else None
        self.tail_order = 0
        self.tail_mono = 0
        self.anchor_hour = -1
        #: The link whose whole ticker is on its way, the ticker once it is here
        #: and the other link is still behind it, and the rows held for it.
        self.awaited: Side | None = None
        self.awaited_until = 0
        self.answer: Row | None = None
        self.waiting: list[tuple[Side, Row, int]] = []
        #: Some link's rows are held.
        self.holding = False
        #: The key of the row taken last (a `Book`'s: its id); and a row of what all of the stream's are alike in.
        self.written: Any = 0
        self.like: list[Row] = []

    def side(self, link: Link) -> Side:
        side = self.sides[link.ident] = Side(self, link)
        subscribed = link.subscribed(self.names)
        if subscribed is not None:
            at, answers, again = subscribed
            side.level = False
            side.fresh_until = at + _HOLD_NS
            if self.anchored:
                side.due = answers
            elif again:
                side.level_from = side.fresh_until
        return side

    # ------------------------------------------------------------- the rows

    def take(self, side: Side, row: Row, mono: int, out: list[Row]) -> bool:
        """Whether `row` is to be written now and nothing else is; what is to be written otherwise goes to `out`."""

        if mono >= self.turn_at:
            self._turn(mono)
        if side.due and row["message_type"] == "snapshot":
            self._answer(side, row, mono, out)
            return False
        field = self.id_field
        self.written = key = field and row[field] or self.content(row)
        seen = self.seen
        account = seen.get(key)
        if account is None and self.older:
            account = self.older.pop(key, None)
            if account is not None:
                seen[key] = account
        leg = side.leg
        sign = leg.sign
        if account is not None and self.by_content and account * sign < 0 and self._said_again(row, key):
            del seen[key]
            account = None
        if account is not None and account * sign < 0:
            # The other leg has brought it once more than this one.
            if account + sign:
                seen[key] = account + sign
            else:
                del seen[key]
            leg.repeats += 1
            if not side.level:
                self._found_level(side, mono, out)
            return False
        stamp = row[self.stamped] or row[self.unstamped]
        if stamp <= self.floor and stamp and self.merger.carried(self.names, leg):
            # This link is so far behind that what the other brought then is forgotten.
            leg.repeats += 1
            return False
        if not side.level or self.holding or self.awaited is not None:
            self._place(side, row, key, mono, out)
            return False
        if self.book and self.begun and self._older(row):
            return False
        self.begun = True
        self.tail = stamp
        if self.order is not None:
            self.tail_order = row[self.order]
        self.tail_mono = mono
        self.said = key
        seen[key] = sign if account is None else account + sign
        leg.first += 1
        if len(seen) > MEMORY_ROWS:
            self._turn(mono)
        return True

    def _said_again(self, row: Row, key: Any) -> bool:
        """Whether the venue is back at a state the tape has left, rather than this the copy
        still owed of it: two links' stamps of one push are not `SEAM_NS` apart."""

        return key != self.said and self.stamp(row) > self.tail + SEAM_NS

    def again(self, link: int, keys: Any) -> Side | None:
        """`link` brings a frame the other leg brought first, all of whose rows
        were written: `take` of each, without the rows, by what `written` was
        of each. None where the short way does not hold, and nothing is changed."""

        side = self.sides.get(link)
        if side is None or not side.level or self.holding or self.awaited is not None:
            return None
        seen, owed = self.seen, -side.leg.sign
        if type(keys) is not list:
            if seen.get(keys) != owed:
                return None
            del seen[keys]
            side.leg.repeats += 1
            return side
        if len(set(keys)) < len(keys) or any(seen.get(key) != owed for key in keys):
            return None
        for key in keys:
            del seen[key]
        side.leg.repeats += len(keys)
        return side

    def _turn(self, mono: int) -> None:
        self.older, self.seen = self.seen, {}
        self.floor, self.floor_next = self.floor_next, self.tail
        self.turn_at = mono + _MEMORY_NS

    def _write(self, side: Side, row: Row, key: Any, out: list[Row]) -> None:
        self.seen[key] = self.seen.get(key, 0) + side.leg.sign
        side.leg.first += 1
        self._append(row, out)

    def key(self, row: Row) -> Any:
        return self.id_field and row[self.id_field] or self.content(row)

    def stamp(self, row: Row) -> int:
        return row[self.stamped] or row[self.unstamped]

    def _append(self, row: Row, out: list[Row]) -> None:
        self.begun = True
        self.tail = self.stamp(row)
        if self.order is not None:
            self.tail_order = row[self.order]
        self.tail_mono = row["local_receive_mono_ns"]
        if self.by_content:
            self.said = self.content(row)
        out.append(row)

    def _place(self, side: Side, row: Row, key: Any, mono: int, out: list[Row]) -> None:
        """A row the tape has not, where the short way does not hold."""

        if self.awaited is not None:
            self.waiting.append((side, row, mono))
            if self.answer is not None and side.leg is not self.awaited.leg and not self._holds(self.answer, row):
                self.settle(out)
            return
        fresh = mono < side.fresh_until
        others = [other for other in self.sides.values() if other.held and other is not side and not other.level]
        for other in others:
            found = next((at for at, held in enumerate(other.held) if held.key == key), None)
            if found is not None:
                self._met(side, other, found, mono, out)
                return
        if not side.level and fresh and self.merger.carried(self.names, side.leg):
            side.held.append(Held(row, key, mono))
            self._note_held()
            return
        if side.level and self.book and self.begun and self._older(row):
            return
        early = self._gone(self.stamp(row))
        if side.level and not self.facts:
            early = []
        early.append([(side, held) for held in side.held])
        side.held.clear()
        side.level = True
        self._note_held()
        for one, held in self._in_turn(early):
            self._put(one, held, out)
        self._write(side, row, key, out)

    def _gone(self, stamp: int) -> list[list[tuple[Side, Held]]]:
        """Taken off the links that are gone: what each brought, and no other did, stamped before `stamp`."""

        found = []
        for side in self.sides.values():
            if not side.live and side.held:
                before = []
                while side.held and self.stamp(side.held[0].row) < stamp:
                    before.append((side, side.held.popleft()))
                found.append(before)
        return found

    def _in_turn(self, queues: Iterable[list[tuple[Side, Held]]]) -> list[tuple[Side, Held]]:
        """Several links' held rows as the venue sent them, each link's own order kept."""

        left = [deque(queue) for queue in queues if queue]
        found = []
        while left:
            first = min(left, key=lambda queue: (self.stamp(queue[0][1].row), queue[0][1].mono))
            found.append(first.popleft())
            if not first:
                left.remove(first)
        return found

    def _met(self, side: Side, other: Side, found: int, mono: int, out: list[Row]) -> None:
        """`side` brings the row that `other` holds at `found`: both are level
        from here on, but for one whose hole is still to come."""

        theirs = [(other, held) for held in other.held]
        mine = [(side, held) for held in side.held]
        shared = theirs[found][1]
        before = theirs[:found]
        other.held.clear()
        side.held.clear()
        early = self._gone(self.stamp(shared.row))
        if self.facts:
            early += [before, mine]
        elif side.level:
            early = []
        else:
            # Neither was level: the one with more pushes ahead of the row they share came first.
            early.append(max(mine, before, key=lambda queue: sum(held.key is not None for _, held in queue)))
        side.level = side.level or mono >= side.level_from
        other.level = mono >= other.level_from
        if not other.level:
            other.held.extend(held for _, held in theirs[found + 1 :])
        self._note_held()
        for one, held in self._in_turn(early):
            if not self.facts or self.stamp(held.row) > self.floor:
                self._put(one, held, out)
        self._write(other, shared.row, shared.key, out)
        if side.leg is not other.leg:
            account = self.seen.pop(shared.key) + side.leg.sign
            if account:
                self.seen[shared.key] = account
        side.leg.repeats += 1
        if other.level:
            for _, held in theirs[found + 1 :]:
                self._put(other, held, out)

    def _put(self, side: Side, held: Held, out: list[Row]) -> None:
        """A held row let go: written, unless the tape has it by now."""

        if held.key is None:
            if not self.begun or not self._before(held.row, self.tail_order, self.tail):
                self._write_answer(held.row, out)
            return
        for seen in (self.seen, self.older):
            account = seen.get(held.key, 0)
            if account * side.leg.sign < 0:
                seen[held.key] = account + side.leg.sign
                if not seen[held.key]:
                    del seen[held.key]
                side.leg.repeats += 1
                return
        self._write(side, held.row, held.key, out)

    def _found_level(self, side: Side, mono: int, out: list[Row]) -> None:
        """`side` has brought a row the tape has. What it brought before that one
        the other link did not: a trade is written now, unless it is older than
        the memory and may be a repeat; a state has been replaced since."""

        held = list(side.held)
        side.held.clear()
        side.level = mono >= side.level_from
        self._note_held()
        if self.facts:
            for one in held:
                if self.stamp(one.row) > self.floor:
                    self._put(side, one, out)

    def _release(self, side: Side, out: list[Row]) -> None:
        """What `side` holds is next, as far as anyone can tell now."""

        held = list(side.held)
        side.held.clear()
        side.level = True
        self._note_held()
        for one in held:
            self._put(side, one, out)

    def _note_held(self) -> None:
        for ident in [ident for ident, side in self.sides.items() if not side.live and not side.held]:
            del self.sides[ident]
        until = min((side.held[0].mono for side in self.sides.values() if side.held), default=_NEVER)
        self.holding = until != _NEVER
        if self.holding:
            self.merger.hold(self, until + _HOLD_NS)

    # ---------------------------------------------------- a subscribe's answer

    def _answer(self, side: Side, row: Row, mono: int, out: list[Row]) -> None:
        """The whole ticker a subscribe of ours brought."""

        if self.awaited is not None and self.awaited is not side:
            self.waiting.append((side, row, mono))
            return
        side.due -= 1
        if self.awaited is side:
            if self.begun and not self._behind(row):
                # An earlier subscribe's, late: the tape stood past it as this one went out.
                if not side.due:
                    self.settle(out)
                return
            self.answer = row
            passed = any(one.leg is not side.leg and not self._holds(row, held) for one, held, _ in self.waiting)
            if passed or not self.merger.carried(self.names, side.leg):
                self.settle(out)
            elif self not in self.merger.seams:
                self.merger.seams.append(self)
            return
        side.level = False
        side.fresh_until = mono + _HOLD_NS
        if not self.begun or not self.merger.carried(self.names, side.leg):
            self._release(side, out)
            self._write_answer(row, out)
        else:
            side.held.append(Held(row, None, mono))
            self._note_held()

    def passed(self, link: Link, sent_ns: int) -> bool:
        """Whether `link`, now at `sent_ns`, has nothing left from before the awaited ticker."""

        assert self.awaited is not None and self.answer is not None
        return (
            link.leg is not self.awaited.leg and sent_ns > self.stamp(self.answer) + SEAM_NS and link.carries(self.names)
        )

    def settle(self, out: list[Row]) -> None:
        """The awaited ticker takes its place among the rows held for it."""

        if self in self.merger.seams:
            self.merger.seams.remove(self)
        side, answer, waiting = self.awaited, self.answer, self.waiting
        self.awaited, self.answer, self.waiting = None, None, []
        assert side is not None
        if answer is None:
            for one, row, mono in waiting:
                self._retake(one, row, mono, out)
            return
        for one, row, mono in waiting:
            if self._holds(answer, row):
                self._retake(one, row, mono, out)
        self._write_answer(answer, out)
        side.level = False
        side.fresh_until = answer["local_receive_mono_ns"] + _HOLD_NS
        for one, row, mono in waiting:
            if not self._holds(answer, row):
                self._retake(one, row, mono, out)

    def _retake(self, side: Side, row: Row, mono: int, out: list[Row]) -> None:
        if self.take(side, row, mono, out):
            out.append(row)

    def _older(self, row: Row) -> bool:
        """Whether a whole book has been replaced already: one link brought the next before the other brought this."""

        return row["update_id"] < self.tail_order and self.stamp(row) <= self.tail

    def _holds(self, answer: Row, row: Row) -> bool:
        """Whether a whole ticker says already what `row` does."""

        return self._before(row, answer["cross_sequence"], self.stamp(answer))

    def _before(self, row: Row, order: int, stamp: int) -> bool:
        """Whether the venue sent a ticker no later than what stands at `order` and `stamp`."""

        if row["cross_sequence"] and order:
            return row["cross_sequence"] <= order
        return self.stamp(row) < stamp

    def _behind(self, answer: Row) -> bool:
        """Whether the tape stands no later than a whole ticker."""

        if answer["cross_sequence"] and self.tail_order:
            return self.tail_order <= answer["cross_sequence"]
        return self.tail < self.stamp(answer)

    def _write_answer(self, row: Row, out: list[Row]) -> None:
        self.anchor_hour = row["local_receive_ts_ns"] // HOUR_NS
        self._append(row, out)

    def _anchor_due(self, wall_ns: int) -> bool:
        return self.merger.hourly and wall_ns // HOUR_NS != self.anchor_hour

    def taking(self, link: Link, wall_ns: int, mono: int) -> None:
        side = self.sides.get(link.ident)
        if side is None:
            side = link.sides[self.what][self.symbol] = self.side(link)
        elif self.anchored:
            side.due += 1
        else:
            side.level = False
            side.level_from = side.fresh_until = mono + _HOLD_NS
        if self.anchored and self.awaited is None and self.begun and self._anchor_due(wall_ns):
            self.awaited, self.awaited_until = side, mono + _HOLD_NS
            self.merger.hold(self, self.awaited_until)

    # ------------------------------------------------------- links and time

    def ended(self, side: Side, mono: int, out: list[Row]) -> None:
        side.live = False
        if self.awaited is not None and (self.awaited is side or not self.merger.carried(self.names, self.awaited.leg)):
            if self.answer is not None or self.awaited is side:
                self.settle(out)
        if not side.held:
            # Settling the hour's ticker may have let a dead link's place go already.
            self.sides.pop(side.link.ident, None)
        self._let_go(out)

    def _let_go(self, out: list[Row]) -> None:
        """Whatever is held goes out once no link can settle its place: none is
        level, and no two that are open can meet."""

        holding = [side for side in self.sides.values() if side.held]
        live = [side for side in self.sides.values() if side.live]
        if not holding or any(side.level for side in live):
            return
        carriers = {link.leg.index for link in self.merger.open.values() if link.carries(self.names)}
        if len(carriers) > 1 or (carriers and not any(side.live for side in holding)):
            return
        queues = [[(side, held) for held in side.held] for side in holding]
        for side in holding:
            side.held.clear()
            side.level = True
        self._note_held()
        for side, held in self._in_turn(queues):
            self._put(side, held, out)

    def expire(self, mono: int, out: list[Row]) -> int:
        """Let go of what has waited long enough; when the next has, or `_NEVER`."""

        if self.awaited is not None and mono >= self.awaited_until:
            self.settle(out)
        for side in [side for side in self.sides.values() if side.held]:
            if mono < side.held[0].mono + _HOLD_NS:
                continue
            passed = not self.facts and self.tail_mono > side.held[0].mono
            quiet = all(held.key is None for held in side.held) and self.merger.carried(self.names, side.leg)
            if passed or quiet:
                # The other link goes on without these, so the tape has said since what they
                # say; or a whole ticker came and no change after it, so it has already.
                side.held.clear()
                side.level = True
                self._note_held()
            else:
                self._release(side, out)
        until = min((side.held[0].mono + _HOLD_NS for side in self.sides.values() if side.held), default=_NEVER)
        return min(until, self.awaited_until) if self.awaited is not None else until


class Book:
    """One book of changes: the next row that chains, from whichever link has it."""

    __slots__ = (
        "merger", "what", "symbol", "names", "consecutive", "rest_based", "sides", "last", "cross", "epoch", "begun", "stamp", "sent",
        "based", "changes", "anchor_hour", "awaited", "awaited_until", "answer", "behind", "slow", "epoch_stamp",
        "written", "like",
    )

    def __init__(self, merger: Merger, ident: tuple[Any, str], names: tuple[str, ...], rest_based: bool) -> None:
        self.merger = merger
        self.what, self.symbol = ident
        self.names = names
        self.consecutive = merger.chain == CHAIN_CONSECUTIVE
        #: No link brings a whole book: a broken chain starts again at the next change.
        self.rest_based = rest_based
        self.sides: dict[int, Side] = {}
        self.last = 0
        self.cross = 0
        #: The venue's numbering, one more each time it starts its ids again, and the stamp it began with.
        self.epoch = 0
        self.epoch_stamp = 0
        #: A row is written, and the last one's stamp.
        self.begun = False
        self.stamp = 0
        #: The last whole book the venue sent of itself, `(numbering, id, how often)`:
        #: a message every link brings, and a quiet book's is sent again and again.
        self.sent = (0, -1, 0)
        self.based = False
        #: The venue sends changes, not a whole book in every push.
        self.changes = False
        self.anchor_hour = -1
        self.awaited: Side | None = None
        self.awaited_until = 0
        #: The awaited whole book, once it is here and waits for the changes before it.
        self.answer: Held | None = None
        #: The answer is older than what its own link brought before it.
        self.behind = False
        #: Something is held or awaited, or the book is broken: every row goes the long way.
        self.slow = True
        self.written = 0
        self.like: list[Row] = []

    def side(self, link: Link) -> Side:
        side = self.sides[link.ident] = Side(self, link)
        subscribed = link.subscribed(self.names)
        if subscribed is not None and not self.rest_based:
            side.fresh_until, side.due = subscribed[0] + _HOLD_NS, subscribed[1]
        return side

    # ------------------------------------------------------------- the rows

    def take(self, side: Side, row: Row, mono: int, out: list[Row]) -> bool:
        """Whether `row` is to be written now and nothing else is; what is to be written otherwise goes to `out`."""

        # Nearly every row: a change on a book with nothing held.
        if self.slow or side.slow or side.epoch != self.epoch or row["kind"] != KIND_BOOK_DELTA:
            self._take(side, row, mono, out)
            return False
        update = row["update_id"]
        last = self.last
        if self.consecutive:
            follows = update == last + 1
            if follows and row["sequence_gap"]:
                # Its adapter's flag is of no account where the ids alone say what follows what.
                row["sequence_gap"], row["previous_update_id"] = False, last
        else:
            follows = row["previous_update_id"] == last
            if row["sequence_gap"]:
                self._take(side, row, mono, out)
                return False
        if follows:
            side.position = self.last = self.written = update
            self.stamp = row["exchange_engine_ts_ns"] or row["exchange_system_ts_ns"]
            cross = row["cross_sequence"]
            if cross:
                if row["previous_cross_sequence"] != self.cross:
                    row["previous_cross_sequence"] = self.cross
                self.cross = cross
            side.leg.first += 1
            if update < last:
                self.epoch += 1  # a venue that starts its numbers again and names the row before
                self.epoch_stamp = self.stamp
                side.epoch = self.epoch
            return True
        if side.position <= update <= last:  # one that is not slow has brought a row
            side.position = update
            side.leg.repeats += 1
        else:
            self._take(side, row, mono, out)
        return False

    def again(self, link: int, update: int) -> Side | None:
        """`link` brings a change the other leg brought first, and that was
        written: `take` of it, without the row. None where the short way does
        not hold, and nothing is changed."""

        side = self.sides.get(link)
        if side is None or self.slow or side.slow or side.epoch != self.epoch:
            return None
        if not side.position <= update <= self.last:  # type: ignore[operator]  # one that is not slow has brought a row
            return None
        side.position = update
        side.leg.repeats += 1
        return side

    def _take(self, side: Side, row: Row, mono: int, out: list[Row]) -> None:
        snapshot = row["kind"] == KIND_BOOK_SNAPSHOT
        update, previous = row["update_id"], row["previous_update_id"]
        # A push on its way as the subscribe went out may be taken for its answer,
        # where every push is a whole book: the answer then says that push again.
        own = snapshot and (side.due > 0 or mono < side.fresh_until and update == side.position and not row["restart_snapshot"])
        if own and side.due:
            side.due -= 1
        if not side.held:
            side.at = side.epoch, side.position
        self._number(side, row, update, fresh=own or side.position is None)
        if not snapshot:
            self.changes = True
        if snapshot:
            side.flagged, side.usable, side.asked = False, True, False
        elif self.consecutive or not row["sequence_gap"]:
            side.flagged, side.usable = False, True
        elif not side.flagged:
            side.flagged = True
            # Its ids say why: they name a row this link never had. Else its adapter
            # could not read the change against the book it held.
            side.usable = self.rest_based or (previous != 0 and previous != side.position)
        side.position, side.stamp = update, _book_stamp(row)
        side.slow = side.unsure or side.flagged
        side.held.append(Held(row, update, mono, previous, snapshot, own, side.epoch, side.usable))
        self._advance(mono, out)

    def _number(self, side: Side, row: Row, update: int, *, fresh: bool) -> None:
        """Which numbering the row belongs to: the venue may start its ids again."""

        stamp = _book_stamp(row)
        if not self.begun:
            side.epoch, side.unsure = self.epoch, False
        elif fresh or (side.unsure and side.epoch != self.epoch):
            newer = stamp - self.stamp if update < self.last else 0
            side.epoch = self.epoch + 1 if newer > RESTART_NS else self.epoch
            side.unsure = 0 < newer <= RESTART_NS
        elif update < side.position or row["restart_snapshot"]:  # type: ignore[operator]  # fresh without one
            # One connection's ids go back when the venue starts them again; a
            # row the venue sent out of its order is no newer than the one before it.
            if row["restart_snapshot"] or stamp > max(side.stamp, self.stamp if side.epoch == self.epoch else self.epoch_stamp - 1):
                side.epoch += 1
        elif side.unsure and side.epoch == self.epoch:
            newer = stamp - self.stamp if update <= self.last else 0
            if newer > RESTART_NS:
                side.epoch += 1
            side.unsure = 0 < newer <= RESTART_NS

    # ------------------------------------------------------------ the order

    def _advance(self, mono: int, out: list[Row]) -> None:
        """Write every held row whose turn it is."""

        while True:
            if self.awaited is not None and self.answer is None:
                before = 0
                for held in self.awaited.held:
                    if held.own:
                        self.answer, self.behind = held, before > held.key
                        break
                    before = held.key
                else:
                    break
            ready: tuple[Side, Held] | None = None
            for side in self.sides.values():
                while side.held:
                    held = side.held[0]
                    verdict = self._judge(side, held)
                    if verdict is None:
                        self._drop(side)
                        continue
                    if verdict and (ready is None or held.mono < ready[1].mono):
                        ready = side, held
                    break
            if ready is None:
                if not any(side.held for side in self.sides.values()):
                    break
                if self._may_fill(mono):
                    break
                ready = self._first_past()
                if ready is None:
                    continue
                gap = not ready[1].snapshot
            else:
                gap = not self.based and not ready[1].snapshot
            ready[0].held.popleft()
            self._write(*ready, gap, out)
        for ident in [ident for ident, side in self.sides.items() if not side.live and not side.held]:
            del self.sides[ident]
        until = self._until()
        self.slow = until != _NEVER or not self.based
        if until != _NEVER:
            self.merger.hold(self, until)

    def _judge(self, side: Side, held: Held) -> bool | None:
        """Whether a link's oldest held row is the book's next: None when the
        tape is past it, False while that cannot be said."""

        if not self.begun:
            return True
        if held.epoch < self.epoch:
            return None
        # A link whose last row is the book's last brings the venue's next one,
        # whatever that is; but for a subscribe's answer, which is ours.
        here = self.epoch, self.last
        in_step = side.at == here and not held.own and (self.sent[:2] != here or side.sent[:2] == here and side.sent[2] >= self.sent[2])
        update = held.key
        if held.epoch > self.epoch:
            return in_step and (held.snapshot or held.previous == self.last)
        if held.snapshot:
            if in_step:
                return True
            if not self.based:
                return False
            # The answer waited for may be older than the book, whose changes since come again behind
            # it; one to a subscribe before it may not, nor one of a stream with nothing behind it.
            waited_for = held is self.answer and self.changes and not side.due
            if (update == self.last and held.own or update < self.last and waited_for) and self._anchor_due(held.row["local_receive_ts_ns"]):
                return True
            return None if update <= self.last else False
        chained = update == self.last + 1 if self.consecutive else held.previous == self.last and held.previous != 0
        if chained:
            # An answer behind the book, or behind what stands before it, has no place ahead of this.
            answer = self.answer
            past = answer is not None and not self.behind and answer.epoch == held.epoch and self.last <= answer.key < update
            return held.usable and not past
        return None if update <= self.last else False

    def _may_fill(self, mono: int) -> bool:
        """Whether an open link may still bring the row before the ones held."""

        if not self.based or mono >= self._until():
            return False
        for link in self.merger.open.values():
            if link.carries(self.names):
                side = self.sides.get(link.ident)
                if side is None or not side.held:
                    return True
        return False

    def _first_past(self) -> tuple[Side, Held] | None:
        """The row to go on from where no link has the next: the lowest one held.
        A change that overlaps the book, where a whole book is at hand to go on
        from, is dropped instead: the venue cuts its changes a link at a time."""

        side = min(
            (side for side in self.sides.values() if side.held),
            key=lambda side: (side.held[0].epoch, side.held[0].key, side.held[0].snapshot, side.held[0].mono),
        )
        held = side.held[0]
        overlaps = not self.consecutive and not held.snapshot and 0 < held.previous < self.last < held.key
        if overlaps and self.based and any(one.snapshot for other in self.sides.values() for one in other.held):
            self._drop(side)
            return None
        return side, held

    def _drop(self, side: Side) -> None:
        held = side.held.popleft()
        self._stand(side, held)
        if held is self.answer:
            self.awaited = self.answer = None
        if not held.own:
            side.leg.repeats += 1
        if not held.snapshot:
            if not held.usable and not side.asked and side.live and self.based:
                side.asked = True
                self.merger.asks.append((self.names[0], side.leg.index))

    def _write(self, side: Side, held: Held, gap: bool, out: list[Row]) -> None:
        row = held.row
        if held.snapshot:
            self.based = True
            self.anchor_hour = row["local_receive_ts_ns"] // HOUR_NS
        elif gap:
            self.based = self.rest_based
        if held.snapshot or self.consecutive:
            row["previous_update_id"] = self.last
        row["sequence_gap"] = gap
        if row["cross_sequence"]:
            row["previous_cross_sequence"] = self.cross
            self.cross = row["cross_sequence"]
        if held.key < self.last and held.epoch == self.epoch and self.begun and not held.snapshot:
            side.epoch = held.epoch = self.epoch + 1
        self.last = self.written = held.key
        self.stamp = _book_stamp(row)
        if held.epoch > self.epoch:
            self.epoch, self.epoch_stamp = held.epoch, self.stamp
        self.begun = True
        self._stand(side, held)
        if held.snapshot and not held.own:
            self.sent = side.sent
        if not held.own:
            side.leg.first += 1  # a subscribe's answer is this link's alone, and no row the other lacks
        if held is self.answer or (held.snapshot and self.awaited is side):
            self.awaited = self.answer = None
        out.append(row)

    def _stand(self, side: Side, held: Held) -> None:
        """`held` is behind `side`: written, dropped or a repeat."""

        side.at = held.epoch, held.key
        if held.snapshot and not held.own:
            side.sent = held.epoch, held.key, side.sent[2] + 1 if side.sent[:2] == side.at else 1

    # ------------------------------------------------------- links and time

    def _anchor_due(self, wall_ns: int) -> bool:
        return self.merger.hourly and wall_ns // HOUR_NS != self.anchor_hour

    def taking(self, link: Link, wall_ns: int, mono: int) -> None:
        side = self.sides.get(link.ident)
        if side is None:
            side = link.sides[self.what][self.symbol] = self.side(link)
        elif not self.rest_based:
            side.due += 1
        side.fresh_until = mono + _HOLD_NS
        if self.rest_based or self.awaited is not None or not self.begun:
            return
        if not self.based or self._anchor_due(wall_ns):
            self.awaited, self.awaited_until, self.answer = side, mono + _HOLD_NS, None
            self.slow = True
            self.merger.hold(self, self.awaited_until)

    def ended(self, side: Side, mono: int, out: list[Row]) -> None:
        side.live = False
        if self.awaited is side and self.answer is None and not any(held.own for held in side.held):
            self.awaited = None
        self._advance(mono, out)

    def _until(self) -> int:
        until = min((side.held[0].mono + _HOLD_NS for side in self.sides.values() if side.held), default=_NEVER)
        return min(until, self.awaited_until) if self.awaited is not None else until

    def expire(self, mono: int, out: list[Row]) -> int:
        if self.awaited is not None and self.answer is None and mono >= self.awaited_until:
            self.awaited = None
        self._advance(mono, out)
        return self._until()


class Merger:
    """Both legs' rows in, the tape's rows out."""

    def __init__(self, chain: str, topics: Callable[[Row], Topics], *, hourly: bool = True) -> None:
        self.chain = chain
        self.topics = topics
        #: One re-subscribed book and ticker an hour is written.
        self.hourly = hourly
        self.legs = (Leg(0), Leg(1))
        self.open: dict[int, Link] = {}
        #: By what they are of (a book its depth, 0 a whole one; candles their interval; else the kind) and symbol.
        self.streams: dict[tuple[Any, str], Rows | Book] = {}
        self.by_topic: dict[str, list[Rows | Book]] = {}
        #: Streams that hold rows, and when each has held them long enough; and the first of those.
        self.holds: dict[Rows | Book, int] = {}
        self.due = _NEVER
        #: Streams whose hour's whole ticker is here, and waits for the other link to come past it.
        self.seams: list[Rows] = []
        #: Whose row was taken last.
        self.side: Side | None = None
        #: Topics whose link brings changes nothing can apply: `(topic, leg)` to be subscribed again.
        self.asks: list[tuple[str, int]] = []

    # ------------------------------------------------------------- the links

    def opened(self, ident: int, leg: int) -> None:
        """A connection is open; `taking` says what it carries."""

        if ident not in self.open:
            self.open[ident] = Link(ident, self.legs[leg])

    def known(self, ident: int, leg: int, topics: Iterable[str] | None = None, *, new_ns: int | None = None) -> None:
        """A connection nobody said was opened. It carries `topics`, or, where
        nobody says that either, any. It is level with the tape, open since before
        anything here was known, unless `new_ns` says when it began."""

        if ident not in self.open:
            self.open[ident] = Link(ident, self.legs[leg])
            self.open[ident].any = True
            if new_ns is not None:
                self.open[ident].since = new_ns, 1, False
        link = self.open[ident]
        if topics is not None and link.any:
            link.any, link.since = False, None
            for name in topics:
                link.topics.setdefault(name, None)

    def taking(self, ident: int, topics: Iterable[str], wall_ns: int, mono_ns: int) -> None:
        """A subscribe of `topics` is about to go out on `ident`, after an unsubscribe where it has them."""

        link = self.open.get(ident)
        if link is None:
            return
        names = list(topics)
        for name in names:
            before = link.topics.get(name)
            link.topics[name] = mono_ns, before[1] + 1 if before else 1, link.any or name in link.topics
        for stream in dict.fromkeys(stream for name in names for stream in self.by_topic.get(name, ())):
            stream.taking(link, wall_ns, mono_ns)

    def left(self, ident: int, topics: Iterable[str], mono_ns: int) -> list[Row]:
        """`ident` no longer carries `topics`."""

        link = self.open.get(ident)
        if link is None:
            return []
        gone = set(topics)
        for name in gone:
            link.topics.pop(name, None)
        sides = [side for sides in link.sides.values() for side in sides.values() if gone.issuperset(side.stream.names)]
        return self._end(sides, mono_ns)

    def ended(self, ident: int, mono_ns: int) -> list[Row]:
        """A connection is gone, every row it brought taken."""

        link = self.open.pop(ident, None)
        return self._end([side for sides in link.sides.values() for side in sides.values()], mono_ns) if link is not None else []

    @staticmethod
    def _end(sides: Iterable[Side], mono_ns: int) -> list[Row]:
        found = []
        for side in sides:
            out: list[Row] = []
            del side.link.sides[side.stream.what][side.stream.symbol]
            side.stream.ended(side, mono_ns, out)
            found.append(out)
        return _interleaved(found)

    def carried(self, names: Iterable[str], leg: Leg) -> bool:
        """Whether the other leg has a connection open that carries any of `names`."""

        return any(link.leg is not leg and link.carries(names) for link in self.open.values())

    # -------------------------------------------------------------- the rows

    def take(self, ident: int, rows: list[Row], mono_ns: int) -> list[Row]:
        """The rows of one frame of connection `ident`: what goes on the tape
        now, which is `rows` itself where it is those and nothing else."""

        sides = self.open[ident].sides
        out: list[Row] = []
        direct = True
        side = None
        for row in rows:
            what = row.get("depth")
            if what is None:
                what = row.get("interval") or row["kind"]
            side = sides[what].get(row["symbol"])
            if side is None:
                side = self._begin(self.open[ident], what, row)
            if not side.stream.take(side, row, mono_ns, out):
                direct = False
            elif len(rows) > 1:
                out.append(row)
        self.side = side
        if direct:
            out = rows
        if self.seams:
            for row in rows:
                for seam in [seam for seam in self.seams if seam.passed(self.open[ident], row["exchange_system_ts_ns"])]:
                    out = out[:] if out is rows else out
                    seam.settle(out)
        return out

    def _begin(self, link: Link, what: Any, row: Row) -> Side:
        """A link's first row of a stream."""

        stream = self.streams.get((what, row["symbol"])) or self._stream((what, row["symbol"]), row["kind"], row)
        side = link.sides[what][stream.symbol] = stream.side(link)
        return side

    def _stream(self, key: Any, kind: str, row: Row) -> Rows | Book:
        names, anchored, rest_based, by_content = self.topics(row)
        stream: Rows | Book
        if kind == KIND_BOOK_DELTA or kind == KIND_BOOK_SNAPSHOT and (anchored or rest_based):
            stream = Book(self, key, names, rest_based or self.chain == CHAIN_SNAPSHOT_LANE)
        else:
            stream = Rows(self, key, names, kind, anchored, by_content)
        self.streams[key] = stream
        stream.like = [{name: row[name] for name in ("kind", "depth", "interval") if name in row}]
        for name in names:
            self.by_topic.setdefault(name, []).append(stream)
        return stream

    # ---------------------------------------------------------- what is held

    def hold(self, stream: Rows | Book, until: int) -> None:
        self.holds[stream] = until
        if until < self.due:
            self.due = until

    def expire(self, mono_ns: int) -> list[Row]:
        """What has waited `HOLD_SECONDS`; to be asked once `mono_ns` is at `due`."""

        found = []
        for stream in [stream for stream, until in self.holds.items() if until <= mono_ns]:
            out: list[Row] = []
            until = stream.expire(mono_ns, out)
            if until == _NEVER:
                del self.holds[stream]
            else:
                self.holds[stream] = until
            found.append(out)
        self.due = min(self.holds.values(), default=_NEVER)
        return _interleaved(found)

    def flush(self) -> list[Row]:
        """Everything held: nothing more comes."""

        found: list[Row] = []
        while self.holds:
            self.due = _NEVER
            found.extend(self.expire(_NEVER - 1))
        return found

    def status(self) -> list[dict[str, int]]:
        """Each leg's rows: the ones it brought first, the ones it brought again,
        and the ones the other leg never brought, those still on their way
        included. The whole book or ticker that answers a subscribe is none of them."""

        return [
            {"leg": leg.index, "first": leg.first, "repeats": leg.repeats, "only": max(0, leg.first - self.legs[1 - leg.index].repeats)}
            for leg in self.legs
        ]


def _interleaved(found: list[list[Row]]) -> list[Row]:
    """Several streams' rows as they were received, each stream's order kept."""

    found = [rows for rows in found if rows]
    if len(found) < 2:
        return found[0] if found else []
    stamped = []
    for rows in found:
        newest = 0
        for row in rows:
            newest = max(newest, row["local_receive_mono_ns"])
            stamped.append((newest, row))
    stamped.sort(key=lambda pair: pair[0])
    return [row for _, row in stamped]
