"""Two links of one topic merged into one tape (`market_tape.merge`).

A scripted venue sends its messages down two connections that drop, stall, lag
and come back at random, over many seeds. Whatever they do, as long as every
message reached the recorder by one of them, the tape is the one a single
connection that never dropped would have written: every message once, in the
venue's order, a book's chain unbroken, each row under its first arrival's
stamp. Beyond that, a tape that did lose messages to both says so and repeats
nothing. `LM_MERGE_SEEDS` runs more seeds.
"""

from __future__ import annotations

import os
import random
from dataclasses import dataclass, field
from typing import Any

import pytest

from market_tape import merge
from market_tape.merge import HOLD_SECONDS, Merger, Topics
from market_tape.registry import CHAIN_CONSECUTIVE, CHAIN_LINKED, CHAIN_SNAPSHOT_LANE, CHAIN_WHOLE
from market_tape.schema import (
    KIND_BOOK_DELTA,
    KIND_BOOK_SNAPSHOT,
    feed_of_row,
    kline_row,
    liquidation_row,
    ticker_row,
    trade_row,
    typed_book_row,
)

SEEDS = int(os.environ.get("LM_MERGE_SEEDS", "150"))
MS = 1_000_000
SECOND = 1_000 * MS
START = 1_800_000_000 * SECOND
#: An hour here, so a run of seconds turns several.
HOUR = 20 * SECOND
STAMPS = ("local_receive_ts_ns", "local_receive_mono_ns")
SYMBOL = "BTCUSDT"
BOOK, TOP, TRADES, TICKER, LIQUIDATIONS, CANDLES = "book.50", "book.1", "trades", "ticker", "liquidations", "kline.1m"
Row = dict[str, Any]


@pytest.fixture(autouse=True)
def short_hours(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(merge, "HOUR_NS", HOUR)


# ----------------------------------------------------------------- the venue


@dataclass
class Message:
    """One push of a topic: its place in the venue's order, when, and what it says."""

    topic: str
    at: int
    number: int
    rows: list[Row]


class Venue:
    """The venue's own sequence of one symbol's topics, and what a subscribe answers at any moment of it."""

    def __init__(self, rng: random.Random, chain: str, seconds: float, *, restarts: tuple[int, ...] = (), behind: int = 0) -> None:
        self.chain = chain
        #: How many changes old the book a subscribe brings may be; the venue then sends those again.
        self.behind = behind
        self.messages: dict[str, list[Message]] = {name: [] for name in (BOOK, TOP, TRADES, TICKER, LIQUIDATIONS, CANDLES)}
        self.books: list[tuple[int, int, dict[float, str]]] = []
        self.tickers: list[tuple[int, int, Row]] = []
        at = START
        update, cross, trade = rng.randint(50, 500), 10_000, 0
        book: dict[float, str] = {100.0 + n: "1" for n in range(5)}
        values = {"mark_price": "1", "open_interest": "1", "funding_rate": "0"}
        self.books.append((at - SECOND, update, dict(book)))
        self.tickers.append((at - SECOND, cross, dict(values)))
        end = at + int(seconds * SECOND)
        due = sorted(restarts)
        while at < end:
            # Bursts with several messages a millisecond, and quiet spells.
            at += rng.choice((0, 0, MS, 3 * MS, 20 * MS, 150 * MS, 900 * MS if rng.random() < 0.05 else 40 * MS))
            cross += 1
            topic = rng.choices((BOOK, TOP, TRADES, TICKER, LIQUIDATIONS, CANDLES), (8, 3, 3, 4, 1, 1))[0]
            sent = at // MS * MS
            if topic == BOOK:
                previous = update
                restart = bool(due) and at >= due[0]
                if restart:
                    due.pop(0)
                update = 1 if restart else update + (1 if chain == CHAIN_CONSECUTIVE else rng.randint(1, 9))
                price = 95.0 + rng.randint(0, 9)
                size = str(rng.choice((0, 1, 2, 3)))
                book.pop(price, None)
                if size != "0":
                    book[price] = size
                levels = [[str(price), size]] if not restart else [[str(p), s] for p, s in book.items()]
                rows = [self.book(sent, update, previous, levels, restart, cross)]
                self.books.append((at, update, dict(book)))
            elif topic == TOP:
                rows = [typed_book_row("v", SYMBOL, True, 1, 0, 0, sent, sent, [["1", str(cross)]], [], cross, 0, 0, 0, 0, False, False)]
            elif topic == TRADES:
                rows = []
                for _ in range(rng.randint(1, 3)):
                    trade += 1
                    rows.append(self.trade(sent, str(trade)))
            elif topic == TICKER:
                name = rng.choice(list(values))
                values[name] = str(rng.randint(1, 5))
                rows = [self.ticker(sent, cross, {name: values[name]}, "delta")]
                self.tickers.append((at, cross, dict(values)))
            elif topic == LIQUIDATIONS:
                # Two equal liquidations in one push are two.
                rows = [self.liquidation(sent, "1")] * rng.choice((1, 1, 2, 3)) + [self.liquidation(sent, "2")] * rng.choice((0, 1))
            else:
                rows = [
                    kline_row(venue="v", symbol=SYMBOL, interval="1m", local_receive_ts_ns=0, exchange_system_ts_ns=sent, start_ms=0,
                              end_ms=1, open=1.0, high=1.0, low=1.0, close=1.0, volume=float(cross), turnover=0.0, confirmed=False)
                ]
            messages = self.messages[topic]
            messages.append(Message(topic, at, len(messages), rows))

    def book(self, sent: int, update: int, previous: int, levels: list[list[str]], whole: bool, cross: int) -> Row:
        named = previous if self.chain != CHAIN_CONSECUTIVE and not whole else 0
        return typed_book_row("v", SYMBOL, whole, 50, 0, 0, sent, sent, levels, [], update, named, 0, cross, 0, whole and update == 1, False)

    @staticmethod
    def trade(sent: int, ident: str) -> Row:
        return trade_row(venue="v", symbol=SYMBOL, local_receive_ts_ns=0, exchange_ts_ns=sent, trade_id=ident, price="1", qty="1", side="Buy")

    @staticmethod
    def ticker(sent: int, cross: int, values: dict[str, str], how: str) -> Row:
        return ticker_row(venue="v", symbol=SYMBOL, local_receive_ts_ns=0, exchange_system_ts_ns=sent, message_type=how, values=values, cross_sequence=cross)

    @staticmethod
    def liquidation(sent: int, qty: str) -> Row:
        return liquidation_row(venue="v", symbol=SYMBOL, local_receive_ts_ns=0, exchange_system_ts_ns=sent, exchange_ts_ns=sent,
                               position_side="Buy", qty=qty, bankruptcy_price="1")

    def answer(self, topic: str, at: int) -> list[Row]:
        """What a subscribe that reaches the venue at `at` brings first."""

        if self.chain == CHAIN_SNAPSHOT_LANE:
            return []  # a subscribe there brings the next push
        sent = at // MS * MS
        if topic == BOOK:
            states = [state for state in self.books if state[0] <= at]
            place = max(0, len(states) - 1 - random.Random(at).randint(0, self.behind))
            stamp, update, book = states[place]
            row = self.book(stamp // MS * MS, update, 0, [[str(price), size] for price, size in sorted(book.items())], True, 1)
            return [row, *(change for message in self.messages[BOOK][place : len(states) - 1] for change in message.rows)]
        if topic == TICKER:
            _, cross, values = [state for state in self.tickers if state[0] <= at][-1]
            return [self.ticker(sent, cross, values, "snapshot")]
        if topic == TOP:
            before = [message for message in self.messages[TOP] if message.at <= at]
            return before[-1].rows if before else []
        return []


class Flags:
    """What an adapter knows of a book: its own link's row before, by which it flags a change."""

    def __init__(self, chain: str) -> None:
        self.chain = chain
        self.last, self.based = 0, False

    def reset(self) -> None:
        if self.chain == CHAIN_SNAPSHOT_LANE:
            self.last = 0

    def read(self, row: Row) -> Row:
        update = row["update_id"]
        if row["kind"] == KIND_BOOK_SNAPSHOT:
            gap, self.based = False, True
        elif self.chain == CHAIN_CONSECUTIVE:
            gap = not self.based or update != self.last + 1
            self.based = not gap
        else:
            gap = (self.chain == CHAIN_LINKED and not self.based) or row["previous_update_id"] != self.last
            self.based = not gap
        previous = self.last if self.chain == CHAIN_CONSECUTIVE or row["kind"] == KIND_BOOK_SNAPSHOT else row["previous_update_id"]
        self.last = update
        return {**row, "previous_update_id": previous, "sequence_gap": gap}


# ----------------------------------------------------------------- the links


@dataclass
class Connection:
    """One connection's life: subscribed at the venue at `opened`, cut at `cut`; `lag` its way here."""

    leg: int
    ident: int
    opened: int
    cut: int
    lag: list[tuple[int, int]]
    #: When this end asked for the anchored topics again.
    retakes: list[int] = field(default_factory=list)
    #: (topic, number) the venue never put on this connection.
    skipped: set[tuple[str, int]] = field(default_factory=set)

    def delay(self, at: int) -> int:
        return next((lag for since, lag in reversed(self.lag) if since <= at), 5 * MS)


ANCHORED = (BOOK, TOP, TICKER)


def topics_of(chain: str) -> Any:
    def of(row: Row) -> Topics:
        name = feed_of_row(row).replace(":", ".")
        return Topics((name,), chain != CHAIN_SNAPSHOT_LANE and name in ANCHORED, chain == CHAIN_SNAPSHOT_LANE and name == BOOK)

    return of


def script(venue: Venue, connections: list[Connection]) -> tuple[list[tuple[int, int, str, Any]], dict[tuple[str, int], list[int]]]:
    """Everything the recorder meets, in order: `(when, ident, what, detail)`;
    and when each of the venue's messages reached it, by each link that brought it."""

    events: list[tuple[int, int, int, str, Any]] = []
    arrived: dict[tuple[str, int], list[int]] = {}
    n = 0
    for link in connections:
        way = 2 * MS
        clock = link.opened + way
        names = list(venue.messages)
        n += 1
        events.append((link.opened - way, n, link.ident, "open", link.leg))
        n += 1
        events.append((link.opened - way, n, link.ident, "take", names))
        sends: list[tuple[int, int, str, int, list[Row]]] = []
        retaken = [asked + way for asked in link.retakes if asked + way < link.cut and venue.chain != CHAIN_SNAPSHOT_LANE]
        for asked in link.retakes:
            if venue.chain != CHAIN_SNAPSHOT_LANE:
                n += 1
                events.append((asked, n, link.ident, "take", list(ANCHORED)))
        for topic in names:
            for moment in [link.opened, *(retaken if topic in ANCHORED else [])]:
                rows = venue.answer(topic, moment)
                if rows:
                    sends.append((moment, 1, topic, -1, rows))
            for message in venue.messages[topic]:
                if message.at > link.opened and (topic, message.number) not in link.skipped:
                    sends.append((message.at, 0, topic, message.number, message.rows))
        sends.sort(key=lambda send: (send[0], send[1], send[3] if send[2] != "" else 0))
        for at, _, topic, number, rows in sends:
            clock = max(clock, at + link.delay(at))
            if clock > link.cut:
                break
            n += 1
            events.append((clock, n, link.ident, "rows", (topic, rows)))
            if number >= 0:
                arrived.setdefault((topic, number), []).append(clock)
        n += 1
        events.append((link.cut, n, link.ident, "end", None))
    events.sort(key=lambda event: event[:2])
    return [(at, ident, what, detail) for at, _, ident, what, detail in events], arrived


def run(venue: Venue, connections: list[Connection], *, hourly: bool = True) -> tuple[list[Row], Merger]:
    """The tape the merger writes of `connections`, each row's JSON-shaped dict as it left."""

    merger = Merger(venue.chain, topics_of(venue.chain), hourly=hourly)
    flags = [Flags(venue.chain), Flags(venue.chain)]
    legs: dict[int, int] = {}
    tape: list[Row] = []
    for at, ident, what, detail in script(venue, connections)[0]:
        if at >= merger.due:
            tape += merger.expire(at)
        if what == "open":
            legs[ident] = detail
            merger.opened(ident, detail)
        elif what == "take":
            if BOOK in detail:
                flags[legs[ident]].reset()
            merger.taking(ident, detail, at, at)
        elif what == "end":
            tape += merger.ended(ident, at)
        else:
            topic, rows = detail
            fresh = [{**row, "local_receive_ts_ns": at, "local_receive_mono_ns": at} for row in rows]
            if topic == BOOK:
                fresh = [flags[legs[ident]].read(row) for row in fresh]
            tape += merger.take(ident, fresh, at)
    tape += merger.flush()
    assert not merger.holds
    return tape, merger


def two_links(rng: random.Random, seconds: float, *, overlap: bool, stall: float = 0.0, retake: bool = True) -> list[Connection]:
    """A random life of two legs. With `overlap`, each outage of one leg lies
    well inside the other's life, so no message is lost to both."""

    end = START + int(seconds * SECOND)
    lives: list[list[tuple[int, int]]] = [[], []]
    guard = int((HOLD_SECONDS if stall else 0.6) * SECOND)
    if overlap:
        at, leg = START, rng.randint(0, 1)
        since = [START - 100 * MS, START - 50 * MS]
        while at < end:
            at += guard + rng.randint(0, 4 * SECOND)
            back = at + rng.randint(1 * MS, 3 * SECOND)
            if at >= end:
                break
            lives[leg].append((since[leg], at))
            since[leg] = back
            at = back
            leg = rng.randint(0, 1)
        for leg in (0, 1):
            lives[leg].append((since[leg], end + 60 * SECOND))
    else:
        for leg in (0, 1):
            at = START - rng.randint(1, 200) * MS
            while at < end:
                cut = at + rng.randint(200 * MS, 8 * SECOND)
                lives[leg].append((at, cut))
                at = cut + rng.randint(1 * MS, 3 * SECOND)
    connections = []
    for leg in (0, 1):
        for opened, cut in lives[leg]:
            lag, at = [], opened
            while at < min(cut, end):
                lag.append((at, rng.randint(1, 60) * MS if rng.random() < 0.9 or not stall else int(rng.uniform(0.1, stall) * SECOND)))
                at += rng.randint(50 * MS, 2 * SECOND)
            connections.append(Connection(leg, len(connections) + 1, opened, cut, lag))
    if retake:
        # Every hour, on each leg in turn, while the other is well up.
        for hour in range(int(seconds * SECOND) // HOUR + 1):
            for leg in (0, 1):
                asked = START + hour * HOUR + (HOUR // 2 if leg else 0) + rng.randint(100 * MS, 6 * SECOND)
                mine = next((link for link in connections if link.leg == leg and link.opened + SECOND < asked < link.cut - SECOND), None)
                other = any(link.leg != leg and link.opened + SECOND < asked < link.cut - guard - 2 * SECOND for link in connections)
                if mine is not None and other:
                    mine.retakes.append(asked)
    return sorted(connections, key=lambda link: link.opened)


# -------------------------------------------------------------- what is held


def bare(row: Row) -> Row:
    return {name: value for name, value in row.items() if name not in STAMPS}


def of_topic(tape: list[Row], topic: str) -> list[Row]:
    return [row for row in tape if feed_of_row(row).replace(":", ".") == topic]


def apply(book: dict[float, str], row: Row) -> dict[float, str]:
    found = {} if row["kind"] == KIND_BOOK_SNAPSHOT else dict(book)
    for price, size in row["bids"]:
        found.pop(float(price), None)
        if size != "0":
            found[float(price)] = size
    return found


def check_whole(venue: Venue, connections: list[Connection], tape: list[Row]) -> None:
    """The tape is the one a connection that never dropped would have written."""

    _, arrived = script(venue, connections)
    first = {key: min(times) for key, times in arrived.items()}
    since = min(link.opened for link in connections)
    for topic, messages in venue.messages.items():
        wanted = [message for message in messages if message.at > since]
        missing = [message.number for message in wanted if (topic, message.number) not in first]
        assert not missing, f"the script lost {topic} {missing[:3]} to both links"
        rows = [(row, first[topic, message.number]) for message in wanted for row in message.rows]
        mine = of_topic(tape, topic)
        if topic == BOOK:
            check_book(venue, mine, rows)
            continue
        if topic == TICKER:
            check_ticker(mine, rows)
            continue
        if topic == TOP:
            # A whole book a subscribe brought is a push the tape has, or the hour's first.
            kept, hour = [], -1
            for row in mine:
                repeated = kept and row["update_id"] == kept[-1]["update_id"]
                assert not repeated or row["local_receive_ts_ns"] // HOUR != hour, "one an hour is written again"
                hour = row["local_receive_ts_ns"] // HOUR
                if not repeated:
                    kept.append(row)
            before = [message for message in messages if message.at <= since]
            if kept and before and kept[0]["update_id"] == before[-1].rows[0]["update_id"]:
                kept.pop(0)
            assert [row["update_id"] for row in kept] == [row["update_id"] for row, _ in rows]
            continue
        assert [bare(row) for row in mine] == [bare(row) for row, _ in rows], topic
        assert [row["local_receive_ts_ns"] for row in mine] == [stamp for _, stamp in rows], f"{topic}: the first arrival's stamp"


def check_book(venue: Venue, mine: list[Row], rows: list[tuple[Row, int]]) -> None:
    changes = [row for row in mine if row["kind"] == KIND_BOOK_DELTA or row["restart_snapshot"]]
    own = [row for row, _ in rows]
    assert [(row["update_id"], row["bids"]) for row in changes] == [(row["update_id"], row["bids"]) for row in own]
    assert [row["local_receive_ts_ns"] for row in changes] == [stamp for _, stamp in rows]
    if venue.chain == CHAIN_SNAPSHOT_LANE:
        assert [row["sequence_gap"] for row in mine] == [True] + [False] * (len(mine) - 1), "the first change starts the chain"
        assert len(mine) == len(changes)
        return
    assert not any(row["sequence_gap"] for row in mine)
    assert mine[0]["kind"] == KIND_BOOK_SNAPSHOT
    book: dict[float, str] = {}
    last = None
    truth = {}
    for at, update, state in venue.books:
        truth.setdefault((update, at // MS * MS), state)
    hours = []
    for row in mine:
        if row["kind"] == KIND_BOOK_SNAPSHOT:
            if not row["restart_snapshot"]:
                assert last is None or row["update_id"] == last, "an anchor stands where the chain is"
                hours.append(row["local_receive_ts_ns"] // HOUR)
                if last is not None:
                    assert apply({}, row) == book, "and says what the chain built"
        elif venue.chain == CHAIN_CONSECUTIVE:
            assert row["update_id"] == last + 1 and row["previous_update_id"] == last
        else:
            assert row["previous_update_id"] == last
        book, last = apply(book, row), row["update_id"]
    assert book == venue.books[-1][2]
    assert len(hours) == len(set(hours)), "one anchor an hour"


def check_ticker(mine: list[Row], rows: list[tuple[Row, int]]) -> None:
    pushes = [row for row in mine if row["message_type"] == "delta"]
    assert [bare(row) for row in pushes] == [bare(row) for row, _ in rows]
    assert [row["local_receive_ts_ns"] for row in pushes] == [stamp for _, stamp in rows]
    values: Row = {}
    hours = []
    for row in mine:
        if row["message_type"] == "snapshot":
            assert not values or row["values"] == values, "a whole ticker stands where the pushes are"
            hours.append(row["local_receive_ts_ns"] // HOUR)
        values = {**values, **row["values"]}
    assert len(hours) == len(set(hours)), "one whole ticker an hour"


CHAINS = (CHAIN_CONSECUTIVE, CHAIN_LINKED, CHAIN_SNAPSHOT_LANE)


@pytest.mark.parametrize("chain", CHAINS)
def test_two_links_write_the_tape_one_perfect_link_would_have(chain: str) -> None:
    for seed in range(SEEDS):
        rng = random.Random(f"{chain}-{seed}")
        venue = Venue(rng, chain, 45.0)
        connections = two_links(rng, 45.0, overlap=True)
        tape, _ = run(venue, connections)
        try:
            check_whole(venue, connections, tape)
        except AssertionError as exc:
            raise AssertionError(f"seed {chain}-{seed}: {exc}") from exc


def restart_times(rng: random.Random, connections: list[Connection], seconds: float) -> tuple[int, ...]:
    """Three moments for the venue to number its book from 1 again, none while a subscribe is on its way."""

    asked = [link.opened for link in connections] + [moment for link in connections for moment in link.retakes]
    found: list[int] = []
    while len(found) < 3:
        at = START + rng.randint(1_000, int(seconds * 1_000)) * MS
        if not any(-120 * MS < moment - at < 1_500 * MS for moment in asked):
            found.append(at)
    return tuple(found)


@pytest.mark.parametrize("chain", CHAINS)
def test_a_link_that_lags_by_seconds_changes_nothing(chain: str) -> None:
    for seed in range(SEEDS // 2):
        rng = random.Random(f"{chain}-{seed}")
        connections = two_links(rng, 45.0, overlap=True, stall=4.0)
        venue = Venue(rng, chain, 45.0)
        tape, _ = run(venue, connections)
        try:
            check_whole(venue, connections, tape)
        except AssertionError as exc:
            raise AssertionError(f"seed {chain}-{seed}: {exc}") from exc


@pytest.mark.parametrize("chain", (CHAIN_CONSECUTIVE, CHAIN_LINKED))
def test_a_venue_that_numbers_its_book_again_is_followed(chain: str) -> None:
    for seed in range(SEEDS // 2):
        rng = random.Random(f"{chain}-{seed}")
        connections = two_links(rng, 45.0, overlap=True)
        venue = Venue(rng, chain, 45.0, restarts=restart_times(rng, connections, 44.0))
        tape, _ = run(venue, connections)
        try:
            check_whole(venue, connections, tape)
        except AssertionError as exc:
            raise AssertionError(f"seed {chain}-{seed}: {exc}") from exc


@pytest.mark.parametrize("chain", CHAINS)
def test_a_message_the_venue_drops_on_one_link_comes_from_the_other(chain: str) -> None:
    """Gaps inside a connection's life, on either leg and never the same message
    on both. A book's ids show the gap, so its order holds; a trade's do not, so
    one the link ahead never had lands when the other brings it."""

    for seed in range(SEEDS // 2):
        rng = random.Random(f"{chain}-{seed}")
        venue = Venue(rng, chain, 20.0)
        end = START + 100 * SECOND
        connections = [
            Connection(leg, leg + 1, START - (100 - 50 * leg) * MS, end, [(START, rng.randint(1, 60) * MS)]) for leg in (0, 1)
        ]
        for topic, messages in venue.messages.items():
            for message in messages:
                if message.number and rng.random() < 0.03:
                    # Two equal liquidations of one instant, each dropped on another link, are one to anybody.
                    link = connections[0] if topic == LIQUIDATIONS else rng.choice(connections)
                    link.skipped.add((topic, message.number))
        tape, merger = run(venue, connections)
        _, arrived = script(venue, connections)
        where = f"seed {chain}-{seed}"
        for topic in (TRADES, TICKER, LIQUIDATIONS, CANDLES):
            mine = [repr(bare(row)) for row in of_topic(tape, topic) if row.get("message_type") != "snapshot"]
            sent = [repr(bare(row)) for message in venue.messages[topic] for row in message.rows]
            assert sorted(mine) == sorted(sent), f"{where}: {topic}, each once"
        changes = [(message.rows[0], min(arrived[BOOK, message.number])) for message in venue.messages[BOOK]]
        check_book(venue, of_topic(tape, BOOK), changes)
        tops = [row["update_id"] for row in of_topic(tape, TOP)]
        assert tops == sorted(tops), f"{where}: no whole book behind a newer one"
        for leg, status in zip(connections, merger.status()):
            other = connections[1 - leg.leg]
            assert bool(status["only"]) == bool(other.skipped), f"{where}: the rows the other link never brought are told"


@pytest.mark.parametrize("chain", CHAINS)
def test_two_links_that_bring_everything_count_nothing_as_the_others_loss(chain: str) -> None:
    """`only` is what tells the owner whether a second link earns its keep, and
    whether the venue sends both the same: repeats left uncounted read as rows
    a link saved."""

    for seed in range(20):
        rng = random.Random(f"{chain}-{seed}")
        end = START + 100 * SECOND
        connections = [
            Connection(leg, leg + 1, START - (100 - 50 * leg) * MS, end, [(START, rng.randint(1, 60) * MS)]) for leg in (0, 1)
        ]
        _, merger = run(Venue(rng, chain, 20.0), connections)
        assert [status["only"] for status in merger.status()] == [0, 0], f"seed {chain}-{seed}"


@pytest.mark.parametrize("chain", CHAINS)
def test_messages_both_links_lost_are_told_and_nothing_is_written_twice(chain: str) -> None:
    gaps = 0
    for seed in range(SEEDS):
        rng = random.Random(f"lossy-{chain}-{seed}")
        venue = Venue(rng, chain, 45.0)
        connections = two_links(rng, 45.0, overlap=False)
        tape, _ = run(venue, connections)
        _, arrived = script(venue, connections)
        where = f"seed {chain}-{seed}"
        trades = [int(row["trade_id"]) for row in of_topic(tape, TRADES)]
        brought = [int(row["trade_id"]) for message in venue.messages[TRADES] if (TRADES, message.number) in arrived for row in message.rows]
        assert trades == brought, where
        prints = [bare(row) for message in venue.messages[LIQUIDATIONS] if (LIQUIDATIONS, message.number) in arrived for row in message.rows]
        assert [bare(row) for row in of_topic(tape, LIQUIDATIONS)] == prints, where
        gaps += check_chain(venue, of_topic(tape, BOOK), arrived, where)
    assert gaps or chain != CHAIN_SNAPSHOT_LANE, "the script never lost a change to both"


def check_chain(venue: Venue, mine: list[Row], arrived: dict[tuple[str, int], list[int]], where: str) -> int:
    """Every change a link brought is on the tape once, and the book is the
    venue's wherever the tape does not say that it lost its chain."""

    changes = [row["update_id"] for row in mine if row["kind"] == KIND_BOOK_DELTA]
    assert len(set(changes)) == len(changes) and changes == sorted(changes), where
    truth = {update: book for _, update, book in venue.books}
    covered = {message.rows[0]["update_id"] for message in venue.messages[BOOK] if (BOOK, message.number) in arrived}
    assert set(changes) <= covered, where
    book: dict[float, str] | None = None
    last = 0
    for row in mine:
        if row["kind"] == KIND_BOOK_SNAPSHOT:
            book = apply({}, row)
        elif row["sequence_gap"]:
            book = None
        else:
            follows = row["update_id"] == last + 1 if venue.chain == CHAIN_CONSECUTIVE else row["previous_update_id"] == last
            assert follows, f"{where}: {row['update_id']} after {last}"
            book = apply(book, row) if book is not None else None
        last = row["update_id"]
        assert book is None or book == truth[last], where
    if venue.chain != CHAIN_SNAPSHOT_LANE:
        assert covered - set(changes) <= {update for update in covered if update <= max(truth)}, where
    return sum(row["sequence_gap"] for row in mine[1:])


# ------------------------------------------------------------- case by case


def at(row: Row, ms: float) -> Row:
    ns = START + int(ms * MS)
    return {**row, "local_receive_ts_ns": ns, "local_receive_mono_ns": ns}


class Links:
    """Two links by hand: `bring(leg, ms, row...)` returns what goes on the tape."""

    def __init__(self, chain: str = CHAIN_CONSECUTIVE, *, hourly: bool = True) -> None:
        self.merger = Merger(chain, topics_of(chain), hourly=hourly)
        self.idents = [0, 0]
        self.next = 1

    def open(self, leg: int, ms: float, *topics: str) -> None:
        self.idents[leg] = self.next
        self.next += 1
        self.merger.opened(self.idents[leg], leg)
        self.take(leg, ms, *topics)

    def take(self, leg: int, ms: float, *topics: str) -> None:
        ns = START + int(ms * MS)
        self.merger.taking(self.idents[leg], topics, ns, ns)

    def bring(self, leg: int, ms: float, *rows: Row) -> list[Row]:
        ns = START + int(ms * MS)
        out = self.merger.expire(ns) if ns >= self.merger.due else []
        return out + self.merger.take(self.idents[leg], [at(row, ms) for row in rows], ns)

    def end(self, leg: int, ms: float) -> list[Row]:
        return self.merger.ended(self.idents[leg], START + int(ms * MS))


def change(update: int, previous: int = 0, *, gap: bool = False, ms: float = 0.0, price: str = "1") -> Row:
    stamp = START + int(ms * MS)
    return typed_book_row("v", SYMBOL, False, 50, 0, 0, stamp, stamp, [[price, "1"]], [], update, previous, 0, 0, 0, False, gap)


def whole(update: int, *, ms: float = 0.0, restart: bool = False) -> Row:
    stamp = START + int(ms * MS)
    return typed_book_row("v", SYMBOL, True, 50, 0, 0, stamp, stamp, [["1", "1"]], [], update, 0, 0, 0, 0, restart, False)


def ids(rows: list[Row]) -> list[Any]:
    return [row.get("trade_id") or (row["update_id"], row["sequence_gap"]) for row in rows]


def test_a_ticker_back_at_what_it_said_before_is_no_copy() -> None:
    """Lighter samples its ticker for each connection: one link alone may see a state, and the other
    see the venue come back to it. What tells the two from one push down both links is the time between."""

    merger = Merger(CHAIN_LINKED, lambda row: Topics(("ticker",), False, False, True))
    for leg in (0, 1):
        merger.opened(leg + 1, leg)
        merger.taking(leg + 1, ("ticker",), START, START)
    told = []
    for ms, leg, sent, mark in (
        (6_000, 0, 0, "1"), (6_003, 1, 3, "1"),  # one push, each link's stamp on it
        (7_000, 0, 1_000, "2"),  # link 0's alone
        (7_100, 0, 1_100, "3"), (7_101, 1, 1_098, "3"),
        (7_900, 1, 1_900, "2"),  # back at it, and link 1's alone
        (8_500, 1, 2_500, "4"), (8_501, 0, 2_499, "4"),
    ):
        row = at(Venue.ticker(START + sent * MS, 0, {"mark_price": mark}, "delta"), ms)
        told += [row["values"]["mark_price"] for row in merger.take(leg + 1, [row], START + ms * MS)]
    assert told == ["1", "2", "3", "2", "4"]


def test_equal_liquidations_are_counted_not_merged() -> None:
    links = Links()
    links.open(0, 0, LIQUIDATIONS)
    links.open(1, 0, LIQUIDATIONS)
    one = Venue.liquidation(START, "5")
    assert len(links.bring(0, 6_000, one, one)) == 2, "two equal ones in a push are two"
    assert links.bring(1, 6_001, one, one) == []
    assert len(links.bring(1, 6_002, one)) == 1, "a third the other link has yet to bring"
    assert links.bring(0, 6_003, one) == []


def test_a_new_link_waits_for_the_one_it_joined() -> None:
    links = Links()
    links.open(0, 0, TRADES)
    trades = [Venue.trade(START + n * MS, str(n)) for n in range(1, 9)]
    assert ids(links.bring(0, 1, trades[0])) == ["1"], "no other link carries it"
    links.open(1, 2, TRADES)
    assert links.bring(1, 5, trades[3]) == [], "2 and 3 are still on their way on the first link"
    written = links.bring(0, 6, trades[1], trades[2], trades[3])
    assert ids(written) == ["2", "3", "4"]
    assert written[2]["local_receive_ts_ns"] == START + 5 * MS, "the first arrival's stamp"
    assert ids(links.bring(1, 7, trades[4])) == ["5"], "level: whoever is first writes"


def test_what_a_new_link_holds_is_written_when_no_other_is_left() -> None:
    links = Links()
    links.open(0, 0, TRADES)
    links.bring(0, 1, Venue.trade(START, "1"))
    links.open(1, 2, TRADES)
    assert links.bring(1, 3, Venue.trade(START, "2")) == []
    assert ids(links.end(0, 4)) == ["2"]
    assert ids(links.bring(1, 5, Venue.trade(START, "3"))) == ["3"]


def test_a_held_row_waits_no_longer_than_it_is_said_to() -> None:
    links = Links()
    links.open(0, 0, TRADES)
    links.bring(0, 1, Venue.trade(START, "1"))
    links.open(1, 2, TRADES)
    assert links.bring(1, 3, Venue.trade(START, "2")) == []
    assert links.merger.due == START + 3 * MS + int(HOLD_SECONDS * SECOND)
    assert ids(links.merger.expire(links.merger.due)) == ["2"], "the first link never brought it"
    assert links.bring(0, 6_000, Venue.trade(START, "2")) == [], "and is not believed when it does"


def test_a_gap_on_one_link_is_filled_by_the_other() -> None:
    links = Links()
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    assert ids(links.bring(0, 1, whole(10))) == [(10, False)]
    assert links.bring(1, 2, whole(10)) == []
    assert links.bring(0, 3, change(12, 10, gap=True)) == [], "the other link may have 11"
    assert ids(links.bring(1, 4, change(11, 10))) == [(11, False), (12, False)]
    assert links.bring(1, 5, change(12, 11)) == []


def test_a_gap_every_link_has_passed_is_told_at_once() -> None:
    links = Links()
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(10))
    links.bring(1, 2, whole(10))
    assert links.bring(0, 3, change(12, 10, gap=True)) == []
    assert ids(links.bring(1, 4, change(12, 10, gap=True))) == [(12, True)]
    assert ids(links.bring(0, 5, change(13, 12, gap=True))) == [(13, True)], "flagged until a whole book"
    links.take(0, 6, BOOK)
    assert links.bring(1, 7, change(13, 12, gap=True), change(14, 13, gap=True)) == [], "held for the one on its way"
    assert ids(links.bring(0, 8, whole(14))) == [(14, True), (14, False)]
    assert ids(links.bring(1, 9, change(15, 14, gap=True))) == [(15, False)]


def test_the_hour_s_anchor_costs_no_change() -> None:
    links = Links()
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(10))
    links.bring(1, 2, whole(10))
    hour = HOUR // MS
    links.take(0, hour, BOOK)
    assert links.bring(1, hour + 1, change(11, 10)) == [] and links.bring(1, hour + 2, change(12, 11)) == []
    written = links.bring(0, hour + 3, whole(11))
    assert ids(written) == [(11, False), (11, False), (12, False)]
    assert [row["kind"] for row in written] == [KIND_BOOK_DELTA, KIND_BOOK_SNAPSHOT, KIND_BOOK_DELTA]
    links.take(1, hour + 100, BOOK)
    assert links.bring(1, hour + 103, whole(12)) == [], "one an hour"
    assert ids(links.bring(0, hour + 104, change(12, 11), change(13, 12))) == [(13, False)]


def test_an_anchor_older_than_the_book_breaks_no_chain() -> None:
    """Bybit live, 2027-01-01T07:00: the book a re-subscribe brought was eight changes
    behind what the link had brought before it, and the changes since came again."""

    links = Links()
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(20))
    links.bring(1, 2, whole(20))
    links.bring(0, 3, change(21, 20))
    links.bring(1, 4, change(21, 20))
    hour = HOUR // MS
    links.take(0, hour, BOOK)
    # On their way as the subscribe went out.
    written = links.bring(0, hour + 1, change(22, 21)) + links.bring(1, hour + 2, change(22, 21)) + links.bring(1, hour + 3, change(23, 22))
    for row in (whole(18), *(change(n, n - 1) for n in range(19, 24))):
        written += links.bring(0, hour + 4, row)
    written += links.bring(1, hour + 5, change(24, 23)) + links.bring(0, hour + 6, change(24, 23), change(25, 24))
    assert ids(written) == [(n, False) for n in (22, 23, 18, 19, 20, 21, 22, 23, 24, 25)]
    assert [row["kind"] for row in written].index(KIND_BOOK_SNAPSHOT) == 2
    assert links.merger.asks == []


@pytest.mark.parametrize("chain", [CHAIN_CONSECUTIVE, CHAIN_LINKED])
def test_books_older_than_the_tape_leave_it_whole(chain: str) -> None:
    for seed in range(SEEDS):
        rng = random.Random(f"behind-{chain}-{seed}")
        venue = Venue(rng, chain, 45.0, behind=12)
        tape, _ = run(venue, two_links(rng, 45.0, overlap=True))
        mine = of_topic(tape, BOOK)
        assert not [row["update_id"] for row in mine if row["sequence_gap"]], f"seed {seed}"
        book: dict[float, str] = {}
        last = None
        for row in mine:
            if row["kind"] == KIND_BOOK_DELTA:
                assert row["previous_update_id"] == last, f"seed {seed}"
            book, last = apply(book, row), row["update_id"]
        assert book == venue.books[-1][2], f"seed {seed}"
        ids_of = {row["update_id"] for row in mine}
        first = mine[0]["update_id"]
        assert not [update for _, update, _ in venue.books if update > first and update not in ids_of], f"seed {seed}"
        anchored = [row["local_receive_ts_ns"] // HOUR for row in mine if row["kind"] == KIND_BOOK_SNAPSHOT]
        assert len(anchored) == len(set(anchored)), f"seed {seed}: one anchor an hour"


def test_without_the_hourly_pass_a_subscribe_anchors_nothing() -> None:
    links = Links(hourly=False)
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(10))
    links.take(1, 10 * HOUR // MS, BOOK)
    assert ids(links.bring(0, 10 * HOUR // MS + 1, change(11, 10))) == [(11, False)], "nothing is held"


def test_a_change_its_adapter_could_not_place_serves_no_book() -> None:
    """Flagged though its ids follow: it may lack levels (`market_tape.venues.hyperliquid`)."""

    links = Links(CHAIN_LINKED)
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(10))
    links.bring(1, 2, whole(10))
    assert links.bring(0, 3, change(12, 10, gap=True)) == []
    assert ids(links.bring(1, 4, change(12, 10, price="2"))) == [(12, False)], "the other link's reading of it"
    assert links.merger.asks == [(BOOK, 0)], "and the first link's topic is to be taken again"
    links.bring(1, 5, change(15, 12))
    assert links.bring(0, 6, change(15, 12, gap=True)) == [] and len(links.merger.asks) == 1, "asked once"
    # A gap its ids explain says nothing against the row.
    links.take(0, 7, BOOK)
    links.bring(0, 8, whole(15))
    assert links.bring(0, 9, change(20, 17, gap=True)) == []
    assert ids(links.bring(1, 10, change(17, 15))) == [(17, False), (20, False)]


def test_links_whose_changes_are_cut_apart_follow_one_of_them() -> None:
    links = Links(CHAIN_LINKED)
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(100))
    links.bring(1, 2, whole(103))
    assert ids(links.bring(0, 3, change(105, 100))) == [(105, False)]
    assert links.bring(1, 4, change(110, 103)) == [], "it overlaps the book, and does not chain"
    assert ids(links.bring(0, 5, change(112, 105))) == [(112, False)]
    assert links.bring(1, 6, change(118, 110)) == []
    # The one the tape follows goes: the other's book has to be taken again.
    assert ids(links.end(0, 7)) == [(118, True)]
    links.take(1, 8, BOOK)
    assert ids(links.bring(1, 9, whole(120), change(125, 120))) == [(120, False), (125, False)]


def test_a_change_out_of_its_order_on_one_link_is_no_restart() -> None:
    links = Links()
    links.open(0, 0, BOOK)
    links.open(1, 0, BOOK)
    links.bring(0, 1, whole(10))
    links.bring(1, 1, whole(10))
    assert links.bring(0, 2, change(12, 10, gap=True, ms=2), change(11, 12, gap=True, ms=1)) == []
    assert ids(links.bring(1, 4, change(11, 10, ms=1), change(12, 11, ms=2))) == [(11, False), (12, False)]
    assert ids(links.bring(0, 5, change(13, 11, gap=True, ms=3))) == [(13, False)]


def test_a_link_from_before_is_level() -> None:
    """A rebuild begins with connections already open."""

    merger = Merger(CHAIN_CONSECUTIVE, topics_of(CHAIN_CONSECUTIVE))
    merger.known(1, 0)
    merger.known(2, 1)
    assert ids(merger.take(1, [at(Venue.trade(START, "1"), 1)], START)) == ["1"]
    assert ids(merger.take(2, [at(Venue.trade(START, "2"), 2)], START)) == ["2"]
    merger.known(1, 0, [TRADES])
    assert merger.open[1].carries([TRADES]) and not merger.open[1].carries([BOOK])
    assert merger.open[2].carries([BOOK]), "nobody said what it carries"
    assert merger.left(1, [TRADES], START) == [] and not merger.open[1].carries([TRADES])


def test_a_venue_of_whole_books_has_no_chain_to_wait_for() -> None:
    links = Links(CHAIN_WHOLE)
    links.open(0, 0, BOOK)
    assert ids(links.bring(0, 1, whole(10, ms=1))) == [(10, False)]
    links.open(1, 1, BOOK)
    assert links.bring(1, 2, whole(10, ms=1)) == []
    assert ids(links.bring(1, 3, whole(12, ms=3))) == [(12, False)]
    assert links.bring(0, 4, whole(12, ms=3)) == []


def test_what_is_remembered_is_bounded() -> None:
    links = Links()
    links.open(0, 0, TRADES, LIQUIDATIONS)
    links.open(1, 0, TRADES, LIQUIDATIONS)
    n = 0

    def trade() -> Row:
        nonlocal n
        n += 1
        return Venue.trade(START + n * MS, str(n))

    # Both links up: what both have brought is forgotten.
    for _ in range(1_000):
        row = trade()
        links.bring(0, 6_000 + n, row)
        links.bring(1, 6_000 + n, row)
    stream = next(iter(links.merger.streams.values()))
    assert isinstance(stream, merge.Rows) and not stream.seen and not stream.older
    # One of them silent through a burst: the newest are kept, by count and by age.
    burst = [trade() for _ in range(3 * merge.MEMORY_ROWS)]
    for row in burst:
        links.bring(0, 8_000, row)
    assert len(stream.seen) + len(stream.older) <= 2 * merge.MEMORY_ROWS + 1
    for ms in range(10_000, 70_000, 5_000):
        links.bring(0, ms, trade())
    assert len(stream.seen) + len(stream.older) <= 7


def test_a_link_behind_the_memory_repeats_nothing() -> None:
    """A stalled connection that comes back brings half a minute at once."""

    links = Links()
    links.open(0, 0, TRADES)
    links.open(1, 0, TRADES)
    trades = [Venue.trade(START + n * 100 * MS, str(n)) for n in range(600)]
    written = [row for n, row in enumerate(trades) for row in links.bring(0, 6_000 + n * 100, row)]
    stream = next(iter(links.merger.streams.values()))
    assert isinstance(stream, merge.Rows) and len(stream.seen) + len(stream.older) < 400, "the oldest are forgotten"
    assert [row for row in trades for row in links.bring(1, 6_000 + 600 * 100, row)] == []
    assert len(written) == 600
    # A trade the venue made long ago and reports now is no repeat: it is sent now.
    late = {**Venue.trade(START, "block"), "exchange_system_ts_ns": START + 70 * SECOND}
    assert ids(links.bring(0, 70_000, late)) == ["block"]


def test_a_row_the_venue_never_stamps_is_never_too_old() -> None:
    links = Links()
    links.open(0, 0, TICKER)
    links.open(1, 0, TICKER)
    for n in range(80):
        row = Venue.ticker(0, 0, {"last_price": str(n)}, "delta")
        assert len(links.bring(n % 2, 6_000 + n * 1_000, row)) == 1, n
        assert links.bring(1 - n % 2, 6_010 + n * 1_000, row) == []


def test_a_link_nobody_announced_waits_like_any_new_one() -> None:
    """A journal that lost the recorder's events has the reader's word alone that a connection is new."""

    trades = [Venue.trade(START + n * MS, str(n)) for n in range(6)]
    for new_ns, tape in ((START, ["0", "1", "2", "3", "4"]), (None, ["0", "1", "4", "2", "3"])):
        links = Links()
        links.merger.known(1, 0)
        links.idents = [1, 2]
        first = links.bring(0, 0, trades[0], trades[1])
        links.merger.known(2, 1, new_ns=new_ns)
        assert ids(first + links.bring(1, 10, trades[4]) + links.bring(0, 20, *trades[2:5])) == tape
