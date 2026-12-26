"""What a venue was asked for and has not granted.

A subscribe the venue refuses, or never answers, leaves its topics dark on a
connection that looks well. An adapter keeps an `Asked`, notes each request as
its text is made, and tells it of each answer it reads; the recorder reads
`overdue` once a maintenance tick (`VenueAdapter`'s hook `overdue_topics`),
says so in the hour's coverage record, and asks again, a topic a request.

| Venue answers | The adapter calls | Known to be dark |
| --- | --- | --- |
| a request, by the id it carried | `accepted(ident)`, `refused(ident)` | from the refusal on |
| a topic, by its name | `answered(topic)` | once `seconds` pass without: a refusal need not say of what. Believed only of a venue heard to answer at all |

Shard threads ask, the writer thread answers, the maintainer reads.
"""

from __future__ import annotations

import itertools
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

#: The wait before a topic is asked for a second time, doubling to the most: a
#: name the venue has delisted is refused until the universe lets it go, and
#: the venues count requests (Bitget 240 an hour a connection).
AGAIN_SECONDS = 30.0
AGAIN_MAX_SECONDS = 600.0


@dataclass(slots=True)
class _Request:
    ident: int
    wall_ns: int
    mono: float
    tries: int
    refused: bool = False


class Asked:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.idents = itertools.count(1)
        #: Topic to the last request that named it, until it is granted.
        self.topics: dict[str, _Request] = {}
        self.requests: dict[int, tuple[str, ...]] = {}
        #: Whether the venue has been heard to answer topic by topic.
        self.answers = False
        self.refusals = 0
        self.last_refusal = ""

    def ask(self, topics: Iterable[str]) -> int:
        """A request that names `topics` is about to go out; its id."""

        named = tuple(topics)
        with self.lock:
            ident = next(self.idents)
            self.requests[ident] = named
            wall_ns, mono = time.time_ns(), time.monotonic()
            for topic in named:
                before = self.topics.get(topic)
                self._leave(topic)
                self.topics[topic] = _Request(ident, wall_ns, mono, before.tries + 1 if before is not None else 0)
            return ident

    def forget(self, topics: Iterable[str]) -> None:
        """`topics` are no longer wanted."""

        with self.lock:
            for topic in topics:
                self._leave(topic)

    def answered(self, topic: str) -> None:
        """The venue granted `topic`, by name."""

        with self.lock:
            self.answers = True
            self._leave(topic)

    def granted(self, topics: Iterable[str]) -> None:
        """These are carried, though no answer says so by name."""

        self.forget(topics)

    def accepted(self, ident: int) -> None:
        with self.lock:
            for topic in self.requests.get(ident, ()):
                self._leave(topic)

    def refused(self, ident: int | None, why: str) -> tuple[str, ...]:
        """The venue refused a request, `ident` where it says which, else the one
        that asked for a topic `why` names; the topics that request named."""

        with self.lock:
            self.refusals += 1
            self.last_refusal = why
            if ident is None:
                ident = next((request.ident for topic, request in self.topics.items() if topic in why), None)
            named = self.requests.get(ident, ()) if ident is not None else ()
            for topic in named:
                self.topics[topic].refused = True
            return named

    def _leave(self, topic: str) -> None:
        request = self.topics.pop(topic, None)
        if request is None:
            return
        left = tuple(name for name in self.requests[request.ident] if name != topic)
        if left:
            self.requests[request.ident] = left
        else:
            del self.requests[request.ident]

    def overdue(self, seconds: float) -> dict[str, tuple[int, bool]]:
        """Each topic that is dark: since when, on the wall clock, and whether it is time to ask again."""

        now = time.monotonic()
        with self.lock:
            return {
                topic: (request.wall_ns, now - request.mono >= self._patience(request.tries))
                for topic, request in self.topics.items()
                if request.refused or (self.answers and now - request.mono >= seconds)
            }

    @staticmethod
    def _patience(tries: int) -> float:
        return min(AGAIN_SECONDS * 2 ** min(tries - 1, 10), AGAIN_MAX_SECONDS) if tries else 0.0

    def status(self) -> dict[str, Any]:
        now = time.monotonic()
        with self.lock:
            asked = [request.mono for request in self.topics.values()]
            return {
                "unanswered": len(asked),
                "longest_wait_seconds": round(now - min(asked), 1) if asked else 0.0,
                "refusals": self.refusals,
                "last_refusal": self.last_refusal,
            }
