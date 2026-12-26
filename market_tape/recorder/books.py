"""Which venue topic a book row belongs to, for whoever accounts its gaps.

A gap opens on a delta that lost its chain and closes on the next snapshot, per
topic. The recorder keeps that account while it writes, and a rebuild of an
hour keeps it again from the same rows (`market_tape/renormalize.py`): both ask
here.
"""

from __future__ import annotations

from typing import Any, Mapping

from market_tape.config import Feed
from market_tape.coverage import CoverageFold
from market_tape.schema import KIND_BOOK_DELTA, KIND_BOOK_SNAPSHOT
from market_tape.venues import VenueAdapter


class BookTopics:
    def __init__(self, adapter: VenueAdapter) -> None:
        self.adapter = adapter
        #: A book row's (symbol, depth) as the row carries them, to its anchored
        #: or REST-based topic, or "".
        self._topics: dict[tuple[Any, Any], str] = {}
        #: The cached topics the adapter re-bases from REST: accounted, never re-subscribed.
        self.rest_based: set[str] = set()

    def of(self, row: Mapping[str, Any]) -> str | None:
        """The row's book topic when the adapter anchors it or re-bases it from
        REST (`rest_based_topics`); None otherwise. Any other book is whole in
        every row (Binance's `book:1` to `book:20`), so it never gaps and a
        snapshot of it re-bases nothing."""

        key = (row.get("symbol"), row.get("depth"))
        topic = self._topics.get(key)
        if topic is None:
            symbol = str(key[0] or "")
            depth = key[1]
            if not symbol or depth is None:
                return None
            names = self.adapter.topics(symbol, (Feed("book", str(int(depth))),))
            topics = self.adapter.anchored_topics(names)
            if not topics:
                based = getattr(self.adapter, "rest_based_topics", None)
                topics = list(based(names)) if callable(based) else []
                self.rest_based.update(topics)
            topic = topics[0] if topics else ""
            self._topics[key] = topic
        return topic or None

    def account(self, row: Mapping[str, Any], received_ns: int, fold: CoverageFold) -> tuple[str, bool] | None:
        """Tell `fold` what a book row did to its topic's chain; the topic, and
        whether the row based it (True) or broke it. None for a row that did neither."""

        kind = row.get("kind")
        based = kind == KIND_BOOK_SNAPSHOT
        if not based and not (kind == KIND_BOOK_DELTA and row.get("sequence_gap")):
            return None
        topic = self.of(row)
        if topic is None:
            return None
        if based:
            fold.book_snapshot(topic, received_ns)
        else:
            fold.book_gap(topic, str(row.get("symbol") or ""), int(row.get("depth") or 0), received_ns)
        return topic, based
