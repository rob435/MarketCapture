"""Bybit's linear market on two local ports, for what runs the recorder's commands whole.

`with FakeBybit() as venue:` serves its REST tables and lane histories and its
websocket: a subscribe is acknowledged by its `req_id`, a book or ticker opens
with a snapshot, and every topic but the liquidations, which stay silent, then
streams. `venue.config(path, ...)` writes a capture config that names both.

Knobs: `rest_status` answers every REST call with that HTTP status;
`refuse` names topic prefixes whose subscribe is refused, `deaf` those whose
subscribe is never answered; `silent` those that
are accepted and bring nothing, `unbased` those that open with a change and never
a snapshot; `ahead_ms` sets the venue's clock ahead of this
host's. `down()` drops every connection and refuses new ones.
"""

from __future__ import annotations

import http.server
import json
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import ServerConnection, serve

#: Symbol to its turnover, which ranks it. The last is a stock, outside the domain.
TURNOVERS = {"BTCUSDT": 9e9, "ETHUSDT": 5e9, "AGIUSDT": 7e5, "NVDAUSDT": 9e12}
HOUR_MS = 3_600_000


class FakeBybit:
    def __init__(
        self,
        *,
        rest_status: int = 200,
        refuse: tuple[str, ...] = (),
        deaf: tuple[str, ...] = (),
        silent: tuple[str, ...] = (),
        unbased: tuple[str, ...] = (),
        ahead_ms: int = 0,
    ) -> None:
        self.rest_status = rest_status
        self.refuse = refuse
        self.deaf = deaf
        self.silent = ("allLiquidation.", *silent)
        self.unbased = unbased
        self.ahead_ms = ahead_ms
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.books: dict[str, int] = {}
        self.n = 0
        #: Every topic a subscribe has named, in order.
        self.asked: list[str] = []

    def __enter__(self) -> FakeBybit:
        self.sockets = serve(self._stream, "127.0.0.1", 0)
        self.rest = http.server.ThreadingHTTPServer(("127.0.0.1", 0), self._tables())
        for server in (self.sockets, self.rest):
            threading.Thread(target=server.serve_forever, daemon=True).start()
        self.ws_url = f"ws://127.0.0.1:{self.sockets.socket.getsockname()[1]}"
        self.rest_url = f"http://127.0.0.1:{self.rest.server_port}"
        return self

    def __exit__(self, *_exc: object) -> None:
        self.down()
        self.rest.shutdown()
        self.rest.server_close()

    def down(self) -> None:
        self.stop.set()
        self.sockets.shutdown()

    def config(
        self,
        path: Path,
        *,
        feeds: tuple[str, ...] = ("book:50", "trades", "ticker"),
        universe: str = '{ kind = "listed", quote = "USDT" }',
        storage: str = "max_disk_gb = 0.1\nmin_free_disk_gb = 0.001",
        interval: float = 0.2,
    ) -> Path:
        path.write_text(
            f"""
[venue]
name = "bybit"
market = "linear"
ws_url = "{self.ws_url}"
rest_url = "{self.rest_url}"
[storage]
status_interval_seconds = {interval}
{storage}
[[tier]]
name = "crypto"
feeds = [{", ".join(f'"{feed}"' for feed in feeds)}]
universe = {universe}
""",
            encoding="utf-8",
        )
        return path

    # ------------------------------------------------------------- streams

    def _now_ms(self) -> int:
        return time.time_ns() // 1_000_000 + self.ahead_ms

    def _frame(self, topic: str, *, first: bool) -> str:
        kind, _, symbol = topic.rpartition(".")
        now_ms = self._now_ms()
        with self.lock:
            self.n = n = self.n + 1
            self.books[topic] = update_id = self.books.get(topic, 100) + 1
        message: dict[str, Any] = {"topic": topic, "type": "snapshot" if first else "delta", "ts": now_ms, "cts": now_ms}
        if kind.startswith("orderbook"):
            message["data"] = {"s": symbol, "b": [["100.5", str(n)]], "a": [["101.5", "1"]], "u": update_id, "seq": n}
        elif kind == "publicTrade":
            message["type"] = "snapshot"
            message["data"] = [{"T": now_ms, "s": symbol, "S": "Buy", "v": "0.1", "p": "101.0", "i": str(n)}]
        else:
            message["data"] = {"symbol": symbol, "markPrice": "101.0", "openInterest": str(n)}
        return json.dumps(message)

    def _subscribe(self, connection: ServerConnection, message: dict[str, Any]) -> list[str]:
        topics = list(message["args"])
        with self.lock:
            self.asked.extend(topics)
        refused = [topic for topic in topics if self.refuse and topic.startswith(self.refuse)]
        why = f"error:handler not found,topic:{refused[0]}" if refused else ""
        if not any(topic.startswith(self.deaf) for topic in topics):
            answer = {"success": not refused, "ret_msg": why, "req_id": message.get("req_id", ""), "op": "subscribe"}
            connection.send(json.dumps(answer))
        live = [] if refused else [topic for topic in topics if not topic.startswith(self.silent)]
        for topic in live:
            connection.send(self._frame(topic, first=not topic.startswith(self.unbased)))
        return live

    def _stream(self, connection: ServerConnection) -> None:
        live: list[str] = []
        try:
            while not self.stop.wait(0.005):
                try:
                    message = json.loads(connection.recv(timeout=0))
                except TimeoutError:
                    pass
                else:
                    if message["op"] == "subscribe":
                        live += self._subscribe(connection, message)
                    elif message["op"] == "unsubscribe":
                        live = [topic for topic in live if topic not in message["args"]]
                for topic in live:
                    connection.send(self._frame(topic, first=False))
        except ConnectionClosed:
            return

    # ---------------------------------------------------------------- REST

    def _answer(self, path: str, query: dict[str, list[str]]) -> list[dict[str, Any]]:
        if path.endswith("instruments-info"):
            return [
                {
                    "symbol": symbol,
                    "status": "Trading",
                    "contractType": "LinearPerpetual",
                    "quoteCoin": "USDT",
                    "settleCoin": "USDT",
                    "symbolType": "stock" if symbol == "NVDAUSDT" else "",
                }
                for symbol in TURNOVERS
            ]
        if path.endswith("tickers"):
            return [{"symbol": symbol, "turnover24h": str(turnover)} for symbol, turnover in TURNOVERS.items()]
        symbol = query["symbol"][0]
        settled = self._now_ms() // HOUR_MS * HOUR_MS
        if path.endswith("funding/history"):
            return [{"symbol": symbol, "fundingRate": "0.0001", "fundingRateTimestamp": str(settled)}]
        return [{"symbol": symbol, "buyRatio": "0.6", "sellRatio": "0.4", "timestamp": str(settled)}]

    def _tables(self) -> type[http.server.BaseHTTPRequestHandler]:
        venue = self

        class Tables(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                asked = urlsplit(self.path)
                body = b"refused"
                if venue.rest_status == 200:
                    rows = venue._answer(asked.path, parse_qs(asked.query))
                    body = json.dumps({"retCode": 0, "retMsg": "OK", "result": {"list": rows}}).encode()
                self.send_response(venue.rest_status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args: Any) -> None:
                return None

        return Tables
