"""Lighter's public REST as the tape reads it: the market table, settled funding, and the names both use.

| Read | Path under `/api/v1` | Gives |
| --- | --- | --- |
| `fetch_instruments` | `orderBookDetails?filter=perp` | one row a perpetual, trading or not: id, decimals, minimums, live figures |
| `fetch_tickers` | `funding-rates` | those live figures again as the ticker table, each with the venue's 8 h funding rate |
| `fetch_fundings` | `fundings` | one market's settled hourly payments, oldest first |

Every channel and history names a market by its numeric id; the tape names it
`<BASE>USDT`, the canonical name the engine that trades there uses
(`tape_symbol`), though the venue settles in USDC. The venue renames a market
it takes down (`SNDK_DELISTED`), and such a name is no tape symbol.

Limits (docs.lighter.xyz, "Rate limits", read 2026-12-26): 60 requests a
minute per IP without a paid account, every websocket opened counted as one.
Past it the venue answers 429 or 405.
"""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any

from market_tape.schema import funding_row, iso_ms, table_number
from market_tape.venues.lanes import RATE_LIMIT_DEFAULT_SECONDS, RateLimited, header_number

PUBLIC_REST = "https://mainnet.zklighter.elliot.ai"
QUOTE = "USDT"
#: Venue names that are another contract's name on the tape, and the longest name that makes a tape symbol.
SYMBOL_OVERRIDES: Mapping[str, str] = {"1000SHIB": "SHIB1000USDT"}
MAX_NAME_LENGTH = 27
_NAME = re.compile(r"[A-Z0-9]+")
#: The figures of an `orderBookDetails` row that move with the market: the ticker table.
TICKER_KEYS = (
    "symbol",
    "market_id",
    "mark_price",
    "index_price",
    "last_trade_price",
    "open_interest",
    "open_interest_usd",
    "daily_trades_count",
    "daily_base_token_volume",
    "daily_quote_token_volume",
    "daily_price_low",
    "daily_price_high",
    "daily_price_change",
)
#: The venue's `strategy_index` of an ordinary crypto market. It tells its commodities (3), currencies (4), stocks
#: (5, 6) and its odd lots (7: companies not yet listed, a bond yield) apart by it, as its table of 2026-12-26 read.
CRYPTO_STRATEGY_INDEX = 2
TARDIS_UNDERLYING: Mapping[Any, str] = {
    CRYPTO_STRATEGY_INDEX: "native",
    3: "commodity",
    4: "fx",
    5: "equity",
    6: "equity",
}
#: Funding settles hourly.
FUNDING_STEP_MS = 3_600_000
#: Settlements one hourly pass reads: the newest, plus one for a pass that ran late.
FUNDING_LIMIT = 2
#: The largest page the engine asks the venue for.
FUNDING_MAX_LIMIT = 750
#: 40 requests a minute, of the venue's 60: the tables and reconnects have the rest.
FUNDING_PAUSE_SECONDS = 1.5
RATE_LIMIT_STATUSES = (405, 429)


def tape_symbol(name: Any) -> str | None:
    """The tape's symbol of a perpetual the venue calls `name`; None when it
    makes none (a delisted market's, a spot pair's). One to one."""

    if not isinstance(name, str) or not _NAME.fullmatch(name) or len(name) > MAX_NAME_LENGTH or name.endswith(QUOTE):
        return None
    override = SYMBOL_OVERRIDES.get(name)
    if override is not None:
        return override
    symbol = name + QUOTE
    return None if symbol in SYMBOL_OVERRIDES.values() else symbol


def fetch_public_json(url: str, timeout: float = 20.0) -> dict[str, Any]:
    request = urllib.request.Request(url, headers={"User-Agent": "market-tape"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read())
    except urllib.error.HTTPError as exc:
        if exc.code in RATE_LIMIT_STATUSES:
            retry_after = header_number(exc.headers, "Retry-After") or RATE_LIMIT_DEFAULT_SECONDS
            raise RateLimited(exc.code, retry_after) from exc
        raise
    if not isinstance(payload, dict) or payload.get("code") != 200:
        raise RuntimeError(f"venue refused {url}: {str(payload)[:200]}")
    return payload


def _rows(payload: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    rows = payload.get(key)
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise RuntimeError(f"the venue's answer holds no list of {key}")
    return rows


def fetch_instruments(rest_base: str) -> list[dict[str, Any]]:
    rows = _rows(fetch_public_json(f"{rest_base}/api/v1/orderBookDetails?filter=perp"), "order_book_details")
    if not rows:
        raise RuntimeError("the venue lists no perpetual market")
    return rows


def fetch_tickers(rest_base: str, instruments: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """`TICKER_KEYS` of each instrument row, and `funding_rate_8h`: the venue's
    own rate for the market (its `funding-rates` lists other exchanges' too),
    absent where it states none."""

    listed = _rows(fetch_public_json(f"{rest_base}/api/v1/funding-rates"), "funding_rates")
    rates = {row.get("market_id"): row.get("rate") for row in listed if row.get("exchange") == "lighter"}
    tickers = []
    for row in instruments:
        ticker = {key: row[key] for key in TICKER_KEYS if key in row}
        rate = rates.get(row.get("market_id"))
        if rate is not None:
            ticker["funding_rate_8h"] = rate
        tickers.append(ticker)
    return tickers


def fetch_fundings(rest_base: str, market_id: int, limit: int, now_ms: int) -> list[dict[str, Any]]:
    """The settlements of the last `limit` hours: `{timestamp, value, rate, direction}`."""

    end = now_ms // 1_000
    query = urllib.parse.urlencode(
        {
            "market_id": market_id,
            "resolution": "1h",
            "start_timestamp": end - limit * FUNDING_STEP_MS // 1_000,
            "end_timestamp": end,
            "count_back": limit,
        }
    )
    return _rows(fetch_public_json(f"{rest_base}/api/v1/fundings?{query}"), "fundings")


def settlements(listed: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Each settlement's instant in ms and its signed rate as a fraction,
    oldest first. The venue states Unix seconds, and an unsigned percentage
    with the side that paid: `long` is a positive rate. One that names no side
    or states no number refuses the answer it came in."""

    read = []
    for entry in listed:
        rate = Decimal(str(entry["rate"])).scaleb(-2)
        direction = entry["direction"]
        if not rate >= 0 or direction not in ("long", "short"):
            raise ValueError(f"unreadable Lighter settlement: {dict(entry)}")
        signed = rate if direction == "long" or not rate else -rate
        read.append({"funding_time_ms": int(entry["timestamp"]) * 1_000, "funding_rate": float(signed)})
    return sorted(read, key=lambda settled: settled["funding_time_ms"])


def funding_rows(
    venue: str, symbol: str, settled: Iterable[Mapping[str, Any]], received_ns: int, *, after_ms: int
) -> list[dict[str, Any]]:
    """Tape rows for the `settlements` stamped after `after_ms`."""

    return [
        funding_row(venue=venue, symbol=symbol, local_receive_ts_ns=received_ns, **entry)
        for entry in settled
        if entry["funding_time_ms"] > after_ms
    ]


def tardis_instruments(instruments: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Each perpetual with a tape symbol as Tardis's `InstrumentInfo`: Tardis's
    symbol for it is the market id. How Tardis words its `underlyingType` and
    `quoteCurrency` is read off its documentation, unverified."""

    result: dict[str, dict[str, Any]] = {}
    for row in perpetuals(instruments):
        symbol = tape_symbol(row.get("symbol"))
        if symbol is None:
            continue
        info: dict[str, Any] = {
            "id": str(int(row["market_id"])),
            "exchange": "lighter",
            "type": "perpetual",
            "active": row.get("status") == "active",
            "baseCurrency": str(row["symbol"]),
            "quoteCurrency": "USDC",
            "priceIncrement": table_number(Decimal(1).scaleb(-int(row["price_decimals"])), f"{symbol} price_decimals"),
            "amountIncrement": table_number(Decimal(1).scaleb(-int(row["size_decimals"])), f"{symbol} size_decimals"),
            "minTradeAmount": table_number(row["min_base_amount"], f"{symbol} min_base_amount"),
            "minNotional": table_number(row["min_quote_amount"], f"{symbol} min_quote_amount"),
            "makerFee": table_number(row["maker_fee"], f"{symbol} maker_fee"),
            "takerFee": table_number(row["taker_fee"], f"{symbol} taker_fee"),
            "inverse": False,
            "contractType": "linear_perpetual",
            "contractMultiplier": 1,
            "settlementCurrency": "USDC",
            "listing": iso_ms(int(row["created_at"])),
        }
        underlying = TARDIS_UNDERLYING.get(row.get("strategy_index"))
        if underlying is not None:
            info["underlyingType"] = underlying
        result[symbol] = info
    return result


def perpetuals(instruments: Iterable[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """The perpetual markets, those trading last: two of one name are one that
    was replaced and the one that trades, and the later wins."""

    rows = [row for row in instruments if isinstance(row, Mapping) and row.get("market_type") == "perp"]
    return sorted(rows, key=lambda row: row.get("status") == "active")
