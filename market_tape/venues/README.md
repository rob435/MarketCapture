# Adding a venue

One module, one registry line, one file of frames. Nothing outside the module may learn the venue's name: what differs from venue to venue is in its `VenueSpec` ([`market_tape/registry.py`](../registry.py)) and its adapter ([`VenueAdapter`](__init__.py), whose docstrings are the contract).

1. **Know the venue.** Read its reference and Tardis's own mapper for it (`tardis-dev` on npm, `src/mappers/`): the export has to say what that mapper says. Settle what brings a whole book and how an update names the one before it, which clock each stamp is, what a size counts, who a trade's side is, and the limits per connection and per IP.
2. **Frames first.** Write `tests/market_tape/venue_frames/<venue>.jsonl` (below), then its line in `registry.MODULES`. [`test_venue_contract.py`](../../tests/market_tape/test_venue_contract.py) now fails for it by name; it skips no venue.
3. **The module,** `market_tape/venues/<venue>.py`: the adapter and `SPEC`.
   - `topics` spells a topic from the symbol and the feed alone: a coverage record is read by an adapter that never saw a table. A venue that names markets by a number puts it in as it writes the message ([`lighter.py`](lighter.py)).
   - `normalize` builds rows by `market_tape/schema.py`'s constructors only, passes the venue's decimal text on as it came, reads all a frame holds before it moves any state, raises on one it cannot read, and returns `[]` for a control frame.
   - `book_chain` is one of the registry's four; a delta that breaks it is flagged `sequence_gap`, and the recorder has the snapshot fetched that mends it. `anchored_topics` are the books such a snapshot comes with a subscription for.
   - `listed_symbols` is the crypto domain; `excluded_listed` counts what it leaves out by the venue's own label.
   - `tardis_instruments` maps a tape symbol to Tardis's, from the raw table alone.
   - Say in the module's docstring what was measured against the venue and what is its documentation's word.
   - [`common.py`](common.py) holds what a venue of public streams alone needs; [`lanes.py`](lanes.py) the hourly walk for what only REST serves.
4. **What only this venue does** goes in `tests/market_tape/test_venue_<venue>.py`: gaps, replays, odd units, refusals, and the recorder run whole against a scripted server ([`test_venue_lighter.py`](../../tests/market_tape/test_venue_lighter.py)).
5. **A config** in `market_tape/examples/`, and a row in the venue tables of [`README.md`](../../README.md) and [`market_tape/README.md`](../README.md). `market-tape check --config FILE` reads it without a network.
6. **Against the venue,** from a host it serves: `market-tape preflight --config FILE`, which knows every venue by its adapter alone (`asked` among its hooks), then record an hour, then `market-tape verify`, `coverage` and `quality`, and `market_tape.parity` against Tardis's file of the same day. Replace the frames taken from documentation by recorded ones.

## The frames: `venue_frames/<venue>.jsonl`

One connection's story in arrival order, one JSON object a line. Line n (from 0, every line counts) is received at 2026-12-26T12:00:00Z + n ms, and the venue's own stamps lie within a minute of that. Every line has a `note`: why it is there and where it is from (recorded, the venue's reference, a client's tests). Beside it, one of:

| Key | Holds |
| :--- | :--- |
| `tables` | The first line, always: `{"instruments": [...], "tickers": [...]}`, what `fetch_tables()` returned, cut to a few rows; rows in the documented shape where the venue's REST cannot be read. An adapter that needs a table to read a frame takes it by an optional `take_tables(tables)`, which `fetch_tables` calls too |
| `frame` | The websocket text exactly as sent, as a JSON string. `expect`, optional: `"rows"` (the default), `"none"` (an acknowledgement, a pong, a refusal, a frame that makes no row) or `"raises"` (malformed: refused, state kept) |
| `row` | A tape row a side lane hands over (a REST book snapshot on a `snapshot_lane` venue), its receive stamp aside |

A `frame` or a `row` may add `tardis`: the same message as Tardis's raw feed spells it, where that differs.

At least: for `SPEC.tardis_book_depth`'s book a snapshot, then two deltas that chain, one of them removing a level (a `whole` venue: three books); a trade of each side; a ticker; a liquidation, if the venue publishes any; a subscribe's acknowledgement (`"none"`); and a `"raises"` frame between two deltas of a chain, so the chain proves the state outlived it. Every chain is whole: a gap is the venue's own test's to show.

`<venue>.tardis.jsonl` beside it is what Tardis's client makes of the same frames, one normalized message a line. Write it again whenever the frames change; the script's head says what it needs:

```bash
node tests/market_tape/venue_frames/golden.mjs PACKAGE <spec's tardis_exchange> <venue>.jsonl > <venue>.tardis.jsonl
```
