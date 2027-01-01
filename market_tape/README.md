# Market Tape (`market_tape`)

Records one venue's public market data per process, compresses it, ships hourly archives to the storage box, and reads any of it back point-in-time. Each module's docstring is its contract; this file indexes them and holds what spans modules.

## 1. Commands

`python -m market_tape --help` (verbs, `SOURCE` forms) and `<verb> --help`. Deployed invocations, capture host, put there by `deploy/install.sh`: `deploy/systemd/market-capture-bybit.service`, `market-capture-binance.service` and `market-capture@<tape>.service` (`record`, one venue each), `market-tape-pack.service` (`pack` of the host's tapes, hourly at :10, `KEEP_HOURS=6`), `market-tape-metrics.service` (`metrics`, every minute: each `status.json` to the host record and the metrics sink). A host that reads tape but records none runs `fetch` for the hours it wants.

| Verb | Contract |
| :--- | :--- |
| `preflight` | `market_tape/preflight.py` (every check and what fails it: tools, disk, clock, the venue's tables and universes, each feed of two symbols a tier, the remote; `--running` proves a recorder that runs; exit 1 on a failure) |
| `record` | `market_tape/record.py` (processes, threads, module map); `market_tape/recorder/queue.py` (queue), `budget.py` (budget), `core.py` (lock, `_meta` and retention threads), `notify.py` (what systemd is told, and when its watchdog is not) |
| `raw` | `market_tape/raw.py` (the journal's files, blocks, records; what a crash or a full disk costs); prints an hour's frames as the venue sent them |
| `renormalize` | `market_tape/renormalize.py` (rebuilding an hour, what it refuses); the recorder's own use of it: `market_tape/recorder/repair.py` |
| `coverage` | `market_tape/coverage.py` (cell statuses, reason codes); the recorder's account of each hour |
| `quality` | `market_tape/quality.py` (every column, the clock-step rule); the rows' own account |
| `pack` | `market_tape/pack.py` (hours, index, upload, box ledger, sliding window, recovery on an idle root) |
| `fetch` | `market_tape/fetch.py` (plan, reads, statuses, writes, window, stdout) |
| `blocks`, `index`, `rows --start-ns/--end-ns` | `market_tape/blocks.py` (§Block tape) |
| `verify` | `market_tape/verify.py` (every file of the named hours against its receipt, on a root, an archive directory or the box: digest, missing, unreceipted, rows, order, coverage record; exit 1 on a failure) |
| `tardis` | `market_tape/tardis.py` (Tardis-shaped day files: layout, columns, the book chain, restamping, resume); what `liquidity-migration`'s `ec convert tardis` reads |
| `tardis-meta` | `market_tape/tardis_meta.py` (Tardis's instruments and exchange answers, folded from the hourly tables, seeded from Tardis's last) |
| `parity` | `market_tape/parity.py` (our day files against Tardis's of the same days, or against a live run of its client, `tools/tardis_live.mjs`; exit 1 on a difference) |
| `metrics` | `market_tape/metrics.py`; the `lm_recorder` line is pinned by `tests/market_tape/fixtures/recorder_metrics_oracle.json` |

## 2. Capture config

`market_tape/config.py` docstring: tiers, feeds, universe kinds, budget and shed. Deployed: `deploy/capture/bybit-linear.toml`, `deploy/capture/binance-usdm.toml`, each commented with its reasons and measured volume; starting points: `market_tape/examples/`. `[raw]` (`config.py::RawSettings`) is the raw journal: on by default, inside `max_disk_gb`, the first thing pruned; `ship = true` uploads it as `<hour>.raw.tar`. `[connection] redundancy = 2` puts every topic on two connections, and doubles the inbound bytes and the journal. `market_tape check` validates a config offline and refuses a feed the venue cannot record or more topics a connection than it allows; `preflight` asks the venue and the host.

## 3. Venues

| Venue | Module | Beyond its docstring |
| :--- | :--- | :--- |
| Bybit linear | `market_tape/venues/bybit.py` | `listed`: `status=Trading`, `LinearPerpetual`, `symbolType` in `market_tape/venues/bybit.py::CRYPTO_SYMBOL_TYPES`. A refused subscribe (`market_tape/venues/bybit.py::BybitAdapter::_subscribe_reply`) is a `WARNING`. Ticker: a snapshot on subscribe, then changed fields only; `funding_rate` is the running rate for the next settlement |
| Binance USD-M | `market_tape/venues/binance.py` | Field mappings: its normalizers (`market_tape/venues/binance.py::BinanceAdapter::normalize`). `fapi.binance.com` answers 451 from restricted locations while the streams still flow; without `exchangeInfo`, `listed` holds nothing and `snapshot_failures` counts, and `book:1000`'s REST snapshots fail (`status.json` `lanes_status.depth_snapshots`). `book:1000` is the diff stream plus REST snapshots (`market_tape/venues/binance_rest.py::DepthSnapshotLane`), whose diffs were measured live and whose snapshots were not: built from the venue's published docs, tested against local fakes. The hourly REST lane (`market_tape/venues/lanes.py::HourlyLane`, Bybit's too) records `funding` (`/fapi/v1/fundingRate`), `account_ratio`, `top_account_ratio`, `top_position_ratio` and `taker_volume` (`/futures/data/*`, five-minute buckets), tardis.dev's binance-futures channels beyond the streams; equally unmeasured. Its pacing (60 % of each endpoint's per-IP request limit at most) and one shared 429/418 `Retry-After` and `X-MBX-USED-WEIGHT-1M` pause for every lane: `market_tape/venues/binance_rest.py` docstring and constants; health in `status.json` `lanes_status.rest` and `lanes_status.rest_budget` |
| Lighter | `market_tape/venues/lighter.py` | 200 messages a minute and 1,000 subscriptions an IP, over every recorder on it (`recorder/shard.py::Pacer`) |
| OKX, Bitget, Hyperliquid | `market_tape/venues/okx.py`, `bitget.py`, `hyperliquid.py` | Sizes stay in the venue's own unit, contracts on OKX. A Bitget liquidation's `qty` is in quote coin. Two links of Hyperliquid's full universe do not fit one IP's 1,000 subscriptions |

What a venue is made of, and how one is added: `market_tape/venues/README.md`. What the rest of the package reads of it: `market_tape/registry.py`.

## 4. Files

Root layout, segment lifecycle and durability: `market_tape/storage.py` docstring. Also under the root: `<day>/<HH>/_meta/coverage-<HH>-<stamp>.json.zst` (the coverage record); `manifest.jsonl`: a receipt per file the root holds (`segment_compressed`, `snapshot_compressed`, `coverage_compressed`, `segment_blocks`), its `sha256` the file's content digest, which a reader may take as the file's fingerprint, and a row per file deleted (`segment_deleted`, `snapshot_deleted`), rewritten to the live receipts on a retention pass (`market_tape/storage.py::Manifest`); `status.json` every `status_interval_seconds`. `pack` ships only `<day>/<HH>/`, and the journal beside it when `[raw] ship`. `_raw/<day>/<HH>/`: the journal. `.rebuild/`: an hour being rebuilt. `_meta/repair.pending`: an hour that lost rows and waits for its rebuild, which `pack` waits for. `shipped.jsonl`: the hours `pack` has uploaded, which `renormalize` refuses. Any writer that keeps this layout, one coverage record an hour, is read by every verb as a recorder root.

* `status.json`: a watchdog reads its mtime and `last_receive_ns`, measuring from `started_at_ns`. Also `dropped_frames`, `disk_dropped_frames`, `queued_*`, `shards[]` (`reanchors`, `resyncs`, `link`: the reader's last `STATS` of the connection, `market_tape/reader.py` docstring), `budget`, `compressor` (`failed`, `deferred`), `clock` (receipt less the venue's send stamp, `market_tape/recorder/core.py::Recorder::_clock_status`), `queue_wait`, `fast_json` (`orjson` present), `raw` (the journal: bytes, blocks lost, repairs), `redundancy` (each leg's connections and rows, and `only`, the rows the other leg never brought), and tier membership. The tick that writes it never walks the tape or fsyncs.
* A thin name's segment reads 0 bytes until its write buffer fills.
* Capture queue: bounded by `storage.queue_frames` and `storage.queue_max_mb`; a shard without room under both for `market_tape/reader.py::QUEUE_PUT_TIMEOUT_SECONDS` overruns (`dropped_frames`) and reconnects for fresh snapshots.
* Every Bybit book and ticker topic is re-subscribed once per UTC hour (`connection.reanchor_each_hour`), so every hour replays alone; the seam falls on funding settlement. The venue sends on through it and then repeats itself from the new snapshot, a few changes older (`market_tape/venues/bybit.py`): no delta is lost. Binance's whole-book rows (`book:1` to `book:20`) and tickers need none; its `book:1000` is re-based by a REST snapshot per symbol each hour instead, with no re-subscribe and no seam (`market_tape/venues/binance.py::DepthSnapshotLane`, `status.json` `lanes_status`).

### Coverage record and ledger

One record per (UTC hour, recorder process), rolled at each hour boundary (written on the `tape-meta` thread) and at shutdown for the partial hour; stamp = the window's `from_ns`. Payload: `tiers[].members` spans, `shards[]`, `disconnects`, `overruns`, `book_gaps`, `shed`, `disk_blocked`, `counts`. Pruned by `retention_days` only. API: `Ledger.admissible(symbol, feed)`, `contiguous_windows` (`end` exclusive), `frame()`, `summary()`.

### Two clocks on every row

| Field or difference | Reads as |
| :--- | :--- |
| `local_receive_ts_ns` (`recv_ns`) | wall clock at kernel receive (`SO_TIMESTAMPNS` on Linux), never behind the row before it in its segment (`market_tape/storage.py::SegmentWriter::append`); the tape's sort key and replay origin |
| `local_receive_mono_ns` | same read, monotonic; one process only; 0 on side-lane rows |
| `local_receive_ts_ns - exchange_system_ts_ns` | the venue's dispatch after its send stamp, the path one way (half `status.json` `shards[].link.tcp.min_rtt_us` at least), plus host clock error |
| wall minus mono between rows | past the slew bound, a clock step (`clock_steps`, `market_tape/quality.py`) |
| both behind the row written before | read after later-stamped rows (a TCP segment held behind a retransmission, a symbol's topics on two sockets): written in read order; a replay takes it at the earlier row's stamp |

Frames from one socket read share its stamp. `exchange_system_ts_ns`: gateway send time (book, trade, ticker, liquidation, kline); `exchange_engine_ts_ns` on books; `exchange_ts_ns` on trades and liquidations.

### Book sequence contract (Bybit)

Shared by a live feed, `market_tape/venues/bybit.py` and `market_tape/recorder/core.py` (recorder), and `market_tape/book.py` (rebuild); pinned by `tests/fixtures/bybit_orderbook_sequence.jsonl`, which `tests/market_tape/test_bybit_sequence.py` reads.

| Frame on one topic | Live | Recorder | Rebuild |
| :--- | :--- | :--- | :--- |
| `type` not `delta`, or `u == 1` | re-base | `orderbook_snapshot` (`restart_snapshot` if `u == 1`) | replace |
| `u == last_u + 1` | apply | `orderbook_delta` | apply |
| other `u`, or delta before snapshot | `Resync` that topic | `sequence_gap=true`; a based topic is re-subscribed (`shards[].resyncs`), an unbased one waits for its subscription's snapshot | invalid until snapshot |
| `seq` | recorded, not a rule | `cross_sequence` | not read |

### Book sequence contract (Binance `book:1000`)

Shared by `market_tape/venues/binance.py` (adapter and `DepthSnapshotLane`), `market_tape/recorder/core.py` (recorder) and `market_tape/book.py` (rebuild); pinned by `tests/market_tape/test_binance_depth.py` and `tests/market_tape/test_book.py`, against local fakes, and the diffs' chain live (2027-01-01); the REST snapshot was not (451 there).

| Event on one symbol | Recorder | Rebuild |
| :--- | :--- | :--- |
| `@depth@0ms` diff, `pu ==` last `u` | `orderbook_delta` (`update_id`=`u`, `previous_update_id`=`pu`, `first_update_id`=`U`) | apply |
| first diff after start or a (re)subscribe, or `pu !=` last `u` | `sequence_gap=true`; a `book_gap` opens; the lane is asked for a snapshot; never re-subscribed | invalid; diffs held (`HELD_DELTAS`) |
| REST `/fapi/v1/depth?limit=1000` answer | `orderbook_snapshot` (`update_id`=`lastUpdateId`), after the diffs it does not cover; closes the `book_gap`; not emitted if older than the chain's first `U` | on a bad book: drop held `u < L`, first kept must span `U <= L <= u`, the rest chain on `pu`; on a good book: the same over the last `RECENT_DELTAS` applied, or unchanged when they cannot span it |
| UTC hour (`connection.reanchor_each_hour`) | one snapshot per diff symbol, sorted, at the lane's pace | as above |

### Block tape (`market_tape.blocks`, `segment-*.lmtb`)

`blocks` converts finished hours from any `SOURCE` into one block file per symbol-hour under a new root, copying `_meta` and receipting `segment_blocks`; that root is itself a `SOURCE` with the same rows. Format: `market_tape/blocks.py` docstring. Reading needs numpy; recording never imports it.

* A read filtered by kind or receive window decodes only blocks that can hold it; a CRC failure skips the block (`source.skipped_rows`) or refuses under `--strict`. `index --verify` checks every block.
* A window read skips blocks at or past its end and trade/ticker blocks before it; book blocks are read back to the last snapshot at or before its start.

### Storage box

`<remote-base>/<tape>/YYYY/MM/DD/<day>T<HH>Z.tar` (any rclone remote that hashes; `deploy/rclone.conf.example`, installed at `/etc/market-capture/rclone.conf`; `REMOTE_BASE` in `deploy/systemd/market-tape-pack.service` and its `tapes.conf` drop-in), tapes `bybit-linear` and `binance-usdm`, each tar beside its index `<day>T<HH>Z.tar.index.json` (`market_tape/pack.py::build_index`). Upload, proof and the box ledger: `market_tape/pack.py` docstring; only the current box's rows in `<state-dir>/uploaded-tapes.jsonl` license the sliding window's deletes.

### Fetch

`market_tape/fetch.py` docstring; rclone's config is `RCLONE_CONFIG`. A fetch root is its own, never a recorder root (the window, `--keep-hours` or a tape's own `--keep-hours-tape`, deletes by age alone), named after its tape so a reader infers the venue; `<state-dir>/fetch.lock` makes a second run wait within its budget. Only the planned symbols' segments and the hour's `_meta/coverage-*` are written.
