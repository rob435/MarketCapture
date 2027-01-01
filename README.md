# MarketCapture

Records crypto-perpetual venues' public market data to an hourly tape on disk, ships each finished hour off the host, reads any of it back point-in-time, and hands it over in the form Tardis.dev sells. One process records one venue. The package is `market_tape`; `python -m market_tape` and `market-tape` are its CLI.

| Venue | Feeds (`market_tape/config.py` docstring) |
| :--- | :--- |
| Bybit linear | `book:1/50/200/500/1000` (snapshot and deltas, sequence-checked), `trades`, `ticker` (funding, open interest, mark, index, turnover), `liquidations`, `kline:<interval>`, and two hourly REST lanes, `funding` (settled payments) and `account_ratio` (long/short, 5 min) |
| Binance USD-M | `book:1` (`bookTicker`), `book:5/10/20` (partial books), `book:1000` (the incremental L2 book: `depth@0ms` diffs, sequence-checked, with REST snapshots on every gap and every hour), `trades` (`@trade`), `ticker` (mark price and 24h), `liquidations`, `kline:<interval>`, `open_interest:<seconds>` (REST poll), and five hourly REST lanes, `funding` (settled payments), `account_ratio`, `top_account_ratio`, `top_position_ratio` (long/short, 5 min) and `taker_volume` (taker buy and sell volume, 5 min) |
| Lighter | `book:full` and `book:1`, `trades`, `ticker` (funding, open interest, mark, index), `liquidations`, and an hourly REST lane, `funding` |
| OKX swaps | `book:400/5/1`, `trades`, `ticker`, `liquidations` |
| Bitget USDT futures | `book:1000/50/5/1`, `trades`, `ticker`, `liquidations` |
| Hyperliquid | `book:20/1`, `trades` with both wallets, `ticker`; it publishes no liquidations |

Every venue was recorded live on 2027-01-01, all but Lighter beside Tardis's own client, which read the same streams at the same time, and the two compared ([`market_tape/parity.py`](market_tape/parity.py)): on Bybit every trade, ticker, liquidation, top of book and rebuilt book was the same; what differs on the others, and that it differs as much between two of Tardis's clients, each venue's module says. Lighter refuses the region that ran from to Tardis's client, so its rows are held to that client on sample frames alone. Not seen live: Binance's REST (its books' snapshots and its hourly lane) and Bybit's hourly lane. [Adding a venue](market_tape/venues/README.md) is one module and one line.

What a tape holds:

* The raw journal: the venue's own frames with their receive stamps, on disk before anything parses them. An hour of tape can be rebuilt from it, and the recorder rebuilds one that lost rows by itself (`market_tape/raw.py`, `market_tape/renormalize.py`).
* One zstd JSON-lines segment per symbol per UTC hour, every row carrying the host's wall and monotonic receive stamps beside the venue's own (`market_tape/schema.py`).
* A coverage record per hour, saying which (symbol, feed) cells were whole and why any were not: disconnects, overruns, book gaps, shed feeds, a full disk (`market_tape/coverage.py`).
* With `connection.redundancy = 2`, one tape of two connections a topic: what either brought, once (`market_tape/merge.py`).
* The venue's instrument and ticker tables, hourly or daily.
* Each finished hour packed into one tar with a byte-range index, uploaded to any rclone remote, and proven by size and MD5 before the local copy may go (`market_tape/pack.py`).

Readers rebuild the book at any moment, cut bars, grade the rows' quality, range-read single symbol-hours back from the remote, and convert hours to indexed fixed-width binary blocks (`segment-*.lmtb`) that a reader seeks into. [`market_tape/README.md`](market_tape/README.md) indexes every contract; each module's docstring is its own.

## Requirements

| Need | For |
| :--- | :--- |
| Python 3.11+; Linux for a capture host | Everything; tested on Linux. There each receive stamp is the kernel's (`SO_TIMESTAMPNS`); elsewhere it is the read's |
| `zstd` on `PATH` | Recording and reading: segments are compressed and read through the command line tool |
| `rclone` | `pack`, `fetch`, and `rclone:` sources |
| `chrony` (or another disciplined clock) | A capture host: the receive stamp's error is the host clock's ([`deploy/chrony.conf`](deploy/chrony.conf)) |
| A host the venue serves | Bybit refuses some regions outright (HTTP 403 from its CDN); Binance's REST answers 451 from restricted regions while its streams still flow, so a `listed` universe there holds nothing and names must be given. `market-tape preflight` says which a host is |

## Install

```bash
git clone https://github.com/rob435/MarketCapture && cd MarketCapture
python3 -m venv .venv
.venv/bin/pip install -e '.[fast,read]'
```

| Extra | Adds |
| :--- | :--- |
| none | `websockets`: record, pack, fetch, metrics |
| `fast` | `orjson`, the recorder's JSON on its writer thread (`status.json` `fast_json`) |
| `read` | `numpy`, `polars`, `google-crc32c`: bars, quality, block files, the rebuilt book (the `tardis` export needs none of them) |
| `dev` | both, plus pytest, ruff, mypy |

## Quickstart

```bash
.venv/bin/market-tape check  --config market_tape/examples/bybit-quickstart.toml
.venv/bin/market-tape preflight --config market_tape/examples/bybit-quickstart.toml --root ./tape   # can this machine record it?
.venv/bin/market-tape record --config market_tape/examples/bybit-quickstart.toml --root ./tape
# Ctrl-C stops it. A stop leaves the open hour's segments raw, which the commands below read as they stand; the next start compresses them.
.venv/bin/market-tape hours    ./tape
.venv/bin/market-tape rows     ./tape --hours 2026-10-02T18 | head
.venv/bin/market-tape coverage ./tape --hours 2026-10-02T18
.venv/bin/market-tape quality  ./tape --hours 2026-10-02T18
.venv/bin/market-tape bars     ./tape --hours 2026-10-02T18 --interval 60 --out bars.parquet
.venv/bin/market-tape book     ./tape --hour 2026-10-02T18 --symbol BTCUSDT
.venv/bin/market-tape verify   ./tape --hours 2026-10-02T18 --rows   # every file against its receipt; also reads rclone:<remote>
```

`market_tape/examples/binance-quickstart.toml` is the same for Binance. `market_tape/examples/binance-full-book.toml` records Binance's full incremental book for a few majors. `market_tape/examples/bybit-full-universe.toml` records everything Bybit publishes for every listed USDT perpetual.

## Research: `liquidity-migration`

[`liquidity-migration`](https://github.com/rob435/liquidity-migration)'s research archive takes market data as Tardis.dev day files (`ec convert tardis`). `market-tape tardis` writes any source's days in that shape ([`market_tape/tardis.py`](market_tape/tardis.py): layout, columns, every rule), so a recorded day converts as a downloaded one does:

```bash
.venv/bin/market-tape tardis rclone:storagebox:market-tape/bybit-linear  --days 2026-10-02..2026-10-05 --out /data/tape-tardis --jobs 8
.venv/bin/market-tape tardis rclone:storagebox:market-tape/binance-usdm --days 2026-10-02..2026-10-05 --out /data/tape-tardis --jobs 8
ec convert tardis                 --root /data/tape-tardis --archive <archive> --from 2026-10-02 --to 2026-10-04 --metadata FILE
ec convert tardis --venue binance --root /data/tape-tardis --archive <archive> --from 2026-10-02 --to 2026-10-04
```

| Tardis type | From | Notes |
| :--- | :--- | :--- |
| `incremental_book_L2` | the depth Tardis records of the venue (its `SPEC.tardis_book_depth`): `book:50` for Bybit, `book:1000` for Binance; `--book-depth` names another | Every number keeps the venue's own decimal text; a day opens with the book carried over midnight |
| `book_ticker` | `book:1` | |
| `trades` | `trades` | Bybit's trade ids kept; Binance's are `@trade`'s |
| `derivative_ticker` | `ticker` (and Binance's `open_interest` poll) | |
| `liquidations` | `liquidations` | Bybit's `allLiquidation` states every liquidation, Binance's stream one a symbol a second |

`quotes`, `book_snapshot_5`, `book_snapshot_25` and `trades_lean` are written when named in `--types`, Tardis's `PERPETUALS` files with `--grouped`. `tardis-meta` writes the instruments and exchange answers Tardis's API gives, going on from the last one it gave (`--seed`). `parity` compares our files with Tardis's of the same day, or with what Tardis's free client makes of the live streams ([`tools/tardis_live.mjs`](tools/tardis_live.mjs)), which outlasts a subscription.

`local_timestamp` is this recorder's kernel receive stamp on the capture host, so the archive's receive times are the host's own and need no re-stamping. A day is exported only once the source holds its 24 hours (`--allow-partial` exports what is there); a symbol-day already in `<out>/<exchange>/exports.jsonl` is skipped, so the command is safe to run daily over a sliding window.

## A capture host

One command takes an Ubuntu 24.04 host from nothing to a capture that is proven to write, and a running one to a newer version:

```bash
sudo git clone https://github.com/rob435/MarketCapture /opt/market-capture && \
sudo /opt/market-capture/deploy/install.sh --tapes bybit-linear,binance-usdm --start

# later, to take up a newer version: a few seconds of tape between the two
sudo git -C /opt/market-capture pull --ff-only && sudo /opt/market-capture/deploy/install.sh --tapes bybit-linear,binance-usdm --start
```

[`deploy/install.sh`](deploy/install.sh) installs the packages, the user, the clock's servers, the venv and the units, asks [`market-tape preflight`](market_tape/preflight.py) of each tape whether it can be recorded here, enables the ones that pass and, with `--start`, starts them and waits until each one's `status.json` shows rows landing and none dropped. `--dry-run` prints every step and takes none; `--no-remote` ships nothing; `--remote-base REMOTE:PATH` names another store than `storagebox:market-tape`, and a later run without it ships to the same one. It can be run again at any time: a recorder already on this version is not restarted, nothing under `/etc/market-capture` is overwritten, and a tape no longer named goes on being shipped as long as its root is there.

It exits 0 when all that was asked for is in place, and otherwise ends with what is `left for you`. On a new host that is the store: put its host and user into `/etc/market-capture/rclone.conf`, have it take `/etc/market-capture/storagebox_ed25519.pub`, and run the command again. The recorders run meanwhile; nothing is packed or shipped until the remote has taken a file, stated its MD5 and deleted it. Ubuntu 22.04's Python is 3.10, which the recorder does not run on: the script says so, and takes a newer one once there is one (`ppa:deadsnakes/ppa`, `python3.12-venv`). `deploy/chrony.conf` names servers near Singapore; elsewhere put the nearest stratum 1 in `/etc/chrony/chrony.conf`, which is then yours and kept.

The same question by hand, on a host being tried out or when a tape fails:

```bash
.venv/bin/market-tape preflight --config deploy/capture/bybit-linear.toml --root /var/lib/market-capture/bybit-linear
.venv/bin/market-tape preflight --config deploy/capture/bybit-linear.toml --root /var/lib/market-capture/bybit-linear --running   # is the one that runs writing?
```

The tapes are the configs in [`deploy/capture/`](deploy/capture). [`bybit-linear.toml`](deploy/capture/bybit-linear.toml) and [`binance-usdm.toml`](deploy/capture/binance-usdm.toml) record every listed USDT perpetual (Bybit, over two connections a topic: 50-level book, trades, ticker, liquidations, funding, account ratio; Binance: top of book, trades, ticker, open interest and liquidations), each commented with its measured volume and sized for a 96 GB disk shared by both and a 1 Gbps unmetered line: change `max_disk_gb`, `min_free_disk_gb` and `monthly_gb` to fit yours. With `lighter-perp`, `okx-swap`, `bitget-futures` and `hyperliquid-perp` beside them the configs' `max_disk_gb` add up to more than 96 GB, which the script says.

| Unit (`deploy/systemd/`) | Cadence | Does |
| :--- | :--- | :--- |
| `market-capture-bybit.service`, `market-capture-binance.service` | continuous | `record`, root `/var/lib/market-capture/<tape>`; `MemoryMax` is what the config's `queue_max_mb` is derived from |
| `market-capture@<tape>.service` | continuous | `record` of any other `deploy/capture/<tape>.toml`, root `/var/lib/market-capture/<tape>`, `MemoryMax` 1 GB |
| `market-tape-pack.timer` | hourly at :10 | `pack` of every tape to the remote, keeping 6 shipped hours locally; a tape with no root is skipped |
| `market-tape-metrics.timer` | every minute | `metrics`: each `status.json` appended to `/var/lib/market-capture/metrics/` and pushed as line protocol when `/etc/market-capture/metrics.env` names a sink |

systemd restarts a recorder that exits, and one that hangs: each tells it that its writer and reader still move ([`market_tape/recorder/notify.py`](market_tape/recorder/notify.py)), and 15 minutes of silence end it with every thread's stack in the journal. A venue that is down is not a hang. Which tapes the last two units serve, and where to, is in their `tapes.conf` drop-ins, which `install.sh` writes.

A setting of this host's own goes into a drop-in, never into a unit file, which every install replaces. To keep three days of shipped hours on the disk, or to give a recorder more memory:

```bash
sudo systemctl edit market-tape-pack.service       # [Service]
                                                   # Environment=KEEP_HOURS=72
sudo systemctl edit market-capture-bybit.service   # [Service]
                                                   # MemoryMax=6G
```

A unit that was edited in place, as this README once said to, is kept beside the new one as `<unit>.edited` and named in the script's last lines; a remote written into it is carried over.

What of this has run, and where (2027-01-01): `install.sh`, the units, the watchdog, the upgrade from units without one, and the packing over SFTP ran under Ubuntu 24.04's own systemd 255, chrony 4.5 and rclone 1.60 in a container, against a local stand-in for the venue and an OpenSSH box. What `install.sh` has learnt since (the remembered remote, an edited unit kept, a root no longer recorded) ran on the tests' stand-in for a host alone. `preflight` ran against the live streams of all six venues, through a proxy, from a region where Bybit's and Binance's REST refuse. Not yet run: a host of its own, Ubuntu 22.04, a real NTP server behind `chronyc waitsync`, a Hetzner Storage Box, and a whole-universe recorder under the watchdog.

## Tests

```bash
.venv/bin/pip install -e '.[dev]'
.venv/bin/python -m pytest -n auto
.venv/bin/ruff check . && .venv/bin/mypy
LM_TAPE_SOAK=1 .venv/bin/python -m pytest tests/market_tape/test_record_stress.py   # a burst day on the host's universe, minutes
```

The recorder tests run the real recorder against local WebSocket and REST servers; `tests/market_tape/fixtures/` holds a real Bybit hour as the recorder wrote it, its archive and its block files.

## License

[MIT](LICENSE).
