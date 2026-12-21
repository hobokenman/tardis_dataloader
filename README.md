# tardis_dataloader

Imports tick data files in [tardis.dev](https://tardis.dev) CSV format from local disk into ClickHouse.

## Setup

```sh
uv sync
cp .env.example .env   # fill in ClickHouse credentials
```

## Usage

```sh
uv run tardis-load liquidations --dry-run          # list files that would load
uv run tardis-load liquidations --start 2022-01-01 --end 2022-01-31
uv run tardis-load liquidations                    # everything not yet loaded
```

Each daily file replaces its own day partition (`toDate(local_timestamp)`), and loaded
files are recorded in `market.tardis_load_log`, so reruns skip files that are already
loaded. Use `--force` to reload them.

Rows matching a dataset's invalid-row predicate (for liquidations, `price` or `amount` not > 0) are
dropped before they reach the table; `tardis_load_log.dropped` records how many per file.

| Dataset | Source | Table |
|---|---|---|
| `liquidations` | `binance-futures/liquidations` | `market.tardis_binance_futures_liquidations` |

## Futures bars from Vikron files

[Vikron](https://vikron-data.tech) resells Tardis data as one zstd file per data type, symbol
and day (`<root>/binance/um_perpetual/{trades,derivative_ticker,liquidations}/YYYY/MM/DD/<SYMBOL>.csv.zst`).
`tardis-vikron-bars` builds `market.tardis_binance_futures_bars_1m` from them, run on the host
that holds the files:

```sh
uv run tardis-vikron-bars --dry-run                              # days that would be built
uv run tardis-vikron-bars --compare --start 2025-09-09 --end 2025-09-10   # check against built bars
uv run tardis-vikron-bars --start 2025-09-11                     # build; skips built days
uv run tardis-bars futures-1h                                    # then resample the months
```

Each day's files are loaded into day tables (`market.tardis_vikron_futures_*`, emptied after
the day), checked like `tardis-load` (header, every row in the file's day, invalid rows dropped,
each file logged in `tardis_load_log`), and the bars are built with the same SQL and checks as
`tardis-bars futures`. The files cover only some symbols, so a day is never swapped into a
partition that holds bars of other symbols. `--compare` builds into staging only and counts
the bars and column values that differ from the target's bars of the same symbols.
