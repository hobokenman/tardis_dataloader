"""Build futures minute bars from Vikron's per-symbol daily tardis files.

Vikron (vikron-data.tech) resells Tardis's data as one zstd file per data type, symbol and UTC
day, ``<root>/binance/um_perpetual/<data_type>/YYYY/MM/DD/<SYMBOL>.csv.zst``. The files hold the
same columns as Tardis's own daily files without ``exchange`` and ``symbol``, and are split on
``local_timestamp`` the same way, so one day's files map to exactly one bar partition.

The tick tables the existing bars were built from are no longer kept, so each day's files are
loaded into day tables (``tardis_vikron_futures_*``) that hold one day at a time. Every file
is checked there (its header, every inserted row in the file's day, the dataset's invalid rows
dropped), and the day's bars are then built from the day tables with the same SQL, staging
checks and REPLACE PARTITION as ``tardis-bars futures``. Vikron's files cover a subset of
symbols, so a day is never swapped into a partition holding bars of other symbols: that would
delete them. The day tables are emptied again once the day is built.

``--compare`` builds a day only into staging and compares it with the bars already in the
target for the same symbols, without swapping, to check Vikron's data against Tardis's.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
import json
import logging
import re
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlencode

import urllib3
from clickhouse_connect.driver.client import Client

from tardis_dataloader.bar_builder import BarBuilder, BuildError
from tardis_dataloader.bars import FUTURES_BARS, BarTable
from tardis_dataloader.config import Settings
from tardis_dataloader.datasets import (
    DERIVATIVE_TICKER,
    FUTURES_TRADES,
    LIQUIDATIONS,
    LOAD_LOG_TABLE,
    TIMESTAMP_TYPES,
    Dataset,
    create_load_log_sql,
)
from tardis_dataloader.files import read_header
from tardis_dataloader.loader import LoadError

log = logging.getLogger(__name__)

EXCHANGE = "binance-futures"
MARKET_DIR = "binance/um_perpetual"
SYMBOL_RE = re.compile(r"^[A-Z0-9]+$")
# Relative difference above which two bar values count as different in --compare.
COMPARE_TOLERANCE = 1e-9


def _day_dataset(dataset: Dataset, table: str) -> Dataset:
    return dataclasses.replace(dataset, table=table, last_day=None)


# Vikron data type (directory) -> the tardis dataset it holds, renamed to its day table.
DAY_DATASETS: dict[str, Dataset] = {
    "trades": _day_dataset(FUTURES_TRADES, "tardis_vikron_futures_trades"),
    "derivative_ticker": _day_dataset(DERIVATIVE_TICKER, "tardis_vikron_futures_derivative_ticker"),
    "liquidations": _day_dataset(LIQUIDATIONS, "tardis_vikron_futures_liquidations"),
}

_RENAMED = {
    FUTURES_TRADES.table: DAY_DATASETS["trades"].table,
    DERIVATIVE_TICKER.table: DAY_DATASETS["derivative_ticker"].table,
    LIQUIDATIONS.table: DAY_DATASETS["liquidations"].table,
}

# The futures bars, built from the day tables instead of the tick tables.
VIKRON_FUTURES_BARS: BarTable = dataclasses.replace(
    FUTURES_BARS,
    sources=tuple(dataclasses.replace(s, table=_RENAMED[s.table]) for s in FUTURES_BARS.sources),
    checks=tuple((expr, _RENAMED[table]) for expr, table in FUTURES_BARS.checks),
)


@dataclass(frozen=True)
class VikronFile:
    path: Path
    data_type: str
    symbol: str
    day: dt.date
    size: int
    mtime: dt.datetime

    def relative_to(self, root: Path) -> str:
        return str(self.path.relative_to(root))


def discover_days(
    root: Path,
    start: dt.date | None = None,
    end: dt.date | None = None,
    symbols: Iterable[str] | None = None,
) -> dict[dt.date, list[VikronFile]]:
    """Each day's files, sorted by day.

    Days whose data types do not all hold the same symbols are skipped with a warning.
    """
    wanted = set(symbols) if symbols is not None else None
    found: dict[dt.date, dict[str, dict[str, VikronFile]]] = {}
    for data_type in DAY_DATASETS:
        base = root / MARKET_DIR / data_type
        if not base.is_dir():
            continue
        for path in base.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/[0-9][0-9]/*.csv.zst"):
            y, m, d = path.parts[-4:-1]
            day = dt.date(int(y), int(m), int(d))
            if (start and day < start) or (end and day > end):
                continue
            symbol = path.name.removesuffix(".csv.zst")
            if not SYMBOL_RE.match(symbol) or (wanted is not None and symbol not in wanted):
                continue
            stat = path.stat()
            found.setdefault(day, {}).setdefault(data_type, {})[symbol] = VikronFile(
                path=path,
                data_type=data_type,
                symbol=symbol,
                day=day,
                size=stat.st_size,
                mtime=dt.datetime.fromtimestamp(int(stat.st_mtime), tz=dt.UTC),
            )

    days: dict[dt.date, list[VikronFile]] = {}
    for day in sorted(found):
        by_type = found[day]
        if set(by_type) != set(DAY_DATASETS):
            log.warning("%s: skipped, files only for %s", day, sorted(by_type))
            continue
        symbol_sets = {t: frozenset(files) for t, files in by_type.items()}
        if len(set(symbol_sets.values())) != 1:
            # A symbol missing from one data type (no data, or a download still running)
            # must not leave the day's bars silently incomplete, so the whole day waits.
            common = frozenset.intersection(*symbol_sets.values())
            log.warning(
                "%s: skipped, data types hold different symbols: %s",
                day,
                "; ".join(
                    f"{t} lacks {sorted(common ^ s)}" for t, s in sorted(symbol_sets.items())
                ),
            )
            continue
        days[day] = [f for t in DAY_DATASETS for f in by_type[t].values()]
    return days


def _utc(at: dt.datetime) -> dt.datetime:
    """clickhouse-connect returns UTC columns as naive datetimes; file times are aware."""
    return at.replace(tzinfo=dt.UTC) if at.tzinfo is None else at


def select_days(
    days: dict[dt.date, list[VikronFile]],
    built: dict[dt.date, dt.datetime],
    target: dict[dt.date, frozenset[str]],
    force: bool = False,
) -> dict[dt.date, list[VikronFile]]:
    """The days to build.

    A day whose bars already hold symbols without files is skipped with a warning: its
    partition cannot be replaced without deleting them (the Tardis-built days before
    Vikron's history). Otherwise, unless ``force``, a day is skipped when it was built after
    its files last changed and its bars already hold every symbol with files, so a run
    limited by ``--symbols`` does not mark the day's other symbols as built.
    """
    todo = {}
    for day, files in days.items():
        symbols = frozenset(f.symbol for f in files)
        held = target.get(day, frozenset())
        if held - symbols:
            log.warning(
                "%s: skipped, its bars hold %d symbols without files, which a rebuild would delete",
                day,
                len(held - symbols),
            )
            continue
        up_to_date = day in built and _utc(built[day]) >= max(f.mtime for f in files)
        if not force and up_to_date and symbols <= held:
            continue
        todo[day] = files
    return todo


def _strip_codec(type_: str) -> str:
    return re.sub(r"\s+CODEC\(.*\)$", "", type_)


def insert_sql(database: str, dataset: Dataset, symbol: str) -> str:
    """INSERT of one symbol's file, read from the request body in CSVWithNames."""
    if not SYMBOL_RE.match(symbol):
        raise ValueError(f"unexpected symbol {symbol!r}")
    file_columns = dataset.columns[2:]  # the files have no exchange and symbol columns
    structure = []
    values = [f"'{EXCHANGE}'", f"'{symbol}'"]
    for name, type_ in file_columns:
        if type_ in TIMESTAMP_TYPES:
            structure.append(f"`{name}` {TIMESTAMP_TYPES[type_][0]}")
            values.append(f"fromUnixTimestamp64Micro(`{name}`, 'UTC')")
        else:
            structure.append(f"`{name}` {_strip_codec(type_)}")
            values.append(f"`{name}`")
    columns = ", ".join(f"`{name}`" for name, _ in dataset.columns)
    structure_sql = ", ".join(structure).replace("'", "\\'")
    return (
        f"INSERT INTO `{database}`.`{dataset.table}` ({columns}) "
        f"SELECT {', '.join(values)} FROM input('{structure_sql}') FORMAT CSVWithNames"
    )


class InsertError(RuntimeError):
    def __init__(self, message: str, code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


# ClickHouse error codes worth retrying the day for: out of memory, too many parts/queries.
RETRYABLE_CODES = {241, 252, 202}


class HttpInserter:
    """Streams zstd files into ClickHouse over HTTP as INSERT ... SELECT FROM input().

    clickhouse-connect only inserts into a table's columns, and the files lack the symbol
    column, so the INSERT goes over the HTTP interface directly, the file sent as it is
    with ``Content-Encoding: zstd``.
    """

    def __init__(self, settings: Settings, workers: int) -> None:
        self.url = f"http://{settings.host}:{settings.port}/"
        self.headers = {
            "X-ClickHouse-User": settings.user,
            "X-ClickHouse-Key": settings.password,
            "Content-Encoding": "zstd",
        }
        self.pool = urllib3.PoolManager(
            maxsize=workers, timeout=urllib3.Timeout(connect=600, read=6 * 3600), retries=False
        )

    def insert(self, sql: str, path: Path) -> int:
        """Insert the file; return the rows written."""
        params = urlencode({"query": sql, "wait_end_of_query": 1, "async_insert": 0})
        try:
            with path.open("rb") as body:
                response = self.pool.request(
                    "POST",
                    f"{self.url}?{params}",
                    body=body,
                    headers={**self.headers, "Content-Length": str(path.stat().st_size)},
                    preload_content=True,
                )
        except urllib3.exceptions.HTTPError as e:
            # Connection lost or timed out: the day restarts from empty tables, so retry it.
            raise InsertError(f"{path}: {e!r}", retryable=True) from e
        if response.status != 200:
            code_header = response.headers.get("X-ClickHouse-Exception-Code")
            code = int(code_header) if code_header else None
            raise InsertError(
                f"{path}: HTTP {response.status}: {response.data.decode(errors='replace')[:500]}",
                code=code,
                retryable=code in RETRYABLE_CODES or response.status >= 502,
            )
        summary = json.loads(response.headers.get("X-ClickHouse-Summary", "{}"))
        return int(summary.get("written_rows", -1))


class VikronBarBuilder:
    def __init__(self, client: Client, settings: Settings, root: Path, workers: int = 8) -> None:
        self.client = client
        self.database = settings.database
        self.root = root
        self.workers = workers
        self.inserter = HttpInserter(settings, workers)
        self.bars = BarBuilder(client, settings.database, VIKRON_FUTURES_BARS)

    def _table(self, dataset: Dataset) -> str:
        return f"`{self.database}`.`{dataset.table}`"

    def ensure_tables(self) -> None:
        self.client.command(create_load_log_sql(self.database))
        for dataset in DAY_DATASETS.values():
            # Recreated each run, empty, so they always match the dataset definitions.
            self.client.command(f"DROP TABLE IF EXISTS {self._table(dataset)}")
            self.client.command(dataset.create_table_sql(self.database))
        self.bars.ensure_tables()

    def built_days(self) -> dict[dt.date, dt.datetime]:
        """day -> built_at (UTC) for days already built."""
        return {d: _utc(at) for d, at in self.bars.built_days().items()}

    def target_symbols(self, days: Iterable[dt.date]) -> dict[dt.date, frozenset[str]]:
        """day -> the symbols the target already holds bars of, for days with any bars."""
        ids = sorted(d.strftime("%Y%m%d") for d in days)
        if not ids or not self.client.command(f"EXISTS TABLE {self.bars.table}"):
            return {}
        rows = self.client.query(
            f"SELECT _partition_id, groupUniqArray(symbol) FROM {self.bars.table} "
            f"WHERE _partition_id IN {{ids:Array(String)}} GROUP BY _partition_id",
            parameters={"ids": ids},
        ).result_rows
        return {
            dt.datetime.strptime(str(pid), "%Y%m%d").date(): frozenset(map(str, symbols))
            for pid, symbols in rows
        }

    def clear(self) -> None:
        for dataset in DAY_DATASETS.values():
            self.client.command(f"TRUNCATE TABLE {self._table(dataset)}")

    def load_day(
        self, day: dt.date, files: list[VikronFile]
    ) -> tuple[dict[str, tuple[int, dt.datetime]], list[list[object]]]:
        """Load the day's files into the emptied day tables, checked and stripped of invalid rows.

        Returns the bar builder's sources (day table -> kept rows) and the load log rows.
        """
        self.clear()
        for f in files:
            header = read_header(f.path, "zstd")
            expected = DAY_DATASETS[f.data_type].column_names[2:]
            if header != expected:
                raise LoadError(f"{f.path}: header {header} != expected {expected}")

        def insert(f: VikronFile) -> int:
            dataset = DAY_DATASETS[f.data_type]
            return self.inserter.insert(insert_sql(self.database, dataset, f.symbol), f.path)

        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            written = dict(zip(files, pool.map(insert, files), strict=True))

        partition_id = day.strftime("%Y%m%d")
        sources: dict[str, tuple[int, dt.datetime]] = {}
        log_rows: list[list[object]] = []
        for data_type, dataset in DAY_DATASETS.items():
            invalid = dataset.invalid_rows
            staged = self.client.query(
                f"SELECT symbol, _partition_id, count(), countIf({invalid}) "
                f"FROM {self._table(dataset)} GROUP BY symbol, _partition_id"
            ).result_rows
            got: dict[str, tuple[int, int]] = {}
            for symbol, pid, n, bad in staged:
                if str(pid) != partition_id:
                    raise LoadError(
                        f"{day} {data_type} {symbol}: {n} rows outside the file's "
                        f"local_timestamp day (partition {pid}). Target table left unchanged."
                    )
                got[str(symbol)] = (int(n), int(bad))
            type_files = [f for f in files if f.data_type == data_type]
            for f in type_files:
                n, bad = got.pop(f.symbol, (0, 0))
                if n != written[f]:
                    raise LoadError(
                        f"{f.path}: inserted {written[f]} rows but the day table holds {n}. "
                        f"Target table left unchanged."
                    )
                log_rows.append(
                    [dataset.table, f.relative_to(self.root), day, f.size, f.mtime, n - bad, bad]
                )
            if got:
                raise LoadError(f"{day} {data_type}: rows of unexpected symbols {sorted(got)}")

            dropped = sum(bad for _, _, _, bad in staged)
            kept = sum(n for _, _, n, _ in staged) - dropped
            if dropped:
                self.client.command(
                    f"ALTER TABLE {self._table(dataset)} DELETE WHERE {invalid}",
                    settings={"mutations_sync": 2},
                )
                remaining = int(
                    self.client.query(f"SELECT count() FROM {self._table(dataset)}").result_rows[0][
                        0
                    ]
                )
                if remaining != kept:
                    raise LoadError(
                        f"{day} {data_type}: dropping {dropped} invalid rows left {remaining}, "
                        f"expected {kept}. Target table left unchanged."
                    )
            sources[dataset.table] = (kept, dt.datetime.now(dt.UTC))
        return sources, log_rows

    def build_day(self, day: dt.date, files: list[VikronFile]) -> int:
        """Load the day's files and replace the day's bar partition; return the bar count."""
        started = time.monotonic()
        sources, log_rows = self.load_day(day, files)
        symbols = frozenset(f.symbol for f in files)
        bars = self.bars.build_day(day, sources, symbols=symbols)
        self.client.insert(
            f"{self.database}.{LOAD_LOG_TABLE}",
            log_rows,
            column_names=["table", "file", "day", "file_size", "file_mtime", "rows", "dropped"],
        )
        self.clear()
        log.info(
            "%s: %d symbols, %s, %d bars, %.1fs",
            day,
            len(symbols),
            ", ".join(
                f"{t.removeprefix('tardis_vikron_futures_')} {n}" for t, (n, _) in sources.items()
            ),
            bars,
            time.monotonic() - started,
        )
        return bars

    def compare_day(self, day: dt.date, files: list[VikronFile]) -> dict[str, int]:
        """Stage the day's bars and count differences from the target's bars of the same symbols.

        Returns ``bars`` (staged), ``target_bars``, ``only_target`` and ``only_staged`` (bars
        missing from the other side) and, per column, the bars present on both sides whose
        values differ (relative tolerance COMPARE_TOLERANCE; NULL equals only NULL).
        """
        sources, _ = self.load_day(day, files)
        bars = self.bars.stage_day(day, sources)
        symbols = sorted({f.symbol for f in files})
        columns = [c.name for c in VIKRON_FUTURES_BARS.columns]
        diffs = []
        for c in columns:
            s, t = f"s.`{c}`", f"t.`{c}`"
            same = (
                f"({s} IS NULL AND {t} IS NULL) OR ({s} IS NOT NULL AND {t} IS NOT NULL AND "
                f"abs({s} - {t}) <= {COMPARE_TOLERANCE} * greatest(abs({s}), abs({t})))"
            )
            diffs.append(f"countIf(in_both AND NOT ifNull({same}, 0)) AS `{c}`")
        cols = ", ".join(f"`{c}`" for c in columns)
        query = (
            "WITH ifNull(s.present, 0) = 1 AND ifNull(t.present, 0) = 1 AS in_both "
            "SELECT countIf(s.present = 1) AS bars, countIf(t.present = 1) AS target_bars, "
            "countIf(ifNull(s.present, 0) = 0) AS only_target, "
            "countIf(ifNull(t.present, 0) = 0) AS only_staged, "
            + ", ".join(diffs)
            + f" FROM (SELECT symbol, timestamp, 1 AS present, {cols}"
            f" FROM {self.bars.staging}) AS s"
            f" FULL OUTER JOIN (SELECT symbol, timestamp, 1 AS present, {cols}"
            f" FROM {self.bars.table} WHERE _partition_id = {{p:String}}"
            f" AND symbol IN {{s:Array(String)}}) AS t USING (symbol, timestamp)"
            " SETTINGS join_use_nulls = 1"
        )
        result = self.client.query(query, parameters={"p": day.strftime("%Y%m%d"), "s": symbols})
        row = result.result_rows[0]
        names = ["bars", "target_bars", "only_target", "only_staged", *columns]
        counts = {name: int(v) for name, v in zip(names, row, strict=True)}
        if counts["bars"] != bars:
            raise BuildError(f"{day}: staging holds {bars} bars but the join saw {counts['bars']}")
        self.client.command(f"TRUNCATE TABLE {self.bars.staging}")
        self.clear()
        return counts
