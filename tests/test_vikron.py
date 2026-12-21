from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import cast

import pytest
import urllib3
import zstandard
from clickhouse_connect.driver.client import Client
from test_bars import SOURCES, TARGET, FakeClient

from tardis_dataloader.bar_builder import BarBuilder, BuildError
from tardis_dataloader.bars import FUTURES_BARS
from tardis_dataloader.config import Settings
from tardis_dataloader.vikron import (
    DAY_DATASETS,
    MARKET_DIR,
    VIKRON_FUTURES_BARS,
    HttpInserter,
    InsertError,
    VikronFile,
    discover_days,
    insert_sql,
    select_days,
)

HEADERS = {
    "trades": "timestamp,local_timestamp,id,side,price,amount",
    "derivative_ticker": (
        "timestamp,local_timestamp,funding_timestamp,funding_rate,predicted_funding_rate,"
        "open_interest,last_price,index_price,mark_price"
    ),
    "liquidations": "timestamp,local_timestamp,id,side,price,amount",
}


def _write(root: Path, data_type: str, day: str, symbol: str) -> None:
    path = root / MARKET_DIR / data_type / day.replace("-", "/") / f"{symbol}.csv.zst"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(zstandard.ZstdCompressor().compress(HEADERS[data_type].encode() + b"\n"))


def test_discover_days_groups_files_of_every_type(tmp_path: Path) -> None:
    for t in DAY_DATASETS:
        for s in ("BTCUSDT", "ETHUSDT"):
            _write(tmp_path, t, "2025-09-11", s)

    found = discover_days(tmp_path)

    assert list(found.days) == [dt.date(2025, 9, 11)]
    assert found.incomplete == []
    files = found.days[dt.date(2025, 9, 11)]
    assert sorted((f.data_type, f.symbol) for f in files) == sorted(
        (t, s) for t in DAY_DATASETS for s in ("BTCUSDT", "ETHUSDT")
    )
    assert files[0].name.startswith("binance/um_perpetual/")
    only_eth = discover_days(tmp_path, symbols=["ETHUSDT"]).days
    assert {f.symbol for f in only_eth[dt.date(2025, 9, 11)]} == {"ETHUSDT"}
    assert discover_days(tmp_path, start=dt.date(2025, 9, 12)).days == {}


def test_discover_days_leaves_out_only_symbols_lacking_a_file(tmp_path: Path) -> None:
    for t in DAY_DATASETS:
        _write(tmp_path, t, "2025-09-11", "BTCUSDT")
    _write(tmp_path, "trades", "2025-09-11", "ETHUSDT")  # no ticker or liquidations file
    _write(tmp_path, "trades", "2025-09-12", "BTCUSDT")  # a day still downloading

    found = discover_days(tmp_path)

    assert {f.symbol for f in found.days[dt.date(2025, 9, 11)]} == {"BTCUSDT"}
    assert dt.date(2025, 9, 12) not in found.days
    assert found.incomplete == [
        (dt.date(2025, 9, 11), "ETHUSDT", ["derivative_ticker", "liquidations"]),
        (dt.date(2025, 9, 12), "BTCUSDT", ["derivative_ticker", "liquidations"]),
    ]


def test_discover_days_skips_appledouble_files(tmp_path: Path) -> None:
    for t in DAY_DATASETS:
        _write(tmp_path, t, "2025-09-11", "BTCUSDT")
        _write(tmp_path, t, "2025-09-11", "._BTCUSDT")
    assert {f.symbol for f in discover_days(tmp_path).days[dt.date(2025, 9, 11)]} == {"BTCUSDT"}


def test_discover_days_keeps_symbols_of_any_name(tmp_path: Path) -> None:
    for t in DAY_DATASETS:
        _write(tmp_path, t, "2025-09-11", "币安人生USDT")
    assert {f.symbol for f in discover_days(tmp_path).days[dt.date(2025, 9, 11)]} == {
        "币安人生USDT"
    }


def _files(tmp_path: Path, day: str, symbols: tuple[str, ...]) -> list[VikronFile]:
    for t in DAY_DATASETS:
        for s in symbols:
            _write(tmp_path, t, day, s)
    return discover_days(tmp_path).days[dt.date.fromisoformat(day)]


def _loaded(files: list[VikronFile]) -> dict[str, tuple[int, int]]:
    return {f.name: (f.size, f.mtime_s) for f in files}


def test_select_days_skips_days_whose_files_are_all_loaded(tmp_path: Path) -> None:
    day = dt.date(2025, 9, 11)
    files = _files(tmp_path, "2025-09-11", ("BTCUSDT",))
    held = {day: frozenset({"BTCUSDT"})}
    changed = {**_loaded(files), files[0].name: (files[0].size + 1, files[0].mtime_s)}

    assert select_days({day: files}, _loaded(files), held) == {}
    assert select_days({day: files}, changed, held) == {day: files}
    assert select_days({day: files}, _loaded(files), held, force=True) == {day: files}
    assert select_days({day: files}, {}, {}) == {day: files}


def test_select_days_rebuilds_days_with_symbols_not_yet_loaded(tmp_path: Path) -> None:
    day = dt.date(2025, 9, 11)
    files = _files(tmp_path, "2025-09-11", ("BTCUSDT", "ETHUSDT"))
    btc_only = _loaded([f for f in files if f.symbol == "BTCUSDT"])

    todo = select_days({day: files}, btc_only, {day: frozenset({"BTCUSDT"})})

    assert todo == {day: files}


def test_select_days_skips_days_whose_bars_hold_other_symbols(tmp_path: Path) -> None:
    day = dt.date(2025, 9, 10)
    files = _files(tmp_path, "2025-09-10", ("BTCUSDT",))
    held = {day: frozenset({"BTCUSDT", "XEMUSDT"})}

    assert select_days({day: files}, {}, held, force=True) == {}


def test_insert_turns_lost_connections_into_retryable_errors(tmp_path: Path) -> None:
    path = tmp_path / "x.csv.zst"
    path.write_bytes(b"")
    settings = Settings("localhost", 8123, "default", "", "market", tmp_path)
    inserter = HttpInserter(settings, workers=1)

    class LostPool:
        def request(self, *args: object, **kwargs: object) -> object:
            raise urllib3.exceptions.ProtocolError("Connection aborted")

    inserter.pool = cast(urllib3.PoolManager, LostPool())
    with pytest.raises(InsertError) as e:
        inserter.insert("INSERT", path, {"symbol": "BTCUSDT"})
    assert e.value.retryable


def test_file_headers_are_the_datasets_without_exchange_and_symbol() -> None:
    for data_type, dataset in DAY_DATASETS.items():
        assert dataset.column_names[:2] == ["exchange", "symbol"]
        assert ",".join(dataset.column_names[2:]) == HEADERS[data_type]


def test_insert_sql_adds_symbol_and_converts_microseconds() -> None:
    sql = insert_sql("market", DAY_DATASETS["derivative_ticker"])
    assert sql.startswith("INSERT INTO `market`.`tardis_vikron_futures_derivative_ticker` (")
    assert (
        "SELECT 'binance-futures', {symbol:String}, fromUnixTimestamp64Micro(`timestamp`, 'UTC')"
        in sql
    )
    assert "`funding_timestamp` Nullable(Int64)" in sql
    assert "CODEC" not in sql
    assert sql.endswith("FORMAT CSVWithNames")


def test_vikron_bars_are_the_futures_bars_read_from_the_day_tables() -> None:
    assert VIKRON_FUTURES_BARS.table == FUTURES_BARS.table
    assert VIKRON_FUTURES_BARS.columns == FUTURES_BARS.columns
    assert {s.table for s in VIKRON_FUTURES_BARS.sources} == {
        d.table for d in DAY_DATASETS.values()
    }
    sql = VIKRON_FUTURES_BARS.select_sql("market", dt.date(2025, 9, 11))
    assert "tardis_vikron_futures_trades" in sql and "tardis_binance_futures_trades" not in sql


def test_build_day_refuses_to_replace_a_partition_holding_other_symbols() -> None:
    client = FakeClient(log_rows=[(585,)])  # the uniqExact(symbol) of other symbols
    builder = BarBuilder(cast(Client, client), "market", FUTURES_BARS)
    with pytest.raises(BuildError, match="585 symbols"):
        builder.build_day(dt.date(2025, 9, 10), SOURCES, symbols=frozenset({"BTCUSDT"}))
    assert client.target_commands() == []


def test_build_day_swaps_when_the_partition_holds_only_the_symbols() -> None:
    client = FakeClient(log_rows=[(0,)])
    builder = BarBuilder(cast(Client, client), "market", FUTURES_BARS)
    builder.build_day(dt.date(2025, 9, 10), SOURCES, symbols=frozenset({"BTCUSDT"}))
    assert client.target_commands() == [
        f"ALTER TABLE {TARGET} REPLACE PARTITION ID '20250910' FROM "
        f"`market`.`{FUTURES_BARS.table}_staging`"
    ]
