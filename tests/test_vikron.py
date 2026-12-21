from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import cast

import pytest
import zstandard
from clickhouse_connect.driver.client import Client
from test_bars import SOURCES, TARGET, FakeClient

from tardis_dataloader.bar_builder import BarBuilder, BuildError
from tardis_dataloader.bars import FUTURES_BARS
from tardis_dataloader.loader import LoadError
from tardis_dataloader.vikron import (
    DAY_DATASETS,
    MARKET_DIR,
    VIKRON_FUTURES_BARS,
    discover_days,
    insert_sql,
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
    _write(tmp_path, "trades", "2025-09-12", "BTCUSDT")  # only one type: skipped

    days = discover_days(tmp_path)

    assert list(days) == [dt.date(2025, 9, 11)]
    assert sorted((f.data_type, f.symbol) for f in days[dt.date(2025, 9, 11)]) == sorted(
        (t, s) for t in DAY_DATASETS for s in ("BTCUSDT", "ETHUSDT")
    )
    only_eth = discover_days(tmp_path, symbols=["ETHUSDT"])
    assert {f.symbol for f in only_eth[dt.date(2025, 9, 11)]} == {"ETHUSDT"}
    assert discover_days(tmp_path, start=dt.date(2025, 9, 12)) == {}


def test_discover_days_rejects_types_with_different_symbols(tmp_path: Path) -> None:
    for t in DAY_DATASETS:
        _write(tmp_path, t, "2025-09-11", "BTCUSDT")
    _write(tmp_path, "trades", "2025-09-11", "ETHUSDT")
    with pytest.raises(LoadError, match="different symbols"):
        discover_days(tmp_path)


def test_file_headers_are_the_datasets_without_exchange_and_symbol() -> None:
    for data_type, dataset in DAY_DATASETS.items():
        assert dataset.column_names[:2] == ["exchange", "symbol"]
        assert ",".join(dataset.column_names[2:]) == HEADERS[data_type]


def test_insert_sql_adds_symbol_and_converts_microseconds() -> None:
    sql = insert_sql("market", DAY_DATASETS["derivative_ticker"], "BTCUSDT")
    assert sql.startswith("INSERT INTO `market`.`tardis_vikron_futures_derivative_ticker` (")
    assert (
        "SELECT 'binance-futures', 'BTCUSDT', fromUnixTimestamp64Micro(`timestamp`, 'UTC')" in sql
    )
    assert "`funding_timestamp` Nullable(Int64)" in sql
    assert "CODEC" not in sql
    assert sql.endswith("FORMAT CSVWithNames")
    with pytest.raises(ValueError):
        insert_sql("market", DAY_DATASETS["trades"], "BTC'; DROP")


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
