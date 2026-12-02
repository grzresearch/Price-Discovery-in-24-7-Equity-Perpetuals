"""Local market database: typed Parquet files plus DuckDB views over them.

    import marketdb
    con = marketdb.connect()                      # DuckDB connection with one view per dataset
    con.sql("SELECT * FROM stocks_1m WHERE ticker = 'AAPL' LIMIT 5").df()
    df = marketdb.stocks("AAPL", "2024-01-02", "2024-01-03", regular_hours=True)

All timestamps are UTC (`ts`, TIMESTAMP WITH TIME ZONE); the connection's time zone is
set to UTC, so date strings in filters mean UTC as well. Paths are resolved relative to
this file, so the whole folder can be moved. `py marketdb.py` rewrites market.duckdb
(the same views, for DBeaver / DuckDB CLI) after a move.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent

# view name -> (file pattern below data/, hive partition columns and their types)
DATASETS = {
    "stocks_1m": ("stocks_1m/*/*.parquet", {"ticker": "VARCHAR"}),
    "options_1m": ("options_1m/*/*/*.parquet", {"underlying": "VARCHAR", "expiry_year": "INTEGER"}),
    "futures_1m": ("futures_1m/*/*.parquet", {"root": "VARCHAR"}),
    "futures_tick": ("futures_tick/*/*.parquet", {"root": "VARCHAR"}),
    "index_1m": ("index_1m/*/*.parquet", {"symbol": "VARCHAR"}),
    "index_tick": ("index_tick/*/*.parquet", {"symbol": "VARCHAR"}),
    "crypto_1m": ("crypto_1m/*/*.parquet", {"symbol": "VARCHAR"}),
    "commodity_1m": ("commodity_1m/*/*.parquet", {"symbol": "VARCHAR"}),
    "macro_1d": ("macro_1d/*.parquet", {}),
    "hl_l2_1m": ("hl_l2_1m/*/*/*.parquet", {"dex": "VARCHAR", "symbol": "VARCHAR"}),
    "hl_fills": ("hl_fills/*/*.parquet", {"dex": "VARCHAR"}),
    "hl_candles_1m": ("hl_candles_1m/*/*.parquet", {"dex": "VARCHAR"}),
    "hl_funding": ("hl_funding/*/*.parquet", {"dex": "VARCHAR"}),
    "stocks_1d": ("stocks_1d/*.parquet", {}),
}
CATALOG = {
    "instruments": "catalog/instruments.parquet",
    "source_files": "catalog/source_files.parquet",
    "hl_instruments": "catalog/hl_instruments.parquet",
}


def _view_sql(name: str, pattern: str, hive: dict, root: Path) -> str:
    path = (root / "data" / pattern).as_posix()
    if hive:
        types = ", ".join(f"'{k}': {v}" for k, v in hive.items())
        return (f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{path}', "
                f"hive_partitioning = true, hive_types = {{{types}}}, union_by_name = true)")
    return f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{path}')"


def _create_views(con: duckdb.DuckDBPyConnection, root: Path) -> list[str]:
    created = []
    for name, (pattern, hive) in DATASETS.items():
        if next((root / "data").glob(pattern), None) is not None:
            con.execute(_view_sql(name, pattern, hive, root))
            created.append(name)
    for name, rel in CATALOG.items():
        if (root / rel).exists():
            con.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{(root / rel).as_posix()}')")
            created.append(name)
    return created


def connect(database: str = ":memory:", root: Path | str | None = None) -> duckdb.DuckDBPyConnection:
    """DuckDB connection (in memory by default) with a view for every dataset that exists.

    Parquet footers are cached per connection, so reuse one connection for repeated queries.
    """
    con = duckdb.connect(database)
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET parquet_metadata_cache = true")
    con.execute("SET enable_progress_bar = false")
    _create_views(con, Path(root) if root else ROOT)
    return con


def _lit(value: str) -> str:
    """SQL string literal; partition filters must be literals so DuckDB can skip whole files."""
    return "'" + str(value).replace("'", "''") + "'"


def write_duckdb_file(root: Path | str | None = None) -> Path:
    """(Re)write market.duckdb next to the data so GUI tools see the same views."""
    root = Path(root) if root else ROOT
    target, tmp = root / "market.duckdb", root / "market.duckdb.tmp"
    tmp.unlink(missing_ok=True)
    con = duckdb.connect(str(tmp))
    try:
        con.execute("SET TimeZone = 'UTC'")
        _create_views(con, root)
    finally:
        con.close()
    target.unlink(missing_ok=True)
    tmp.rename(target)
    return target


def _range(sql: str, params: list, start, end, col: str = "ts") -> tuple[str, list]:
    if start is not None:
        sql += f" AND {col} >= ?"
        params.append(start)
    if end is not None:
        sql += f" AND {col} < ?"
        params.append(end)
    return sql, params


def stocks(ticker: str, start=None, end=None, regular_hours: bool = False, con=None):
    """1-minute bars of one stock/ETF as a pandas DataFrame (end exclusive)."""
    con = con or connect()
    sql, params = _range(f"SELECT ts, open, high, low, close, volume, source FROM stocks_1m WHERE ticker = {_lit(ticker)}",
                         [], start, end)
    if regular_hours:
        sql += " AND strftime(timezone('America/New_York', ts), '%H:%M') BETWEEN '09:30' AND '15:59'"
    return con.execute(sql + " ORDER BY ts", params).df()


def options(underlying: str, start=None, end=None, expiry=None, right: str | None = None, con=None):
    """1-minute option bars of one underlying; optionally one expiry ('YYYY-MM-DD') and 'C'/'P'."""
    con = con or connect()
    sql, params = _range(f"SELECT * EXCLUDE (underlying) FROM options_1m WHERE underlying = {_lit(underlying)}",
                         [], start, end)
    if expiry is not None:
        exp = date.fromisoformat(str(expiry)[:10])
        sql += f" AND expiry_year = {exp.year} AND expiry = ?"
        params.append(exp)
    if right is not None:
        sql += ' AND "right" = ?'
        params.append(right)
    return con.execute(sql + ' ORDER BY expiry, ts, "right", strike', params).df()


def futures(root: str, start=None, end=None, ticks: bool = False, con=None):
    """1-minute bars (or ticks) of a continuous futures contract: ES, NQ, GC, SI."""
    con = con or connect()
    view = "futures_tick" if ticks else "futures_1m"
    sql, params = _range(f"SELECT * EXCLUDE (root) FROM {view} WHERE root = {_lit(root)}", [], start, end)
    return con.execute(sql + " ORDER BY ts", params).df()


def hl_candles(symbol: str, start=None, end=None, dex: str = "hyperliquid", con=None):
    """1-minute Hyperliquid candles of one market; symbol without dex prefix (e.g. 'NVDA' with dex='xyz')."""
    con = con or connect()
    sql, params = _range(f"SELECT * EXCLUDE (dex, symbol) FROM hl_candles_1m WHERE dex = {_lit(dex)} "
                         f"AND symbol = {_lit(symbol)}", [], start, end)
    return con.execute(sql + " ORDER BY ts", params).df()


def hl_funding(symbol: str, start=None, end=None, dex: str = "hyperliquid", con=None):
    """Hourly funding rates of one Hyperliquid market (rate per hour; positive = longs pay shorts)."""
    con = con or connect()
    sql, params = _range(f"SELECT ts, funding_rate, premium FROM hl_funding WHERE dex = {_lit(dex)} "
                         f"AND symbol = {_lit(symbol)}", [], start, end)
    return con.execute(sql + " ORDER BY ts", params).df()


def macro(series: str | None = None, con=None):
    """Daily macro series (FEDFUNDS, CPIYOY, US10Y, VIX, ...); all series if none given."""
    con = con or connect()
    if series is None:
        return con.execute("SELECT * FROM macro_1d ORDER BY series, date").df()
    return con.execute("SELECT * FROM macro_1d WHERE series = ? ORDER BY date", [series]).df()


def instruments(dataset: str | None = None, con=None):
    """Catalog: one row per dataset and symbol with rows, time range, sources and file counts."""
    con = con or connect()
    if dataset is None:
        return con.execute("SELECT * FROM instruments ORDER BY dataset, symbol").df()
    return con.execute("SELECT * FROM instruments WHERE dataset = ? ORDER BY symbol", [dataset]).df()


if __name__ == "__main__":
    print("geschrieben:", write_duckdb_file())
