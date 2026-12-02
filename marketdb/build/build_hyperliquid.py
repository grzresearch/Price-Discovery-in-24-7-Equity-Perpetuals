"""Add the Hyperliquid data fetched from Hydromancer Reservoir to the market database.

Input: the Reservoir cache of the fetcher project, laid out as
  <raw>/by_dex/<dex>/fills/perp/all/date=YYYY-MM-DD/fills.parquet      (every fill of the day)
  <raw>/by_dex/<dex>/orderbook/1m/perps/date=YYYY-MM-DD/<coin>.parquet  (1-min, 20-level L2)

Output (typed, sorted, zstd Parquet):
  data/hl_fills/dex=<dex>/<YYYY-MM-DD>.parquet           sorted by coin, ts, trade_id
  data/hl_l2_1m/dex=<dex>/symbol=<coin>/<YYYY-MM>.parquet  bids/asks as list<struct<px, sz, n>>
  data/hl_candles_1m/dex=<dex>/<YYYY-MM>.parquet         1-minute candles from the taker fills, sorted by symbol, ts
  catalog/hl_instruments.parquet                         one row per dex and symbol

Prices, sizes and fees are converted from decimal/text to DOUBLE. `symbol` is the coin
without the HIP-3 prefix ("xyz:NVDA" -> "NVDA"), so fills and order books join on (dex, symbol).
A re-run writes only new or changed fill days and order-book months: changes are detected by
the count and size of the source files (catalog/_hl_fills_manifest.json, _hl_l2_manifest.json), and
fill days written with an older column layout are rebuilt. Reservoir republished the fills from
2026-03-21 with deployer_fee and priority_gas; they are NULL where the local source file predates that.
--force rebuilds everything.

Usage:
  py -I build_hyperliquid.py --raw <fetcher/data/raw> --db <marketdb dir>
                             [--dexes a,b] [--limit-days N] [--threads 6] [--force]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # for marketdb.py

PARQUET_OPTS = "FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 6, ROW_GROUP_SIZE 1000000"

OPTIONAL_DECIMALS = ("deployer_fee", "priority_gas")  # added by Reservoir in March 2026; NULL for older files

FILLS_SQL = """
SELECT
    "timestamp"                                   AS ts,
    coin,
    regexp_replace(coin, '^[^:]+:', '')           AS symbol,
    side,
    price::DOUBLE                                 AS price,
    size::DOUBLE                                  AS size,
    crossed,
    direction,
    trade_id,
    order_id,
    address,
    fee::DOUBLE                                   AS fee,
    fee_token,
    realized_pnl::DOUBLE                          AS realized_pnl,
    start_position::DOUBLE                        AS start_position,
    is_liquidation,
    liquidation_mark_px::DOUBLE                   AS liquidation_mark_px,
    liquidation_method,
    builder,
    builder_fee::DOUBLE                           AS builder_fee,
    {optional},
    twap_id,
    client_order_id,
    tx_hash,
    base_symbol,
    quote_symbol
FROM read_parquet(?)
ORDER BY coin, ts, trade_id
"""

L2_SQL = """
SELECT
    epoch_ms(block_time_ms)::TIMESTAMPTZ                                           AS ts,
    block_number,
    list_transform(bids, x -> {'px': x.px::DOUBLE, 'sz': x.sz::DOUBLE, 'n': x.n})  AS bids,
    list_transform(asks, x -> {'px': x.px::DOUBLE, 'sz': x.sz::DOUBLE, 'n': x.n})  AS asks
FROM read_parquet(?, union_by_name = true)  -- a month may mix text and decimal day files
"""


# Every trade appears twice in hl_fills; its crossed (taker) row is counted once here. Fills of one block
# share a timestamp, so open/close order by (ts, order_id) and, within one sweeping order, by price.
# A liquidation is a market sale/purchase by the liquidated account (taker) or a backstop transfer, where
# the vault is the taker on the opposite side; liq_long_volume is the volume of liquidated longs.
CANDLES_SQL = """
SELECT symbol, minute AS ts, open, high, low, close, volume, notional, trades,
       buy_volume, sell_volume, buy_trades, liq_long_volume, liq_short_volume
FROM (
    SELECT
        symbol,
        date_trunc('minute', ts)                                                            AS minute,
        arg_min(price, (ts, order_id, CASE WHEN side = 'buy' THEN price ELSE -price END))   AS open,
        max(price)                                                                          AS high,
        min(price)                                                                          AS low,
        arg_max(price, (ts, order_id, CASE WHEN side = 'buy' THEN price ELSE -price END))   AS close,
        sum(size)                                                                           AS volume,
        sum(price * size)                                                                   AS notional,
        count(*)                                                                            AS trades,
        coalesce(sum(size) FILTER (WHERE side = 'buy'), 0)                                  AS buy_volume,
        coalesce(sum(size) FILTER (WHERE side = 'sell'), 0)                                 AS sell_volume,
        count(*) FILTER (WHERE side = 'buy')                                                AS buy_trades,
        coalesce(sum(size) FILTER (WHERE (liquidation_method = 'market' AND side = 'sell')
                                      OR (liquidation_method = 'backstop' AND side = 'buy')), 0)  AS liq_long_volume,
        coalesce(sum(size) FILTER (WHERE (liquidation_method = 'market' AND side = 'buy')
                                      OR (liquidation_method = 'backstop' AND side = 'sell')), 0) AS liq_short_volume
    FROM read_parquet(?, hive_partitioning = false)
    WHERE crossed
    GROUP BY symbol, minute
)
ORDER BY symbol, ts
"""


def hold_lock(path: Path):
    """Keep an OS file lock for the life of the process, so two imports never replace the same files.
    The OS drops the lock when the process ends, even after a crash."""
    path.parent.mkdir(parents=True, exist_ok=True)
    f = open(path, "a+b")
    f.seek(0)
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        sys.exit(f"Abbruch: ein anderer Import hält {path} - es darf nur einer gleichzeitig laufen.")
    return f


def atomic_copy(con, select_sql: str, params: list, target: Path):
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.unlink(missing_ok=True)
    con.execute(f"COPY ({select_sql}) TO '{tmp.as_posix()}' ({PARQUET_OPTS})", params)
    os.replace(tmp, target)


def discover(raw: Path, dexes: set[str], limit_days: int | None):
    fills, l2 = [], defaultdict(list)
    for p in sorted(raw.glob("by_dex/*/fills/perp/all/date=*/fills.parquet")):
        dex, date = p.parts[-6], p.parts[-2].removeprefix("date=")
        if not dexes or dex in dexes:
            fills.append((dex, date, p))
    for p in sorted(raw.glob("by_dex/*/orderbook/1m/perps/date=*/*.parquet")):
        dex, date, coin = p.parts[-6], p.parts[-2].removeprefix("date="), p.stem
        if not dexes or dex in dexes:
            l2[(dex, coin)].append((date, p))
    if limit_days:
        keep = {}
        for dex, date, _ in fills:
            keep.setdefault(dex, set())
            if len(keep[dex]) < limit_days:
                keep[dex].add(date)
        fills = [f for f in fills if f[1] in keep.get(f[0], set())]
        l2 = {k: v[:limit_days] for k, v in l2.items()}
    return fills, l2


def columns(con, sql: str, params: list) -> list[str]:
    return [r[0] for r in con.execute(f"DESCRIBE {sql}", params).fetchall()]


def fills_select(con, path: Path) -> str:
    present = set(columns(con, "SELECT * FROM read_parquet(?)", [path.as_posix()]))
    optional = ",\n    ".join(f"{c}::DOUBLE AS {c}" if c in present else f"NULL::DOUBLE AS {c}" for c in OPTIONAL_DECIMALS)
    return FILLS_SQL.format(optional=optional)


def build_fills(con, db: Path, fills, force: bool):
    """One output file per dex and day; rebuilt when the source file's size changed (refreshed in the bucket)
    or when it lacks columns that FILLS_SQL writes now (built by an older version of this script)."""
    manifest_path = db / "catalog" / "_hl_fills_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    layout = None  # output columns of FILLS_SQL, the same for every source file
    done = skipped = 0
    t0 = time.perf_counter()
    for i, (dex, date, path) in enumerate(fills, 1):
        target = db / "data" / "hl_fills" / f"dex={dex}" / f"{date}.parquet"
        key, size = target.relative_to(db).as_posix(), path.stat().st_size
        if target.exists() and key not in manifest:
            manifest[key] = size  # built before this manifest existed, from the same local file
        if target.exists() and manifest[key] == size and not force:
            layout = layout or columns(con, fills_select(con, path), [path.as_posix()])
            if columns(con, "SELECT * FROM read_parquet(?, hive_partitioning = false)", [target.as_posix()]) == layout:
                skipped += 1
                continue
        atomic_copy(con, fills_select(con, path), [path.as_posix()], target)
        manifest[key] = size
        done += 1
        if done % 20 == 0:
            print(f"  Fills [{i}/{len(fills)}] {dex} {date}  ({(time.perf_counter() - t0) / 60:.1f} min)", flush=True)
            manifest_path.write_text(json.dumps(manifest, indent=0, sort_keys=True), encoding="utf-8")
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=0, sort_keys=True), encoding="utf-8")
    return done, skipped


def build_l2(con, db: Path, l2, force: bool):
    """One file per market and month; rebuilt when its daily source files changed (count or total size)."""
    manifest_path = db / "catalog" / "_hl_l2_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    done = 0
    for (dex, coin), items in sorted(l2.items()):
        folder = db / "data" / "hl_l2_1m" / f"dex={dex}" / f"symbol={re.sub(r'[<>:\"/\\\\|?*]', '_', coin)}"
        by_month = defaultdict(list)
        for date, path in items:
            by_month[date[:7]].append(path.as_posix())
        for month, paths in sorted(by_month.items()):
            target = folder / f"{month}.parquet"
            key = target.relative_to(db).as_posix()
            signature = f"{len(paths)}:{sum(os.path.getsize(p) for p in paths)}"
            if target.exists() and manifest.get(key) == signature and not force:
                continue
            atomic_copy(con, L2_SQL + " ORDER BY ts", [paths], target)
            manifest[key] = signature
            done += 1
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=0, sort_keys=True), encoding="utf-8")
    return done


def build_candles(con, db: Path, force: bool):
    """One candle file per dex and month; rebuilt when that month's fill day files changed (count or total size)."""
    manifest_path = db / "catalog" / "_hl_candles_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    months = defaultdict(list)
    for p in sorted((db / "data" / "hl_fills").glob("dex=*/*.parquet")):
        months[(p.parent.name, p.stem[:7])].append(p)
    done = 0
    for (dex_dir, month), paths in sorted(months.items()):
        target = db / "data" / "hl_candles_1m" / dex_dir / f"{month}.parquet"
        key = target.relative_to(db).as_posix()
        signature = f"{len(paths)}:{sum(p.stat().st_size for p in paths)}"
        if target.exists() and manifest.get(key) == signature and not force:
            continue
        atomic_copy(con, CANDLES_SQL, [[p.as_posix() for p in paths]], target)
        manifest[key] = signature
        done += 1
    manifest_path.write_text(json.dumps(manifest, indent=0, sort_keys=True), encoding="utf-8")
    return done


def build_catalog(db: Path):
    import marketdb
    con = marketdb.connect(root=db)
    target = db / "catalog" / "hl_instruments.parquet"
    atomic_copy(con, """
        WITH f AS (
            SELECT dex, symbol, any_value(coin) AS coin, any_value(quote_symbol) AS quote,
                   count(*) AS fill_rows, count(*) FILTER (WHERE crossed) AS trades,
                   sum(price * size) FILTER (WHERE crossed) AS notional,
                   count(*) FILTER (WHERE is_liquidation AND crossed) AS liquidation_trades,
                   min(ts) AS fills_first_ts, max(ts) AS fills_last_ts
            FROM hl_fills GROUP BY ALL),
        b AS (
            SELECT dex, symbol, count(*) AS l2_rows, min(ts) AS l2_first_ts, max(ts) AS l2_last_ts
            FROM hl_l2_1m GROUP BY ALL)
        SELECT dex, symbol, f.coin, f.quote, f.fill_rows, f.trades, f.notional, f.liquidation_trades,
               f.fills_first_ts, f.fills_last_ts, b.l2_rows, b.l2_first_ts, b.l2_last_ts
        FROM f FULL OUTER JOIN b USING (dex, symbol)
        ORDER BY dex, f.notional DESC NULLS LAST""", [], target)
    rows = con.execute(f"SELECT count(*) FROM '{target.as_posix()}'").fetchone()[0]
    con.close()
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", required=True, type=Path, help="fetcher/data/raw")
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--dexes", default="")
    ap.add_argument("--limit-days", type=int, default=None, help="nur die ersten N Tage je Börse (Test)")
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--memory", default="6GB")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    lock = hold_lock(args.db / "catalog" / "_build_hyperliquid.lock")  # noqa: F841  held until the process ends
    t0 = time.perf_counter()
    fills, l2 = discover(args.raw, {d for d in args.dexes.split(",") if d}, args.limit_days)
    print(f"Gefunden: {len(fills)} Fills-Tagesdateien, {len(l2)} Orderbuch-Märkte "
          f"({sum(len(v) for v in l2.values())} Tagesdateien)", flush=True)
    con = duckdb.connect()
    con.execute(f"SET threads = {args.threads}")
    con.execute(f"SET memory_limit = '{args.memory}'")
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET preserve_insertion_order = false")
    n_l2 = build_l2(con, args.db, l2, args.force)
    print(f"Orderbuch: {n_l2} Monatsdateien geschrieben ({(time.perf_counter() - t0) / 60:.1f} min)", flush=True)
    n_fills, n_skip = build_fills(con, args.db, fills, args.force)
    print(f"Fills: {n_fills} Tagesdateien geschrieben, {n_skip} schon vorhanden "
          f"({(time.perf_counter() - t0) / 60:.1f} min)", flush=True)
    n_candles = build_candles(con, args.db, args.force)
    print(f"Kerzen: {n_candles} Monatsdateien geschrieben ({(time.perf_counter() - t0) / 60:.1f} min)", flush=True)
    con.close()
    n_cat = build_catalog(args.db)
    import marketdb
    marketdb.write_duckdb_file(args.db)
    print(f"Katalog hl_instruments: {n_cat} Märkte; market.duckdb aktualisiert; "
          f"Gesamtzeit {(time.perf_counter() - t0) / 60:.1f} min", flush=True)


if __name__ == "__main__":
    main()
