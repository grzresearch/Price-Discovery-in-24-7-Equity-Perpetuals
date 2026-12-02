"""Daily bars of every stock/ETF, aggregated from stocks_1m, for fast cross-sectional queries.

Output: data/stocks_1d/<YYYY>.parquet, one file per year, sorted by date, ticker.
  date (New York), ticker, open, high, low, close, volume, bars  - regular session incl. both auctions
  volume_ext                                                     - whole day incl. pre- and after-market
  early_close                                                    - regular session ended 13:00

The regular session runs from the 09:30 bar through the 16:00 bar, New York time (bars are labelled by
their start, so the closing auction prints at 16:00:00 sit in the 16:00 bar; it holds 10-30 % of a day's
volume). On early closes the session ends with the 13:00 bar. Early closes are taken from the calendar
candidates (July 3, the day after Thanksgiving, December 24) and confirmed by the data: between the
13:01 and 15:59 bars the market trades less than 30 % of its 09:30-13:00 volume (3-11 % on early
closes since 2016, 65-80 % on normal days).
Days on which a ticker has no regular-session bar are left out.

The minute files are read once, in batches of tickers (opening all 12,000 files per query is what
makes cross-sectional queries on stocks_1m slow); the batch results are combined at the end.
--force rebuilds an existing output.

Usage:
  py -I build_stocks_daily.py --db <marketdb dir> [--threads 8] [--memory 8GB] [--force]
"""
from __future__ import annotations

import argparse
import os
import shutil
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb

PARQUET_OPTS = "FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 6, ROW_GROUP_SIZE 1000000"
BATCH = 400  # ticker files per pass

AGG_SQL = """
SELECT ticker, d,
       arg_min(open, ts)  FILTER (WHERE hhmm >= '09:30' AND hhmm <= '16:00') AS open_full,
       max(high)          FILTER (WHERE hhmm >= '09:30' AND hhmm <= '16:00') AS high_full,
       min(low)           FILTER (WHERE hhmm >= '09:30' AND hhmm <= '16:00') AS low_full,
       arg_max(close, ts) FILTER (WHERE hhmm >= '09:30' AND hhmm <= '16:00') AS close_full,
       sum(volume)        FILTER (WHERE hhmm >= '09:30' AND hhmm <= '16:00') AS volume_full,
       count(*)           FILTER (WHERE hhmm >= '09:30' AND hhmm <= '16:00') AS bars_full,
       arg_min(open, ts)  FILTER (WHERE hhmm >= '09:30' AND hhmm <= '13:00') AS open_half,
       max(high)          FILTER (WHERE hhmm >= '09:30' AND hhmm <= '13:00') AS high_half,
       min(low)           FILTER (WHERE hhmm >= '09:30' AND hhmm <= '13:00') AS low_half,
       arg_max(close, ts) FILTER (WHERE hhmm >= '09:30' AND hhmm <= '13:00') AS close_half,
       sum(volume)        FILTER (WHERE hhmm >= '09:30' AND hhmm <= '13:00') AS volume_half,
       count(*)           FILTER (WHERE hhmm >= '09:30' AND hhmm <= '13:00') AS bars_half,
       sum(volume)        FILTER (WHERE hhmm >  '13:00' AND hhmm <  '16:00') AS volume_mid,
       sum(volume)                                                           AS volume_ext
FROM (SELECT ticker, ts, open, high, low, close, volume, ny::DATE AS d, strftime(ny, '%H:%M') AS hhmm
      FROM (SELECT *, timezone('America/New_York', ts) AS ny
            FROM read_parquet(?, hive_partitioning = true, hive_types = {'ticker': VARCHAR}, union_by_name = true)))
GROUP BY ticker, d
"""

YEAR_SQL = """
SELECT d AS date, ticker,
       CASE WHEN e.d IS NULL THEN open_full   ELSE open_half   END AS open,
       CASE WHEN e.d IS NULL THEN high_full   ELSE high_half   END AS high,
       CASE WHEN e.d IS NULL THEN low_full    ELSE low_half    END AS low,
       CASE WHEN e.d IS NULL THEN close_full  ELSE close_half  END AS close,
       CASE WHEN e.d IS NULL THEN volume_full ELSE volume_half END AS volume,
       CASE WHEN e.d IS NULL THEN bars_full   ELSE bars_half   END AS bars,
       volume_ext,
       e.d IS NOT NULL AS early_close
FROM parts LEFT JOIN early e USING (d)
WHERE year(d) = {year} AND CASE WHEN e.d IS NULL THEN bars_full ELSE bars_half END > 0
ORDER BY date, ticker
"""


def early_close_candidates(year: int) -> list[date]:
    """Weekdays on which NYSE may close at 13:00: July 3, the day after Thanksgiving, December 24."""
    nov1 = date(year, 11, 1)
    thanksgiving = nov1 + timedelta(days=(3 - nov1.weekday()) % 7 + 21)
    days = [date(year, 7, 3), thanksgiving + timedelta(days=1), date(year, 12, 24)]
    return [d for d in days if d.weekday() < 5]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--memory", default="8GB")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    out = args.db / "data" / "stocks_1d"
    parts_dir = out / "_parts"  # batch results; its presence means an unfinished run, which resumes
    if args.force:
        shutil.rmtree(parts_dir, ignore_errors=True)
    elif any(out.glob("*.parquet")) and not parts_dir.exists():
        print(f"{out} existiert schon (--force baut neu)")
        return
    parts_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    for s in (f"SET threads = {args.threads}", f"SET memory_limit = '{args.memory}'", "SET TimeZone = 'UTC'",
              "SET preserve_insertion_order = false", "SET enable_progress_bar = false"):
        con.execute(s)

    t0 = time.perf_counter()
    files = sorted(p.as_posix() for p in (args.db / "data" / "stocks_1m").glob("ticker=*/*.parquet"))
    batches = [files[i:i + BATCH] for i in range(0, len(files), BATCH)]
    for i, batch in enumerate(batches):
        part = parts_dir / f"part-{i:03d}.parquet"
        if part.exists():  # resumable
            continue
        tmp = part.with_name(part.name + ".tmp")
        con.execute(f"COPY ({AGG_SQL}) TO '{tmp.as_posix()}' ({PARQUET_OPTS})", [batch])
        os.replace(tmp, part)
        print(f"  Teil {i + 1}/{len(batches)} ({len(batch)} Ticker, {(time.perf_counter() - t0) / 60:.1f} min)", flush=True)

    con.execute(f"CREATE VIEW parts AS SELECT * FROM read_parquet('{(parts_dir / 'part-*.parquet').as_posix()}')")
    first, last = con.execute("SELECT year(min(d)), year(max(d)) FROM parts").fetchone()
    candidates = [d for y in range(first, last + 1) for d in early_close_candidates(y)]
    con.execute(f"""CREATE TABLE early AS SELECT d FROM parts WHERE d IN ({", ".join(f"DATE '{d}'" for d in candidates)})
                    GROUP BY d HAVING coalesce(sum(volume_mid), 0) < 0.3 * sum(volume_half)""")
    for year in range(first, last + 1):
        target = out / f"{year}.parquet"
        tmp = target.with_name(target.name + ".tmp")
        con.execute(f"COPY ({YEAR_SQL.format(year=year)}) TO '{tmp.as_posix()}' ({PARQUET_OPTS})")
        os.replace(tmp, target)
        rows = con.execute(f"SELECT count(*) FROM '{target.as_posix()}'").fetchone()[0]
        early = [str(r[0]) for r in con.execute(f"SELECT d FROM early WHERE year(d) = {year} ORDER BY 1").fetchall()]
        print(f"  {year}: {rows:,} Tagesbars, frühe Schlüsse {early}", flush=True)
    con.close()
    shutil.rmtree(parts_dir)

    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # for marketdb.py
    import marketdb
    marketdb.write_duckdb_file(args.db)
    print(f"Fertig in {(time.perf_counter() - t0) / 60:.1f} min; market.duckdb aktualisiert", flush=True)


if __name__ == "__main__":
    main()
