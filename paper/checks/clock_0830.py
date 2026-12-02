"""Clock check: when does each source see the 08:30:00 ET macro releases? (read-only)

US data releases (jobs, CPI, jobless claims) hit at exactly 08:30:00.000 New York time, so the first
burst of trading after it marks each source's clock. Per weekday: the start of the first 10 ms bucket
with at least --min-ticks CME ticks (ES, NQ), and of the first 50 ms bucket with at least 15
Hyperliquid fills (xyz:SP500 / xyz:XYZ100), between 08:29:59 and 08:30:03.
"""
import sys
from pathlib import Path

import duckdb
import pandas as pd

db = Path(sys.argv[1])
con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
con.execute("SET threads = 8")
NY = "timezone('America/New_York', ts)"
win = f"{NY}::TIME BETWEEN TIME '08:29:59' AND TIME '08:30:03'"

cme = con.execute(f"""
    WITH t AS (SELECT root, {NY}::DATE AS d, epoch_ms({NY}) - epoch_ms({NY}::DATE + TIME '08:30:00') AS ms
               FROM read_parquet('{(db / "data/futures_tick/*/*.parquet").as_posix()}', hive_partitioning = true)
               WHERE root IN ('ES', 'NQ') AND ts >= TIMESTAMPTZ '2025-12-01' AND {win}),
         b AS (SELECT root, d, (ms // 10) * 10 AS bucket, count(*) AS n FROM t GROUP BY ALL)
    SELECT root, d, min(bucket) FILTER (WHERE n >= 15) AS burst_ms, max(n) AS max_n FROM b GROUP BY ALL""").df()
hl = con.execute(f"""
    WITH t AS (SELECT symbol AS root, {NY}::DATE AS d, epoch_ms({NY}) - epoch_ms({NY}::DATE + TIME '08:30:00') AS ms
               FROM read_parquet('{(db / "data/hl_fills/dex=xyz/*.parquet").as_posix()}', hive_partitioning = false)
               WHERE symbol IN ('SP500', 'XYZ100') AND crossed AND ts >= TIMESTAMPTZ '2025-12-01' AND {win}),
         b AS (SELECT root, d, (ms // 50) * 50 AS bucket, count(*) AS n FROM t GROUP BY ALL)
    SELECT root, d, min(bucket) FILTER (WHERE n >= 15) AS burst_ms, max(n) AS max_n FROM b GROUP BY ALL""").df()
x = pd.concat([cme, hl]).pivot_table(index="d", columns="root", values="burst_ms", aggfunc="first")
x = x.dropna(subset=["ES"])  # days with a clear CME burst = release days
pd.set_option("display.max_rows", 300)
pd.set_option("display.width", 200)
print(x)
x.index = pd.to_datetime(x.index)
for name, part in (("bis 10.04.2026", x[x.index <= "2026-04-10"]), ("ab 13.04.2026", x[x.index >= "2026-04-13"])):
    print(f"\n{name}: Median Burst-Beginn nach 08:30:00 (ms):\n{part.median().round(0)}\nTage: {len(part)}")
