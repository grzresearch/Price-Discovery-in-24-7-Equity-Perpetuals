"""Do fill timestamps sit on block times? Per day: share of 1-min L2 snapshots (exact block times) at which
the same market has fills with exactly that timestamp, and the typical offset of the nearest fill. Read-only."""
import sys
from pathlib import Path

import duckdb

db = Path(sys.argv[1]).as_posix()
con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
con.execute("SET threads = 8")
for dex, sym in (("hyperliquid", "BTC"), ("xyz", "XYZ100")):
    print(f"\n{dex}:{sym}")
    print(con.sql(f"""
        WITH s AS (SELECT ts, block_number FROM read_parquet('{db}/data/hl_l2_1m/dex={dex}/symbol={sym}/2026-0[34].parquet', hive_partitioning = false)
                   WHERE ts BETWEEN TIMESTAMPTZ '2026-04-06' AND TIMESTAMPTZ '2026-04-18'),
             f AS (SELECT DISTINCT ts FROM read_parquet('{db}/data/hl_fills/dex={dex}/2026-04-*.parquet', hive_partitioning = false)
                   WHERE symbol = '{sym}' AND ts BETWEEN TIMESTAMPTZ '2026-04-06' AND TIMESTAMPTZ '2026-04-18'),
             m AS (SELECT s.ts, (SELECT min(abs(epoch_ms(f.ts) - epoch_ms(s.ts))) FROM f
                                 WHERE f.ts BETWEEN s.ts - INTERVAL 3 SECOND AND s.ts + INTERVAL 3 SECOND) AS nearest_ms,
                          EXISTS (SELECT 1 FROM f WHERE f.ts = s.ts) AS exact
                   FROM s)
        SELECT s_day, count(*) AS snapshots, round(avg(exact::INT), 3) AS anteil_exakt, median(nearest_ms) AS median_abstand_ms
        FROM (SELECT ts::DATE AS s_day, * FROM m) GROUP BY 1 ORDER BY 1"""))
    print(con.sql(f"""
        SELECT ts::DATE AS tag, round(median((block_number - lag_b) / (epoch_ms(ts) - epoch_ms(lag_t)) * 1000) , 2) AS bloecke_pro_s
        FROM (SELECT ts, block_number, lag(block_number) OVER (ORDER BY ts) lag_b, lag(ts) OVER (ORDER BY ts) lag_t
              FROM read_parquet('{db}/data/hl_l2_1m/dex={dex}/symbol={sym}/2026-0[34].parquet', hive_partitioning = false))
        WHERE ts BETWEEN TIMESTAMPTZ '2026-04-06' AND TIMESTAMPTZ '2026-04-18' GROUP BY 1 ORDER BY 1"""))
