"""Clock check, price-based: on days with a big 08:30 ET release move, when does each source first move
4 bp away from its 08:29:59.5 price? Read-only. Prints per day and medians before/after 2026-04-13."""
import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

db = Path(sys.argv[1])
con = duckdb.connect()
con.execute("SET TimeZone = 'UTC'")
con.execute("SET threads = 8")
NY = "timezone('America/New_York', ts)"


def load(src: str, where: str):
    return con.execute(f"""
        SELECT {NY}::DATE AS d, epoch_ms({NY}) - epoch_ms({NY}::DATE + TIME '08:30:00') AS ms, price
        FROM {src} WHERE {where} AND ts >= TIMESTAMPTZ '2025-12-01'
          AND {NY}::TIME BETWEEN TIME '08:29:50' AND TIME '08:30:10' ORDER BY ts""").df()


es = load(f"read_parquet('{(db / 'data/futures_tick/root=ES/*.parquet').as_posix()}', hive_partitioning = false)", "true")
nq = load(f"read_parquet('{(db / 'data/futures_tick/root=NQ/*.parquet').as_posix()}', hive_partitioning = false)", "true")
hl = {s: load(f"read_parquet('{(db / 'data/hl_fills/dex=xyz/*.parquet').as_posix()}', hive_partitioning = false)",
              f"symbol = '{s}' AND crossed") for s in ("SP500", "XYZ100")}


def reaction(g: pd.DataFrame, bp: float = 4.0):
    pre = g[g["ms"] < -500]
    if pre.empty:
        return np.nan
    ref = pre["price"].iloc[-1]
    post = g[g["ms"] >= -500]
    hit = post[np.abs(post["price"] / ref - 1) * 1e4 >= bp]
    return float(hit["ms"].iloc[0]) if len(hit) else np.nan


rows = []
for d, g in es.groupby("d"):
    pre, post = g[g["ms"] < 0], g[(g["ms"] >= 4000) & (g["ms"] < 6000)]
    if pre.empty or post.empty or abs(post["price"].iloc[0] / pre["price"].iloc[-1] - 1) * 1e4 < 10:
        continue  # no big release move
    r = {"d": d, "ES": reaction(g)}
    for name, src in (("NQ", nq), ("SP500", hl["SP500"]), ("XYZ100", hl["XYZ100"])):
        h = src[src["d"] == d]
        r[name] = reaction(h) if len(h) else np.nan
    rows.append(r)
x = pd.DataFrame(rows).set_index("d")
pd.set_option("display.max_rows", 200)
print(x)
x.index = pd.to_datetime(x.index)
for name, part in (("bis 10.04.2026", x[x.index <= "2026-04-10"]), ("ab 13.04.2026", x[x.index >= "2026-04-13"])):
    print(f"\n{name} ({len(part)} Tage) - Median der ersten 4-bp-Bewegung nach 08:30:00 (ms):\n{part.median().round(0)}")
    print("Differenz Hyperliquid minus CME (Median je Tag):",
          f"SP500-ES {np.nanmedian(part['SP500'] - part['ES']):.0f} ms, XYZ100-NQ {np.nanmedian(part['XYZ100'] - part['NQ']):.0f} ms")
