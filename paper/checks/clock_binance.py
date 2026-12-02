"""Independent clock for the April 2026 break: Binance BTCUSDT spot trades (exchange time, public API)
against Hyperliquid BTC taker fills (block time), 14:00-15:00 UTC on five days before and five after
2026-04-13. If Hyperliquid's lag behind Binance grows at the break too, the change is on the Hyperliquid
side; if not, it is in the CME tick data. Prints the Hayashi-Yoshida peak per day (negative = Binance first).

Usage: py -I clock_binance.py <marketdb dir>
"""
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import h1_leadlag as h  # noqa: E402

DAYS = ["2026-04-06", "2026-04-07", "2026-04-08", "2026-04-09", "2026-04-10",
        "2026-04-13", "2026-04-14", "2026-04-15", "2026-04-16", "2026-04-17"]
API = "https://api.binance.com/api/v3/aggTrades?symbol=BTCUSDT"


def get(url):
    for attempt in range(5):
        try:
            with urllib.request.urlopen(url, timeout=30) as r:
                return json.loads(r.read())
        except Exception:
            if attempt == 4:
                raise
            time.sleep(2 + 3 * attempt)


def binance(start_ms: int, end_ms: int):
    """All aggregated trades in [start, end), paged by trade id so none is skipped."""
    first = get(f"{API}&startTime={start_ms}&endTime={start_ms + 60_000}&limit=1")
    if not first:
        return np.empty(0, np.int64), np.empty(0)
    t, p, next_id = [], [], first[0]["a"]
    while True:
        page = get(f"{API}&fromId={next_id}&limit=1000")
        if not page:
            break
        for x in page:
            if x["T"] >= end_ms:
                return np.array(t, np.int64) * 1000, np.array(p)
            t.append(x["T"]); p.append(float(x["p"]))
        next_id = page[-1]["a"] + 1
        time.sleep(0.05)
    return np.array(t, np.int64) * 1000, np.array(p)


def main():
    db = Path(sys.argv[1])
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    print(f"{'Tag':12s} {'Binance-Trades':>14s} {'HL-Fills':>9s} {'Spitze (ms)':>11s} {'Korr.':>6s}")
    for day in DAYS:
        start = int(datetime.fromisoformat(f"{day}T14:00:00+00:00").timestamp() * 1000)
        end = start + 3_600_000
        tb, pb = binance(start, end)
        r = con.execute("""SELECT epoch_us(ts) AS t, price FROM read_parquet(?, hive_partitioning = false)
                           WHERE symbol = 'BTC' AND crossed AND ts >= make_timestamptz(?) AND ts < make_timestamptz(?)
                           ORDER BY ts, order_id, CASE WHEN side = 'buy' THEN price ELSE -price END""",
                        [(db / "data/hl_fills/dex=hyperliquid" / f"{day}.parquet").as_posix(),
                         start * 1000, end * 1000]).fetchnumpy()
        ex = h.price_changes(*h.last_per_timestamp(r["t"].astype(np.int64), r["price"].astype(float)))
        ey = h.price_changes(*h.last_per_timestamp(tb, pb))
        rho = h.hayashi_yoshida(ex[0], 1e4 * np.log(ex[1]), ey[0], 1e4 * np.log(ey[1]), h.LAGS_MS * 1000)
        k = int(np.argmax(rho))
        print(f"{day:12s} {len(tb):14,d} {len(r['t']):9,d} {int(h.LAGS_MS[k]):11d} {rho[k]:6.2f}", flush=True)


if __name__ == "__main__":
    main()
