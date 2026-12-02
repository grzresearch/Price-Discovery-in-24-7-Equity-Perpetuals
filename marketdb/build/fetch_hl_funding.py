"""Hourly funding rates of every market in catalog/hl_instruments.parquet, from the public Hyperliquid API.

Output: data/hl_funding/dex=<dex>/<symbol>.parquet, one file per market with its history from --start:
  ts (funding time, UTC, a few ms after the full hour), symbol, coin, funding_rate, premium
funding_rate is the rate paid per hour (longs pay shorts when positive). A re-run fetches only the hours
after the newest stored one. The API is free and needs no account; requests are spaced and the spacing
widens when the API answers HTTP 429. Markets the API does not know are reported and skipped.

Usage:
  py -I fetch_hl_funding.py --db <marketdb dir> [--start 2025-07-28] [--coins xyz:NVDA,BTC]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa

API = "https://api.hyperliquid.xyz/info"
PAGE = 500  # rows per fundingHistory response
PARQUET_OPTS = "FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 6"


class Api:
    """POST /info, paced to the API limit of 1200 weight per minute and IP (with 10 % margin): a
    fundingHistory request weighs 20 plus 1 per 20 rows returned. HTTP 429 adds a longer pause."""

    WEIGHT_PER_S = 1200 / 60 * 0.9

    def __init__(self):
        self.next_at, self.requests = 0.0, 0

    def funding(self, coin: str, start_ms: int) -> list[dict]:
        body = json.dumps({"type": "fundingHistory", "coin": coin, "startTime": start_ms}).encode()
        for attempt in range(6):
            wait = self.next_at - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self.requests += 1
            self.next_at = time.monotonic() + 20 / self.WEIGHT_PER_S
            try:
                req = urllib.request.Request(API, data=body, headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=30) as r:
                    data = json.loads(r.read())
                self.next_at += len(data) / 20 / self.WEIGHT_PER_S
                return data
            except urllib.error.HTTPError as ex:
                if ex.code == 429:
                    self.next_at = time.monotonic() + 30 * (attempt + 1)
                elif ex.code >= 500 and attempt < 2:
                    self.next_at = time.monotonic() + 5
                else:
                    raise
            except (urllib.error.URLError, TimeoutError):
                if attempt == 5:
                    raise
                self.next_at = time.monotonic() + 5 * (attempt + 1)
        raise RuntimeError("zu viele Versuche")


def fetch(api: Api, coin: str, start_ms: int) -> list[dict]:
    rows, cursor = [], start_ms
    while True:
        page = api.funding(coin, cursor)
        rows += page
        if len(page) < PAGE:
            return rows
        cursor = page[-1]["time"] + 1


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--start", default="2025-07-28")
    ap.add_argument("--coins", default="", help="nur diese Märkte (coin wie in hl_fills), zum Testen")
    args = ap.parse_args()

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    markets = con.execute(f"""SELECT dex, symbol, coin FROM read_parquet('{(args.db / "catalog" / "hl_instruments.parquet").as_posix()}')
                              WHERE coin IS NOT NULL ORDER BY dex, symbol""").fetchall()
    if args.coins:
        wanted = set(args.coins.split(","))
        markets = [m for m in markets if m[2] in wanted]
    default_start = int(datetime.combine(date.fromisoformat(args.start), datetime.min.time(), timezone.utc).timestamp() * 1000)

    api, t0, new_rows, failed = Api(), time.perf_counter(), 0, []
    for i, (dex, symbol, coin) in enumerate(markets, 1):
        target = args.db / "data" / "hl_funding" / f"dex={dex}" / f"{re.sub(r'[<>:\"/\\\\|?*]', '_', symbol)}.parquet"
        old = f"read_parquet('{target.as_posix()}', hive_partitioning = false)"
        start_ms = default_start
        if target.exists():
            start_ms = con.execute(f"SELECT epoch_ms(max(ts)) + 1 FROM {old}").fetchone()[0]
        try:
            rows = fetch(api, coin, start_ms)
        except Exception as ex:  # unknown market or API trouble: report, keep going
            failed.append(f"{coin}: {type(ex).__name__}: {ex}")
            continue
        if rows:
            new = pa.table({
                "ts": pa.array([r["time"] for r in rows], pa.timestamp("ms", tz="UTC")),
                "symbol": [symbol] * len(rows),
                "coin": [coin] * len(rows),
                "funding_rate": [float(r["fundingRate"]) for r in rows],
                "premium": [float(r["premium"]) for r in rows],
            })
            con.register("new", new)
            union = f"SELECT * FROM {old} UNION ALL " if target.exists() else ""
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_name(target.name + ".tmp")
            con.execute(f"""COPY (SELECT DISTINCT ON (ts) * FROM ({union}SELECT ts::TIMESTAMPTZ AS ts, symbol, coin,
                                  funding_rate, premium FROM new) ORDER BY ts) TO '{tmp.as_posix()}' ({PARQUET_OPTS})""")
            con.unregister("new")
            for attempt in range(10):  # a reader (e.g. a view being created) may hold the old file for a moment
                try:
                    os.replace(tmp, target)
                    break
                except PermissionError:
                    if attempt == 9:
                        raise
                    time.sleep(1)
            new_rows += len(rows)
        if i % 25 == 0 or i == len(markets):
            print(f"  [{i}/{len(markets)}] {coin}: {new_rows:,} neue Stunden, {api.requests} Anfragen "
                  f"({(time.perf_counter() - t0) / 60:.1f} min)", flush=True)
    for f in failed:
        print(f"  FEHLER {f}")
    print(f"Fertig: {len(markets)} Märkte, {new_rows:,} neue Stunden, {len(failed)} Fehler, "
          f"{(time.perf_counter() - t0) / 60:.1f} min", flush=True)


if __name__ == "__main__":
    main()
