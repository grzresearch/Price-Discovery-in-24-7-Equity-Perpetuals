"""H1 for the stock and ETF pairs (groups B and C, index perps against SPY/QQQ/IWM) at 1-minute frequency.

New York only has 1-minute bars for stocks, so leadership is measured per minute: the close of each
Hyperliquid candle and of each NY bar (last trade of the minute) for 09:30-15:59 ET, forward-filled within
the day from 09:00. Per pair, all days are pooled in one VECM whose lags stay inside a day and whose error
correction term is the day-demeaned log basis (perp premia and ETF dividends move the level between days).
Output per pair: Hyperliquid's information share (bounds), component share, information leadership share,
and the 1-minute cross-correlations (HL after NY vs NY after HL).

Usage: py -I h1_minute.py --db <marketdb dir> [--lags 5]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from h2_h4 import CORE, INDEX  # noqa: E402


def load(con, db: Path, dex: str, sym: str, ticker: str) -> pd.DataFrame:
    d = (db / "data").as_posix()
    tod = "strftime(timezone('America/New_York', ts), '%H:%M')"
    hl = con.execute(f"""SELECT timezone('America/New_York', ts)::DATE AS day, {tod} AS hm, close AS hl
        FROM read_parquet('{d}/hl_candles_1m/dex={dex}/*.parquet', hive_partitioning = false)
        WHERE symbol = ? AND ts >= TIMESTAMPTZ '2025-12-01' AND {tod} BETWEEN '09:00' AND '15:59'""", [sym]).df()
    ny = con.execute(f"""SELECT timezone('America/New_York', ts)::DATE AS day, {tod} AS hm, close AS ny
        FROM read_parquet('{d}/stocks_1m/ticker={ticker}/*.parquet', hive_partitioning = false)
        WHERE ts >= TIMESTAMPTZ '2025-12-01' AND {tod} BETWEEN '09:00' AND '15:59'""").df()
    df = hl.merge(ny, on=["day", "hm"], how="outer")
    days = set(hl["day"]) & set(ny[ny["hm"] >= "09:30"]["day"])
    df = df[df["day"].isin(days)]
    grid = pd.MultiIndex.from_product([sorted(days), pd.date_range("09:00", "15:59", freq="min").strftime("%H:%M")],
                                      names=["day", "hm"])
    df = df.set_index(["day", "hm"]).reindex(grid)
    df["stale_hl"] = df["hl"].isna()
    df[["hl", "ny"]] = df.groupby(level="day")[["hl", "ny"]].ffill()
    df = df.reset_index()
    return df[(df["hm"] >= "09:30")].dropna(subset=["hl", "ny"])


def pooled_vecm(df: pd.DataFrame, lags: int) -> dict:
    x1, x2 = 1e4 * np.log(df["hl"].to_numpy()), 1e4 * np.log(df["ny"].to_numpy())
    day = pd.factorize(df["day"])[0]
    basis = x1 - x2
    basis = basis - pd.Series(basis).groupby(day).transform("median").to_numpy()
    d1, d2 = np.r_[np.nan, np.diff(x1)], np.r_[np.nan, np.diff(x2)]
    same = np.r_[False, day[1:] == day[:-1]]
    d1[~same], d2[~same] = np.nan, np.nan
    cols = {"y1": d1, "y2": d2, "ect": np.r_[np.nan, basis[:-1]]}
    cols["ect"][~same] = np.nan
    for k in range(1, lags + 1):
        cols[f"a{k}"], cols[f"b{k}"] = np.r_[[np.nan] * k, d1[:-k]], np.r_[[np.nan] * k, d2[:-k]]
        ok_k = np.r_[[False] * k, day[k:] == day[:-k]]
        cols[f"a{k}"][~ok_k], cols[f"b{k}"][~ok_k] = np.nan, np.nan
    m = pd.DataFrame(cols).dropna()
    X = np.column_stack([np.ones(len(m)), m["ect"]] + [m[c] for c in m.columns if c[0] in "ab"])
    Y = m[["y1", "y2"]].to_numpy()
    B, *_ = np.linalg.lstsq(X, Y, rcond=None)
    E = Y - X @ B
    om = E.T @ E / (len(m) - X.shape[1])
    a1, a2 = B[1, 0], B[1, 1]
    out = {"minuten": len(m), "alpha_hl": a1, "alpha_ny": a2}
    if not (a1 <= 0 <= a2 and a2 - a1 > 0):
        return out | {"cs_hl": np.nan, "is_hl_lo": np.nan, "is_hl_hi": np.nan, "ils_hl": np.nan}
    g1, g2 = a2 / (a2 - a1), -a1 / (a2 - a1)
    s11, s12, s22 = om[0, 0], om[0, 1], om[1, 1]
    f11 = np.sqrt(s11); f21 = s12 / f11; f22 = np.sqrt(max(s22 - f21 ** 2, 0.0))
    first = (g1 * f11 + g2 * f21) ** 2 / ((g1 * f11 + g2 * f21) ** 2 + (g2 * f22) ** 2)
    h11 = np.sqrt(s22); h21 = s12 / h11; h22 = np.sqrt(max(s11 - h21 ** 2, 0.0))
    last = (g1 * h22) ** 2 / ((g2 * h11 + g1 * h21) ** 2 + (g1 * h22) ** 2)
    is1 = (first + last) / 2
    il1, il2 = abs(is1 / (1 - is1) * (1 - g1) / g1), abs((1 - is1) / is1 * g1 / (1 - g1))
    # 1-minute cross-correlations within days
    r = pd.DataFrame({"r1": d1, "r2": d2, "day": day}).dropna()
    lag1 = r.groupby("day")[["r1", "r2"]].shift(1)
    ok = lag1.notna().all(axis=1)
    return out | {"cs_hl": g1, "is_hl_lo": min(first, last), "is_hl_hi": max(first, last), "is_hl": is1,
                  "ils_hl": il1 / (il1 + il2),
                  "corr_gleich": float(np.corrcoef(r["r1"], r["r2"])[0, 1]),
                  "corr_hl_nach_ny": float(np.corrcoef(r.loc[ok, "r1"], lag1.loc[ok, "r2"])[0, 1]),
                  "corr_ny_nach_hl": float(np.corrcoef(r.loc[ok, "r2"], lag1.loc[ok, "r1"])[0, 1])}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--lags", type=int, default=5)
    ap.add_argument("--out", type=Path, default=Path(__file__).resolve().parent / "results")
    args = ap.parse_args()
    con = duckdb.connect()
    for s in ("SET threads = 8", "SET TimeZone = 'UTC'", "SET enable_progress_bar = false"):
        con.execute(s)
    rows = []
    for grp, markets in CORE.items():
        for m in markets:
            dex, sym = m.split(":")
            ticker = INDEX.get(sym, sym)
            df = load(con, args.db, dex, sym, ticker)
            if len(df) < 2000:
                continue
            res = pooled_vecm(df, args.lags)
            rows.append({"Paar": f"{m} / {ticker}", "Gruppe": grp, "Tage": df["day"].nunique(),
                         "HL ohne Trade": float(df["stale_hl"].mean())} | res)
            print(f"  {m:16s} {ticker:5s} ILS {res.get('ils_hl', np.nan):.2f}", flush=True)
    out = pd.DataFrame(rows)
    out.to_csv(args.out / "h1_minute_pairs.csv", index=False)
    grp = out.groupby("Gruppe")[["ils_hl", "is_hl", "cs_hl", "corr_gleich", "corr_hl_nach_ny", "corr_ny_nach_hl"]].median()
    grp.to_csv(args.out / "h1_minute_groups.csv")
    pd.set_option("display.width", 250)
    print(out.round(3).to_string(index=False))
    print(f"\nMedian je Gruppe:\n{grp.round(3)}")


if __name__ == "__main__":
    main()
