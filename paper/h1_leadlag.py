"""H1: who leads during US market hours - Hyperliquid perps (Trade.xyz) versus CME futures ticks.

For every New York trading day (09:30-16:00 ET, 13:00 on early closes) and pair:
  - a VECM on log prices sampled every --step seconds (last trade) gives Hyperliquid's Hasbrouck
    information share (lower/upper bound and midpoint), Gonzalo-Granger component share and
    information leadership share (Yan & Zivot 2010, Putnins 2013);
  - the Hayashi-Yoshida cross-correlation of tick returns over lags of -5..+5 s in 50 ms steps gives
    the peak lag (positive = Hyperliquid leads) and the lead-lag ratio (Huth & Abergel 2014).
Days whose log basis shifts persistently by more than --max-basis-shift between two consecutive
half hours (a contract switch in the continuous futures series) or with too few price changes are
flagged and left out of the summary.

Output: results/h1_daily_<step>s.parquet (one row per pair and day) and a summary on stdout.

Usage:
  py -I h1_leadlag.py --db <marketdb dir> [--step 1] [--lags 30] [--pairs SP500:ES,cash:USA500:ES] [--days N]
                      [--window-min 30] [--cme-shift-ms 400 --shift-until 2026-04-10] [--tag name]
The CME tick timestamps of the data vendor run about 400 ms late until 2026-04-10 (see checks/clock_binance.py);
--cme-shift-ms corrects them for the days up to --shift-until.
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

PAIRS = [("xyz", "SP500", "ES"), ("xyz", "XYZ100", "NQ"), ("xyz", "SILVER", "SI"), ("xyz", "GOLD", "GC")]
LAGS_MS = np.arange(-5000, 5001, 50)  # Hayashi-Yoshida lag grid
MIN_EVENTS = 500  # price changes per side and session


def sessions(con, db: Path) -> pd.DataFrame:
    """NY trading days with session bounds in epoch microseconds (SPY daily bars mark trading days)."""
    return con.execute(f"""
        SELECT strftime(date, '%Y-%m-%d') AS date, early_close,
               epoch_us(timezone('America/New_York', date + TIME '09:30:00')) AS open_us,
               epoch_us(timezone('America/New_York', date + CASE WHEN early_close THEN TIME '13:00:00'
                                                               ELSE TIME '16:00:00' END)) AS close_us
        FROM read_parquet('{(db / "data" / "stocks_1d" / "*.parquet").as_posix()}')
        WHERE ticker = 'SPY' AND date >= DATE '2025-09-19' ORDER BY date""").df()  # CME ticks start 2025-09-19


def hl_trades(con, db: Path, dex: str, symbol: str, day, t0: int, t1: int):
    """Taker fills of one Hyperliquid market between t0 and t1 (epoch us), in execution order."""
    f = db / "data" / "hl_fills" / f"dex={dex}" / f"{day}.parquet"
    if not f.exists():
        return None
    r = con.execute("""SELECT epoch_us(ts) AS t, price FROM read_parquet(?, hive_partitioning = false)
                       WHERE symbol = ? AND crossed AND ts >= make_timestamptz(?) AND ts < make_timestamptz(?)
                       ORDER BY ts, order_id, CASE WHEN side = 'buy' THEN price ELSE -price END""",
                    [f.as_posix(), symbol, t0, t1]).fetchnumpy()
    return r["t"].astype(np.int64), r["price"].astype(float)


def cme_ticks(con, db: Path, root: str, month: str, t0: int, t1: int):
    f = db / "data" / "futures_tick" / f"root={root}" / f"{month}.parquet"
    if not f.exists():
        return None
    r = con.execute("""SELECT epoch_us(ts) AS t, price FROM read_parquet(?, hive_partitioning = false)
                       WHERE ts >= make_timestamptz(?) AND ts < make_timestamptz(?)""",
                    [f.as_posix(), t0, t1]).fetchnumpy()
    order = np.argsort(r["t"], kind="stable")  # file order within a timestamp
    return r["t"].astype(np.int64)[order], r["price"].astype(float)[order]


def last_per_timestamp(t, p):
    keep = np.r_[t[1:] != t[:-1], True]
    return t[keep], p[keep]


def price_changes(t, p):
    if len(t) == 0:
        return t, p
    chg = np.r_[True, p[1:] != p[:-1]]
    return t[chg], p[chg]


def vecm_shares(x1, x2, lags: int) -> dict:
    """Two-price VECM with known cointegrating vector (1, -1); x1 = Hyperliquid, x2 = CME (log prices in bp)."""
    y = np.column_stack([x1, x2])
    dy = np.diff(y, axis=0)
    ect = y[:-1, 0] - y[:-1, 1]
    rows = np.arange(lags, len(dy))
    cols = [np.ones(len(rows)), ect[rows]]
    for lag in range(1, lags + 1):
        cols += [dy[rows - lag, 0], dy[rows - lag, 1]]
    X = np.column_stack(cols)
    Y = dy[rows]
    B, *_ = np.linalg.lstsq(X, Y, rcond=None)
    E = Y - X @ B
    om = E.T @ E / (len(rows) - X.shape[1])
    a1, a2 = B[1, 0], B[1, 1]
    out = {"alpha_hl": a1, "alpha_cme": a2, "ec_ok": bool(a1 <= 0 <= a2 and a2 - a1 > 0)}
    if a2 - a1 <= 0:
        return out | {k: np.nan for k in ("cs_hl", "is_hl_lo", "is_hl_hi", "is_hl", "ils_hl")}
    g1, g2 = a2 / (a2 - a1), -a1 / (a2 - a1)  # component shares (Gonzalo-Granger)
    s11, s12, s22 = om[0, 0], om[0, 1], om[1, 1]
    f11 = np.sqrt(s11); f21 = s12 / f11; f22 = np.sqrt(max(s22 - f21 ** 2, 0.0))
    first = (g1 * f11 + g2 * f21) ** 2 / ((g1 * f11 + g2 * f21) ** 2 + (g2 * f22) ** 2)  # Hyperliquid ordered first
    h11 = np.sqrt(s22); h21 = s12 / h11; h22 = np.sqrt(max(s11 - h21 ** 2, 0.0))
    last = (g1 * h22) ** 2 / ((g2 * h11 + g1 * h21) ** 2 + (g1 * h22) ** 2)  # CME ordered first
    is1 = (first + last) / 2
    out |= {"cs_hl": g1, "is_hl_lo": min(first, last), "is_hl_hi": max(first, last), "is_hl": is1}
    if out["ec_ok"] and 0 < is1 < 1 and 0 < g1 < 1:
        il1 = abs(is1 / (1 - is1) * (1 - g1) / g1)
        il2 = abs((1 - is1) / is1 * g1 / (1 - g1))
        out["ils_hl"] = il1 / (il1 + il2)
    else:
        out["ils_hl"] = np.nan
    return out


def hayashi_yoshida(tx, px, ty, py, lags_us) -> np.ndarray:
    """HY correlation of X returns with Y returns shifted by each lag (positive lag: X leads Y)."""
    rx, ry = np.diff(px), np.diff(py)
    norm = np.sqrt((rx ** 2).sum() * (ry ** 2).sum())
    m = len(ty)
    out = np.empty(len(lags_us))
    for k, lag in enumerate(lags_us):
        tys = ty - lag
        lo = np.maximum(np.searchsorted(tys, tx[:-1], "right"), 1)
        hi = np.minimum(np.searchsorted(tys, tx[1:], "left"), m - 1)
        ok = lo <= hi
        s = py[np.clip(hi, 1, m - 1)] - py[np.clip(lo, 1, m - 1) - 1]
        out[k] = (rx * np.where(ok, s, 0.0)).sum() / norm
    return out


def analyse_day(con, db, dex, sym, root, day, open_us, close_us, step_s, lags, max_basis_shift,
                cme_shift_us: int = 0) -> dict | None:
    pre = 30 * 60 * 1_000_000  # 30 minutes before the open, to seed both prices
    hl = hl_trades(con, db, dex, sym, day, open_us - pre, close_us)
    cme = cme_ticks(con, db, root, str(day)[:7], open_us - pre, close_us)
    if hl is None or cme is None or len(hl[0]) == 0 or len(cme[0]) == 0:
        return None
    cme = (cme[0] - cme_shift_us, cme[1])  # clock correction of the CME tick timestamps
    th, ph = last_per_timestamp(*hl)
    tc, pc = last_per_timestamp(*cme)
    row = {"pair": f"{sym}/{root}" if dex == "xyz" else f"{dex}:{sym}/{root}", "date": day}
    # Hayashi-Yoshida on price changes inside the session
    ex = price_changes(th[th >= open_us], ph[th >= open_us])
    ey = price_changes(tc[tc >= open_us], pc[tc >= open_us])
    row |= {"hl_changes": len(ex[0]), "cme_changes": len(ey[0])}
    # fixed-step grid of last prices
    grid = np.arange(open_us + step_s * 1_000_000, close_us + 1, step_s * 1_000_000)
    ih, ic = np.searchsorted(th, grid, "right") - 1, np.searchsorted(tc, grid, "right") - 1
    if (ih < 0).any() or (ic < 0).any() or min(len(ex[0]), len(ey[0])) < MIN_EVENTS:
        return row | {"flag": "zu wenige Daten"}
    x1, x2 = 1e4 * np.log(ph[ih]), 1e4 * np.log(pc[ic])
    basis = x1 - x2
    halves = np.array([np.median(b) for b in np.array_split(basis, max(2, len(basis) * step_s // 1800))])
    row |= {"stale_hl": float(np.mean(np.r_[False, ih[1:] == ih[:-1]])),
            "stale_cme": float(np.mean(np.r_[False, ic[1:] == ic[:-1]])),
            "basis_bp": float(np.median(basis)), "basis_range_bp": float(basis.max() - basis.min()),
            "basis_shift_bp": float(np.abs(np.diff(halves)).max())}
    if row["basis_shift_bp"] > max_basis_shift:
        return row | {"flag": "Basissprung"}
    row |= vecm_shares(x1, x2, lags)
    rho = hayashi_yoshida(ex[0], 1e4 * np.log(ex[1]), ey[0], 1e4 * np.log(ey[1]), LAGS_MS * 1000)
    k = int(np.argmax(rho))
    pos, neg = (rho[LAGS_MS > 0] ** 2).sum(), (rho[LAGS_MS < 0] ** 2).sum()
    row |= {"hy_peak_ms": int(LAGS_MS[k]), "hy_peak_corr": float(rho[k]),
            "hy_corr_0": float(rho[LAGS_MS == 0][0]), "hy_llr": float(pos / neg) if neg > 0 else np.nan,
            "flag": "" if row["ec_ok"] else "keine Fehlerkorrektur"}
    return row


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--step", type=int, default=1, help="Sekunden je Gitterpunkt")
    ap.add_argument("--lags", type=int, default=30, help="VECM-Lags in Gitterschritten")
    ap.add_argument("--max-basis-shift", type=float, default=25.0,
                    help="bp zwischen zwei Halbstunden-Medianen; mehr = Kontraktwechsel, Tag auslassen")
    ap.add_argument("--pairs", default="", help="z. B. SP500:ES,cash:USA500:ES (ohne Börse = xyz)")
    ap.add_argument("--days", type=int, default=None, help="nur die ersten N Tage je Paar (Test)")
    ap.add_argument("--start", default="2025-09-19")
    ap.add_argument("--end", default="2099-12-31")
    ap.add_argument("--window-min", type=int, default=None, help="nur die ersten N Minuten nach 09:30")
    ap.add_argument("--cme-shift-ms", type=int, default=0,
                    help="CME-Zeitstempel um so viele ms vorziehen (Uhrkorrektur), bis --shift-until")
    ap.add_argument("--shift-until", default="2026-04-10")
    ap.add_argument("--tag", default="", help="Zusatz im Dateinamen der Ergebnisse")
    ap.add_argument("--out", type=Path, default=Path(__file__).resolve().parent / "results")
    args = ap.parse_args()

    pairs = PAIRS
    if args.pairs:
        pairs = [tuple(p.split(":")) if p.count(":") == 2 else ("xyz", *p.split(":")) for p in args.pairs.split(",")]
    con = duckdb.connect()
    con.execute("SET threads = 8")
    con.execute("SET TimeZone = 'UTC'")
    days = sessions(con, args.db)
    days = days[(days["date"] >= args.start) & (days["date"] <= args.end)]
    rows, t0 = [], time.perf_counter()
    for dex, sym, root in pairs:
        n = 0
        for d in days.itertuples():
            if args.days is not None and n >= args.days:
                break
            close_us = d.close_us if args.window_min is None else min(d.close_us, d.open_us + args.window_min * 60_000_000)
            shift = args.cme_shift_ms * 1000 if d.date <= args.shift_until else 0
            r = analyse_day(con, args.db, dex, sym, root, d.date, d.open_us, close_us,
                            args.step, args.lags, args.max_basis_shift, shift)
            if r is None:
                continue
            rows.append(r | {"early_close": bool(d.early_close)})
            n += 1
        print(f"  {dex}:{sym}/{root}: {n} Tage ({(time.perf_counter() - t0) / 60:.1f} min)", flush=True)
    res = pd.DataFrame(rows)
    if res.empty:
        raise SystemExit("keine auswertbaren Tage gefunden")
    args.out.mkdir(parents=True, exist_ok=True)
    target = args.out / f"h1_daily_{args.step}s{'_' + args.tag if args.tag else ''}.parquet"
    res.to_parquet(target, index=False)

    ok = res[res["flag"] == ""]
    summary = ok.groupby("pair").agg(
        tage=("date", "size"), von=("date", "min"), bis=("date", "max"),
        is_lo=("is_hl_lo", "median"), is_hi=("is_hl_hi", "median"), is_mitte=("is_hl", "median"),
        cs=("cs_hl", "median"), ils=("ils_hl", "median"),
        anteil_ils_ueber_50=("ils_hl", lambda s: float((s > 0.5).mean())),
        hy_spitze_ms=("hy_peak_ms", "median"), hy_llr=("hy_llr", "median"),
        anteil_cme_fuehrt=("hy_peak_ms", lambda s: float((s < 0).mean())),
        stale_hl=("stale_hl", "median"), stale_cme=("stale_cme", "median"))
    flags = res.groupby(["pair", "flag"]).size().unstack(fill_value=0)
    pd.set_option("display.width", 250)
    print(f"\nTage je Kennzeichen:\n{flags}\n")
    print(f"Median je Paar (Hyperliquid-Anteile; Spitze > 0 ms = Hyperliquid führt):\n{summary.round(3)}")
    print(f"\ngeschrieben: {target} ({(time.perf_counter() - t0) / 60:.1f} min)")


if __name__ == "__main__":
    main()
