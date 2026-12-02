"""H2-H4 and the weekend experiment: does Hyperliquid know the New York open while New York is closed?

Stock and ETF pairs (Hyperliquid perp -> same NY ticker; index perps -> SPY / QQQ / IWM). Per pair and NY
trading day d with next trading day n:
  gap  = ln(open_n / close_d)           NY auction close (16:00 bar) to auction open (09:30 bar), from stocks_1d
  hl   = ln(HL_n 09:29 / HL_d 15:59)    last Hyperliquid trade before the open and before the close
  pm   = ln(premarket_n / close_d)      last NY pre-market trade (04:00-09:29) on n
  hl_w = ln(HL Sun 19:59 / HL_d 15:59)  weekends only: last trade before Trade.xyz's stock oracle turns external
                                        (20:00 ET, 20:05 ET since 13 Aug 2026); CME index futures trade from 18:00
  hl_w17 = ln(HL Sun 17:54 / HL_d 15:59) weekends only: last trade before 17:55 ET, before the CME reopens
Nights are 'Woche' (n = d + 1), 'Wochenende' (Fri -> Mon) or 'Feiertag' (a holiday in between). A Hyperliquid
price older than 10 minutes counts as missing. All returns in basis points.

Weekend experiment for the tick markets: ES/NQ/SI/GC last tick before Fri 17:00 ET and first tick from
Sun 18:00 ET against Hyperliquid's last trade before Fri 17:00 and Sun 17:55 ET (SP500, XYZ100, SILVER, GOLD).
Ticks with whole-second time stamps (filler prints in the vendor data) are dropped, except the opening auction
print at exactly Sun 18:00:00; a weekend is clean when the
last Friday hour and the first Sunday hour each hold at least 100 real ticks and CME had no 24/7 contract on
the metal yet (1-ounce gold from Fri 24 Jul 2026, 100-ounce silver from Fri 11 Sep 2026).

Tests (statsmodels OLS, standard errors clustered by date):
  H2  gap = a + b*hl (slope 1 = full anticipation), hit rate |gap-hl| < |gap|, weighted price
      contribution WPC = sum(sign(gap)*hl) / sum(|gap|) (Barclay & Hendershott 2003); horse race with pm
  H3  slopes and WPC by group: foreign (EWY, EWJ, EWT, TSM, BABA), crypto (COIN, MSTR, HOOD, CRCL),
      control EWZ, US large caps; interactions hl x group with the US large caps as base group
  H4  per pair: WPC and R2 on log Hyperliquid turnover outside NY hours, log NY dollar volume, dummies
Output: results/h2_nights.parquet, results/h2h4_*.csv and results/ERGEBNISSE_H2_H4.md

Usage: py -I h2_h4.py --db <marketdb dir>
"""
from __future__ import annotations

import argparse
import re
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

INDEX = {"SP500": "SPY", "US500": "SPY", "USA500": "SPY", "XYZ100": "QQQ", "USTECH": "QQQ", "USA100": "QQQ",
         "SMALL2000": "IWM"}
CORE = {  # design: tick-market indices, group A (other deployers), B (foreign + control), C (18 US stocks)
    "index": ["xyz:SP500", "xyz:XYZ100", "cash:USA500", "km:US500", "km:USTECH", "km:SMALL2000", "mkts:US500",
              "mkts:USTECH"],
    "foreign": ["xyz:EWY", "xyz:EWJ", "xyz:EWT", "xyz:TSM", "xyz:BABA"],
    "control": ["xyz:EWZ"],
    "crypto": ["xyz:COIN", "xyz:MSTR", "xyz:HOOD", "xyz:CRCL"],
    "us_stock": ["xyz:" + s for s in ("SNDK", "MU", "NVDA", "INTC", "TSLA", "META", "GOOGL", "AMD", "AAPL", "PLTR",
                                      "MSFT", "AMZN", "ORCL", "CRWV")],
}
GROUP = {m: g for g, ms in CORE.items() for m in ms}
FOREIGN_ALL = {"EWY", "EWJ", "EWT", "TSM", "BABA", "KWEB", "KORU", "SKHY", "EWZ"}
CRYPTO_ALL = {"COIN", "MSTR", "HOOD", "CRCL", "BMNR", "IREN", "CIFR"}
# discovery bounds = 1 / max leverage (Trade.xyz specification index, checked 2026-11-22: GOLD and SILVER 25x)
TICK_PAIRS = [("SP500", "ES", 0.02), ("XYZ100", "NQ", 0.035), ("SILVER", "SI", 0.04), ("GOLD", "GC", 0.04)]
# CME trades a small contract on these metals around the clock from the given Friday (1-ounce gold futures,
# 100-ounce silver futures; CME press releases of 11 Jun and 11 Aug 2026): the weekend is no longer closed
CME_247 = {"GOLD": "2026-07-24", "SILVER": "2026-09-11"}
MIN_TICKS = 100   # real CME ticks needed in the last Friday hour and in the first Sunday hour
SAMPLE_END = "2026-10-23"   # last New York trading day of the paper's sample


def ny(ts_sql: str) -> str:
    return f"timezone('America/New_York', {ts_sql})"


def at(day_sql: str, hhmm: str) -> str:
    """TIMESTAMPTZ of a New York wall-clock time on a DATE expression."""
    return f"timezone('America/New_York', {day_sql} + TIME '{hhmm}')"


def build_nights(con, db: Path) -> pd.DataFrame:
    d = (db / "data").as_posix()
    con.execute(f"""CREATE TEMP TABLE days AS
        SELECT date AS d, lead(date) OVER (ORDER BY date) AS n
        FROM read_parquet('{d}/stocks_1d/*.parquet')
        WHERE ticker = 'SPY' AND date >= DATE '2025-12-01' AND date <= DATE '{SAMPLE_END}'""")
    # pairs: every non-crypto HIP-3 market whose ticker (or index ETF) exists in stocks_1m
    con.execute(f"""CREATE TEMP TABLE mk AS
        SELECT dex, symbol FROM read_parquet('{(db / "catalog/hl_instruments.parquet").as_posix()}')
        WHERE dex NOT IN ('hyperliquid', 'hyna') AND fill_rows > 0""")
    tickers = {r[0] for r in con.execute(f"SELECT DISTINCT ticker FROM read_parquet('{d}/stocks_1d/2026.parquet')").fetchall()}
    pairs = [(dx, s, INDEX.get(s, s)) for dx, s in con.execute("SELECT dex, symbol FROM mk").fetchall()
             if INDEX.get(s, s) in tickers]
    con.execute("CREATE TEMP TABLE pairs (dex VARCHAR, symbol VARCHAR, ticker VARCHAR)")
    con.executemany("INSERT INTO pairs VALUES (?, ?, ?)", pairs)
    syms = ", ".join(f"'{s}'" for s in sorted({p[1] for p in pairs}))
    dexes = ", ".join(f"'{x}'" for x in sorted({p[0] for p in pairs}))
    con.execute(f"""CREATE TEMP TABLE c AS SELECT dex, symbol, ts, close, notional
        FROM read_parquet('{d}/hl_candles_1m/*/*.parquet', hive_partitioning = true, hive_types = {{'dex': VARCHAR}})
        WHERE dex IN ({dexes}) AND symbol IN ({syms}) AND ts >= TIMESTAMPTZ '2025-12-01'
          AND ts < {at(f"DATE '{SAMPLE_END}' + 1", '00:00:00')}""")
    con.execute(f"""CREATE TEMP TABLE q AS
        SELECT p.dex, p.symbol, p.ticker, y.d, y.n, y.n - y.d AS cal_gap, isodow(y.n) AS dow_n,
               {at('y.d', '15:59:00')} AS q_close, {at('y.n', '09:29:00')} AS q_open,
               CASE WHEN isodow(y.n) = 1 THEN {at('y.n - 1', '19:59:00')} END AS q_sun,
               CASE WHEN isodow(y.n) = 1 THEN {at('y.n - 1', '17:54:00')} END AS q_sun17
        FROM pairs p CROSS JOIN days y WHERE y.n IS NOT NULL""")
    asof = lambda col: f"""(SELECT q.*, c.close AS hl_{col}, epoch(q.q_{col}) - epoch(c.ts) AS age_{col}
        FROM q ASOF LEFT JOIN c ON q.dex = c.dex AND q.symbol = c.symbol AND q.q_{col} >= c.ts)"""
    con.execute(f"CREATE TEMP TABLE q1 AS SELECT * FROM {asof('close')}")
    con.execute(f"""CREATE TEMP TABLE q2 AS SELECT q1.*, o.hl_open, o.age_open FROM q1
        JOIN (SELECT dex, symbol, d, hl_open, age_open FROM {asof('open')}) o USING (dex, symbol, d)""")
    con.execute(f"""CREATE TEMP TABLE q3 AS SELECT q2.*, s.hl_sun, s.age_sun FROM q2
        JOIN (SELECT dex, symbol, d, hl_sun, age_sun FROM {asof('sun')}) s USING (dex, symbol, d)""")
    con.execute(f"""CREATE TEMP TABLE q4 AS SELECT q3.*, s.hl_sun17, s.age_sun17 FROM q3
        JOIN (SELECT dex, symbol, d, hl_sun17, age_sun17 FROM {asof('sun17')}) s USING (dex, symbol, d)""")
    tick_list = ", ".join(f"'{t}'" for t in sorted({p[2] for p in pairs}))
    con.execute(f"""CREATE TEMP TABLE nyd AS SELECT ticker, date, open, close, volume * close AS dollar_volume
        FROM read_parquet('{d}/stocks_1d/*.parquet') WHERE ticker IN ({tick_list}) AND date >= DATE '2025-12-01'""")
    con.execute(f"""CREATE TEMP TABLE pm AS
        SELECT ticker, {ny('ts')}::DATE AS date, arg_max(close, ts) AS pm
        FROM read_parquet('{d}/stocks_1m/*/*.parquet', hive_partitioning = true, hive_types = {{'ticker': VARCHAR}})
        WHERE ticker IN ({tick_list}) AND ts >= TIMESTAMPTZ '2025-12-01'
          AND {ny('ts')}::TIME >= TIME '04:00' AND {ny('ts')}::TIME < TIME '09:30'
        GROUP BY ALL""")
    nights = con.execute("""
        SELECT q4.dex || ':' || q4.symbol AS market, q4.dex, q4.symbol, q4.ticker, q4.d, q4.n,
               CASE WHEN q4.cal_gap = 1 THEN 'Woche' WHEN q4.cal_gap = 3 AND q4.dow_n = 1 THEN 'Wochenende'
                    ELSE 'Feiertag' END AS night,
               1e4 * ln(o.open / c.close) AS gap,
               1e4 * ln(q4.hl_open / q4.hl_close) AS hl,
               1e4 * ln(pm.pm / c.close) AS pm,
               1e4 * ln(q4.hl_sun / q4.hl_close) AS hl_w,
               1e4 * ln(q4.hl_sun17 / q4.hl_close) AS hl_w17,
               q4.age_close, q4.age_open, q4.age_sun, q4.age_sun17, q4.hl_close / c.close AS ratio, c.dollar_volume
        FROM q4 JOIN nyd c ON c.ticker = q4.ticker AND c.date = q4.d
                JOIN nyd o ON o.ticker = q4.ticker AND o.date = q4.n
                LEFT JOIN pm ON pm.ticker = q4.ticker AND pm.date = q4.n
        WHERE q4.age_close <= 600 AND q4.age_open <= 600""").df()
    nights.loc[nights["age_sun"] > 600, "hl_w"] = np.nan
    nights.loc[nights["age_sun17"] > 600, "hl_w17"] = np.nan
    # keep only pairs that are the same instrument: stable price ratio (index perps may be scaled)
    spread = nights.groupby("market")["ratio"].agg(lambda r: r.quantile(0.9) / r.quantile(0.1))
    nights = nights[nights["market"].isin(spread[spread <= 1.05].index)]
    # splits, reverse splits and data errors: NY gap or Hyperliquid move above 30 %
    bad = (np.abs(nights["gap"]) > 3000) | (np.abs(nights["hl"]) > 3000)
    print(f"Nächte: {len(nights):,}, davon {int(bad.sum())} mit über 30 % Sprung entfernt (Splits/Datenfehler)")
    nights = nights[~bad]
    nights["group"] = nights["market"].map(GROUP).fillna("other")
    return nights


def ols(df: pd.DataFrame, formula: str, cluster: str = "d"):
    tokens = set(re.findall(r"\w+", formula))
    df = df.dropna(subset=[c for c in ("gap", "hl", "pm", "hl_w", "hl_w17") if c in tokens])
    if len(df) < 20:
        return None
    return smf.ols(formula, df).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(df[cluster])[0]})


def prediction_stats(g: pd.DataFrame, x: str) -> dict:
    g = g.dropna(subset=["gap", x])
    big = g[np.abs(g["gap"]) >= 5]
    res = ols(g, f"gap ~ {x}")
    return {
        "N": len(g),
        "Konstante": res.params["Intercept"] if res is not None else np.nan,
        "Steigung": res.params[x] if res is not None else np.nan,
        "SE": res.bse[x] if res is not None else np.nan,
        "R2": res.rsquared if res is not None else np.nan,
        "Treffer": float((np.abs(big["gap"] - big[x]) < np.abs(big["gap"])).mean()) if len(big) else np.nan,
        "Richtung >100bp": float((np.sign(g.loc[np.abs(g["gap"]) > 100, x]) == np.sign(g.loc[np.abs(g["gap"]) > 100, "gap"])).mean())
        if (np.abs(g["gap"]) > 100).any() else np.nan,
        "WPC": float((np.sign(g["gap"]) * g[x]).sum() / np.abs(g["gap"]).sum()),
        "MAE vorher": float(np.abs(g["gap"]).median()),
        "MAE nachher": float(np.abs(g["gap"] - g[x]).median()),
    }


def index_weekends(con, db: Path) -> pd.DataFrame:
    """CME weekend gap (last tick before Fri 17:00 ET -> first tick from Sun 18:00 ET) vs Hyperliquid.

    Ticks with whole-second time stamps are filler prints in the vendor data and are dropped, except the opening
    auction print, which carries the reopening time exactly (Sun 18:00:00.000000). 'clean' weekends
    have at least MIN_TICKS real ticks in the last Friday hour and in the first Sunday hour and fall before CME's
    24/7 contract on the metal (CME_247). gap_m1 measures the reopen by the median of its first minute.
    """
    d = (db / "data").as_posix()
    weekends = con.execute(f"""
        SELECT date AS fri, epoch_us({at('date', '17:00:00')}) AS t_close, epoch_us({at('date + 2', '18:00:00')}) AS t_open,
               epoch_us({at('date + 2', '17:55:00')}) AS t_fc
        FROM read_parquet('{d}/stocks_1d/*.parquet')
        WHERE ticker = 'SPY' AND isodow(date) = 5 AND date >= DATE '2025-12-01' AND date <= DATE '{SAMPLE_END}'
        ORDER BY date""").fetchall()
    hour, minute = 3_600_000_000, 60_000_000
    # count, last price, first price, median of the first minute; parameters: end of that minute, files, the one
    # whole-second stamp to keep (the reopening time, or -1), window start and end
    tick = ("SELECT count(*), arg_max(price, ts), arg_min(price, ts), median(price) FILTER (WHERE ts < make_timestamptz(?)) "
            "FROM read_parquet(?, hive_partitioning = false) "
            "WHERE (epoch_us(ts) % 1000000 <> 0 OR epoch_us(ts) = ?) AND ts >= make_timestamptz(?) AND ts < make_timestamptz(?)")
    cand = ("SELECT arg_max(close, ts) FROM read_parquet(?, hive_partitioning = false) "
            "WHERE symbol = ? AND ts >= make_timestamptz(?) AND ts < make_timestamptz(?)")

    rows = []
    for sym, root, bound in TICK_PAIRS:
        recs = []
        for fri, t_close, t_open, t_fc in weekends:
            months = sorted({str(fri)[:7], (pd.Timestamp(fri) + pd.Timedelta(days=2)).strftime("%Y-%m")})
            files = [f"{d}/futures_tick/root={root}/{m}.parquet" for m in months if Path(f"{d}/futures_tick/root={root}/{m}.parquet").exists()]
            hfiles = [f"{d}/hl_candles_1m/dex=xyz/{m}.parquet" for m in months if Path(f"{d}/hl_candles_1m/dex=xyz/{m}.parquet").exists()]
            if not files or not hfiles:
                continue
            n_fri, cme_fri, _, _ = con.execute(tick, [t_close, files, -1, t_close - hour, t_close]).fetchone()
            n_sun, _, cme_sun, cme_sun_m1 = con.execute(tick, [t_open + minute, files, t_open, t_open, t_open + hour]).fetchone()
            recs.append({"fri": fri, "n_fri": n_fri, "n_sun": n_sun, "cme_fri": cme_fri, "cme_sun": cme_sun, "cme_sun_m1": cme_sun_m1,
                         "hl_fri": con.execute(cand, [hfiles, sym, t_close - 600_000_000, t_close]).fetchone()[0],
                         "hl_sun": con.execute(cand, [hfiles, sym, t_fc - 600_000_000, t_fc]).fetchone()[0]})
        df = pd.DataFrame(recs).dropna(subset=["cme_fri", "cme_sun", "hl_fri", "hl_sun"])
        if df.empty:
            continue
        for c in ("cme_fri", "cme_sun", "cme_sun_m1", "hl_fri", "hl_sun"):
            df[c] = pd.to_numeric(df[c])
        df["market"] = f"{sym}/{root}"
        df["gap"] = 1e4 * np.log(df["cme_sun"] / df["cme_fri"])
        df["gap_m1"] = 1e4 * np.log(df["cme_sun_m1"] / df["cme_fri"])
        df["hl"] = 1e4 * np.log(df["hl_sun"] / df["hl_fri"])
        df["censored"] = np.abs(df["hl"]) >= 0.9 * bound * 1e4
        df["thin"] = (df["n_fri"] < MIN_TICKS) | (df["n_sun"] < MIN_TICKS)
        df["cme247"] = (pd.to_datetime(df["fri"]) >= pd.Timestamp(CME_247[sym])) if sym in CME_247 else False
        df["clean"] = ~df["thin"] & ~df["cme247"]
        df["d"] = df["fri"]
        rows.append(df)
    return pd.concat(rows, ignore_index=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--out", type=Path, default=Path(__file__).resolve().parent / "results")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    for s in ("SET threads = 8", "SET memory_limit = '8GB'", "SET TimeZone = 'UTC'", "SET enable_progress_bar = false"):
        con.execute(s)

    nights = build_nights(con, args.db)
    nights.to_parquet(args.out / "h2_nights.parquet", index=False)
    core = nights[nights["group"] != "other"]
    md = ["# Ergebnisse H2–H4 und Wochenend-Experiment", "",
          f"Datenbasis: {nights['market'].nunique()} Paare, {len(nights):,} Nächte; Kernstichprobe "
          f"{core['market'].nunique()} Paare. Renditen in Basispunkten, Standardfehler nach Datum geclustert.", ""]

    # H2: weekday nights, pooled core and per group; horse race with the NY pre-market
    tab = []
    for night in ("Woche", "Wochenende", "Feiertag"):
        g = core[core["night"] == night]
        tab.append({"Nacht": night, "Prognose": "HL 09:29"} | prediction_stats(g, "hl"))
        tab.append({"Nacht": night, "Prognose": "NY-Vorbörse"} | prediction_stats(g, "pm"))
    wk = core[core["night"] == "Wochenende"]
    both = wk.dropna(subset=["hl_w", "hl_w17"])
    tab.append({"Nacht": "Wochenende", "Prognose": "HL So 19:59 (nur intern)"} | prediction_stats(wk, "hl_w"))
    tab.append({"Nacht": "Wochenende", "Prognose": "HL So 17:55 (vor der CME)"} | prediction_stats(wk, "hl_w17"))
    tab.append({"Nacht": "Wochenende", "Prognose": "HL So 19:59, gemeinsame Stichprobe"} | prediction_stats(both, "hl_w"))
    tab.append({"Nacht": "Wochenende", "Prognose": "HL So 17:55, gemeinsame Stichprobe"} | prediction_stats(both, "hl_w17"))
    h2 = pd.DataFrame(tab)
    h2.to_csv(args.out / "h2h4_h2_pooled.csv", index=False)
    horse = ols(core[core["night"] == "Woche"], "gap ~ hl + pm")
    md += ["## H2: Sagt Hyperliquid die Eröffnung voraus? (Kernstichprobe)", "", h2.round(3).to_markdown(index=False), "",
           f"Wettlauf werktags (gap ~ hl + pm): HL {horse.params['hl']:.2f} (SE {horse.bse['hl']:.2f}), "
           f"Vorbörse {horse.params['pm']:.2f} (SE {horse.bse['pm']:.2f}), R² {horse.rsquared:.2f}, N {int(horse.nobs)}." if horse is not None else "", ""]

    per_pair = pd.DataFrame([{"Paar": m, "Gruppe": g["group"].iloc[0]} | prediction_stats(g[g["night"] == "Woche"], "hl")
                             | {"WPC Wochenende": prediction_stats(g[g["night"] == "Wochenende"], "hl_w")["WPC"]
                                if g[g["night"] == "Wochenende"]["hl_w"].notna().sum() >= 5 else np.nan}
                             for m, g in nights.groupby("market")])
    per_pair.to_csv(args.out / "h2h4_pairs.csv", index=False)

    # Weekend experiment, tick markets against the CME Sunday reopen
    iw = index_weekends(con, args.db)
    iw.to_csv(args.out / "h2h4_weekend_cme.csv", index=False)
    clean = iw[iw["clean"]]
    both = pd.concat([clean, clean[clean["market"] != "GOLD/GC"].assign(market="Index + Silber")])

    def stats(g, variant, gap="gap"):
        return {"Variante": variant} | prediction_stats(g.assign(gap=g[gap]), "hl") | {"gekappt": int(g["censored"].sum())}

    wt = pd.DataFrame([{"Paar": m} | stats(g, "sauber") for m, g in both.groupby("market", sort=False)]
                      + [{"Paar": m} | stats(g, "sauber, erste Minute (Median)", "gap_m1") for m, g in both.groupby("market", sort=False)]
                      + [{"Paar": m} | stats(g, "alle Wochenenden") for m, g in iw.groupby("market", sort=False)])
    wt.to_csv(args.out / "h2h4_weekend_cme_summary.csv", index=False)
    excl = iw.groupby("market").agg(alle=("clean", "size"), sauber=("clean", "sum"), duenn=("thin", "sum"), cme247=("cme247", "sum"))
    md += ["## Natürliches Experiment: Wochenende gegen die CME-Wiedereröffnung (So 18:00 ET)", "",
           "Prognose: letzter Hyperliquid-Trade vor So 17:55 ET; Benchmark: letzter CME-Tick vor Fr 17:00 ET.",
           f"Sauber: je mindestens {MIN_TICKS} echte Ticks (ohne Ganzsekunden-Stempel) in der letzten Freitags- und der ersten "
           "Sonntagsstunde, vor dem 24/7-Handel der CME im Metall (Gold ab 24.07.2026, Silber ab 11.09.2026).", "",
           excl.to_markdown(), "", wt.round(3).to_markdown(index=False), ""]

    # H3: groups and interactions (weekday nights and weekends)
    g3 = pd.DataFrame([{"Gruppe": grp, "Nacht": night} | prediction_stats(core[(core["group"] == grp) & (core["night"] == night)],
                                                                           "hl" if night == "Woche" else "hl_w")
                       for grp in CORE for night in ("Woche", "Wochenende")])
    g3.to_csv(args.out / "h2h4_h3_groups.csv", index=False)
    # base group: the US large caps (index perps left out); each group gets its own constant and slope
    stocks = core[core["group"] != "index"]
    inter = stocks.assign(foreign=(stocks["group"] == "foreign").astype(int), crypto=(stocks["group"] == "crypto").astype(int),
                          control=(stocks["group"] == "control").astype(int))
    r3 = ols(inter[inter["night"] == "Woche"], "gap ~ hl * (foreign + crypto + control)")
    r3w = ols(inter[inter["night"] == "Wochenende"], "gap ~ hl_w * (foreign + crypto + control)")

    def fmt3(r):
        return ", ".join(f"{k} {v:.2f} (SE {r.bse[k]:.2f}, p {r.pvalues[k]:.2f})" for k, v in r.params.items()) if r is not None else "-"

    md += ["## H3: Auslandsbezug und Krypto-Nähe", "", g3.round(3).to_markdown(index=False), "",
           "Interaktionen (werktags, Basis US-Aktien): " + fmt3(r3), "",
           "Interaktionen (Wochenende, Basis US-Aktien): " + fmt3(r3w), ""]

    # H4: cross-section over all pairs with enough nights
    d = (args.db / "data").as_posix()
    turnover = con.execute(f"""
        SELECT dex || ':' || symbol AS market,
               sum(notional) FILTER (WHERE NOT ({ny('ts')}::TIME BETWEEN TIME '09:30' AND TIME '15:59') OR isodow({ny('ts')}) > 5)
                 / count(DISTINCT {ny('ts')}::DATE) AS hl_closed_usd_per_day
        FROM c GROUP BY 1""").df()
    cs = per_pair.rename(columns={"Paar": "market"}).merge(turnover, on="market")
    cs = cs.merge(nights.groupby("market")["dollar_volume"].mean().rename("ny_dollar_volume").reset_index(), on="market")
    cs = cs[(cs["N"] >= 60) & (cs["hl_closed_usd_per_day"] > 0)].copy()
    cs["log_hl"] = np.log10(cs["hl_closed_usd_per_day"])
    cs["log_ny"] = np.log10(cs["ny_dollar_volume"])
    sym = cs["market"].str.split(":").str[1]
    cs["crypto"] = sym.isin(CRYPTO_ALL).astype(int)
    cs["foreign"] = sym.isin(FOREIGN_ALL - {"EWZ"}).astype(int)
    cs.to_csv(args.out / "h2h4_h4_crosssection.csv", index=False)
    r4 = smf.ols("WPC ~ log_hl + log_ny + crypto + foreign", cs).fit(cov_type="HC3")
    r4b = smf.ols("R2 ~ log_hl + log_ny + crypto + foreign", cs).fit(cov_type="HC3")
    md += ["## H4: Querschnitt (alle Paare mit ≥ 60 Nächten)", "",
           f"N = {len(cs)} Paare. log_hl = log10 Hyperliquid-Umsatz außerhalb der NY-Börsenzeit (USD/Tag), "
           "log_ny = log10 NY-Dollarvolumen/Tag.", "",
           "WPC: " + ", ".join(f"{k} {v:.3f} (p {r4.pvalues[k]:.3f})" for k, v in r4.params.items()) + f"; R² {r4.rsquared:.2f}", "",
           "R² der H2-Regression: " + ", ".join(f"{k} {v:.3f} (p {r4b.pvalues[k]:.3f})" for k, v in r4b.params.items())
           + f"; R² {r4b.rsquared:.2f}", ""]
    (args.out / "ERGEBNISSE_H2_H4.md").write_text("\n".join(md), encoding="utf-8")
    print("\n".join(md))


if __name__ == "__main__":
    main()
