"""Robustness checks for H1 and H2 (run after h1_leadlag.py, its tagged variants and h2_h4.py).

1. Event days, found in the data: an ES move of at least 8 bp within 5 s after 08:30:00 ET (US data
   releases) or 14:00:00 ET (Fed decisions). Earnings-like nights: |gap| >= max(300 bp, 4 x the pair's median).
2. H1 (tick markets, 1 s): all days, without event days, only days with above-median Hyperliquid activity,
   the first 30/60/90 minutes after 09:30, the clock-corrected days until 2026-04-10, group A, and XYZ100
   before and after its oracle change on 2026-02-19 (futures-based at all hours before, cash index after).
3. H2 (core pairs): weekday nights without event days / earnings-like nights / with above-median Hyperliquid
   turnover outside NY hours; horse race against the pre-market in each variant.
4. Weekend profile: how much of the reopening the Hyperliquid price shows at Fri 20:00, Sat 12:00, Sun 12:00,
   Sun 17:55 and Sun 20:00 (stocks, Monday 09:30 open) and at Sat 12:00, Sun 12:00, Sun 17:55 (tick markets,
   clean weekends only, CME Sunday 18:00 reopen); possible censoring by discovery bounds (|move| >= 4.5 %).
5. Holidays: Hyperliquid's last internal price (19:59 ET on the day before the reopen) against the open.
Writes results/robustheit_*.csv and results/ROBUSTHEIT.md.

Usage: py -I robustness.py --db <marketdb dir>
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

sys.path.insert(0, str(Path(__file__).resolve().parent))
from h2_h4 import CORE  # noqa: E402

RES = Path(__file__).resolve().parent / "results"
NY = "timezone('America/New_York', {})"


def event_days(con, db: Path) -> pd.DataFrame:
    d = (db / "data").as_posix()
    days = [r[0] for r in con.execute(f"""SELECT strftime(date, '%Y-%m-%d') FROM read_parquet('{d}/stocks_1d/*.parquet')
                                          WHERE ticker = 'SPY' AND date >= DATE '2025-09-19' ORDER BY 1""").fetchall()]
    rows = []
    for day in days:
        f = f"{d}/futures_tick/root=ES/{day[:7]}.parquet"
        if not Path(f).exists():
            continue
        rec = {"date": day}
        for label, hhmm in (("move_0830", "08:30:00"), ("move_1400", "14:00:00")):
            r = con.execute(f"""
                WITH t AS (SELECT ts, price FROM read_parquet(?, hive_partitioning = false)
                           WHERE ts >= timezone('America/New_York', DATE '{day}' + TIME '{hhmm}') - INTERVAL 30 SECOND
                             AND ts < timezone('America/New_York', DATE '{day}' + TIME '{hhmm}') + INTERVAL 5 SECOND)
                SELECT arg_max(price, ts) FILTER (WHERE ts < timezone('America/New_York', DATE '{day}' + TIME '{hhmm}')),
                       max(price) FILTER (WHERE ts >= timezone('America/New_York', DATE '{day}' + TIME '{hhmm}')),
                       min(price) FILTER (WHERE ts >= timezone('America/New_York', DATE '{day}' + TIME '{hhmm}'))
                FROM t""", [f]).fetchone()
            ref, hi, lo = r
            rec[label] = 1e4 * max(abs(hi / ref - 1), abs(lo / ref - 1)) if None not in r else np.nan
        rows.append(rec)
    ev = pd.DataFrame(rows)
    ev["event"] = (ev["move_0830"] >= 8) | (ev["move_1400"] >= 8)
    return ev


def h1_table(ev: pd.DataFrame) -> pd.DataFrame:
    events = set(ev.loc[ev["event"], "date"])
    base = pd.read_parquet(RES / "h1_daily_1s.parquet")
    base = base[base["flag"] == ""]
    xyz = base[base["pair"] == "XYZ100/NQ"]
    variants = {"alle Tage": base,
                "ohne Ereignistage": base[~base["date"].isin(events)],
                "nur Tage mit hohem HL-Handel": base[base["hl_changes"] >= base.groupby("pair")["hl_changes"].transform("median")],
                "XYZ100 vor dem 19.02. (Oracle aus NQ)": xyz[pd.to_datetime(xyz["date"]) < pd.Timestamp("2026-02-19")],
                "XYZ100 ab dem 19.02. (Oracle Kassaindex)": xyz[pd.to_datetime(xyz["date"]) >= pd.Timestamp("2026-02-19")]}
    for tag, label in (("fenster30", "erste 30 min"), ("fenster60", "erste 60 min"), ("fenster90", "erste 90 min"),
                       ("uhrkorrektur", "bis 10.04. mit Uhrkorrektur"), ("gruppeA", "Gruppe A (andere Betreiber)"),
                       ("gruppeA_korr", "Gruppe A mit Uhrkorrektur")):
        f = RES / f"h1_daily_1s_{tag}.parquet"
        if f.exists():
            x = pd.read_parquet(f)
            variants[label] = x[x["flag"] == ""]
    rows = []
    for label, d in variants.items():
        for pair, g in d.groupby("pair"):
            rows.append({"Variante": label, "Paar": pair, "Tage": len(g),
                         "CME zuerst": float((g["hy_peak_ms"] < 0).mean()),
                         "Vorlauf CME ms": float(-g["hy_peak_ms"].median()),
                         "ILS HL": float(g["ils_hl"].median()),
                         "Tage ILS<0,5": float((g["ils_hl"] < 0.5).mean())})
    return pd.DataFrame(rows)


def night_turnover(con, db: Path, nights: pd.DataFrame) -> pd.DataFrame:
    """Hyperliquid notional between the NY close on d and the open on n, per core market and night."""
    d = (db / "data").as_posix()
    opens = nights[["n"]].drop_duplicates()
    con.register("opens_df", opens)
    open_ts = NY.format("n::DATE + TIME '09:30:00'")
    con.execute(f"CREATE OR REPLACE TEMP TABLE opens AS SELECT n, {open_ts} AS open_ts FROM opens_df")
    out = []
    for m in sorted(nights["market"].unique()):
        dex, sym = m.split(":")
        r = con.execute(f"""
            WITH c AS (SELECT ts, notional FROM read_parquet('{d}/hl_candles_1m/dex={dex}/*.parquet', hive_partitioning = false)
                       WHERE symbol = ? AND ts >= TIMESTAMPTZ '2025-12-01'
                         AND NOT (isodow({NY.format('ts')}) <= 5 AND strftime({NY.format('ts')}, '%H:%M') BETWEEN '09:30' AND '15:59'))
            SELECT o.n, sum(c.notional) AS hl_night_usd FROM c ASOF JOIN opens o ON c.ts < o.open_ts GROUP BY 1""", [sym]).df()
        r["market"] = m
        out.append(r)
    return pd.concat(out, ignore_index=True)


def fit(df: pd.DataFrame, formula: str):
    cols = [c for c in ("gap", "hl", "pm", "x") if c in formula.replace("~", " ").split()]
    df = df.dropna(subset=cols)
    if len(df) < 20:
        return None
    return smf.ols(formula, df).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(df["d"])[0]})


def h2_table(nights: pd.DataFrame, ev: pd.DataFrame, turn: pd.DataFrame) -> pd.DataFrame:
    events = set(pd.to_datetime(ev.loc[ev["event"], "date"]).dt.date)
    core = nights[(nights["group"] != "other") & (nights["night"] == "Woche")].copy()
    core["n_date"] = pd.to_datetime(core["n"]).dt.date
    med = core.groupby("market")["gap"].transform(lambda s: s.abs().median())
    core["earnings_like"] = core["gap"].abs() >= np.maximum(300, 4 * med)
    core = core.merge(turn, on=["market", "n"], how="left")
    hi = core["hl_night_usd"] >= core.groupby("market")["hl_night_usd"].transform("median")
    variants = {"alle Nächte": core, "ohne Ereignistage": core[~core["n_date"].isin(events)],
                "ohne Ergebnis-Nächte": core[~core["earnings_like"]], "nur hoher HL-Umsatz": core[hi]}
    rows = []
    for label, d in variants.items():
        r1, r2 = fit(d, "gap ~ hl"), fit(d, "gap ~ hl + pm")
        rows.append({"Variante": label, "Nächte": len(d.dropna(subset=["gap", "hl"])),
                     "Steigung HL": r1.params["hl"] if r1 else np.nan, "R2": r1.rsquared if r1 else np.nan,
                     "Gewicht HL über Vorbörse": r2.params["hl"] if r2 else np.nan,
                     "SE": r2.bse["hl"] if r2 else np.nan, "Gewicht Vorbörse": r2.params["pm"] if r2 else np.nan})
    return pd.DataFrame(rows)


def weekend_profile(con, db: Path, nights: pd.DataFrame) -> pd.DataFrame:
    d = (db / "data").as_posix()
    wk = nights[(nights["night"] == "Wochenende") & (nights["group"] != "other")][["market", "dex", "symbol", "d", "n", "gap"]].copy()
    rows = []
    stamps = {"Fr 20:00": (0, "19:59:00"), "Sa 12:00": (1, "11:59:00"), "So 12:00": (2, "11:59:00"), "So 17:55": (2, "17:54:00"),
              "So 20:00": (2, "19:59:00")}
    con.register("wk_df", wk)
    for label, (plus, hhmm) in [("Fr 16:00 (Basis)", (0, "15:59:00"))] + list(stamps.items()):
        q = con.execute(f"""
            WITH q AS (SELECT market, dex, symbol, d, n, gap, {NY.format(f"d::DATE + {plus} + TIME '{hhmm}'")} AS t FROM wk_df),
                 c AS (SELECT symbol, ts, close, dex FROM read_parquet('{d}/hl_candles_1m/*/*.parquet', hive_partitioning = true,
                                                                       hive_types = {{'dex': VARCHAR}})
                       WHERE ts >= TIMESTAMPTZ '2025-12-01' AND symbol IN (SELECT DISTINCT symbol FROM wk_df))
            SELECT q.market, q.d, c.close AS px, epoch(q.t) - epoch(c.ts) AS age
            FROM q ASOF LEFT JOIN c ON q.dex = c.dex AND q.symbol = c.symbol AND q.t >= c.ts""").df()
        q = q.rename(columns={"px": label, "age": f"age {label}"})
        wk = wk.merge(q, on=["market", "d"], how="left")
    for label in stamps:
        x = wk.assign(x=1e4 * np.log(wk[label] / wk["Fr 16:00 (Basis)"]))
        x = x[(x[f"age {label}"] <= 3600) & (x["age Fr 16:00 (Basis)"] <= 600)]
        r = fit(x, "gap ~ x")
        rows.append({"Markt": "Aktien/ETFs → Mo 09:30", "Zeitpunkt": label, "N": len(x.dropna(subset=["x", "gap"])),
                     "R2": r.rsquared if r else np.nan, "Steigung": r.params["x"] if r else np.nan,
                     "WPC": float((np.sign(x["gap"]) * x["x"]).sum() / x["gap"].abs().sum()),
                     "gekappt (|Bewegung| ≥ 4,5 %)": int((x["x"].abs() >= 450).sum())})
    cme = pd.read_csv(RES / "h2h4_weekend_cme.csv", parse_dates=["fri"])
    cme = cme[cme["clean"]]
    for sym in ("SP500", "XYZ100", "SILVER", "GOLD"):
        g = cme[cme["market"].str.startswith(sym + "/")].copy()
        if g.empty:
            continue
        for label, (plus, hhmm) in (("Sa 12:00", (1, "11:59:00")), ("So 12:00", (2, "11:59:00")), ("So 17:55", (2, "17:54:00"))):
            px = []
            for fri in g["fri"]:
                day = (fri + pd.Timedelta(days=plus)).strftime("%Y-%m-%d")
                r = con.execute(f"""SELECT arg_max(close, ts) FROM read_parquet('{d}/hl_candles_1m/dex=xyz/*.parquet', hive_partitioning = false)
                                    WHERE symbol = ? AND ts <= {NY.format(f"DATE '{day}' + TIME '{hhmm}'")}
                                      AND ts > {NY.format(f"DATE '{day}' + TIME '{hhmm}'")} - INTERVAL 1 HOUR""", [sym]).fetchone()
                px.append(r[0] if r else None)
            x = g.assign(x=1e4 * np.log(pd.to_numeric(pd.Series(px, index=g.index)) / g["hl_fri"]), d=g["fri"])
            r = fit(x, "gap ~ x")
            rows.append({"Markt": f"{sym} → CME So 18:00", "Zeitpunkt": label, "N": len(x.dropna(subset=["x", "gap"])),
                         "R2": r.rsquared if r else np.nan, "Steigung": r.params["x"] if r else np.nan,
                         "WPC": float((np.sign(x["gap"]) * x["x"]).sum() / x["gap"].abs().sum()),
                         "gekappt (|Bewegung| ≥ 4,5 %)": int((x["x"].abs() >= 450).sum())})
    return pd.DataFrame(rows)


def holidays(con, db: Path, nights: pd.DataFrame) -> pd.DataFrame:
    d = (db / "data").as_posix()
    hol = nights[(nights["night"] == "Feiertag") & (nights["group"] != "other")][["market", "dex", "symbol", "d", "n", "gap", "hl"]].copy()
    con.register("hol_df", hol)
    q = con.execute(f"""
        WITH q AS (SELECT *, {NY.format("n::DATE - 1 + TIME '19:59:00'")} AS t FROM hol_df),
             c AS (SELECT symbol, ts, close, dex FROM read_parquet('{d}/hl_candles_1m/*/*.parquet', hive_partitioning = true,
                                                                   hive_types = {{'dex': VARCHAR}})
                   WHERE ts >= TIMESTAMPTZ '2025-12-01' AND symbol IN (SELECT DISTINCT symbol FROM hol_df))
        SELECT q.market, q.d, q.n, q.gap, c.close AS px_int, epoch(q.t) - epoch(c.ts) AS age
        FROM q ASOF LEFT JOIN c ON q.dex = c.dex AND q.symbol = c.symbol AND q.t >= c.ts""").df()
    b = con.execute(f"""
        WITH q AS (SELECT *, {NY.format("d::DATE + TIME '15:59:00'")} AS t FROM hol_df),
             c AS (SELECT symbol, ts, close, dex FROM read_parquet('{d}/hl_candles_1m/*/*.parquet', hive_partitioning = true,
                                                                   hive_types = {{'dex': VARCHAR}})
                   WHERE ts >= TIMESTAMPTZ '2025-12-01' AND symbol IN (SELECT DISTINCT symbol FROM hol_df))
        SELECT q.market, q.d, c.close AS px_base FROM q ASOF LEFT JOIN c ON q.dex = c.dex AND q.symbol = c.symbol AND q.t >= c.ts""").df()
    x = q.merge(b, on=["market", "d"])
    x = x[x["age"] <= 3600]
    x["x"] = 1e4 * np.log(x["px_int"] / x["px_base"])
    x["d"] = x["n"]
    r = fit(x, "gap ~ x")
    return pd.DataFrame([{"Feiertags-Nächte": len(x), "Tage": x["n"].nunique(), "R2": r.rsquared if r else np.nan,
                          "Steigung": r.params["x"] if r else np.nan,
                          "WPC": float((np.sign(x["gap"]) * x["x"]).sum() / x["gap"].abs().sum()) if len(x) else np.nan}])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", required=True, type=Path)
    args = ap.parse_args()
    con = duckdb.connect()
    for s in ("SET threads = 8", "SET memory_limit = '8GB'", "SET TimeZone = 'UTC'", "SET enable_progress_bar = false"):
        con.execute(s)
    ev = event_days(con, args.db)
    ev.to_csv(RES / "robustheit_ereignistage.csv", index=False)
    print(f"Ereignistage: {int(ev['event'].sum())} von {len(ev)}", flush=True)
    t1 = h1_table(ev)
    t1.to_csv(RES / "robustheit_h1.csv", index=False)
    nights = pd.read_parquet(RES / "h2_nights.parquet")
    core = nights[(nights["group"] != "other") & (nights["night"] == "Woche")]
    turn = night_turnover(con, args.db, core)
    t2 = h2_table(nights, ev, turn)
    t2.to_csv(RES / "robustheit_h2.csv", index=False)
    t3 = weekend_profile(con, args.db, nights)
    t3.to_csv(RES / "robustheit_wochenende_profil.csv", index=False)
    t4 = holidays(con, args.db, nights)
    t4.to_csv(RES / "robustheit_feiertage.csv", index=False)
    md = ["# Robustheit (robustness.py)", "",
          f"Ereignistage (ES-Sprung ≥ 8 bp in 5 s nach 08:30 oder 14:00 ET): {int(ev['event'].sum())} von {len(ev)} Handelstagen.", "",
          "### H1 je Variante", "", t1.round(3).to_markdown(index=False), "",
          "### H2 werktags (Kernstichprobe) je Variante", "", t2.round(3).to_markdown(index=False), "",
          "### Wochenende: Information über die Zeit", "", t3.round(3).to_markdown(index=False), "",
          "### Feiertage: letzter interner Hyperliquid-Preis (19:59 ET am Vortag der Wiedereröffnung)", "",
          t4.round(3).to_markdown(index=False), ""]
    (RES / "ROBUSTHEIT.md").write_text("\n".join(md), encoding="utf-8")
    pd.set_option("display.width", 250)
    print("\n".join(md))


if __name__ == "__main__":
    main()
