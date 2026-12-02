"""How many stock weekends came close to their own Trade.xyz discovery bound?

Bounds = +-(1 / max leverage) from the Trade.xyz specification index (docs.trade.xyz, read 2026-11-22):
SP500 2 %, XYZ100 3.5 %, 20x stocks/ETFs 5 %, 10x stocks 10 %. Historical bounds are not published, so the
current ones are used. A weekend counts as near its bound if |move| >= 90 % of the bound (the re-anchoring
threshold in the docs' example). The move is measured from Hyperliquid's Friday 19:59 ET price (closest to the
last external oracle) and, as in robustness.py, from Friday 15:59 ET, to Sunday 19:59 ET.
Usage: py -I checks/discovery_bounds.py   (writes results/discovery_bounds.txt)
"""
import io
import sys
from contextlib import redirect_stdout
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

PAPER = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PAPER))
import robustness as rb  # noqa: E402

DB = PAPER.parent / "marketdb"
B = {"SP500": 200, "XYZ100": 350}
B.update({s: 500 for s in "TSLA GOOGL MSFT META AMZN AAPL EWY EWJ EWZ".split()})
B.update({s: 1000 for s in "NVDA INTC MU PLTR ORCL MSTR AMD COIN HOOD CRCL SNDK TSM BABA CRWV EWT".split()})


def main():
    con = duckdb.connect()
    for s in ("SET threads = 8", "SET memory_limit = '8GB'", "SET TimeZone = 'UTC'", "SET enable_progress_bar = false"):
        con.execute(s)
    nights = pd.read_parquet(PAPER / "results" / "h2_nights.parquet")
    wk = nights[(nights["night"] == "Wochenende") & (nights["group"] != "other")][["market", "dex", "symbol", "d", "gap"]].copy()
    d = (DB / "data").as_posix()
    con.register("wk_df", wk)
    for label, (plus, hhmm) in {"fri16": (0, "15:59:00"), "fri20": (0, "19:59:00"), "sun": (2, "19:59:00")}.items():
        q = con.execute(f"""
            WITH q AS (SELECT market, dex, symbol, d, {rb.NY.format(f"d::DATE + {plus} + TIME '{hhmm}'")} AS t FROM wk_df),
                 c AS (SELECT symbol, ts, close, dex FROM read_parquet('{d}/hl_candles_1m/*/*.parquet', hive_partitioning = true,
                                                                       hive_types = {{'dex': VARCHAR}})
                       WHERE ts >= TIMESTAMPTZ '2025-12-01' AND symbol IN (SELECT DISTINCT symbol FROM wk_df))
            SELECT q.market, q.d, c.close AS px, epoch(q.t) - epoch(c.ts) AS age
            FROM q ASOF LEFT JOIN c ON q.dex = c.dex AND q.symbol = c.symbol AND q.t >= c.ts""").df()
        wk = wk.merge(q.rename(columns={"px": label, "age": f"age_{label}"}), on=["market", "d"], how="left")
    x = wk.assign(x=1e4 * np.log(wk["sun"] / wk["fri16"]), x20=1e4 * np.log(wk["sun"] / wk["fri20"]))
    x = x[(x["age_sun"] <= 3600) & (x["age_fri16"] <= 600)].dropna(subset=["x", "gap"]).copy()
    x["bound"] = np.where(x["dex"] == "xyz", x["symbol"].str.replace("xyz:", "", regex=False).map(B), np.nan)
    x["large"] = x["x"].abs() >= 450
    x["near"] = (np.maximum(x["x"].abs(), x["x20"].abs()) >= 0.9 * x["bound"]).fillna(False)

    def summ(dd, lab):
        r = rb.fit(dd, "gap ~ x")
        wpc = float((np.sign(dd["gap"]) * dd["x"]).sum() / dd["gap"].abs().sum())
        print(f"{lab:48s} N={len(dd):4d}  R2={r.rsquared:.3f}  slope={r.params['x']:.3f}  WPC={wpc:.3f}")

    print("Stock and ETF weekends, Hyperliquid move Fri 15:59 -> Sun 19:59 ET against the Monday opening gap\n")
    summ(x, "all weekends")
    summ(x[~x["near"]], "without weekends near their own bound")
    summ(x[~x["large"]], "without |move| >= 4.5 % (old rule)")
    print(f"\nnear own bound: {int(x['near'].sum())}   |move| >= 4.5 %: {int(x['large'].sum())}")
    print("weekends by bound (count, |move| >= 4.5 %):")
    print(x.groupby(x["bound"].fillna(-1))["x"].agg(n="count", large=lambda s: int((s.abs() >= 450).sum())).to_string())
    print("\nweekends with |move| >= 4.5 % or near their bound:")
    cols = ["market", "d", "x", "x20", "gap", "bound", "near"]
    print(x[x["large"] | x["near"]][cols].sort_values("x").round(1).to_string(index=False))


if __name__ == "__main__":
    buf = io.StringIO()
    with redirect_stdout(buf):
        main()
    (PAPER / "results" / "discovery_bounds.txt").write_text(buf.getvalue(), encoding="utf-8")
    print(buf.getvalue())
