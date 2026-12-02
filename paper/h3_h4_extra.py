"""Sharper H3/H4 tests on results/h2_nights.parquet (written by h2_h4.py).

At 09:29 both Hyperliquid and the NY pre-market already price almost the whole gap, so the weekday WPC is
near 1 everywhere. The informative quantities are:
  - HL's weight beyond the pre-market: b_hl in gap = a + b_hl*hl + b_pm*pm (weekday nights);
  - the pure weekend price: WPC of hl_w (Fri close -> Sun 19:59 ET, before the stock oracle turns external).
H3 compares these by group (foreign, crypto, control EWZ, index, US stocks) and tests the differences with
group-specific constants and slopes, US large caps as the base group; H4 regresses the per-pair values on
liquidity. Writes results/h3h4_*.csv and appends to results/ERGEBNISSE_H2_H4.md.

Usage: py -I h3_h4_extra.py [--results <dir>]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import statsmodels.formula.api as smf


def clustered(df: pd.DataFrame, formula: str):
    cols = [c for c in ("gap", "hl", "pm", "hl_w") if c in formula]
    df = df.dropna(subset=cols)
    if len(df) < 20:
        return None
    return smf.ols(formula, df).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(df["d"])[0]})


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", type=Path, default=Path(__file__).resolve().parent / "results")
    args = ap.parse_args()
    nights = pd.read_parquet(args.results / "h2_nights.parquet")
    week = nights[nights["night"] == "Woche"]
    wkend = nights[nights["night"] == "Wochenende"]

    # H3 by group: HL weight beyond the pre-market (weekday) and weekend WPC
    rows = []
    for grp, g in nights.groupby("group"):
        r = clustered(week[week["group"] == grp], "gap ~ hl + pm")
        w = wkend[(wkend["group"] == grp)].dropna(subset=["gap", "hl_w"])
        rows.append({"Gruppe": grp, "Märkte": g["market"].nunique(),
                     "b_HL über Vorbörse": r.params["hl"] if r is not None else np.nan,
                     "SE": r.bse["hl"] if r is not None else np.nan,
                     "b_Vorbörse": r.params["pm"] if r is not None else np.nan,
                     "Wochenenden": len(w),
                     "WPC Wochenende": float((np.sign(w["gap"]) * w["hl_w"]).sum() / np.abs(w["gap"]).sum()) if len(w) else np.nan,
                     "R2 Wochenende": clustered(w, "gap ~ hl_w").rsquared if len(w) >= 20 else np.nan})
    h3 = pd.DataFrame(rows).sort_values("Gruppe")
    h3.to_csv(args.results / "h3h4_h3_groups_sharp.csv", index=False)
    # base group: US large caps; index perps and markets outside the core design are left out
    dummies = lambda x: x.assign(**{g: (x["group"] == g).astype(int) for g in ("foreign", "crypto", "control")})
    keep = ["us_stock", "foreign", "crypto", "control"]
    r3 = clustered(dummies(week[week["group"].isin(keep)]), "gap ~ (hl + pm) * (foreign + crypto + control)")
    r3w = clustered(dummies(wkend[wkend["group"].isin(keep)]), "gap ~ hl_w * (foreign + crypto + control)")

    # H4 per pair: HL weight beyond the pre-market and weekend WPC against liquidity
    cs = pd.read_csv(args.results / "h2h4_h4_crosssection.csv")[["market", "log_hl", "log_ny", "crypto", "foreign"]]
    per = []
    for m, g in week.groupby("market"):
        r = clustered(g, "gap ~ hl + pm")
        w = wkend[wkend["market"] == m].dropna(subset=["gap", "hl_w"])
        per.append({"market": m, "b_hl": r.params["hl"] if r is not None else np.nan,
                    "wpc_w": float((np.sign(w["gap"]) * w["hl_w"]).sum() / np.abs(w["gap"]).sum()) if len(w) >= 10 else np.nan})
    cs = cs.merge(pd.DataFrame(per), on="market")
    cs.to_csv(args.results / "h3h4_h4_sharp.csv", index=False)
    r4a = smf.ols("b_hl ~ log_hl + log_ny + crypto + foreign", cs.dropna(subset=["b_hl"])).fit(cov_type="HC3")
    r4b = smf.ols("wpc_w ~ log_hl + log_ny + crypto + foreign", cs.dropna(subset=["wpc_w"])).fit(cov_type="HC3")

    def fmt(r):
        return ", ".join(f"{k} {v:.3f} (p {r.pvalues[k]:.3f})" for k, v in r.params.items()) + f"; R² {r.rsquared:.2f}, N {int(r.nobs)}"

    md = ["", "## Schärfere Tests für H3 und H4", "",
          "b_HL über Vorbörse = Gewicht von Hyperliquid in gap ~ hl + pm (werktags); WPC Wochenende = Anteil der",
          "Montagslücke, den der reine Wochenendkurs (So 19:59 ET) schon zeigt.", "",
          h3.round(3).to_markdown(index=False), "",
          "H3-Interaktionen (werktags, gap ~ (hl + pm) × Gruppe, Basis US-Aktien): " + (fmt(r3) if r3 is not None else "-"), "",
          "H3-Interaktionen (Wochenende, gap ~ hl_w × Gruppe, Basis US-Aktien): " + (fmt(r3w) if r3w is not None else "-"), "",
          "H4, Gewicht über Vorbörse je Paar: " + fmt(r4a), "",
          "H4, Wochenend-WPC je Paar (≥ 10 Wochenenden): " + fmt(r4b), ""]
    with open(args.results / "ERGEBNISSE_H2_H4.md", "a", encoding="utf-8") as f:
        f.write("\n".join(md))
    print("\n".join(md))


if __name__ == "__main__":
    main()
