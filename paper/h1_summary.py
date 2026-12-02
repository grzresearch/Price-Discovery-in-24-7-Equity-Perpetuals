"""Summarise the H1 daily results: medians, tests against 'no leadership' and the monthly trend.

H1 says CME leads during US market hours, i.e. Hyperliquid's information leadership share (ILS) is
below 0.5 and the Hayashi-Yoshida peak lies at a negative lag. Tests per pair over days:
  - ILS: mean minus 0.5, t-statistic over days, and the share of days below 0.5 with a sign test;
  - HY peak: share of days with a negative peak (CME first), sign test; median lead in ms.
Usage: py -I h1_summary.py [--results <dir>]
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path

import pandas as pd


def sign_test_p(k: int, n: int) -> float:
    """Two-sided binomial sign test p-value for k successes out of n with p = 0.5 (normal approximation)."""
    if n == 0:
        return float("nan")
    z = (abs(k - n / 2) - 0.5) / math.sqrt(n / 4)
    return math.erfc(max(z, 0) / math.sqrt(2))


def summarise(d: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for pair, g in d.groupby("pair"):
        ils = g["ils_hl"].dropna()
        t = (ils.mean() - 0.5) / (ils.std(ddof=1) / math.sqrt(len(ils))) if len(ils) > 1 else float("nan")
        peak = g["hy_peak_ms"].dropna()
        rows.append({
            "Paar": pair, "Tage": len(g),
            "IS HL (unten/oben)": f"{g['is_hl_lo'].median():.2f} / {g['is_hl_hi'].median():.2f}",
            "CS HL": round(g["cs_hl"].median(), 2),
            "ILS HL Median": round(ils.median(), 2), "ILS Mittel": round(ils.mean(), 3), "t(ILS-0,5)": round(t, 1),
            "Tage ILS<0,5": f"{(ils < 0.5).mean():.0%}", "p Vorzeichen": f"{sign_test_p(int((ils < 0.5).sum()), len(ils)):.1e}",
            "HY-Vorlauf CME (ms, Median)": int(-peak.median()),
            "Tage CME zuerst": f"{(peak < 0).mean():.0%}", "p HY": f"{sign_test_p(int((peak < 0).sum()), len(peak)):.1e}",
            "HY-Korrelation": round(g["hy_peak_corr"].median(), 2), "LLR": round(g["hy_llr"].median(), 2),
            "HL ohne Trade (s)": f"{g['stale_hl'].median():.0%}",
        })
    return pd.DataFrame(rows).set_index("Paar")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", type=Path, default=Path(__file__).resolve().parent / "results")
    args = ap.parse_args()
    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 30)
    out = []
    for step in (1, 5):
        f = args.results / f"h1_daily_{step}s.parquet"
        if not f.exists():
            continue
        d = pd.read_parquet(f)
        flags = d.groupby(["pair", "flag"]).size().unstack(fill_value=0)
        ok = d[d["flag"] == ""]
        s = summarise(ok)
        print(f"\n=== Takt {step} s ===\nTage je Kennzeichen:\n{flags}\n\n{s.T}")
        s.insert(0, "Takt", f"{step} s")
        out.append(s)
        if step == 1:
            ok = ok.assign(monat=pd.to_datetime(ok["date"]).dt.strftime("%Y-%m"))
            trend = ok.pivot_table(index="monat", columns="pair", values="ils_hl", aggfunc="median").round(2)
            lead = ok.pivot_table(index="monat", columns="pair", values="hy_peak_ms", aggfunc="median")
            print(f"\nILS Hyperliquid je Monat (Median):\n{trend}\n\nHY-Spitze je Monat (ms, negativ = CME zuerst):\n{lead}")
            trend.to_csv(args.results / "h1_ils_monthly.csv")
            lead.to_csv(args.results / "h1_hy_peak_monthly.csv")
    if out:
        pd.concat(out).to_csv(args.results / "h1_summary.csv")
        print(f"\ngeschrieben: {args.results / 'h1_summary.csv'}")


if __name__ == "__main__":
    main()
