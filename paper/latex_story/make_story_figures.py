"""Figures 1-6 of the paper (paper/latex_story/paper_story.tex).

Reads the saved results in paper/results (written by h1_leadlag.py, h2_h4.py, h3_h4_extra.py and
robustness.py) and, for Figure 2, the marketdb (Hyperliquid 1-min candles of xyz:XYZ100 and NQ futures
ticks for the weekend of 10-12 April 2026).
Usage: py -3.14 -I make_story_figures.py
"""
from pathlib import Path
import numpy as np
import pandas as pd
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle

HERE = Path(__file__).resolve().parent
PAPER = HERE.parent
RES = PAPER / "results"
DB = PAPER.parent / "marketdb" / "data"

plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.titlesize": 8.5, "axes.labelsize": 8,
                     "legend.fontsize": 7, "xtick.labelsize": 7, "ytick.labelsize": 7,
                     "axes.spines.top": False, "axes.spines.right": False, "pdf.fonttype": 42})
HLC, CMEC, NYC, INTC = "#c55a11", "#1f4e79", "#5b6770", "#e8a33d"
PAIRC = {"SP500/ES": "#1f4e79", "XYZ100/NQ": "#c55a11", "SILVER/SI": "#7f7f7f", "GOLD/GC": "#b8860b"}
COL = 3.45   # one column of the two-column layout, inches
FULL = 7.1


def bp(x):
    """Basis points with a typographic minus sign."""
    return f"{x:.0f}".replace("-", "\u2212") + " bp"


def save(fig, name):
    fig.savefig(HERE / name, bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)
    print("written", name)


# ---------------------------------------------------------------- Figure 1: the weekly clock
def fig_clock():
    fig, ax = plt.subplots(figsize=(FULL, 1.95))
    H = 24
    days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun", "Mon"]
    rows = {"New York stock market": 3, "CME index futures": 2, "Trade.xyz stock oracle": 1, "Hyperliquid": 0}

    def bar(y, t0, t1, color, alpha=1.0, hatch=None):
        ax.add_patch(Rectangle((t0, y - 0.32), t1 - t0, 0.64, color=color, alpha=alpha, lw=0, hatch=hatch))

    for d in range(5):                                   # NY: extended 04:00-20:00, regular 09:30-16:00
        bar(3, d * H + 4, d * H + 20, NYC, 0.25)
        bar(3, d * H + 9.5, d * H + 16, NYC)
    bar(3, 7 * H + 4, 7 * H + 9.5, NYC, 0.25); bar(3, 7 * H + 9.5, 7 * H + 12, NYC)
    for d in range(4):                                   # CME: Sun 18:00 - Fri 17:00, break 17-18
        bar(2, d * H + 18, (d + 1) * H + 17, CMEC)
    bar(2, -6, 17, CMEC); bar(2, 6 * H + 18, 7 * H + 12, CMEC)
    bar(1, 0, 4 * H + 20, NYC, 0.55); bar(1, 4 * H + 20, 6 * H + 20.08, INTC); bar(1, 6 * H + 20.08, 7 * H + 12, NYC, 0.55)
    bar(0, 0, 7 * H + 12, HLC)
    # both reference markets closed: NY extended hours end Fri 20:00, CME reopens Sun 18:00
    ax.axvspan(4 * H + 20, 6 * H + 18, color=INTC, alpha=0.10, lw=0)
    ax.text(5.5 * H + 1, 3.62, "CME and New York closed: only Hyperliquid trades",
            ha="center", va="bottom", fontsize=7.5, color="#8a5a00", style="italic")
    for t, lab, ha, dx in [(6 * H + 18, "CME reopens Sun 18:00", "right", -1.5), (7 * H + 9.5, "NY opens\nMon 09:30", "left", 1.0)]:
        ax.annotate(lab, xy=(t, -0.45), xytext=(t + dx, -1.25), ha=ha, va="top", fontsize=6.5,
                    arrowprops=dict(arrowstyle="-|>", lw=0.7, color="k"))
    ax.text(5.5 * H + 0.5, 1, "internal oracle\n(Hyperliquid order book)", ha="center", va="center", fontsize=6, color="k")
    ax.text(2 * H + 12, 1, "external oracle", ha="center", va="center", fontsize=6, color="white")
    ax.text(2 * H + 12, 0, "24/7 trading", ha="center", va="center", fontsize=6.5, color="white")
    ax.set_yticks(list(rows.values())); ax.set_yticklabels(list(rows.keys()))
    ax.set_xticks([d * H for d in range(8)]); ax.set_xticklabels(days)
    ax.set_xlim(0, 7 * H + 12); ax.set_ylim(-1.9, 3.95)
    for s in ("left", "bottom"):
        ax.spines[s].set_visible(False)
    ax.tick_params(length=0)
    ax.grid(axis="x", color="0.85", lw=0.5); ax.set_axisbelow(True)
    save(fig, "f1_clock.pdf")


# ---------------------------------------------------------------- Figure 2: one weekend
def fig_weekend_path():
    con = duckdb.connect(); con.execute("SET TimeZone = 'UTC'")
    t0, t1 = "2026-04-10 19:00:00+00", "2026-04-12 23:30:00+00"   # Fri 15:00 ET .. Sun 19:30 ET (EDT = UTC-4)
    hl = con.execute(f"""SELECT ts, close FROM read_parquet('{(DB / 'hl_candles_1m/dex=xyz/2026-04.parquet').as_posix()}')
        WHERE symbol = 'XYZ100' AND ts >= TIMESTAMPTZ '{t0}' AND ts < TIMESTAMPTZ '{t1}' ORDER BY ts""").df()
    nq = con.execute(f"""SELECT time_bucket(INTERVAL 1 MINUTE, ts) AS ts, arg_max(price, ts) AS close
        FROM read_parquet('{(DB / 'futures_tick/root=NQ/2026-04.parquet').as_posix()}')
        WHERE ts >= TIMESTAMPTZ '{t0}' AND ts < TIMESTAMPTZ '{t1}' GROUP BY 1 ORDER BY 1""").df()
    w = pd.read_csv(RES / "h2h4_weekend_cme.csv")
    w = w[(w["market"] == "XYZ100/NQ") & (w["fri"] == "2026-04-10")].iloc[0]
    for df in (hl, nq):
        df["h"] = (pd.to_datetime(df["ts"], utc=True) - pd.Timestamp("2026-04-10 21:00", tz="UTC")).dt.total_seconds() / 3600
    hl["bp"] = 1e4 * np.log(hl["close"] / w["hl_fri"])
    nq["bp"] = 1e4 * np.log(nq["close"] / w["cme_fri"])
    print(f"weekend path: HL {len(hl)} minutes, NQ {len(nq)} minutes; HL Sun 17:55 {w['hl']:.0f} bp, NQ gap {w['gap']:.0f} bp")

    fig, ax = plt.subplots(figsize=(FULL, 2.35))
    ax.axvspan(0, 49, color=INTC, alpha=0.10, lw=0)
    ax.axhline(0, color="0.6", lw=0.6, ls=":")
    ax.plot(hl["h"], hl["bp"], color=HLC, lw=0.9, label="Hyperliquid XYZ100 perpetual (1-min)")
    fri, sun = nq[nq["h"] < 0.01], nq[nq["h"] >= 48.99]
    ax.plot(fri["h"], fri["bp"], color=CMEC, lw=1.1, label="CME Nasdaq-100 futures")
    ax.plot(sun["h"], sun["bp"], color=CMEC, lw=1.1)
    ax.scatter([49], [w["gap"]], s=28, color=CMEC, zorder=5)
    ax.scatter([48.92], [w["hl"]], s=28, color=HLC, zorder=5)
    ax.annotate(f"Hyperliquid by Sun 17:55:\n{bp(w['hl'])}", xy=(48.92, w["hl"]), xytext=(33, -195),
                fontsize=7, color=HLC, ha="center", arrowprops=dict(arrowstyle="-", lw=0.6, color=HLC))
    ax.annotate(f"CME reopens Sun 18:00:\n{bp(w['gap'])}", xy=(49, w["gap"]), xytext=(56, w["gap"] + 45),
                fontsize=7, color=CMEC, ha="center", arrowprops=dict(arrowstyle="-", lw=0.6, color=CMEC))
    ax.text(10.5, -95, "weekend: CME closed,\nHyperliquid trades", ha="center", fontsize=7, color="#8a5a00", style="italic")
    ticks = [(0, "Fri\n17:00"), (19, "Sat\n12:00"), (31, "Sun\n00:00"), (43, "Sun\n12:00"), (49, "Sun\n18:00")]
    ax.set_xticks([t for t, _ in ticks]); ax.set_xticklabels([l for _, l in ticks])
    ax.set_xlim(-2, 60.5)
    ax.set_ylabel("Change since Fri 17:00 ET (bp)")
    ax.set_ylim(-225, 70)
    ax.legend(frameon=False, loc="lower left")
    save(fig, "f2_weekend_path.pdf")


# ---------------------------------------------------------------- Figure 3: who moves first
def fig_lead():
    d = pd.read_parquet(RES / "h1_daily_1s.parquet")
    d = d[d["flag"] == ""]
    order = ["SP500/ES", "XYZ100/NQ", "SILVER/SI", "GOLD/GC"]
    label = {"SP500/ES": "S&P 500", "XYZ100/NQ": "Nasdaq-100", "SILVER/SI": "Silver", "GOLD/GC": "Gold"}
    print("lead check:", d.groupby("pair").agg(n=("date", "size"), lead=("hy_peak_ms", "median"), ils=("ils_hl", "median")).to_dict())
    off = int(((-d["hy_peak_ms"] < -300) | (-d["hy_peak_ms"] > 1600)).sum())
    print(f"lead: {len(d)} market-days, {off} outside the plotted range of -300 to 1600 ms")
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(COL, 2.0), sharey=True)
    for i, p in enumerate(order):
        g = d[d["pair"] == p]
        y = np.full(len(g), i) + np.random.default_rng(i).uniform(-0.25, 0.25, len(g))
        a1.scatter(-g["hy_peak_ms"], y, s=3, alpha=0.35, color=PAIRC[p], lw=0)
        a1.plot([-g["hy_peak_ms"].median()] * 2, [i - 0.35, i + 0.35], color="k", lw=1.2)
        il = g["ils_hl"].dropna()
        y2 = np.full(len(il), i) + np.random.default_rng(10 + i).uniform(-0.25, 0.25, len(il))
        a2.scatter(il, y2, s=3, alpha=0.35, color=PAIRC[p], lw=0)
        a2.plot([il.median()] * 2, [i - 0.35, i + 0.35], color="k", lw=1.2)
    a1.axvline(0, color="0.5", lw=0.6, ls=":")
    a1.set_xlim(-300, 1600)
    a1.set_xlabel("CME lead (ms)")
    a1.set_title("a. Lead of the CME", loc="left")
    a2.axvline(0.5, color="0.4", lw=0.8, ls="--")
    a2.text(0.53, -0.62, "HL leads →", fontsize=6, va="center")
    a2.text(0.47, -0.62, "← CME leads", fontsize=6, va="center", ha="right")
    a2.set_xlim(0, 1); a2.set_xlabel("HL leadership share (ILS)")
    a2.set_title("b. Information leadership", loc="left")
    a1.set_yticks(range(4)); a1.set_yticklabels([label[p] for p in order]); a1.set_ylim(3.5, -0.95)
    fig.tight_layout(w_pad=0.6)
    save(fig, "f3_lead.pdf")


# ---------------------------------------------------------------- Figure 4: weekend vs CME reopen + build-up
def fig_weekend_index():
    w = pd.read_csv(RES / "h2h4_weekend_cme.csv")
    w = w[w["clean"] & (w["market"] != "GOLD/GC")].copy()
    names = {"SP500/ES": "S&P 500", "XYZ100/NQ": "Nasdaq-100", "SILVER/SI": "Silver"}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(FULL, 2.55), gridspec_kw={"width_ratios": [1, 1.15]})
    for m, lab in names.items():
        g = w[w["market"] == m]
        a1.scatter(g.loc[~g["censored"], "hl"], g.loc[~g["censored"], "gap"], s=12, color=PAIRC[m], alpha=0.85, lw=0, label=lab)
        a1.scatter(g.loc[g["censored"], "hl"], g.loc[g["censored"], "gap"], s=30, facecolor="none", edgecolor=PAIRC[m], lw=1)
    lim = 420
    a1.plot([-lim, lim], [-lim, lim], color="k", lw=0.6, ls="--")
    a1.text(250, 330, "45\u00b0 line:\nperfect forecast", fontsize=6.5, ha="center")
    xs = np.linspace(-lim, lim, 2)
    b = np.polyfit(w["hl"], w["gap"], 1)
    a1.plot(xs, np.polyval(b, xs), color="0.3", lw=0.9)
    a1.text(230, -300, f"fitted slope {b[0]:.2f}:\nweekend prices move too far", fontsize=6.5, ha="center", color="0.25")
    a1.axhline(0, color="0.85", lw=0.5); a1.axvline(0, color="0.85", lw=0.5)
    a1.set_xlim(-lim, lim); a1.set_ylim(-lim, lim)
    a1.set_xlabel("Hyperliquid move, Fri 17:00 to Sun 17:55 ET (bp)")
    a1.set_ylabel("CME reopening gap (bp)")
    a1.legend(frameon=False, loc="upper left")
    a1.set_title(f"a. Every clean index and silver weekend ({len(w)})", loc="left")
    print(f"weekends: {len(w)} clean ({w.groupby('market').size().to_dict()}), pooled slope {b[0]:.3f}")

    prof = pd.read_csv(RES / "robustheit_wochenende_profil.csv")
    stamps = ["Fr 20:00", "Sa 12:00", "So 12:00", "So 17:55", "So 20:00"]
    series = [("SP500 \u2192 CME So 18:00", "S&P 500 \u2192 CME reopen", PAIRC["SP500/ES"], "-"),
              ("XYZ100 \u2192 CME So 18:00", "Nasdaq-100 \u2192 CME reopen", PAIRC["XYZ100/NQ"], "-"),
              ("SILVER \u2192 CME So 18:00", "Silver \u2192 CME reopen", PAIRC["SILVER/SI"], "-"),
              ("Aktien/ETFs \u2192 Mo 09:30", "Stocks and ETFs \u2192 Monday open", "#2e7d32", ":")]
    for key, lab, col, ls in series:
        g = prof[prof["Markt"] == key].set_index("Zeitpunkt").reindex(stamps).dropna(subset=["R2"])
        a2.plot([stamps.index(t) for t in g.index], g["R2"], marker="o", ms=3, ls=ls, color=col, label=lab)
    a2.axvline(3.5, color="0.5", lw=0.6, ls="--")
    a2.text(3.55, 0.97, "CME\nreopens", fontsize=6, va="top", color="0.35")
    a2.set_xticks(range(len(stamps)))
    a2.set_xticklabels(["Fri 20:00", "Sat 12:00", "Sun 12:00", "Sun 17:55", "Sun 20:00"])
    a2.set_ylim(0, 1.3); a2.set_yticks([0, 0.2, 0.4, 0.6, 0.8]); a2.set_ylabel("Gap explained ($R^2$)")
    a2.set_xlabel("Hyperliquid price taken at (ET)")
    a2.legend(frameon=False, loc="upper left", handlelength=1.8, borderaxespad=0.2)
    a2.set_title("b. The information arrives during the weekend", loc="left")
    fig.tight_layout(w_pad=1.5)
    save(fig, "f4_weekend_index.pdf")


# ---------------------------------------------------------------- Figure 5: single stocks
def fig_stocks():
    n = pd.read_parquet(RES / "h2_nights.parquet")
    w = n[(n["night"] == "Wochenende") & (n["group"] != "other")].dropna(subset=["gap", "hl_w"])
    r2 = np.corrcoef(w["gap"], w["hl_w"])[0, 1] ** 2
    b = np.polyfit(w["hl_w"], w["gap"], 1)
    print(f"stocks: N={len(w)} weekends, {w['market'].nunique()} pairs, {int((w['group'] == 'index').sum())} index-perp weekends, "
          f"R2={r2:.3f}, slope={b[0]:.2f}, outside the plotted range: {int(((w['hl_w'].abs() > 1200) | (w['gap'].abs() > 1200)).sum())}")
    fig, ax = plt.subplots(figsize=(COL, 2.6))
    lim = 1200
    ax.scatter(w["hl_w"].clip(-lim, lim), w["gap"].clip(-lim, lim), s=4, alpha=0.3, color="#2e7d32", lw=0)
    ax.plot([-lim, lim], [-lim, lim], color="k", lw=0.6, ls="--")
    ax.plot([-lim, lim], np.polyval(b, [-lim, lim]), color="0.3", lw=0.9)
    ax.axhline(0, color="0.85", lw=0.5); ax.axvline(0, color="0.85", lw=0.5)
    ax.set_xlim(-lim, lim); ax.set_ylim(-lim, lim)
    ax.set_xlabel("HL move, Fri close to Sun 20:00 ET (bp)")
    ax.set_ylabel("Monday gap in New York (bp)")
    ax.text(-1120, 1020, f"{len(w)} weekends\n$R^2$ = {r2:.2f}, slope = {b[0]:.2f}", fontsize=7, va="top")
    save(fig, "f5_stocks.pdf")


# ---------------------------------------------------------------- Figure 6: cross-section (H4)
def fig_h4():
    c = pd.read_csv(RES / "h3h4_h4_sharp.csv").dropna(subset=["b_hl"])
    fig, ax = plt.subplots(figsize=(COL, 2.4))
    kind = np.where(c["crypto"] == 1, "crypto-linked", np.where(c["foreign"] == 1, "foreign exposure", "other"))
    cols = {"other": "0.55", "crypto-linked": "#7b3294", "foreign exposure": "#008837"}
    for k in ["other", "crypto-linked", "foreign exposure"]:
        g = c[kind == k]
        ax.scatter(g["log_ny"], g["b_hl"], s=14, color=cols[k], alpha=0.8, lw=0, label=k)
    b = np.polyfit(c["log_ny"], c["b_hl"], 1)
    xs = np.linspace(c["log_ny"].min(), c["log_ny"].max(), 2)
    ax.plot(xs, np.polyval(b, xs), color="k", lw=0.9)
    ax.axhline(0, color="0.85", lw=0.5)
    ax.set_xlabel("New York dollar volume per day (log$_{10}$ US\\$)")
    ax.set_ylabel("Hyperliquid's weight\nbeyond the pre-market")
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1.0), ncol=3, handletextpad=0.2, columnspacing=1.0)
    print(f"h4: {len(c)} pairs, slope on log_ny {b[0]:.3f}")
    save(fig, "f6_h4.pdf")


if __name__ == "__main__":
    fig_clock(); fig_weekend_path(); fig_lead(); fig_weekend_index(); fig_stocks(); fig_h4()
