# When Wall Street Sleeps: Price Discovery in 24/7 Equity Perpetuals

Code and paper for *When Wall Street Sleeps: Price Discovery in 24/7 Equity Perpetuals* by Gregor Albiez (FHNW University of Applied Sciences and Arts Northwestern Switzerland).

**Paper:** [paper/latex_story/paper_story.pdf](paper/latex_story/paper_story.pdf)

Hyperliquid's HIP-3 perpetual futures trade US stocks, equity indices and metals around the clock, while New York and the CME close at night and over the weekend. The paper asks who discovers prices, and when: during market hours (lead-lag and information leadership against CME futures ticks and New York minute bars), overnight (against the New York pre-market) and over the weekend (against the CME Sunday reopen and the Monday open in New York). The sample runs from 15 December 2025 to 23 October 2026.

## Repository layout

| Path | Content |
|---|---|
| `marketdb/` | The research database: Parquet files queried through DuckDB views (`marketdb.py`; documentation in German in `marketdb/README.md`). |
| `marketdb/build/` | Scripts that build the database: `download_reservoir.py` and `build_hyperliquid.py` (Hyperliquid fills and order-book snapshots from Hydromancer's Reservoir dataset), `fetch_hl_funding.py` (funding rates from the public Hyperliquid API), `build_syncster.py` (the commercial CME and US equity data), `build_stocks_daily.py` (daily bars). |
| `paper/h1_leadlag.py`, `paper/h1_summary.py`, `paper/h1_minute.py` | Market hours: Hayashi-Yoshida lead-lag and information leadership share per day and pair. |
| `paper/h2_h4.py`, `paper/h3_h4_extra.py` | Overnight and weekend regressions, group comparisons and the cross-section. |
| `paper/robustness.py`, `paper/checks/` | Robustness checks, clock checks and the discovery-bound check. |
| `paper/latex_story/` | LaTeX source, bibliography, figures and `make_story_figures.py`. |

## Data

The data are not part of this repository.

- Hyperliquid fills and order-book snapshots (main dex and HIP-3 dexes): Hydromancer's Reservoir dataset, downloaded with `marketdb/build/download_reservoir.py` from a requester-pays AWS S3 bucket.
- CME futures trade ticks (ES, NQ, SI, GC) and US stock and ETF one-minute bars: a licensed commercial historical data set that cannot be redistributed.
- Binance BTCUSDT trades for the clock check in `paper/checks/clock_binance.py`: Binance's public API, fetched by the script.

The analysis scripts write their results to `paper/results/`, which is not included either.

## Reproducing the results

1. Build the database with the scripts in `marketdb/build/`, then run `py marketdb/marketdb.py` once to write the DuckDB views.
2. Run the analysis in this order: `h1_leadlag.py`, `h1_summary.py`, `h1_minute.py`, `h2_h4.py`, `h3_h4_extra.py`, `robustness.py`. Each script's docstring lists its options and outputs.
3. Draw the figures: `py paper/latex_story/make_story_figures.py` (reads `paper/results/` and, for Figure 2, the database).
4. Compile the paper in `paper/latex_story`: `pdflatex paper_story`, `bibtex paper_story`, then `pdflatex paper_story` twice (needs the `elsarticle` class).

Python packages: see `requirements.txt` (tested with Python 3.14).

## License

MIT, see `LICENSE`.
