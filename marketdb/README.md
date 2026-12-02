# marketdb – lokale Marktdatenbank

Typisierte, bereinigte Parquet-Dateien und darüber DuckDB-Ansichten. Eine Abfrage-Schnittstelle für
US-Aktien/ETFs, Optionen, Futures, Index-CFDs, Rohstoffe, Bitcoin, Makrodaten und Hyperliquid.

## Benutzung

```python
import sys; sys.path.insert(0, "marketdb")      # Ordner marketdb dieses Repositorys
import marketdb

con = marketdb.connect()                          # DuckDB im Speicher, eine Ansicht je Datensatz
con.sql("SELECT ticker, count(*) FROM stocks_1m WHERE ts >= '2024-01-01' GROUP BY 1 ORDER BY 2 DESC LIMIT 10").df()

aapl = marketdb.stocks("AAPL", "2024-03-01", "2024-03-02", regular_hours=True)    # pandas DataFrame
chain = marketdb.options("SPY", expiry="2025-06-20", right="C")
es = marketdb.futures("ES", "2025-10-01", "2025-10-02", ticks=True)
fed = marketdb.macro("FEDFUNDS")
btc = marketdb.hl_candles("BTC", "2026-10-01", "2026-10-02")   # Hyperliquid 1-Minuten-Kerzen mit Orderflow
nvda_funding = marketdb.hl_funding("NVDA", dex="xyz")           # stündliche Funding-Raten
marketdb.instruments("stocks_1m")                  # Katalog: Zeilen, Zeitraum, Quellen je Ticker
```

Für DBeaver oder die DuckDB-CLI liegt `market.duckdb` daneben (gleiche Ansichten). Nach einem Verschieben
des Ordners einmal `py marketdb.py` ausführen, das schreibt `market.duckdb` mit den neuen Pfaden.

Alle Zeitstempel `ts` sind UTC (`TIMESTAMP WITH TIME ZONE`); die Verbindung steht auf UTC, Datumsangaben in
Filtern meinen also UTC. New Yorker Zeit: `timezone('America/New_York', ts)`.

## Datensätze

| Ansicht | Inhalt | Spalten | Partition |
|---|---|---|---|
| `stocks_1m` | US-Aktien/ETFs, 1-Minuten-Bars inkl. Vor-/Nachbörse | ts, open, high, low, close, volume, source | ticker |
| `options_1m` | Optionen, 1-Minuten-Bars je Kontrakt (nur Minuten mit Umsatz) | ts, expiry, right (C/P), strike, open, high, low, close, volume, source | underlying, expiry_year |
| `futures_1m` | ES, NQ, GC, SI – fortlaufender Kontrakt, 1 Minute | ts, open, high, low, close, volume, source | root |
| `futures_tick` | ES, NQ, GC, SI – Einzeltrades mit Ask | ts, price, volume, ask | root (eine Datei je Monat) |
| `index_1m` | Index-CFDs (SPX500USD, NAS100USD, DE30EUR …) und VIX | wie stocks_1m | symbol |
| `index_tick` | VIX-Ticks | ts, price, volume, ask | symbol |
| `crypto_1m` | BTC/USD | wie stocks_1m | symbol |
| `commodity_1m` | Brent (BCO_USD), WTI (WTICO_USD) | wie stocks_1m | symbol |
| `macro_1d` | FEDFUNDS, CPIYOY, CORECPIYOY, PAYROLLS, UNRATE, US3M/2Y/10Y/30Y, US10Y2Y, VIX | date, series, open, high, low, close | – |
| `hl_fills` | Hyperliquid + HIP-3: jeder Fill (beide Seiten eines Trades) | ts, coin, symbol, side, price, size, crossed (Taker), direction, trade_id, order_id, address, fee, … | dex (eine Datei je Tag) |
| `hl_l2_1m` | Hyperliquid + HIP-3: Orderbuch je Minute, 20 Ebenen | ts, block_number, bids, asks (Listen von {px, sz, n}) | dex, symbol (eine Datei je Monat) |
| `hl_candles_1m` | Hyperliquid + HIP-3: 1-Minuten-Kerzen aus den Taker-Fills (nur Minuten mit Handel) | ts, symbol, open, high, low, close, volume, notional, trades, buy_volume, sell_volume, buy_trades, liq_long_volume, liq_short_volume | dex (eine Datei je Monat) |
| `hl_funding` | Hyperliquid + HIP-3: stündliche Funding-Raten | ts, symbol, coin, funding_rate, premium | dex (eine Datei je Markt) |
| `stocks_1d` | US-Aktien/ETFs: Tagesbars aus `stocks_1m`, regulärer Handel | date, ticker, open, high, low, close, volume, bars, volume_ext, early_close | – (eine Datei je Jahr) |
| `instruments` | Katalog Syncster-Daten: je Datensatz und Symbol Zeilen, Zeitraum, Quellen | | |
| `source_files` | jede Quelldatei aus den ZIPs mit Status (verwendet / übersprungen + Grund) | | |
| `hl_instruments` | Katalog Hyperliquid: je Börse und Symbol Fills, Trades, Volumen, Orderbuch-Zeitraum | | |

Partitionsspalten (ticker, underlying, root, symbol, dex, expiry_year) erscheinen als normale Spalten;
Filter darauf lesen nur die passenden Dateien. Bei `options_1m` beschleunigt `expiry_year = …` zusätzlich.

## Inhalt (Stand Oktober 2026, geprüft)

| Ansicht | Zeilen | Zeitraum | Größe |
|---|---:|---|---:|
| `stocks_1m` | 3.232.898.061 (12.028 Ticker) | 2003-09-10 bis 2026-10-24 | 40,0 GB |
| `stocks_1d` | 17.843.032 (12.028 Ticker) | 2003-09-10 bis 2026-10-23 | 0,4 GB |
| `options_1m` | 2.389.355.352 (5.995 Underlyings) | 2014-06-02 bis 2026-10-23 | 21,5 GB |
| `futures_1m` | 8.000.036 | 2016-05-29 bis 2026-10-20 | 0,1 GB |
| `futures_tick` | 321.371.601 | 2025-09-19 bis 2026-10-16 | 1,2 GB |
| `index_1m` / `index_tick` | 6.320.333 / 301.432 | 2023-02-14 bis 2026-10-23 | 0,1 GB |
| `crypto_1m` / `commodity_1m` | 4.572.606 / 1.193.225 | 2017-08-17 bis 2026-10-21 | 0,1 GB |
| `macro_1d` | 101.938 | 1989-12-26 bis 2026-10-23 | < 0,1 GB |
| `hl_fills` | 3.070.167.460 (468 Märkte, 10 Börsen) | 2025-07-28 bis 2026-11-08 ¹ | 116,0 GB |
| `hl_l2_1m` | 34.966.239 Snapshots (154 Märkte, 10 Börsen) | 2025-12-15 bis 2026-11-08 | 3,5 GB |
| `hl_candles_1m` | 102.492.720 (468 Märkte) | 2025-07-28 bis 2026-11-08 ¹ | 2,8 GB |
| `hl_funding` | 3.486.448 Stunden (468 Märkte) | 2025-07-28 bis 2026-11-10 | < 0,1 GB |

¹ Noch nicht geladen, folgt am 1. Dezember: Hyperliquid-Hauptbörse 2025-09-22 bis 2025-12-13, Trade.xyz
2025-10-13 bis 2025-12-13 sowie wenige Tage von `flx`, `vntl` und `hyna` vor 2025-12-14.

Abnahme: 0 fehlerhafte Quelldateien, Katalog-Zeilen = tatsächliche Zeilen. Hyperliquid: Zeilen jeder Tagesdatei
und Gebührenspalten identisch mit den Rohdateien, Summen und Stichproben Zeile für Zeile geprüft, Orderbücher
vollständig Wert für Wert verglichen; Kerzen ergeben an jedem Börsen-Tag exakt Volumen und Trades der
Taker-Fills; `stocks_1d` für 60 Ticker unabhängig nachgerechnet. Insgesamt 185,8 GB.

Typische Abfragezeiten (8 Threads): ein Ticker komplett ~3 s, ein Options-Verfall ~4 s, ein Tag ES-Ticks
0,1 s. Abfragen über **alle** Aktien in `stocks_1m` brauchen ~20 s, weil die Daten je Ticker abgelegt sind –
für Querschnittsstudien `stocks_1d` nutzen (ein Handelstag über alle Ticker: 0,03 s).

## Quellen und Bereinigung

**Syncster-Paket** (12 ZIPs, Oktober 2026), gelesen direkt aus den ZIPs mit CRC-Prüfung:

- `source = 'alpaca'`: Alpaca-Daten (Aktien 2016-01-01 bis 2021-10-03 und ab 2026-10-03; Optionen ab 2024-02).
- `source = 'hist'`: zweite Quelle mit 5-Jahres-Dateien (2021-10-04 bis 2026-10-02; Optionen von SPY, QQQ, IWM,
  AAPL, TSLA ab 2014).
- `source = 'iex'`: nur Börse IEX (Sektor-ETFs XLB, XLC, XLI, XLK, XLP, XLU, XLV, XLY von 2022-03-07 bis
  2026-10-21): nur 09:30–16:00, Volumen ≈ 1 % des Gesamtmarkts.
- Gleicher Zeitstempel aus zwei Quellen: es bleibt eine Zeile, Vorrang hist > alpaca > iex (bei Optionen
  zusätzlich ein Repull vor allem anderen). Die verworfenen Zeilen stehen je Symbol in `instruments.duplicates_dropped`.
- Übersprungen (siehe `source_files`): Parquet-Kopien in `raw/`, die eine CSV doppeln (gleiche Zeilenzahl
  geprüft), Testkopien `DUP_T…`, Pipeline-Reste und Optionen alter Ticker anderer Firmen (Barnes Group „B“,
  Vonage „VG“). Nur in `raw/` vorhandene Daten (Futures-/VIX-Ticks, Bitcoin, Brent/WTI) sind übernommen.

**Hyperliquid** (Hydromancer Reservoir, aus dem Rohdaten-Ordner `<RAW>`): Fills aller Märkte je Tag und
1-Minuten-Orderbücher (20 Ebenen) für ausgewählte Märkte; Fills ab Juli 2025, Orderbücher ab Dezember 2025
(Lücke siehe ¹), wöchentlich aktualisiert. Preise/Größen/Gebühren
sind von Dezimal/Text in DOUBLE umgewandelt (Summen geprüft, ~16 signifikante Stellen). `coin` ist der Originalname („xyz:NVDA“),
`symbol` der Name ohne Börsen-Präfix („NVDA“) – Orderbuch und Fills verbinden sich über (dex, symbol).
`hl_candles_1m` wird beim Import aus den Fills gebaut. Die Funding-Raten stammen aus der öffentlichen
Hyperliquid-API (`fundingHistory`), stündlich ab 2025-07-28 bzw. ab Start des Markts.

**Abgeleitet:** `stocks_1d` aggregiert `stocks_1m` (`build_stocks_daily.py`), Summen gegen die Minutenbars geprüft.

## Wichtige Hinweise für Analysen

- Ticker werden wiederverwendet: z. B. „B“ = Barnes Group bis 2025, danach Barrick. Ohne Stammdaten sind
  solche Wechsel nicht getrennt – bei langen Zeitreihen auf Sprünge achten.
- Quellenwechsel am 2021-10-04 und 2026-10-03 (Aktien): Bar-Definitionen können sich leicht unterscheiden.
- Bars ohne Handel fehlen (keine Null-Bars). Regulärer Handel: `marketdb.stocks(..., regular_hours=True)`.
- Futures `futures_1m`: fortlaufender Kontrakt („ES.F“); die Roll-Methode der Quelle ist nicht dokumentiert.
- Ticks: überlappende Quelldateien wurden am letzten geschriebenen Zeitstempel abgeschnitten.
- `hl_fills` enthält jede Seite eines Trades: für Volumen/Trades `WHERE crossed` (Taker-Seite) filtern.
  `side` ist `buy`/`sell`. `hl_candles_1m` zählt jeden Trade einmal (Taker-Seite): `buy_volume` = aggressive
  Käufe. Open/Close: Fills eines Blocks haben denselben Zeitstempel, die Reihenfolge folgt `order_id` und
  innerhalb einer Order dem Preisverlauf. `liq_long_volume` = Volumen liquidierter Long-Positionen (Markt-
  und Backstop-Liquidationen).
- `hl_funding.funding_rate` ist der Satz je Stunde (Longs zahlen Shorts, wenn positiv); Jahressatz ≈
  Mittelwert × 24 × 365. Mit Fills/Kerzen über `date_trunc('hour', ts)` verbinden. Nach dem Ende einer Börse
  liefert die API weiter Werte – auf den Handelszeitraum des Markts (`hl_instruments`) beschränken.
- Schlussauktion: Minutenbars sind nach ihrem Start benannt, die Auktion um 16:00:00 steckt daher im 16:00-Bar
  (10–30 % des Tagesvolumens; an frühen Schlüssen im 13:00-Bar). `marketdb.stocks(..., regular_hours=True)`
  endet mit dem 15:59-Bar und enthält sie nicht.
- `stocks_1d`: regulärer Handel vom 09:30- bis einschließlich 16:00-Bar (New York), also mit Eröffnungs- und
  Schlussauktion; an frühen Schlüssen (`early_close`, z. B. Tag nach Thanksgiving) bis 13:00. Der Schlusskurs
  ist der Schluss des Auktions-Bars und kann einen nachbörslichen Trade derselben Minute enthalten.
  `volume_ext` inklusive Vor-/Nachbörse. Querschnitt eines Tages: < 1 s.
- HIP-3-Börsen: erster und letzter Tag sind Teil-Tage (Start bzw. Abwicklung) – bei Tagesstatistiken beachten.
  Märkte haben eigene Start-/Endtage (z. B. `cash` ab 2026-01-20, `km` ab 2026-01-12); Zeitraum je Markt steht in
  `hl_instruments` (fills_first_ts/fills_last_ts, l2_first_ts/l2_last_ts).
- `hl_l2_1m`: ein Snapshot je UTC-Minute, beim ersten Block ab der vollen Minute (meist 0–0,2 s danach, nach
  einem Chain-Halt bis 59 s). Mit Fills über `date_trunc('minute', ts)` verbinden, nicht über exakte Zeitstempel.
- `hl_l2_1m` hat nicht immer 1.440 Zeilen je Tag: 5 Minuten fehlen auf allen Märkten (Chain-Halts an Samstagen:
  2025-12-20 07:47, 2026-01-17 07:05, 2026-04-25 07:33, 2026-05-23 08:24, 2026-09-26 08:32 UTC), bei `hyna`
  fehlen in dünnen Märkten öfter Minuten (7 % der Tage, bis 64 Minuten am Stück). Lücken nicht blind vorwärts füllen.
- In dünnen HIP-3-Märkten ist selten eine Buchseite leer (≈ 0,01 % der Snapshots): Mid-Preis dann als fehlend
  behandeln. Gekreuzte Bücher gibt es keine.

## Hyperliquid aktuell halten

1. Fehlende Tage aus Reservoir in den Rohdaten-Ordner `<RAW>` laden (braucht boto3 und AWS-Zugang).
   Erst mit `--plan` ansehen. AWS lässt nur 100 GB Download pro Monat kostenlos; das Skript bleibt mit einem
   Monatsbuch darunter (siehe Kostenschutz):
   ```bash
   py -I build/download_reservoir.py --raw "<RAW>" --plan
   ```
   Geladen werden die Fills aller Märkte jeder vorhandenen Börse und die 1-Minuten-Orderbücher der schon
   ausgewählten Märkte. `--exclude xyz/fills` lässt etwas aus, `--refresh-kinds l2` lädt im Bucket geänderte
   Dateien neu, `--budget-gb N` lädt höchstens N GB (älteste Tage zuerst), `--start 2025-07-28` reicht weiter
   zurück. `--dexes neu` lädt eine noch nicht vorhandene Börse komplett (Fills und Orderbücher aller Märkte).
   Es läuft immer nur ein Download gleichzeitig (Sperrdatei neben dem Monatsbuch), ebenso nur ein Import.

   **Kostenschutz:** Das Skript führt ein Monatsbuch (`aws_egress_ledger.json` im Ordner über `<RAW>`) über jedes von AWS
   empfangene Byte, inklusive abgebrochener Versuche und Bucket-Listen, mit 5 % Aufschlag. Eine Datei startet nur,
   wenn der Monat danach unter `--monthly-cap-gb` (Standard 95 GB) bleibt; wird es knapp, bricht es sofort ab.
   AWS selbst meldet den Datentransfer nicht über die Free-Tier-API, deshalb zählt nur dieses Buch: Downloads mit
   anderen Werkzeugen dort mit `--record-gb N --note "…"` nachtragen.
2. `build_hyperliquid.py` erneut starten: nur neue oder geänderte Tage/Monate werden geschrieben (Fills-Tage
   mit älterem Spaltenlayout baut es ebenfalls neu), danach die betroffenen Kerzen-Monate und der Katalog.
   Erst starten, wenn der Download fertig ist.
3. `fetch_hl_funding.py` ergänzt die Funding-Raten aller Märkte im Katalog (öffentliche Hyperliquid-API, kostenlos,
   ~10–20 Minuten).

Stand der Quelle (November 2026): Hyperliquid, Trade.xyz, `io`, `mkts` und `para` laufen weiter. Dreamcash
(`cash`) endet am 2026-07-02, Felix (`flx`) am 2026-06-20, Ventuals (`vntl`) am 2026-06-19, Markets.xyz (`km`)
am 2026-06-17 und HyENA (`hyna`) am 2026-09-02. Reservoir reicht bis 2025-07-28 zurück; geladen ist die
Historie bis 2025-09-21, der Rest (2025-09-22 bis 2025-12-13, ≈ 35 GB) folgt im Dezember.

- `deployer_fee` (Gebührenanteil des HIP-3-Betreibers) und `priority_gas` gibt es ab 2026-03-21 (Hydromancer
  hat die Fills ab dann mit diesen Spalten neu veröffentlicht; die Neufassung ist geladen). Auf der Hauptbörse
  `hyperliquid` ist `deployer_fee` immer leer und `priority_gas` erst ab 2026-04-25 belegt; davor sind beide leer.
- Hydromancer hat Orderbuch-Tage nachträglich korrigiert (früher fehlten die ersten ~9 Minuten jedes Tages,
  1.431 statt 1.440 Snapshots). Die geänderten Dateien sind neu geladen; kein Tag hat diese Lücke mehr (geprüft).

## Neu bauen

```bash
py -I build/build_syncster.py --zips "<ZIPS>" --db . --workers 6
py -I build/build_hyperliquid.py --raw "<RAW>" --db .
py -I build/build_stocks_daily.py --db .
py -I build/fetch_hl_funding.py --db .
```

Aus dem Ordner `marketdb` heraus starten. `<ZIPS>` ist der Ordner mit den Syncster-ZIPs, `<RAW>` der Ordner mit
den Reservoir-Rohdateien.

Die Skripte überspringen fertige Teile (`--force` baut neu).
