"""Build the Syncster part of the market database straight from the 12 ZIP files.

Every entry is read directly out of the ZIPs (they are "stored", so each file is a
plain byte range whose CRC is checked) - nothing is extracted to disk. CSVs are
parsed with explicit types, the sources are merged and de-duplicated, and the
result is written as zstd-compressed Parquet:

  data/stocks_1m/ticker=<T>/data.parquet
  data/options_1m/underlying=<U>/expiry_year=<YYYY>/data.parquet
  data/futures_1m/root=<R>/data.parquet
  data/futures_tick/root=<R>/<YYYY-MM>.parquet
  data/index_1m/symbol=<S>/data.parquet
  data/index_tick/symbol=<S>/<YYYY-MM>.parquet
  data/crypto_1m/symbol=<S>/data.parquet
  data/commodity_1m/symbol=<S>/data.parquet
  data/macro_1d/data.parquet

raw/*.parquet files that duplicate a CSV, test copies (DUP_T...) and files of old
tickers that now belong to another company are skipped and listed in the catalog.
Each finished task leaves a JSON in catalog/_tasks/, so an interrupted build
resumes where it stopped. At the end catalog/*.parquet and market.duckdb are written.

Usage (isolated mode, the input is downloaded data):
  py -I build_syncster.py --zips <dir> --db <marketdb dir>
                          [--datasets a,b] [--symbols X,Y] [--workers 5] [--force] [--plan]
"""
from __future__ import annotations

import argparse
import collections
import datetime as dt
import gzip
import json
import os
import struct
import sys
import time
import zipfile
import zlib
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import NamedTuple

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # for marketdb.py

ZSTD_LEVEL = 6
ROW_GROUP = 1_000_000
UTC_MS = pa.timestamp("ms", tz="UTC")
UTC_US = pa.timestamp("us", tz="UTC")
F64 = pa.float64()

BAR_SCHEMA = pa.schema([("ts", UTC_MS), ("open", F64), ("high", F64), ("low", F64), ("close", F64),
                        ("volume", F64), ("source", pa.string())])
OPTION_SCHEMA = pa.schema([("ts", UTC_MS), ("expiry", pa.date32()), ("right", pa.string()), ("strike", F64),
                           ("open", F64), ("high", F64), ("low", F64), ("close", F64), ("volume", F64),
                           ("source", pa.string())])
TICK_SCHEMA = pa.schema([("ts", UTC_US), ("price", F64), ("volume", F64), ("ask", F64)])
MACRO_SCHEMA = pa.schema([("date", pa.date32()), ("series", pa.string()), ("open", F64), ("high", F64),
                          ("low", F64), ("close", F64)])

CSV_BAR_TYPES = {"timestamp": pa.int64(), "open": F64, "high": F64, "low": F64, "close": F64, "volume": F64}
CSV_OPTION_TYPES = {"timestamp": pa.int64(), "strike": F64, "right": pa.string(), "open": F64, "high": F64,
                    "low": F64, "close": F64, "volume": F64}

PARTITION_KEY = {"stocks_1m": "ticker", "options_1m": "underlying", "futures_1m": "root",
                 "futures_tick": "root", "index_1m": "symbol", "index_tick": "symbol",
                 "crypto_1m": "symbol", "commodity_1m": "symbol"}
BAR_DATASETS = {"stocks_1m", "futures_1m", "index_1m"}
TICK_DATASETS = {"futures_tick", "index_tick"}
PARQUET_BAR_DATASETS = {"crypto_1m", "commodity_1m"}


class Entry(NamedTuple):
    zip: str
    name: str
    offset: int
    size: int
    crc: int


class Item(NamedTuple):
    entry: Entry
    source: str
    prio: int      # lower wins when two sources report the same key
    extra: str     # options: expiry date; macro: series name


# --------------------------------------------------------------------------- classification

LEFTOVER = (("DUP_T", "Testkopie (DUP_T)"), ("oldticker", "alter Ticker einer anderen Firma"))
RAW_LEFTOVER_DIRS = ("/_quarantine/", "/_strays/", "/verify/", "/pending/", "/incoming/", "/source_gap_probe/")


def classify(name: str):
    """('use', dataset, symbol, source, prio, extra) or ('skip', reason)."""
    parts = name.split("/")
    base = parts[-1]
    if not base.endswith((".csv.gz", ".parquet")):
        return "skip", "Manifest/Textdatei"
    top = parts[0]
    if top == "raw":
        return classify_raw(name, parts, base)
    for pattern, reason in LEFTOVER:
        if pattern in base:
            return "skip", reason
    if top == "stocks" and len(parts) == 4:
        sym = parts[1]
        if base.startswith("index_"):
            return "use", "index_1m", sym, ("tick_1m" if "_tick_" in base else "cfd"), 1, ""
        if base.startswith("cboe-intraday"):
            return "use", "index_1m", sym, "cboe", 1, ""
        if base.startswith("alpaca-1m_"):
            return "use", "stocks_1m", sym, "alpaca", 2, ""
        if base.startswith("b6_"):
            return "use", "stocks_1m", sym, "iex", 3, ""
        return "use", "stocks_1m", sym, "hist", 1, ""
    if top == "options" and len(parts) == 4:
        sym, expiry = parts[1], parts[2]
        if base.startswith("alpaca-1m_"):
            return "use", "options_1m", sym, "alpaca", 2, expiry
        return "use", "options_1m", sym, "hist", (0 if "_repull" in base else 1), expiry
    if top == "futures" and len(parts) == 4:
        return "use", "futures_1m", parts[1], "hist", 1, ""
    if top == "daily" and len(parts) == 3:
        return "use", "macro_1d", "ALL", "hist", (2 if base.startswith("recorded-") else 1), parts[1]
    return "skip", "unbekanntes Pfadmuster"


def classify_raw(name: str, parts: list[str], base: str):
    if any(d in name for d in RAW_LEFTOVER_DIRS):
        return "skip", "Pipeline-Rest (raw)"
    group = parts[2] if len(parts) > 3 else ""
    if parts[1] == "batch2" and group.endswith("-ticks"):
        return "use", "futures_tick", base.split("_")[1].split(".")[0], "raw", 1, ""
    if parts[1] == "batch2" and group == "indices" and "_tick_" in base:
        return "use", "index_tick", parts[3], "raw", 1, ""
    if parts[1] == "batch4" and group == "crypto":
        return "use", "crypto_1m", parts[3], "raw", 1, ""
    if parts[1] == "batch2" and group in ("brent-spot-1m", "wti-spot-1m"):
        return "use", "commodity_1m", ("BCO_USD" if group.startswith("brent") else "WTICO_USD"), "raw", 1, ""
    return "skip", "Duplikat einer CSV (raw)"


def safe_dir_name(symbol: str) -> str:
    return "".join("_" if c in '<>:"/\\|?*' else c for c in symbol)


def output_path(db: Path, dataset: str, symbol: str) -> Path:
    if dataset == "macro_1d":
        return db / "data" / "macro_1d" / "data.parquet"
    folder = db / "data" / dataset / f"{PARTITION_KEY[dataset]}={safe_dir_name(symbol)}"
    if dataset in TICK_DATASETS or dataset == "options_1m":
        return folder  # several files per symbol
    return folder / "data.parquet"


def task_json(db: Path, dataset: str, symbol: str) -> Path:
    return db / "catalog" / "_tasks" / dataset / f"{safe_dir_name(symbol)}.json"


# --------------------------------------------------------------------------- worker side

_FILES: dict[str, object] = {}
_DUCK = None


def read_entry(e: Entry) -> bytes:
    f = _FILES.get(e.zip)
    if f is None:
        f = _FILES[e.zip] = open(e.zip, "rb")
    f.seek(e.offset)
    header = f.read(30)
    if header[:4] != b"PK\x03\x04":
        raise ValueError("kein lokaler ZIP-Header")
    name_len, extra_len = struct.unpack("<HH", header[26:30])
    f.seek(e.offset + 30 + name_len + extra_len)
    data = f.read(e.size)
    if zlib.crc32(data) != e.crc:
        raise ValueError("CRC-Fehler")
    return data


def duck():
    global _DUCK
    if _DUCK is None:
        import duckdb
        _DUCK = duckdb.connect()
        _DUCK.execute("SET threads = 1")
        _DUCK.execute("SET memory_limit = '2GB'")
        _DUCK.execute("SET TimeZone = 'UTC'")
    return _DUCK


def to_arrow(result) -> pa.Table:
    for attr in ("to_arrow_table", "fetch_arrow_table", "arrow"):
        fn = getattr(result, attr, None)
        if fn is not None:
            out = fn()
            return out.read_all() if isinstance(out, pa.RecordBatchReader) else out
    raise RuntimeError("DuckDB liefert keine Arrow-Tabelle")


def dedup_sort(table: pa.Table, keys: str, order: str, schema: pa.Schema) -> pa.Table:
    """Keep one row per key (lowest prio wins) and sort; result cast to `schema`."""
    con = duck()
    con.register("t", table)
    cols = ", ".join(f'"{c}"' for c in schema.names)
    try:
        result = con.execute(f"SELECT {cols} FROM t QUALIFY row_number() OVER "
                             f"(PARTITION BY {keys} ORDER BY prio) = 1 ORDER BY {order}")
        out = to_arrow(result)
    finally:
        con.unregister("t")
    return out.cast(schema)


def read_csv(e: Entry, types: dict) -> pa.Table | None:
    raw = gzip.decompress(read_entry(e))
    if not raw.strip():
        return None
    return pacsv.read_csv(pa.BufferReader(raw),
                          read_options=pacsv.ReadOptions(use_threads=False, block_size=1 << 24),
                          convert_options=pacsv.ConvertOptions(column_types=types, include_columns=list(types)))


def const(value, typ: pa.DataType, n: int) -> pa.Array:
    return pa.repeat(pa.scalar(value, typ), n)


def bar_table(t: pa.Table, source: str, prio: int) -> pa.Table:
    n = t.num_rows
    return pa.table({"ts": pc.cast(t["timestamp"], UTC_MS), "open": t["open"], "high": t["high"],
                     "low": t["low"], "close": t["close"], "volume": t["volume"],
                     "source": const(source, pa.string(), n), "prio": const(prio, pa.int8(), n)})


def option_table(t: pa.Table, expiry: dt.date, source: str, prio: int) -> pa.Table:
    n = t.num_rows
    return pa.table({"ts": pc.cast(t["timestamp"], UTC_MS), "expiry": const(expiry, pa.date32(), n),
                     "right": t["right"], "strike": t["strike"], "open": t["open"], "high": t["high"],
                     "low": t["low"], "close": t["close"], "volume": t["volume"],
                     "source": const(source, pa.string(), n), "prio": const(prio, pa.int8(), n)})


def write_parquet(table: pa.Table, path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd", compression_level=ZSTD_LEVEL, row_group_size=ROW_GROUP)
    os.replace(tmp, path)
    return path.stat().st_size


class RollingWriter:
    """Streams row groups into one Parquet file per key (year / month); keys must arrive in order."""

    def __init__(self, folder: Path, schema: pa.Schema, file_name):
        self.folder, self.schema, self.file_name = folder, schema, file_name
        self.key = self.writer = self.tmp = None
        self.buffer, self.buffered, self.bytes, self.files = [], 0, 0, 0

    def write(self, key: str, table: pa.Table):
        if key != self.key:
            self.close()
            self.folder.joinpath(self.file_name(key)).parent.mkdir(parents=True, exist_ok=True)
            self.key, self.tmp = key, self.folder / (self.file_name(key) + ".tmp")
            self.writer = pq.ParquetWriter(self.tmp, self.schema, compression="zstd",
                                           compression_level=ZSTD_LEVEL)
        self.buffer.append(table)
        self.buffered += table.num_rows
        if self.buffered >= ROW_GROUP:
            self.flush()

    def flush(self):
        if self.buffer:
            self.writer.write_table(pa.concat_tables(self.buffer), row_group_size=ROW_GROUP)
            self.buffer, self.buffered = [], 0

    def close(self):
        if self.writer is None:
            return
        self.flush()
        self.writer.close()
        final = self.folder / self.file_name(self.key)
        os.replace(self.tmp, final)
        self.bytes += final.stat().st_size
        self.files += 1
        self.writer = None


def file_record(dataset: str, symbol: str, it: Item) -> dict:
    return {"dataset": dataset, "symbol": symbol, "zip": os.path.basename(it.entry.zip),
            "entry": it.entry.name, "source": it.source, "rows": 0, "status": "ok", "reason": ""}


def summarize(dataset, symbol, rows_in, out: pa.Table | None, files, n_bytes, ts_col="ts", **extra) -> dict:
    stats = {"dataset": dataset, "symbol": symbol, "rows_in": rows_in, "rows": 0, "duplicates_dropped": 0,
             "first_ts": None, "last_ts": None, "rows_by_source": {}, "files_used": 0, "files_failed": 0,
             "bytes": n_bytes}
    stats["files_used"] = sum(1 for f in files if f["status"] == "ok")
    stats["files_failed"] = sum(1 for f in files if f["status"] == "error")
    if out is not None and out.num_rows:
        lo, hi = pc.min_max(out[ts_col]).values()
        stats.update(rows=out.num_rows, duplicates_dropped=rows_in - out.num_rows,
                     first_ts=str(lo.as_py()), last_ts=str(hi.as_py()))
        if "source" in out.column_names:
            vc = pc.value_counts(out["source"])
            stats["rows_by_source"] = {v["values"].as_py(): v["counts"].as_py() for v in vc}
    stats.update(extra)
    return stats


def task_bars(dataset, symbol, items, db: Path):
    tables, files = [], []
    for it in items:
        rec = file_record(dataset, symbol, it)
        try:
            t = read_csv(it.entry, CSV_BAR_TYPES)
            if t is not None and t.num_rows:
                tables.append(bar_table(t, it.source, it.prio))
                rec["rows"] = t.num_rows
        except Exception as ex:  # one bad file must not stop the ticker
            rec.update(status="error", reason=f"{type(ex).__name__}: {ex}")
        files.append(rec)
    rows_in = sum(t.num_rows for t in tables)
    out, n_bytes = None, 0
    if rows_in:
        out = dedup_sort(pa.concat_tables(tables).filter(pc.is_valid(pc.field("ts"))), "ts", "ts", BAR_SCHEMA)
        n_bytes = write_parquet(out, output_path(db, dataset, symbol))
    return summarize(dataset, symbol, rows_in, out, files, n_bytes), files


def task_options(dataset, symbol, items, db: Path):
    by_expiry = collections.defaultdict(list)
    for it in items:
        by_expiry[it.extra].append(it)
    files, rows_in, rows_out, by_source = [], 0, 0, collections.Counter()
    first = last = None
    writer = RollingWriter(output_path(db, dataset, symbol), OPTION_SCHEMA,
                           lambda year: f"expiry_year={year}/data.parquet")
    expiries = []
    for expiry in sorted(by_expiry):
        tables = []
        try:
            exp_date = dt.date.fromisoformat(expiry)
        except ValueError:
            exp_date = None
        for it in by_expiry[expiry]:
            rec = file_record(dataset, symbol, it)
            try:
                if exp_date is None:
                    raise ValueError(f"Verfallsordner '{expiry}' ist kein Datum")
                t = read_csv(it.entry, CSV_OPTION_TYPES)
                if t is not None and t.num_rows:
                    tables.append(option_table(t, exp_date, it.source, it.prio))
                    rec["rows"] = t.num_rows
            except Exception as ex:
                rec.update(status="error", reason=f"{type(ex).__name__}: {ex}")
            files.append(rec)
        n_in = sum(t.num_rows for t in tables)
        if not n_in:
            continue
        rows_in += n_in
        out = dedup_sort(pa.concat_tables(tables).filter(pc.is_valid(pc.field("ts"))),
                         'ts, "right", strike', 'ts, "right", strike', OPTION_SCHEMA)
        rows_out += out.num_rows
        lo, hi = pc.min_max(out["ts"]).values()
        first = lo.as_py() if first is None else min(first, lo.as_py())
        last = hi.as_py() if last is None else max(last, hi.as_py())
        for v in pc.value_counts(out["source"]):
            by_source[v["values"].as_py()] += v["counts"].as_py()
        expiries.append(expiry)
        writer.write(expiry[:4], out)
    writer.close()
    stats = summarize(dataset, symbol, rows_in, None, files, writer.bytes, expiries=len(expiries),
                      first_expiry=expiries[0] if expiries else None,
                      last_expiry=expiries[-1] if expiries else None, files_written=writer.files)
    stats.update(rows=rows_out, duplicates_dropped=rows_in - rows_out, rows_by_source=dict(by_source),
                 first_ts=str(first) if first else None, last_ts=str(last) if last else None)
    return stats, files


def task_macro(dataset, symbol, items, db: Path):
    tables, files = [], []
    for it in items:
        rec = file_record(dataset, it.extra, it)
        try:
            t = read_csv(it.entry, CSV_BAR_TYPES)
            if t is not None and t.num_rows:
                n = t.num_rows
                tables.append(pa.table({
                    "date": pc.cast(pc.cast(t["timestamp"], UTC_MS), pa.date32()),
                    "series": const(it.extra, pa.string(), n), "open": t["open"], "high": t["high"],
                    "low": t["low"], "close": t["close"], "prio": const(it.prio, pa.int8(), n)}))
                rec["rows"] = n
        except Exception as ex:
            rec.update(status="error", reason=f"{type(ex).__name__}: {ex}")
        files.append(rec)
    rows_in = sum(t.num_rows for t in tables)
    out = dedup_sort(pa.concat_tables(tables), "series, date", "series, date", MACRO_SCHEMA)
    n_bytes = write_parquet(out, output_path(db, dataset, symbol))
    return summarize(dataset, symbol, rows_in, out, files, n_bytes, ts_col="date",
                     series=sorted(set(out["series"].to_pylist()))), files


def task_ticks(dataset, symbol, items, db: Path):
    """Raw tick parquet files -> one file per month; overlapping files are cut at the last written ts."""
    files, rows_in, rows_out, overlap = [], 0, 0, 0
    first = last = None
    writer = RollingWriter(output_path(db, dataset, symbol), TICK_SCHEMA, lambda month: f"{month}.parquet")
    for it in sorted(items, key=lambda i: i.entry.name):
        rec = file_record(dataset, symbol, it)
        try:
            t = pq.read_table(pa.BufferReader(read_entry(it.entry)), columns=["ts", "price", "volume", "ask"])
            t = t.cast(TICK_SCHEMA)
            t = t.take(pc.sort_indices(t, sort_keys=[("ts", "ascending")]))
            rec["rows"] = t.num_rows
            rows_in += t.num_rows
            if last is not None:
                keep = t.filter(pc.greater(t["ts"], pa.scalar(last, UTC_US)))
                overlap += t.num_rows - keep.num_rows
                t = keep
            if t.num_rows:
                months = t["ts"].to_numpy().astype("datetime64[M]")
                cuts = np.flatnonzero(months[1:] != months[:-1]) + 1
                for lo, hi in zip(np.r_[0, cuts], np.r_[cuts, len(months)]):
                    writer.write(str(months[lo]), t.slice(lo, hi - lo))
                first = first or t["ts"][0].as_py()
                last = t["ts"][-1].as_py()
                rows_out += t.num_rows
        except Exception as ex:
            rec.update(status="error", reason=f"{type(ex).__name__}: {ex}")
        files.append(rec)
    writer.close()
    stats = summarize(dataset, symbol, rows_in, None, files, writer.bytes, files_written=writer.files)
    stats.update(rows=rows_out, duplicates_dropped=overlap, first_ts=str(first) if first else None,
                 last_ts=str(last) if last else None)
    return stats, files


def task_parquet_bars(dataset, symbol, items, db: Path):
    tables, files = [], []
    for it in items:
        rec = file_record(dataset, symbol, it)
        try:
            t = pq.read_table(pa.BufferReader(read_entry(it.entry)),
                              columns=["ts", "open", "high", "low", "close", "volume"])
            n = t.num_rows
            tables.append(pa.table({"ts": pc.cast(t["ts"], UTC_MS), "open": t["open"], "high": t["high"],
                                    "low": t["low"], "close": t["close"], "volume": pc.cast(t["volume"], F64),
                                    "source": const("raw", pa.string(), n), "prio": const(1, pa.int8(), n)}))
            rec["rows"] = n
        except Exception as ex:
            rec.update(status="error", reason=f"{type(ex).__name__}: {ex}")
        files.append(rec)
    rows_in = sum(t.num_rows for t in tables)
    out, n_bytes = None, 0
    if rows_in:
        out = dedup_sort(pa.concat_tables(tables), "ts", "ts", BAR_SCHEMA)
        n_bytes = write_parquet(out, output_path(db, dataset, symbol))
    return summarize(dataset, symbol, rows_in, out, files, n_bytes), files


def run_task(task):
    dataset, symbol, items, db = task
    t0 = time.perf_counter()
    if dataset in BAR_DATASETS:
        stats, files = task_bars(dataset, symbol, items, db)
    elif dataset == "options_1m":
        stats, files = task_options(dataset, symbol, items, db)
    elif dataset == "macro_1d":
        stats, files = task_macro(dataset, symbol, items, db)
    elif dataset in TICK_DATASETS:
        stats, files = task_ticks(dataset, symbol, items, db)
    else:
        stats, files = task_parquet_bars(dataset, symbol, items, db)
    stats["seconds"] = round(time.perf_counter() - t0, 2)
    out = task_json(db, dataset, symbol)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(json.dumps({"stats": stats, "files": files}, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, out)
    return stats


# --------------------------------------------------------------------------- main side

def build_plan(zip_dir: Path):
    tasks = collections.defaultdict(list)
    skipped = []
    zips = sorted(zip_dir.glob("syncster_market_data_part*.zip"))
    if not zips:
        sys.exit(f"Keine syncster_market_data_part*.zip in {zip_dir}")
    for zp in zips:
        with zipfile.ZipFile(zp) as zf:
            for i in zf.infolist():
                if i.is_dir():
                    continue
                if i.compress_type != zipfile.ZIP_STORED:
                    sys.exit(f"{zp.name}: {i.filename} ist komprimiert - erwartet waren gespeicherte Einträge")
                e = Entry(str(zp), i.filename, i.header_offset, i.compress_size, i.CRC)
                c = classify(i.filename)
                if c[0] == "skip":
                    skipped.append({"dataset": "", "symbol": "", "zip": zp.name, "entry": i.filename,
                                    "source": "", "rows": 0, "status": "skipped", "reason": c[1]})
                else:
                    _, dataset, symbol, source, prio, extra = c
                    tasks[(dataset, symbol)].append(Item(e, source, prio, extra))
    return tasks, skipped


def write_catalog(db: Path, skipped: list[dict]):
    stats, files = [], list(skipped)
    for jf in sorted((db / "catalog" / "_tasks").rglob("*.json")):
        d = json.loads(jf.read_text(encoding="utf-8"))
        s = dict(d["stats"])
        s["rows_by_source"] = json.dumps(s.get("rows_by_source", {}), ensure_ascii=False)
        for key in ("series",):
            if key in s:
                s[key] = ",".join(s[key])
        stats.append(s)
        files.extend(d["files"])
    if stats:
        keys = list(dict.fromkeys(k for s in stats for k in s))
        table = pa.table({k: [s.get(k) for s in stats] for k in keys})
        write_parquet(table, db / "catalog" / "instruments.parquet")
    file_table = pa.Table.from_pylist(files, schema=pa.schema(
        [("dataset", pa.string()), ("symbol", pa.string()), ("zip", pa.string()), ("entry", pa.string()),
         ("source", pa.string()), ("rows", pa.int64()), ("status", pa.string()), ("reason", pa.string())]))
    write_parquet(file_table, db / "catalog" / "source_files.parquet")
    return len(stats), len(files)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--zips", required=True, type=Path)
    ap.add_argument("--db", required=True, type=Path)
    ap.add_argument("--datasets", default="")
    ap.add_argument("--symbols", default="")
    ap.add_argument("--workers", type=int, default=5)
    ap.add_argument("--force", action="store_true", help="bereits gebaute Tasks neu bauen")
    ap.add_argument("--plan", action="store_true", help="nur Plan anzeigen, nichts schreiben")
    args = ap.parse_args()

    t0 = time.perf_counter()
    tasks, skipped = build_plan(args.zips)
    want_ds = {d for d in args.datasets.split(",") if d}
    want_sym = {s for s in args.symbols.split(",") if s}
    selected = {k: v for k, v in tasks.items()
                if (not want_ds or k[0] in want_ds) and (not want_sym or k[1] in want_sym or k[1] == "ALL")}
    reasons = collections.Counter(s["reason"] for s in skipped)
    per_ds = collections.Counter(k[0] for k in selected)
    print(f"Plan: {len(selected):,} Tasks aus {sum(len(v) for v in selected.values()):,} Dateien "
          f"({time.perf_counter() - t0:.0f}s); übersprungen: {dict(reasons)}", flush=True)
    print("Tasks je Datensatz:", dict(per_ds), flush=True)
    if args.plan:
        return

    todo = [(ds, sym, items) for (ds, sym), items in selected.items()
            if args.force or not task_json(args.db, ds, sym).exists()]
    todo.sort(key=lambda t: -sum(i.entry.size for i in t[2]))  # big tasks first
    print(f"Zu bauen: {len(todo):,} (bereits fertig: {len(selected) - len(todo):,}) mit {args.workers} Prozessen",
          flush=True)
    done = rows = failed = 0
    last_print = time.perf_counter()
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(run_task, (ds, sym, items, args.db)): (ds, sym) for ds, sym, items in todo}
        for fut in as_completed(futures):
            ds, sym = futures[fut]
            done += 1
            try:
                s = fut.result()
                rows += s["rows"]
                failed += s["files_failed"]
                if s["files_failed"] or s["seconds"] > 60:
                    print(f"  {ds}/{sym}: {s['rows']:,} Zeilen, {s['files_failed']} Dateifehler, "
                          f"{s['seconds']}s", flush=True)
            except Exception as ex:
                failed += 1
                print(f"  FEHLER {ds}/{sym}: {type(ex).__name__}: {ex}", flush=True)
            if time.perf_counter() - last_print > 30 or done == len(todo):
                el = time.perf_counter() - t0
                print(f"[{done:,}/{len(todo):,}] {rows:,} Zeilen geschrieben, {failed} Fehler, "
                      f"{el / 60:.1f} min", flush=True)
                last_print = time.perf_counter()

    n_inst, n_files = write_catalog(args.db, skipped)
    import marketdb
    marketdb.write_duckdb_file(args.db)
    print(f"Katalog: {n_inst:,} Instrumente, {n_files:,} Quelldateien; market.duckdb aktualisiert; "
          f"Gesamtzeit {(time.perf_counter() - t0) / 60:.1f} min", flush=True)


if __name__ == "__main__":
    main()
