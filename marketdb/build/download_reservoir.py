"""Download missing Hydromancer Reservoir files into the fetcher's raw cache (requester pays),
with a hard monthly cap so the AWS free egress allowance (100 GB/month) is never exceeded.

For every dex already in the cache it fetches the daily fills (all coins) and the 1-minute L2
order books of the coins already selected there, for each date in [--start, --end] that exists
in the bucket but not locally. A dex named in --dexes that is not in the cache yet is fetched
completely (fills and the order books of all its coins). Files are written under <raw>/<S3 key>,
the layout the fetcher uses, via a .tmp file and checked (size, Parquet magic) before the rename.
Only one run at a time: an OS lock on <raw>/../aws_egress_ledger.lock refuses a second one.

Safety: every byte received from AWS (downloads including failed attempts, bucket listings) is
counted in <raw>/../aws_egress_ledger.json per calendar month (UTC), times --overhead for protocol
overhead. A file is only started if the month's total stays within --monthly-cap-gb afterwards, and
a transfer is aborted the moment the total would pass it. If the AWS Free Tier API is readable with
the configured credentials, its month-to-date data-transfer usage is added on top (conservatively,
even if it already contains bytes counted here). Local files whose size differs from the bucket are
only reported, not replaced, unless --refresh-changed / --refresh-kinds is given.

Usage (a Python with boto3, e.g. the fetcher venv):
  python -I download_reservoir.py --raw <fetcher/data/raw> [--start 2025-12-14] [--end YYYY-MM-DD]
         [--dexes a,b] [--exclude dex/kind] [--budget-gb N] [--monthly-cap-gb 95] [--workers 8] [--plan]
  python -I download_reservoir.py --raw <...> --record-gb 66.8 --note "..."   # count bytes of another tool
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
from botocore.config import Config

BUCKET = "hydromancer-reservoir"
REGION = "ap-northeast-1"
DATE_RE = re.compile(r"/date=(\d{4}-\d{2}-\d{2})/")
LIST_BYTES_PER_KEY = 350  # fallback estimate when a listing response carries no Content-Length


class CapReached(Exception):
    pass


def hold_lock(path: Path):
    """Keep an OS file lock for the life of the process, so two runs cannot both book the same
    monthly allowance. The OS drops the lock when the process ends, even after a crash."""
    f = open(path, "a+b")
    f.seek(0)
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        sys.exit(f"Abbruch: ein anderer Lauf hält {path} - es darf nur einer gleichzeitig laufen.")
    return f


class Ledger:
    """Bytes received from AWS this calendar month (UTC), persisted as JSON, with a hard cap."""

    def __init__(self, path: Path, cap_gb: float, overhead: float):
        self.path, self.cap, self.overhead = path, cap_gb * 1e9, overhead
        self.month = datetime.now(timezone.utc).strftime("%Y-%m")
        self.lock = threading.Lock()
        self.data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        self.m = self.data.setdefault(self.month, {"bytes": 0, "aws_reported_bytes": 0, "notes": []})
        self.reserved = 0
        self.unsaved = 0

    def counted(self) -> float:
        return self.m["bytes"] * self.overhead + self.m["aws_reported_bytes"]

    def remaining(self) -> float:
        with self.lock:
            return self.cap - self.counted() - self.reserved * self.overhead

    def note(self, text: str):
        self.m["notes"].append(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M}Z {text}")

    def try_reserve(self, n: int) -> bool:
        with self.lock:
            if self.counted() + (self.reserved + n) * self.overhead > self.cap:
                return False
            self.reserved += n
            return True

    def release(self, n: int):
        with self.lock:
            self.reserved -= n

    def add(self, n: int):
        with self.lock:
            self.m["bytes"] += n
            self.unsaved += n
            over = self.counted() > self.cap
            if self.unsaved >= 50_000_000 or over:
                self._save()
        if over:
            raise CapReached(f"Monatslimit {self.cap / 1e9:.0f} GB erreicht")

    def _save(self):
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(self.data, indent=1), encoding="utf-8")
        os.replace(tmp, self.path)
        self.unsaved = 0

    def save(self):
        with self.lock:
            self._save()

    def status(self) -> str:
        return (f"Monat {self.month}: {self.m['bytes'] / 1e9:.2f} GB von diesem Werkzeug empfangen"
                f" (x{self.overhead:g} = {self.m['bytes'] * self.overhead / 1e9:.2f} GB), AWS-Meldung "
                f"{self.m['aws_reported_bytes'] / 1e9:.2f} GB -> angerechnet {self.counted() / 1e9:.2f} GB "
                f"von {self.cap / 1e9:.0f} GB, frei {max(0.0, self.remaining()) / 1e9:.2f} GB")


def aws_reported_transfer_gb() -> float | None:
    """Month-to-date 'data transfer out' usage from the AWS Free Tier API, or None if unreadable."""
    try:
        ft = boto3.client("freetier", region_name="us-east-1")
        usages, token = [], None
        while True:
            resp = ft.get_free_tier_usage(**({"nextToken": token} if token else {}))
            usages += resp.get("freeTierUsages", [])
            token = resp.get("nextToken")
            if not token:
                break
    except Exception as ex:  # no permission, API unavailable: fall back to the local ledger only
        print(f"AWS-Free-Tier-Abfrage nicht möglich ({type(ex).__name__}); es zählt nur das lokale Monatsbuch.")
        return None
    total, found = 0.0, False
    for u in usages:
        text = " ".join(str(u.get(k, "")) for k in ("usageType", "description", "service", "operation")).lower()
        if "transfer" in text and "out" in text:
            amount = float(u.get("actualUsageAmount") or 0)
            total += amount * (1 / 1024 if str(u.get("unit", "")).upper() == "MB" else 1)
            found = True
            print(f"  AWS Free Tier: {u.get('description') or u.get('usageType')}: "
                  f"{u.get('actualUsageAmount')} von {u.get('limit')} {u.get('unit')}")
    if not found:
        print("AWS Free Tier: kein Eintrag für Datenübertragung gefunden (noch kein Verbrauch gemeldet).")
    return total


def client(workers: int):
    return boto3.client("s3", region_name=REGION, config=Config(
        max_pool_connections=workers * 4, retries={"max_attempts": 8, "mode": "adaptive"},
        connect_timeout=20, read_timeout=300))


def list_keys(s3, prefix: str, ledger: Ledger | None = None) -> list[tuple[str, int]]:
    out = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, RequestPayer="requester"):
        contents = page.get("Contents", [])
        out.extend((o["Key"], o["Size"]) for o in contents)
        if ledger is not None:
            length = page.get("ResponseMetadata", {}).get("HTTPHeaders", {}).get("content-length")
            ledger.add(int(length) if length else LIST_BYTES_PER_KEY * max(len(contents), 1))
    return out


def local_selection(raw: Path) -> tuple[set[str], dict[str, set[str]]]:
    """Dexes in the cache and, per dex, the coins whose order books were fetched before."""
    dexes = {p.name for p in (raw / "by_dex").iterdir() if p.is_dir()}
    coins: dict[str, set[str]] = {}
    for p in raw.glob("by_dex/*/orderbook/1m/perps/date=*/*.parquet"):
        coins.setdefault(p.parts[-6], set()).add(p.stem)
    return dexes, coins


def make_plan(s3, raw: Path, dexes, l2_coins, start: date, end: date, ledger: Ledger):
    """l2_coins: per dex the coins whose order books to fetch, or None for all coins."""
    todo, changed, latest = [], [], {}
    for dex in sorted(dexes):
        wanted = [(f"by_dex/{dex}/fills/perp/all/", None), (f"by_dex/{dex}/orderbook/1m/perps/", l2_coins[dex])]
        for prefix, coin_filter in wanted:
            kind = "fills" if "/fills/" in prefix else "l2"
            for key, size in list_keys(s3, prefix, ledger):
                m = DATE_RE.search(key)
                if not m or not key.endswith(".parquet"):
                    continue
                day = date.fromisoformat(m.group(1))
                latest[(dex, kind)] = max(latest.get((dex, kind), day), day)
                if not (start <= day <= end):
                    continue
                if kind == "fills" and not key.endswith("/fills.parquet"):
                    continue
                if coin_filter is not None and Path(key).stem not in coin_filter:
                    continue
                local = raw / key
                if not local.exists():
                    todo.append((key, size, dex, kind, day))
                elif local.stat().st_size != size:
                    changed.append((key, size, dex, kind, day))
    return todo, changed, latest


def download(s3, raw: Path, key: str, size: int, ledger: Ledger, stop: threading.Event) -> int:
    """Stream one object to disk; every received byte is counted before it is written."""
    if stop.is_set() or not ledger.try_reserve(size):
        stop.set()
        raise CapReached("Monatslimit: Datei nicht mehr gestartet")
    target = raw / key
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    try:
        for attempt in range(5):
            try:
                body = s3.get_object(Bucket=BUCKET, Key=key, RequestPayer="requester")["Body"]
                with open(tmp, "wb") as f:
                    for chunk in body.iter_chunks(1 << 20):
                        ledger.add(len(chunk))
                        f.write(chunk)
                break
            except CapReached:
                stop.set()
                raise
            except Exception:
                if attempt == 4 or stop.is_set():
                    raise
                time.sleep(2 ** attempt)
        if tmp.stat().st_size != size:
            raise ValueError(f"Größe {tmp.stat().st_size} statt {size}")
        with open(tmp, "rb") as f:
            head = f.read(4)
            f.seek(-4, os.SEEK_END)
            tail = f.read(4)
        if head != b"PAR1" or tail != b"PAR1":
            raise ValueError("keine gültige Parquet-Datei")
        os.replace(tmp, target)
        return size
    finally:
        ledger.release(size)
        tmp.unlink(missing_ok=True)


def summarize(rows, label):
    by = {}
    for _, size, dex, kind, day in rows:
        g = by.setdefault((dex, kind), [0, 0, day, day])
        g[0] += 1
        g[1] += size
        g[2], g[3] = min(g[2], day), max(g[3], day)
    print(f"{label}:")
    for (dex, kind), (n, b, lo, hi) in sorted(by.items()):
        print(f"  {dex:12s} {kind:5s} {n:6d} Dateien {b / 1e9:7.2f} GB  {lo} .. {hi}")
    print(f"  Summe: {len(rows)} Dateien, {sum(r[1] for r in rows) / 1e9:.2f} GB", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", required=True, type=Path)
    ap.add_argument("--start", default="2025-12-14")
    ap.add_argument("--end", default=None, help="Standard: gestern (UTC)")
    ap.add_argument("--dexes", default="")
    ap.add_argument("--exclude", default="", help="auslassen, z. B. xyz/fills,hyperliquid/l2")
    ap.add_argument("--budget-gb", type=float, default=None,
                    help="höchstens so viele GB laden, älteste Tage zuerst; der Rest bleibt für später")
    ap.add_argument("--monthly-cap-gb", type=float, default=95.0,
                    help="harte Monatsgrenze inkl. Aufschlag (AWS-Freimenge 100 GB/Monat)")
    ap.add_argument("--overhead", type=float, default=1.05, help="Aufschlag für Protokoll-Overhead")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--plan", action="store_true")
    ap.add_argument("--refresh-changed", action="store_true", help="geänderte Dateien aller Arten neu laden")
    ap.add_argument("--refresh-kinds", default="", help="geänderte Dateien nur dieser Arten neu laden, z. B. l2")
    ap.add_argument("--record-gb", type=float, default=None, help="Verbrauch eines anderen Werkzeugs eintragen")
    ap.add_argument("--note", default="")
    args = ap.parse_args()

    lock = hold_lock(args.raw.parent / "aws_egress_ledger.lock")  # noqa: F841  held until the process ends
    ledger = Ledger(args.raw.parent / "aws_egress_ledger.json", args.monthly_cap_gb, args.overhead)
    if args.record_gb is not None:
        ledger.m["bytes"] += int(args.record_gb * 1e9)
        ledger.note(f"nachgetragen {args.record_gb:g} GB: {args.note}")
        ledger.save()
        print(ledger.status())
        return
    reported = aws_reported_transfer_gb()
    if reported is not None and reported * 1e9 > ledger.m["aws_reported_bytes"]:
        ledger.m["aws_reported_bytes"] = int(reported * 1e9)
        ledger.note(f"AWS Free Tier meldet {reported:.2f} GB Datenübertragung (wird zusätzlich angerechnet)")
    ledger.save()
    print(ledger.status(), flush=True)

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end) if args.end else datetime.now(timezone.utc).date() - timedelta(days=1)
    dexes, coins = local_selection(args.raw)
    named = {d for d in args.dexes.split(",") if d}
    s3 = client(args.workers)

    try:
        top = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="by_dex/", Delimiter="/",
                                                                 RequestPayer="requester"):
            top += [p["Prefix"].split("/")[1] for p in page.get("CommonPrefixes", [])]
            ledger.add(LIST_BYTES_PER_KEY * max(len(page.get("CommonPrefixes", [])), 1))
        print(f"Börsen im Bucket: {', '.join(top)}")
        if named - dexes - set(top):
            ledger.save()
            sys.exit(f"Nicht im Bucket: {', '.join(sorted(named - dexes - set(top)))}")
        new = named - dexes
        dexes = (dexes & named) | new if named else dexes
        l2_coins = {d: None if d in new else coins.get(d, set()) for d in dexes}
        print(f"Lokal vorhanden: {', '.join(sorted(dexes - new))}; Orderbuch-Märkte: "
              + ", ".join(f"{d}={len(c)}" for d, c in sorted(coins.items()) if d in dexes)
              + (f"; neu (komplett): {', '.join(sorted(new))}" if new else ""))
        print(f"Zeitraum: {start} .. {end}", flush=True)
        todo, changed, latest = make_plan(s3, args.raw, dexes, l2_coins, start, end, ledger)
    except CapReached as ex:
        ledger.save()
        sys.exit(f"Abbruch beim Auflisten: {ex}")
    ledger.save()
    print("Neuester Tag im Bucket: " + ", ".join(f"{d}/{k}={v}" for (d, k), v in sorted(latest.items())))
    excluded = {e for e in args.exclude.split(",") if e}
    todo = [r for r in todo if f"{r[2]}/{r[3]}" not in excluded]
    changed = [r for r in changed if f"{r[2]}/{r[3]}" not in excluded]
    summarize(todo, "Fehlt lokal" + (f" (ohne {', '.join(sorted(excluded))})" if excluded else ""))
    if changed:
        summarize(changed, "Lokal vorhanden, aber andere Größe als im Bucket")
    refresh_kinds = {"fills", "l2"} if args.refresh_changed else {k for k in args.refresh_kinds.split(",") if k}
    refresh = [r for r in changed if r[3] in refresh_kinds]
    if refresh:
        summarize(refresh, "Davon neu zu laden")
    todo += refresh

    allowed = max(0.0, ledger.remaining()) / args.overhead
    budget = min(args.budget_gb * 1e9, allowed) if args.budget_gb is not None else allowed
    todo.sort(key=lambda r: (r[4], r[2], r[3]))
    picked, used = [], 0
    for r in todo:
        if used + r[1] > budget:
            break  # strict date order: never skip ahead to a smaller later file
        picked.append(r)
        used += r[1]
    print(f"Erlaubt in diesem Lauf: {budget / 1e9:.2f} GB "
          f"(Monatsrest {allowed / 1e9:.2f} GB, Budget {args.budget_gb if args.budget_gb is not None else '-'} GB)")
    if len(picked) < len(todo):
        rest = todo[len(picked):]
        summarize(picked, "Wird geladen (älteste Tage zuerst)")
        print(f"  Bleibt für später: {len(rest)} Dateien, {sum(r[1] for r in rest) / 1e9:.2f} GB "
              f"({rest[0][4]} .. {max(r[4] for r in rest)})", flush=True)
    todo = picked
    total_gb = sum(r[1] for r in todo) / 1e9
    if args.plan or not todo:
        return

    stop = threading.Event()
    t0, done_bytes, done, errors, capped = time.perf_counter(), 0, 0, [], 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futs = {pool.submit(download, s3, args.raw, key, size, ledger, stop): key for key, size, *_ in todo}
        for fut in as_completed(futs):
            try:
                done_bytes += fut.result()
                done += 1
            except CapReached:
                capped += 1
            except Exception as ex:  # keep going; failed files are listed at the end and retried on re-run
                errors.append((futs[fut], f"{type(ex).__name__}: {ex}"))
            n = done + len(errors) + capped
            if n % 50 == 0 or n == len(todo):
                el = time.perf_counter() - t0
                rate = done_bytes / max(el, 1e-9) / 1e6
                eta = (total_gb * 1e3 - done_bytes / 1e6) / max(rate, 1e-9) / 60
                print(f"[{n}/{len(todo)}] {done_bytes / 1e9:.1f}/{total_gb:.1f} GB  {rate:.1f} MB/s  "
                      f"noch ~{eta:.0f} min  Fehler: {len(errors)}  angerechnet diesen Monat: "
                      f"{ledger.counted() / 1e9:.1f} GB", flush=True)
    ledger.note(f"Lauf: {done} Dateien, {done_bytes / 1e9:.2f} GB, {len(errors)} Fehler, {capped} wegen Limit nicht geladen")
    ledger.save()
    for key, err in errors:
        print(f"  FEHLER {key}: {err}")
    print(f"Fertig: {done} Dateien, {done_bytes / 1e9:.2f} GB in {(time.perf_counter() - t0) / 60:.1f} min, "
          f"{len(errors)} Fehler, {capped} wegen Monatslimit nicht geladen", flush=True)
    print(ledger.status(), flush=True)
    sys.exit(3 if capped else (1 if errors else 0))


if __name__ == "__main__":
    main()
