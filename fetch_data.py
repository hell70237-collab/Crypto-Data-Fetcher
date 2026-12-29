#!/usr/bin/env python3
"""Downloads free public crypto data into data/*.csv.gz (standard library only, incremental: reruns only fetch what is new).

Datasets (choose with --datasets, default all):
  spot     Binance SPOT 15-minute candles WITH taker-buy volume (order-flow proxy), data.binance.vision, back to 2017
  futures  Binance USD-M PERPETUAL 15-minute candles with taker-buy volume (2019/2020 on)
  metrics  Binance USD-M daily 'metrics' files: open interest, long/short ratios, taker buy/sell volume ratio (5-minute rows)
  dvol     Deribit DVOL implied-volatility index (BTC, ETH), hourly candles
Usage: python3 fetch_data.py --symbols BTC,ETH,SOL --start 2017-08-01 --datasets all
"""
import argparse, csv, gzip, io, json, sys, time, urllib.error, urllib.request, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

BASE = "https://data.binance.vision/data"
DATA = Path("data")
UA = {"User-Agent": "crypto-data-fetch/1.0"}
KLINE_COLS = ["time", "open", "high", "low", "close", "volume", "quote_volume", "trades", "taker_buy_volume", "taker_buy_quote_volume"]


def http_get(url, tries=4, timeout=60):
    """bytes, or None if the file does not exist (404). Other errors are retried, then raised."""
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                return None
            err = e
        except Exception as e:
            err = e
        time.sleep(2 * (k + 1))
    raise RuntimeError(f"{url}: {err}")


def to_time(ms):
    ms = int(float(ms))
    if ms > 10 ** 14:                  # Binance spot files switched to microseconds in 2025
        ms //= 1000
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_klines(raw):
    out = []
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        for name in z.namelist():
            for row in csv.reader(io.TextIOWrapper(z.open(name))):
                if not row or not row[0].strip().lstrip("-").isdigit():
                    continue                      # header row
                out.append([to_time(row[0]), row[1], row[2], row[3], row[4], row[5], row[7], row[8], row[9], row[10]])
    return out


def parse_metrics(raw):
    out, header = [], None
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        for name in z.namelist():
            for row in csv.reader(io.TextIOWrapper(z.open(name))):
                if not row:
                    continue
                if not row[0][:1].isdigit():
                    header = row
                    continue
                out.append(row)
    return header, out


def load_existing(path):
    if not path.exists():
        return None, {}
    with gzip.open(path, "rt", newline="") as f:
        rd = csv.reader(f)
        header = next(rd)
        return header, {r[0]: r for r in rd if r}


def save(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        for k in sorted(rows):
            w.writerow(rows[k])


def month_starts(a, b):
    d = date(a.year, a.month, 1)
    while d <= b:
        yield d
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)


def kline_jobs(market, sym, interval, start, end):
    """monthly files for finished months, daily files for the current month; (url_monthly, [daily urls]) per month"""
    jobs = []
    for m in month_starts(start, end):
        nxt = date(m.year + (m.month == 12), m.month % 12 + 1, 1)
        days = [m + timedelta(days=i) for i in range((nxt - m).days) if start <= m + timedelta(days=i) <= end]
        monthly = f"{BASE}/{market}/monthly/klines/{sym}/{interval}/{sym}-{interval}-{m:%Y-%m}.zip" if nxt <= end + timedelta(days=1) else None
        daily = [f"{BASE}/{market}/daily/klines/{sym}/{interval}/{sym}-{interval}-{d:%Y-%m-%d}.zip" for d in days]
        jobs.append((monthly, daily))
    return jobs


def fetch_month(job):
    monthly, daily = job
    if monthly:
        raw = http_get(monthly)
        if raw:
            return parse_klines(raw)
    rows = []
    for u in daily:
        raw = http_get(u)
        if raw:
            rows += parse_klines(raw)
    return rows


def do_klines(kind, sym, start, end, threads):
    market = "spot" if kind == "spot" else "futures/um"
    pair = sym + "USDT"
    path = DATA / f"{kind}_15m_{pair}.csv.gz"
    header, rows = load_existing(path)
    if rows:                                      # incremental: restart a few days before the newest row
        last = datetime.strptime(max(rows), "%Y-%m-%d %H:%M:%S").date()
        start = max(start, last - timedelta(days=3))
    jobs = kline_jobs(market, pair, "15m", start, end)
    new = 0
    with ThreadPoolExecutor(threads) as ex:
        for res in ex.map(fetch_month, jobs):
            for r in res:
                if r[0] not in rows:
                    new += 1
                rows[r[0]] = r
    if rows:
        save(path, KLINE_COLS, rows)
    print(f"{kind:8s} {pair}: {len(rows):>8} rows ({new} new)" + (f", {min(rows)} .. {max(rows)}" if rows else ", NO DATA"), flush=True)


def do_metrics(sym, start, end, threads):
    pair = sym + "USDT"
    path = DATA / f"metrics_{pair}.csv.gz"
    header, rows = load_existing(path)
    if rows:
        last = datetime.strptime(max(rows), "%Y-%m-%d %H:%M:%S").date()
        start = max(start, last - timedelta(days=3))
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    urls = [f"{BASE}/futures/um/daily/metrics/{pair}/{pair}-metrics-{d:%Y-%m-%d}.zip" for d in days]

    def one(u):
        raw = http_get(u)
        return parse_metrics(raw) if raw else (None, [])
    new = 0
    with ThreadPoolExecutor(threads) as ex:
        for h, res in ex.map(one, urls):
            if h and not header:
                header = ["time"] + [c for c in h[1:]] if h[0] == "create_time" else h
            for r in res:
                r = list(r)
                if r[0][:4].isdigit() and len(r[0]) >= 10 and not r[0].isdigit():
                    pass
                key = r[0][:19]
                r[0] = key
                if key not in rows:
                    new += 1
                rows[key] = r
    if rows:
        save(path, header or ["time"] + [f"c{i}" for i in range(1, len(next(iter(rows.values()))))], rows)
    print(f"metrics  {pair}: {len(rows):>8} rows ({new} new)" + (f", {min(rows)} .. {max(rows)}" if rows else ", NO DATA (file layout or date range?)"), flush=True)


def dvol_call(cur, a, b, res_key):
    q = f"currency={cur}&start_timestamp={a}&end_timestamp={b}&{res_key}=3600"
    raw = http_get(f"https://www.deribit.com/api/v2/public/get_volatility_index_data?{q}")
    return json.loads(raw) if raw else None


def do_dvol(cur, start, end):
    path = DATA / f"dvol_1h_{cur}.csv.gz"
    header, rows = load_existing(path)
    a = int(datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp() * 1000)
    if rows:
        a = max(a, int(datetime.strptime(max(rows), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000) - 3 * 86400000)
    b = int(datetime.now(timezone.utc).timestamp() * 1000)
    key, new, errors = "resolution", 0, 0
    cursor = b
    while True:
        try:
            j = dvol_call(cur, a, cursor, key)
        except RuntimeError as e:
            if key == "resolution" and "400" in str(e):
                key = "vix_resolution"
                continue
            print(f"dvol {cur}: {e}")
            errors += 1
            break
        if not j or "result" not in j:
            print(f"dvol {cur}: unexpected reply {str(j)[:200]}")
            errors += 1
            break
        res = j["result"]
        for t, o, h, l, c in res.get("data", []):
            k = to_time(t)
            if k not in rows:
                new += 1
            rows[k] = [k, o, h, l, c]
        cont = res.get("continuation")
        if not cont or cont <= a:
            break
        cursor = cont
    if rows:
        save(path, ["time", "open", "high", "low", "close"], rows)
    print(f"dvol     {cur}: {len(rows):>8} rows ({new} new)" + (f", {min(rows)} .. {max(rows)}" if rows else ", NO DATA"), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", default="BTC,ETH,SOL")
    ap.add_argument("--datasets", default="all")
    ap.add_argument("--start", default="2017-08-01")
    ap.add_argument("--threads", type=int, default=12)
    a = ap.parse_args()
    syms = [s.strip().upper() for s in a.symbols.split(",") if s.strip()]
    want = {"spot", "futures", "metrics", "dvol"} if a.datasets == "all" else {d.strip() for d in a.datasets.split(",")}
    start = date.fromisoformat(a.start)
    end = date.today() - timedelta(days=1)
    for s in syms:
        if "spot" in want:
            do_klines("spot", s, start, end, a.threads)
        if "futures" in want:
            do_klines("futures", s, max(start, date(2019, 9, 1)), end, a.threads)
        if "metrics" in want:
            do_metrics(s, max(start, date(2020, 9, 1)), end, a.threads)
    if "dvol" in want:
        for c in [x for x in syms if x in ("BTC", "ETH")]:
            do_dvol(c, max(start, date(2021, 3, 1)), end)


if __name__ == "__main__":
    main()
