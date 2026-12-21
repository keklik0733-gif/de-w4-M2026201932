"""Həftə 4 — Etibarsız API-dən idempotent pipeline.  Tələbə ID: M2026201932 (API üçün 2026201932)

Mərhələlər (hər biri bir gün = `ds` üçün):
  extract   API → bronze/<ds>/page_<n>.json     (timeout, status kodu qərarı, eksponensial backoff + jitter, Retry-After)
  transform bronze → silver/<ds>.parquet (tiplər) → gold (sensor × gün)
  load      gold → DuckDB `gold_daily` cədvəli, (sensor, day) açarı ilə UPSERT (ON CONFLICT DO UPDATE)

CLI:  python src/pipeline.py <extract|transform|load|all> <YYYY-MM-DD>
Mühit dəyişənləri: W4_DATA (data qovluğu), W4_API (default http://localhost:8000/v1/readings)
"""
import json, logging, os, random, shutil, sys, time
from datetime import datetime

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.environ.get("W4_DATA", os.path.expanduser("~/w4data"))
API = os.environ.get("W4_API", "http://localhost:8000/v1/readings")
DB = os.path.join(DATA, "warehouse.duckdb")
PER_PAGE = 20

# Retry siyasəti (DECISIONS.md, qərar 1)
MAX_ATTEMPTS = 6          # 1 cəhd + 5 təkrar
BASE_DELAY = 0.5          # s
MAX_DELAY = 8.0           # s
TIMEOUT = (3.05, 10)      # (qoşulma, oxuma) s
RETRYABLE = {429, 500, 502, 503, 504}

os.makedirs(os.path.join(ROOT, "logs"), exist_ok=True)
log = logging.getLogger("w4")
if not log.handlers:
    log.setLevel(logging.INFO)
    fh = logging.FileHandler(os.path.join(ROOT, "logs", "pipeline.log"), encoding="utf-8")
    fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.addHandler(fh)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    log.addHandler(sh)


class Stats:
    def __init__(self):
        self.requests = self.ok = self.s429 = self.s503 = self.other_err = self.retries = 0
        self.total_wait = self.max_wait = 0.0

    def as_dict(self):
        return {k: (round(v, 3) if isinstance(v, float) else v) for k, v in vars(self).items()}


def backoff_delay(attempt, retry_after=None):
    """attempt=1,2,...  'Full jitter': [0, min(MAX, BASE*2^(attempt-1))] aralığından təsadüfi.
    Server Retry-After göndəribsə, ondan az gözləmirik."""
    delay = random.uniform(0, min(MAX_DELAY, BASE_DELAY * 2 ** (attempt - 1)))
    if retry_after is not None:
        delay = max(delay, retry_after)
    return delay


def get_page(session, ds, page, stats):
    """Bir səhifəni retry ilə gətirir. Uğurlu JSON qaytarır, yoxsa istisna atır."""
    params = {"date": ds, "page": page, "per_page": PER_PAGE}
    for attempt in range(1, MAX_ATTEMPTS + 1):
        stats.requests += 1
        retry_after = None
        try:
            r = session.get(API, params=params, timeout=TIMEOUT)
            code = r.status_code
        except (requests.ConnectionError, requests.Timeout) as e:
            code, err = None, type(e).__name__
        if code == 200:
            stats.ok += 1
            return r.json()
        if code == 429:
            stats.s429 += 1
            retry_after = float(r.headers.get("Retry-After", "1"))
        elif code == 503:
            stats.s503 += 1
        elif code is not None and code not in RETRYABLE:
            stats.other_err += 1                       # 4xx (400, 404...) — təkrarlamağın mənası yoxdur
            log.error("ds=%s page=%s status=%s — təkrarlanmır", ds, page, code)
            r.raise_for_status()
        if attempt == MAX_ATTEMPTS:
            raise RuntimeError(f"ds={ds} page={page}: {MAX_ATTEMPTS} cəhddən sonra uğursuz (son status={code})")
        delay = backoff_delay(attempt, retry_after)
        stats.retries += 1
        stats.total_wait += delay
        stats.max_wait = max(stats.max_wait, delay)
        log.warning("ds=%s page=%s status=%s cəhd=%s → %.2f s gözləyirəm%s", ds, page, code or err, attempt, delay,
                    f" (Retry-After={retry_after:g})" if retry_after else "")
        time.sleep(delay)


def iter_pages(ds, stats):
    """Generator: boş səhifə gələnə qədər bütün səhifələri bir-bir verir (API ümumi say qaytarmır)."""
    with requests.Session() as s:
        page = 1
        while True:
            body = get_page(s, ds, page, stats)
            if not body["items"]:
                return
            yield page, body
            if len(body["items"]) < PER_PAGE:
                return
            page += 1


def extract(ds):
    t = time.perf_counter()
    stats = Stats()
    out = os.path.join(DATA, "bronze", ds)
    tmp = out + ".tmp"
    shutil.rmtree(tmp, ignore_errors=True)
    os.makedirs(tmp)
    pages = rows = 0
    city = None
    for page, body in iter_pages(ds, stats):
        with open(os.path.join(tmp, f"page_{page}.json"), "w", encoding="utf-8") as f:
            json.dump(body, f, ensure_ascii=False)
        pages += 1
        rows += len(body["items"])
        city = body["city"]
    shutil.rmtree(out, ignore_errors=True)            # idempotent: günün bronze qovluğu tam əvəz olunur
    os.rename(tmp, out)
    summary = {"ds": ds, "city": city, "pages": pages, "rows": rows, "seconds": round(time.perf_counter() - t, 2),
               **stats.as_dict()}
    log.info("EXTRACT_SUMMARY %s", json.dumps(summary, ensure_ascii=False))
    return summary


def transform(ds):
    import pandas as pd
    src = os.path.join(DATA, "bronze", ds)
    items = []
    for name in sorted(os.listdir(src), key=lambda n: int(n.split("_")[1].split(".")[0])):
        with open(os.path.join(src, name), encoding="utf-8") as f:
            items.extend(json.load(f)["items"])
    df = pd.DataFrame(items)
    df = df.astype({"sensor": "string", "city": "string", "temp_c": "float64", "pm25": "float64"})
    df["ts"] = pd.to_datetime(df["ts"], format="%Y-%m-%dT%H:%M:%S")
    df = df.drop_duplicates(["sensor", "ts"])          # səhifələr üst-üstə düşsə belə təkrar yoxdur
    os.makedirs(os.path.join(DATA, "silver"), exist_ok=True)
    df.to_parquet(os.path.join(DATA, "silver", f"{ds}.parquet"), index=False)
    gold = (df.assign(day=df["ts"].dt.date, over35=df["pm25"] > 35)
              .groupby(["sensor", "day"], as_index=False)
              .agg(city=("city", "first"), avg_temp_c=("temp_c", "mean"), max_pm25=("pm25", "max"),
                   hours_pm25_over_35=("over35", "sum"), readings=("ts", "count")))
    gold["avg_temp_c"] = gold["avg_temp_c"].round(2)
    os.makedirs(os.path.join(DATA, "gold"), exist_ok=True)
    gold.to_parquet(os.path.join(DATA, "gold", f"{ds}.parquet"), index=False)
    log.info("TRANSFORM_SUMMARY %s", json.dumps({"ds": ds, "silver_rows": len(df), "gold_rows": len(gold)}))
    return len(df), len(gold)


def load(ds):
    import duckdb
    path = os.path.join(DATA, "gold", f"{ds}.parquet")
    con = duckdb.connect(DB)
    con.execute("""CREATE TABLE IF NOT EXISTS gold_daily (
        sensor VARCHAR NOT NULL, day DATE NOT NULL, city VARCHAR, avg_temp_c DOUBLE, max_pm25 DOUBLE,
        hours_pm25_over_35 INTEGER, readings INTEGER, loaded_at TIMESTAMP,
        PRIMARY KEY (sensor, day))""")
    before = con.execute("SELECT COUNT(*) FROM gold_daily").fetchone()[0]
    con.execute("""INSERT INTO gold_daily
        SELECT sensor, day, city, avg_temp_c, max_pm25, hours_pm25_over_35, readings, now()
        FROM read_parquet(?)
        ON CONFLICT (sensor, day) DO UPDATE SET
            city = excluded.city, avg_temp_c = excluded.avg_temp_c, max_pm25 = excluded.max_pm25,
            hours_pm25_over_35 = excluded.hours_pm25_over_35, readings = excluded.readings,
            loaded_at = excluded.loaded_at""", [path])
    after = con.execute("SELECT COUNT(*) FROM gold_daily").fetchone()[0]
    con.close()
    log.info("LOAD_SUMMARY %s", json.dumps({"ds": ds, "count_before": before, "count_after": after}))
    return before, after


if __name__ == "__main__":
    step, ds = sys.argv[1], sys.argv[2]
    datetime.strptime(ds, "%Y-%m-%d")
    steps = {"extract": [extract], "transform": [transform], "load": [load], "all": [extract, transform, load]}[step]
    for fn in steps:
        print(fn.__name__, fn(ds))
