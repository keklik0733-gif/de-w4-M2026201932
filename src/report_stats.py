"""logs/pipeline.log + gold cədvəlindən hesabat rəqəmlərini çıxarır.  İstifadə: python src/report_stats.py"""
import json, os, re
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB = os.path.join(os.environ.get("W4_DATA", os.path.expanduser("~/w4data")), "warehouse.duckdb")

runs = []
for line in open(os.path.join(ROOT, "logs", "pipeline.log"), encoding="utf-8"):
    m = re.search(r"EXTRACT_SUMMARY (\{.*\})", line)
    if m:
        runs.append(json.loads(m.group(1)))
# Yalnız backfill dövrü (2026-11-01 … 07); scheduler-in avtomatik planlı run-ları hesabata daxil edilmir
runs = [r for r in runs if "2026-11-01" <= r["ds"] <= "2026-11-07"]
waits = [r["max_wait"] for r in runs]
tot = {k: sum(r[k] for r in runs) for k in ("pages", "rows", "requests", "ok", "s429", "s503", "other_err", "retries")}
tot["total_wait_s"] = round(sum(r["total_wait"] for r in runs), 2)
tot["longest_wait_s"] = round(max(waits), 2) if waits else 0
tot["extract_runs"] = len(runs)
tot["days"] = sorted({r["ds"] for r in runs})

con = duckdb.connect(DB, read_only=True)
gold_count = con.execute("SELECT COUNT(*) FROM gold_daily").fetchone()[0]
top = con.execute("""SELECT sensor, day, hours_pm25_over_35, max_pm25, avg_temp_c FROM gold_daily
                     WHERE day BETWEEN DATE '2026-11-01' AND DATE '2026-11-07'
                     ORDER BY hours_pm25_over_35 DESC, max_pm25 DESC LIMIT 5""").fetchall()
gold = con.execute("""SELECT sensor, day, avg_temp_c, max_pm25, hours_pm25_over_35 FROM gold_daily
                      ORDER BY day, sensor""").fetchall()
out = {"per_run": runs, "totals": tot, "gold_count": gold_count,
       "top_pm25_exceed": [dict(zip(["sensor", "day", "hours_over_35", "max_pm25", "avg_temp_c"], map(str, r))) for r in top],
       "gold": [list(map(str, r)) for r in gold]}
os.makedirs(os.path.join(ROOT, "results"), exist_ok=True)
with open(os.path.join(ROOT, "results", "report_stats.json"), "w", encoding="utf-8") as f:
    json.dump(out, f, ensure_ascii=False, indent=2)
print(json.dumps({k: v for k, v in out.items() if k != "gold"}, ensure_ascii=False, indent=1))
