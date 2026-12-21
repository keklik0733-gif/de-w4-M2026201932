# Həftə 4 — Etibarsız API-dən idempotent pipeline

**Ad, soyad:** İbrahim Eren Keklik · **Tələbə ID:** M2026201932 · **Qrup:** M656a
API: `python mock_api_w4.py 2026201932` → **şəhər: Şamaxı, sensor sayı: 3** (S69-1, S69-2, S69-3), xəta ehtimalı 17 %.
Mühit: WSL2 Ubuntu, Python 3.12, Apache Airflow 2.10.5 (SequentialExecutor), DuckDB. Kod: `src/pipeline.py`, DAG: `dags/week4_2026201932.py`. **Bütün rəqəmlər `logs/pipeline.log`-dan** (`src/report_stats.py` → `results/report_stats.json`).

## 1. API-ni kəşf etmək (`results/step1_explore.txt`)
- Bir günün datası **4 səhifədədir** (`per_page=20`): 20 + 20 + 20 + 12 = 72 ölçmə (3 sensor × 24 saat); 5-ci səhifə boş `items` qaytarır. API ümumi say vermir — son səhifəni boş və ya natamam səhifədən tanıyırıq.
- 20 sorğuda: **17 × 200, 2 × 429, 1 × 503**. 429 cavabında `Retry-After: 2` başlığı var; 503-də yoxdur.

## 2. Extract
`get_page()`: `timeout=(3.05, 10)`; status koduna görə qərar — **200** → JSON; **429** → `Retry-After` qədər (ən azı) gözlə; **500/502/503/504** və şəbəkə xətası → eksponensial backoff + full jitter (`uniform(0, min(8, 0.5·2^(n-1)))`); **digər 4xx** → təkrarlamadan dayan. Maksimum 6 cəhd. `iter_pages()` generatoru səhifələri bir-bir verir. Xam cavablar `bronze/<ds>/page_<n>.json`; əvvəl `.tmp` qovluğuna yazılır, sonra atomik `rename` — yarımçıq qalan run köhnə bronze-u korlamır.

## 3. Transform
- **Silver** (`silver/<ds>.parquet`): `ts` → `datetime64`, `temp_c`/`pm25` → `float64`, `sensor`/`city` → `string`; `(sensor, ts)` üzrə təkrarlar atılır.
- **Gold** (`gold/<ds>.parquet`): sensor × gün — orta temperatur, maks. PM2.5, PM2.5 > 35 olan saat sayı.

## 4. İdempotent load
DuckDB `gold_daily`, `PRIMARY KEY (sensor, day)`, `INSERT ... ON CONFLICT (sensor, day) DO UPDATE`.
- Əl ilə: 2026-11-03 iki dəfə → 1-ci: COUNT 0 → 3, 2-ci: **3 → 3**.
- Airflow backfill zamanı 2026-11-03 artıq yüklü idi: **9 → 9** (digər günlər +3). `logs/pipeline.log`, `LOAD_SUMMARY` sətirləri.

## 5. Airflow
DAG `week4_2026201932`: `extract → transform → load`, `@daily`, `ds` hər taskın günüdür, task səviyyəsində `retries=2` (eksponensial). `airflow dags test week4_2026201932 2026-11-03` (UI-sız) → `state=success`. Backfill `2026-11-01 – 2026-11-07`: **7 run, 21 task, 0 uğursuz**. Ekran görüntüləri: `screenshots/`.

## 6. Hesabat (backfill, 7 gün)

| | |
|---|---|
| Cəmi HTTP sorğu | **33** |
| Uğurlu (200) | 28 (= 7 gün × 4 səhifə) |
| 429 | **3** (11-01, 11-04, 11-06) |
| 503 | **2** (11-05, 11-07) |
| Təkrar cəhd | **5** (hər səhv birinci təkrarda düzəldi) |
| Ümumi gözləmə | 6.43 s |
| Ən uzun gözləmə | **2.00 s** — 429-un `Retry-After: 2` başlığı (503-dən sonra jitter 0.03 və 0.41 s oldu) |

Gold (21 sətir = 7 gün × 3 sensor). **PM2.5 həddini (35) ən çox aşan:** **S69-1, 2026-11-06 — 8 saat** (maks. 50.4); bərabər 8 saat: S69-3, 2026-11-01 (maks. 47.0) — maksimum dəyərə görə S69-1 birincidir.

Qeyd: backfill-dən sonra DAG aktiv olanda scheduler 2026-12-20 üçün bir planlı run da etdi (uğurlu); hesabat rəqəmləri yalnız backfill dövrünü əhatə edir.

## Maraqlı sual: minlərlə klient eyni anda "2 s gözlə və təkrarla"
Hamısı eyni anda (t+2 s) yenidən vurur — server bir dəfə yerinə ikinci dəfə eyni zirvəni yaşayır, yenə 429/503 qaytarır, və dövr təkrarlanır (**thundering herd**). Jitter təkrarları zaman oxu boyunca səpələyir, yük hamarlanır. Mənim kodumda 503-dən sonra gözləmə təsadüfidir (0.03, 0.41 s); 429-da server özü `Retry-After` dediyi üçün ondan az gözləmirəm — real sistemdə ona da kiçik jitter əlavə etmək olar.

## Maraqlı məsləhətlərdən öyrəndiklərim
1. **`curl -i`** — 429 cavabının başlığında `Retry-After: 2` olduğunu, 503-də isə olmadığını gördüm; buna görə iki status üçün fərqli strategiya yazdım.
2. **Mock API-nin kodunu oxumaq** — 30 sətirlik server: xəta ehtimalı `0.15 + ID%10/100` = 17 %, 429 isə onun üçdə biri. Real API-ni test etmək üçün eyni üsulla öz mock serverimi yaza bilərəm.
3. **`airflow dags test`** — ilk run `ValueError: The key 'ds' in args is ... reserved` ilə düşdü; UI-sız testlə xətanı dərhal gördüm və `ds`-i kontekstdən açar söz kimi almağa keçdim.
4. **JSON-u terminalda süzmək** (jq əvəzinə `python -c 'json.load...'`) — cavabın quruluşunu (`city`, `page`, `items[]`) Python kodu yazmadan gördüm.
