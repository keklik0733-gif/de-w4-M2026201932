# Qərar jurnalı

## 1. Retry sayı və gecikmə
- **Qərar:** maks. 6 cəhd; 5xx üçün full jitter `uniform(0, min(8 s, 0.5 s · 2^(n−1)))`; 429 üçün `max(jitter, Retry-After)`; digər 4xx təkrarlanmır. Üstündə Airflow `retries=2` (eksponensial, 30 s-dən).
- **Rədd edilən alternativlər:** sabit 2 s gözləmə (thundering herd); limitsiz təkrar (asılıb qalan task); 404/400-ü də təkrarlamaq (heç vaxt düzəlməz).
- **Səbəb:** 17 % xəta ehtimalında 6 ardıcıl uğursuzluğun ehtimalı 0.17⁶ ≈ 0.002 %. Backfill-də 33 sorğudan 5 təkrar lazım oldu, hamısı birinci təkrarda düzəldi. Ən uzun gözləmə Retry-After-dan gəldi (2 s).

## 2. İdempotentlik üsulu — açarla UPSERT + bronze-un tam əvəzi
- **Qərar:** gold: `PRIMARY KEY (sensor, day)` + `ON CONFLICT DO UPDATE`; bronze/silver/gold faylları hər run-da günə görə tam yenidən yazılır (`.tmp` → `rename`).
- **Rədd edilən alternativlər:** sadə `INSERT` (təkrar run → dublikat sətirlər); `DELETE WHERE day = ds` + `INSERT` (iki addım arasında düşsə gün boş qalır); "artıq yüklənibsə keç" (düzəlmiş datanı yükləməzdi).
- **Səbəb:** eyni gün iki dəfə → COUNT 3 → 3; backfill-də artıq yüklü 11-03 → 9 → 9.

## 3. Partisiyalama — gün (`ds`) üzrə
- **Qərar:** `bronze/<ds>/`, `silver/<ds>.parquet`, `gold/<ds>.parquet`; Airflow run-ı = bir gün.
- **Rədd edilən alternativlər:** sensor üzrə (3 sensor — çox az, və API gün üzrə sorğulanır); bir böyük fayl (bir günü yenidən işlətmək üçün hamısını yazmaq lazım olardı).
- **Səbəb:** API-nin təbii vahidi `date`-dir; backfill və təkrar run bir günə toxunur, digərlərinə yox.

## 4. Səhifələmənin sonu — boş/natamam səhifə
- **Qərar:** `items` boşdursa və ya < `per_page`-dirsə dayan.
- **Rədd edilən alternativ:** sabit 4 səhifə (sensor sayı ID-yə görə dəyişir: 3–6 sensor → 4–8 səhifə).
- **Səbəb:** API ümumi say vermir; 72 = 20+20+20+12 — 4-cü səhifə natamamdır, 5-ci sorğu lazım olmur.
