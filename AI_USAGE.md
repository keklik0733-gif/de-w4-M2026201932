# Süni intellekt istifadəsi

**Alət:** Claude (Anthropic), Claude Code köməkçisi.

## Harada və necə
- **Kod:** `src/pipeline.py` (retry/backoff, səhifələmə generatoru, bronze/silver/gold, DuckDB upsert), `dags/week4_2026201932.py`, `src/report_stats.py`.
- **Mühit:** WSL2-də Airflow 2.10.5-in quraşdırılması və backfill.
- **İcra:** hər şey mənim kompüterimdə icra olunub; rəqəmlər `logs/pipeline.log`-dan götürülüb.
- **Hesabat:** `REPORT.md` və `DECISIONS.md`-in qaralaması log nəticələrinə əsasən yazılıb.

## Mənim etdiklərim
- Tapşırığı və ID-mi verdim, quraşdırmaları təsdiqlədim.
- Kodu və logları oxudum; şifahi müdafiə üçün retry parametrini və xəta ehtimalını dəyişib pipeline-ı yenidən işlətməyi öyrəndim.
