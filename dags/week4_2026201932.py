"""Airflow DAG: week4_2026201932 — extract → transform → load, hər run öz `ds` günü üçün."""
import os, sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

REPO = os.environ.get("W4_REPO", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "src"))
import pipeline  # noqa: E402

default_args = {
    "owner": "eren",
    "retries": 2,                          # task səviyyəsində: məs. API 6 cəhddən sonra da cavab vermirsə
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="week4_2026201932",
    description="Etibarsız API → bronze → silver → gold (DuckDB upsert)",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,                         # keçmiş günlər yalnız açıq backfill ilə
    max_active_runs=1,                     # API-ni eyni anda bir neçə run ilə boğmamaq üçün
    default_args=default_args,
    tags=["week4", "M2026201932"],
) as dag:
    # Airflow `ds`-i (run-ın məntiqi günü, YYYY-MM-DD) kontekstdən açar söz arqumenti kimi ötürür
    def _extract(ds, **_):
        return pipeline.extract(ds)

    def _transform(ds, **_):
        return pipeline.transform(ds)

    def _load(ds, **_):
        return pipeline.load(ds)

    t_extract = PythonOperator(task_id="extract", python_callable=_extract)
    t_transform = PythonOperator(task_id="transform", python_callable=_transform)
    t_load = PythonOperator(task_id="load", python_callable=_load)
    t_extract >> t_transform >> t_load
