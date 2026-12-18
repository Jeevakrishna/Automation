"""Sample DAG: already cron-based (no change required)."""

from datetime import datetime

from airflow import DAG


dag = DAG(
    dag_id="already_cron_schedule",
    start_date=datetime(2024, 1, 1),
    schedule="0 3 * * *",
    catchup=False,
)
