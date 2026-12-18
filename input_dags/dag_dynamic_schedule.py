"""Sample DAG: dynamically computed schedule (review required)."""

from datetime import datetime

from airflow import DAG


def build_schedule():
    return "0 5 * * *"


dag = DAG(
    dag_id="dynamic_schedule_job",
    start_date=datetime(2024, 1, 1),
    schedule=build_schedule(),
    catchup=False,
)
