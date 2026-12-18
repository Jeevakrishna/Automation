"""Sample DAG with an intentional Python syntax error (PARSE_ERROR)."""

from datetime import datetime

from airflow import DAG


dag = DAG(
    dag_id="broken_dag",
    start_date=datetime(2024, 1, 1),
    schedule="0 1 * * *"

    catchup=False,
)
