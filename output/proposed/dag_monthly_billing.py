"""Sample DAG: run on a specific day of each month (convertible to cron)."""

from datetime import datetime

from airflow import DAG
from custom_timetables.monthly import MonthlyRunTimetable


dag = DAG(
    dag_id="monthly_billing_rollup",
    start_date=datetime(2024, 1, 1),
    schedule="15 4 5 * *",
    catchup=False,
    tags=["billing", "monthly"],
)
