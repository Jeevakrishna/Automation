"""Sample DAG: run on a specific day of each month (convertible to cron)."""

from datetime import datetime

from airflow import DAG
from custom_timetables.monthly import MonthlyRunTimetable


dag = DAG(
    dag_id="monthly_billing_rollup",
    start_date=datetime(2024, 1, 1),
    schedule=MonthlyRunTimetable(day_of_month=5, hour=4, minute=15, timezone="Asia/Kolkata"),
    catchup=False,
    tags=["billing", "monthly"],
)
