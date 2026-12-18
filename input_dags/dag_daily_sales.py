"""Sample DAG: same-day daily run (convertible to cron)."""

from datetime import datetime

from airflow import DAG
from custom_timetables.daily import DailyRunTimetable


with DAG(
    dag_id="daily_sales_extract",
    start_date=datetime(2024, 1, 1),
    schedule=DailyRunTimetable(hour=2, minute=30, timezone="Asia/Kolkata"),
    catchup=False,
    tags=["sales", "daily"],
) as dag:
    pass
