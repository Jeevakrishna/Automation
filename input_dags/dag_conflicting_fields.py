"""Sample DAG: conflicting schedule fields (review required)."""

from datetime import datetime

from airflow import DAG
from custom_timetables.daily import DailyRunTimetable


dag = DAG(
    dag_id="conflicting_schedule_fields",
    start_date=datetime(2024, 1, 1),
    schedule=DailyRunTimetable(hour=2, minute=30),
    schedule_interval="0 2 * * *",
    catchup=False,
)
