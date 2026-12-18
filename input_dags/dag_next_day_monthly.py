"""Sample DAG: next-day monthly run with a cutoff (must fail closed)."""

from datetime import datetime

from airflow import DAG
from custom_timetables.monthly import NextDayMonthlyTimetable


dag = DAG(
    dag_id="next_day_monthly_settlement",
    start_date=datetime(2024, 1, 1),
    schedule=NextDayMonthlyTimetable(anchor_day=28, cutoff_hour=22, cutoff_minute=0),
    catchup=False,
)
