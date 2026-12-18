"""Sample DAG: next-day daily run with an explicit documented run time."""

from datetime import datetime

from airflow import DAG
from custom_timetables.daily import NextDayDailyTimetable


dag = DAG(
    dag_id="next_day_daily_reports",
    start_date=datetime(2024, 1, 1),
    schedule=NextDayDailyTimetable(
        cutoff_hour=23,
        cutoff_minute=0,
        run_hour=1,
        run_minute=0,
        timezone="Asia/Kolkata",
    ),
    catchup=False,
    tags=["reports", "next-day"],
)
