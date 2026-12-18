"""Sample DAG: next-day daily cutoff whose run time is derived internally.

The run time is computed from an offset, and the day-rollover semantics are not
documented, so the agent must fail closed and request review.
"""

from datetime import datetime

from airflow import DAG
from custom_timetables.daily import NextDayCutoffTimetable


dag = DAG(
    dag_id="next_day_cutoff_only",
    start_date=datetime(2024, 1, 1),
    schedule=NextDayCutoffTimetable(cutoff_hour=23, cutoff_minute=30, offset_hours=3),
    catchup=False,
)
