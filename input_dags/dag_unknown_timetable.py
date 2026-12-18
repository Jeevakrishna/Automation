"""Sample DAG: unknown custom timetable (unsupported by the registry)."""

from datetime import datetime

from airflow import DAG
from legacy.timetables import LegacyWindowTimetable


dag = DAG(
    dag_id="legacy_window_job",
    start_date=datetime(2024, 1, 1),
    schedule=LegacyWindowTimetable(window="nightly"),
    catchup=False,
)
