"""Sample DAG: taskflow ``@dag`` decorator form."""

from datetime import datetime

from airflow.decorators import dag
from custom_timetables.monthly import MonthlyRunTimetable


@dag(
    dag_id="taskflow_monthly_report",
    start_date=datetime(2024, 1, 1),
    schedule=MonthlyRunTimetable(day_of_month=15, hour=6, minute=0),
    catchup=False,
)
def taskflow_monthly_report():
    pass


taskflow_monthly_report()
