"""Airflow schedule conversion agent (standard library only).

A deterministic, rule-based static analysis tool that scans Airflow DAG
Python files, identifies approved generic/custom timetable definitions, and
proposes equivalent cron schedules without ever importing or executing the
DAG source.
"""

__version__ = "1.0.0"
