"""Tests for schedule classification against the rule registry."""

import hashlib
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.classifier import (
    ELIGIBLE,
    NO_CHANGE_REQUIRED,
    REVIEW_REQUIRED,
    UNSUPPORTED,
    classify_schedule,
    index_rules,
    load_rules,
)
from src.discovery import FileRecord
from src.extractor import extract_dag_schedules
from src.parser import parse_source

ROOT = Path(__file__).resolve().parent.parent
RULES = index_rules(load_rules(ROOT / "config" / "timetable_rules.json"))


def make_record(source: str) -> FileRecord:
    return FileRecord(
        path=Path("dag.py"),
        rel_path="dag.py",
        source=source,
        sha256=hashlib.sha256(source.encode("utf-8")).hexdigest(),
        size=len(source),
    )


def classify(source: str):
    records = extract_dag_schedules(parse_source(make_record(source)))
    assert len(records) == 1, f"expected one DAG, got {len(records)}"
    return classify_schedule(records[0], RULES)


class TestClassifier(unittest.TestCase):
    def test_daily_eligible(self):
        source = '''\
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable

dag = DAG(dag_id="d", schedule=DailyRunTimetable(hour=2, minute=30))
'''
        result = classify(source)
        self.assertEqual(result.status, ELIGIBLE)
        self.assertEqual(result.category, "DAILY")
        self.assertEqual(result.rule_id, "DAILY_RULE_001")

    def test_next_day_cutoff_requires_review(self):
        source = '''\
from airflow import DAG
from custom_timetables.daily import NextDayCutoffTimetable

dag = DAG(dag_id="d", schedule=NextDayCutoffTimetable(cutoff_hour=23, cutoff_minute=30, offset_hours=3))
'''
        result = classify(source)
        self.assertEqual(result.status, REVIEW_REQUIRED)
        self.assertIn("not approved", result.reason)

    def test_next_day_monthly_requires_review(self):
        source = '''\
from airflow import DAG
from custom_timetables.monthly import NextDayMonthlyTimetable

dag = DAG(dag_id="d", schedule=NextDayMonthlyTimetable(anchor_day=28, cutoff_hour=22, cutoff_minute=0))
'''
        self.assertEqual(classify(source).status, REVIEW_REQUIRED)

    def test_unknown_timetable_unsupported(self):
        source = '''\
from airflow import DAG
from legacy.timetables import LegacyWindowTimetable

dag = DAG(dag_id="d", schedule=LegacyWindowTimetable(window="nightly"))
'''
        result = classify(source)
        self.assertEqual(result.status, UNSUPPORTED)
        self.assertEqual(result.timetable_identity, "legacy.timetables.LegacyWindowTimetable")

    def test_dynamic_schedule_review(self):
        source = '''\
from airflow import DAG
def build(): return "0 1 * * *"
dag = DAG(dag_id="d", schedule=build())
'''
        self.assertEqual(classify(source).status, REVIEW_REQUIRED)

    def test_already_cron_no_change(self):
        source = '''\
from airflow import DAG
dag = DAG(dag_id="d", schedule="0 3 * * *")
'''
        self.assertEqual(classify(source).status, NO_CHANGE_REQUIRED)

    def test_missing_required_param_review(self):
        source = '''\
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable

dag = DAG(dag_id="d", schedule=DailyRunTimetable(hour=2))
'''
        result = classify(source)
        self.assertEqual(result.status, REVIEW_REQUIRED)
        self.assertIn("minute", result.missing)

    def test_dynamic_param_review(self):
        source = '''\
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable

HOUR = 2
dag = DAG(dag_id="d", schedule=DailyRunTimetable(hour=HOUR, minute=30))
'''
        self.assertEqual(classify(source).status, REVIEW_REQUIRED)


if __name__ == "__main__":
    unittest.main()
