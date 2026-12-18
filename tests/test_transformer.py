"""Tests for the minimal source transformer."""

import hashlib
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.cron_engine import ConversionResult
from src.discovery import FileRecord
from src.extractor import extract_dag_schedules
from src.parser import parse_source
from src.transformer import scope_is_minimal, transform_source

SOURCE = '''\
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable

# keep this comment
dag = DAG(
    dag_id="demo",
    schedule=DailyRunTimetable(hour=2, minute=30),
    catchup=False,
)
'''


def make_record(source: str) -> FileRecord:
    return FileRecord(
        path=Path("dag.py"),
        rel_path="dag.py",
        source=source,
        sha256=hashlib.sha256(source.encode("utf-8")).hexdigest(),
        size=len(source),
    )


class TestTransformer(unittest.TestCase):
    def _conversion(self):
        record = make_record(SOURCE)
        schedule = extract_dag_schedules(parse_source(record))[0]
        return record, ConversionResult(ok=True, cron="30 2 * * *", schedule_record=schedule)

    def test_replaces_only_expression(self):
        record, conversion = self._conversion()
        candidate = transform_source(record, conversion)
        self.assertTrue(candidate.ok)
        self.assertIn('schedule="30 2 * * *"', candidate.source)
        self.assertIn("# keep this comment", candidate.source)
        self.assertIn("catchup=False", candidate.source)

    def test_scope_is_minimal(self):
        record, conversion = self._conversion()
        candidate = transform_source(record, conversion)
        self.assertTrue(scope_is_minimal(record.source, candidate.source, candidate.replacements))

    def test_reparse_valid(self):
        record, conversion = self._conversion()
        candidate = transform_source(record, conversion)
        parse_source(FileRecord(Path("dag.py"), "dag.py", candidate.source, "", len(candidate.source)))
        self.assertIsNotNone(candidate.diff)

    def test_multiple_replacements(self):
        source = '''\
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable
from custom_timetables.monthly import MonthlyRunTimetable

a = DAG(dag_id="a", schedule=DailyRunTimetable(hour=2, minute=30))
b = DAG(dag_id="b", schedule=MonthlyRunTimetable(day_of_month=5, hour=4, minute=15))
'''
        record = make_record(source)
        schedules = extract_dag_schedules(parse_source(record))
        self.assertEqual(len(schedules), 2)
        conversions = [
            ConversionResult(ok=True, cron="30 2 * * *", schedule_record=schedules[0]),
            ConversionResult(ok=True, cron="15 4 5 * *", schedule_record=schedules[1]),
        ]
        candidate = transform_source(record, conversions)
        self.assertTrue(candidate.ok)
        self.assertIn('schedule="30 2 * * *"', candidate.source)
        self.assertIn('schedule="15 4 5 * *"', candidate.source)
        self.assertTrue(scope_is_minimal(record.source, candidate.source, candidate.replacements))


if __name__ == "__main__":
    unittest.main()
