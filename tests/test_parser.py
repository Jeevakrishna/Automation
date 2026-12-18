"""Tests for static parsing and import-aware extraction."""

import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.discovery import FileRecord
from src.extractor import collect_imports, extract_dag_schedules
from src.parser import parse_source

import ast


def make_record(source: str, name: str = "dag.py") -> FileRecord:
    import hashlib

    return FileRecord(
        path=Path(name),
        rel_path=name,
        source=source,
        sha256=hashlib.sha256(source.encode("utf-8")).hexdigest(),
        size=len(source),
    )


VALID = '''\
from datetime import datetime
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable

dag = DAG(
    dag_id="demo",
    start_date=datetime(2024, 1, 1),
    schedule=DailyRunTimetable(hour=2, minute=30),
)
'''

INVALID = "def broken(:\n    pass\n"


class TestParser(unittest.TestCase):
    def test_parse_valid(self):
        result = parse_source(make_record(VALID))
        self.assertTrue(result.ok)
        self.assertIsInstance(result.tree, ast.AST)

    def test_parse_invalid(self):
        result = parse_source(make_record(INVALID))
        self.assertFalse(result.ok)
        self.assertIn("SyntaxError", result.error)


class TestExtractor(unittest.TestCase):
    def test_extract_schedule_span(self):
        result = parse_source(make_record(VALID))
        records = extract_dag_schedules(result)
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record.dag_id, "demo")
        self.assertEqual(record.field_name, "schedule")
        self.assertIn("DailyRunTimetable", record.expr_text)
        start, end = record.span
        self.assertEqual(VALID[start:end], record.expr_text)

    def test_import_resolution(self):
        result = parse_source(make_record(VALID))
        imports = collect_imports(result.tree)
        self.assertEqual(imports.symbols["DailyRunTimetable"], "custom_timetables.daily.DailyRunTimetable")

    def test_conflicting_fields_flagged(self):
        source = '''\
from airflow import DAG
dag = DAG(dag_id="x", schedule="@daily", schedule_interval="0 1 * * *")
'''
        records = extract_dag_schedules(parse_source(make_record(source)))
        self.assertEqual(len(records), 1)
        self.assertEqual(len(records[0].present_fields), 2)

    def test_taskflow_decorator(self):
        source = '''\
from airflow.decorators import dag
from custom_timetables.monthly import MonthlyRunTimetable

@dag(dag_id="tf", schedule=MonthlyRunTimetable(day_of_month=1, hour=0, minute=0))
def tf():
    pass
'''
        records = extract_dag_schedules(parse_source(make_record(source)))
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].dag_id, "tf")


if __name__ == "__main__":
    unittest.main()
