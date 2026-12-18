"""Tests for the validation pipeline and semantic fixtures."""

import hashlib
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.classifier import classify_schedule, index_rules, load_rules
from src.cron_engine import derive_cron
from src.discovery import FileRecord
from src.extractor import extract_dag_schedules
from src.parser import parse_source
from src.transformer import transform_source
from src.validator import (
    CHECK_FAIL,
    CHECK_PASS,
    SEMANTIC_FAILED,
    SEMANTIC_VERIFIED,
    validate_candidate,
)

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures"
RULES = index_rules(load_rules(ROOT / "config" / "timetable_rules.json"))

SOURCE = '''\
from airflow import DAG
from custom_timetables.daily import DailyRunTimetable

dag = DAG(dag_id="demo", schedule=DailyRunTimetable(hour=2, minute=30))
'''


def make_record(source: str) -> FileRecord:
    return FileRecord(
        path=Path("dag.py"),
        rel_path="dag.py",
        source=source,
        sha256=hashlib.sha256(source.encode("utf-8")).hexdigest(),
        size=len(source),
    )


def build_candidate(source: str):
    record = make_record(source)
    schedule = extract_dag_schedules(parse_source(record))[0]
    classification = classify_schedule(schedule, RULES)
    conversion = derive_cron(classification, classification.rule)
    conversion.rule = classification.rule
    conversion.schedule_record = schedule
    candidate = transform_source(record, conversion)
    return record, conversion, candidate


class TestValidator(unittest.TestCase):
    def test_verified_conversion(self):
        record, conversion, candidate = build_candidate(SOURCE)
        result = validate_candidate(record, candidate, conversion, fixtures_dir=FIXTURES)
        self.assertEqual(result.python_syntax, CHECK_PASS)
        self.assertEqual(result.cron_grammar, CHECK_PASS)
        self.assertEqual(result.transformation_scope, CHECK_PASS)
        self.assertEqual(result.semantic_comparison, SEMANTIC_VERIFIED)

    def test_missing_fixture_not_verified(self):
        source = SOURCE.replace("DailyRunTimetable", "DailyRunTimetable")
        record, conversion, candidate = build_candidate(source)
        conversion.rule = dict(conversion.rule)
        conversion.rule["equivalence_evidence"] = "does_not_exist"
        result = validate_candidate(record, candidate, conversion, fixtures_dir=FIXTURES)
        self.assertEqual(result.semantic_comparison, "NOT_VERIFIED")

    def test_wrong_cron_fails_semantics(self):
        record, conversion, candidate = build_candidate(SOURCE)
        # Force an incorrect cron to prove the semantic check is not vacuous.
        conversion.cron = "45 9 * * *"
        bad = transform_source(record, conversion)
        result = validate_candidate(record, bad, conversion, fixtures_dir=FIXTURES)
        self.assertEqual(result.semantic_comparison, SEMANTIC_FAILED)

    def test_scope_violation_detected(self):
        record, conversion, candidate = build_candidate(SOURCE)
        tampered = candidate.source.replace("catchup", "catchup") + "\n"
        from src.transformer import CandidateResult

        bad = CandidateResult(ok=True, source=tampered, replacements=candidate.replacements)
        result = validate_candidate(record, bad, conversion, fixtures_dir=FIXTURES)
        self.assertEqual(result.transformation_scope, CHECK_FAIL)


if __name__ == "__main__":
    unittest.main()
