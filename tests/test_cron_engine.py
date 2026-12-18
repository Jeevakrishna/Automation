"""Tests for the cron derivation engine and restricted validator."""

import os
import sys
import unittest
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.cron_engine import derive_cron, iter_fire_times, validate_cron


class FakeClassification:
    def __init__(self, category, model, rule_id):
        self.category = category
        self.model = model
        self.rule_id = rule_id


class TestCronValidation(unittest.TestCase):
    def test_valid(self):
        for expr in ["0 2 * * *", "30 2 * * *", "15 4 5 * *", "0 0 1 1 0", "*/5 * * * *", "1,2 3-5 * * *"]:
            ok, err = validate_cron(expr)
            self.assertTrue(ok, f"{expr}: {err}")

    def test_invalid(self):
        for expr in ["", "0 2 * *", "60 2 * * *", "0 24 * * *", "0 2 32 * *", "0 2 * 13 *", "0 2 * * foo"]:
            ok, _ = validate_cron(expr)
            self.assertFalse(ok, expr)


class TestDerivation(unittest.TestCase):
    def test_fixed_daily(self):
        cls = FakeClassification("DAILY", {"hour": 2, "minute": 30}, "DAILY_RULE_001")
        rule = {"rule_id": "DAILY_RULE_001", "cron_derivation": {"type": "fixed_daily", "hour_param": "hour", "minute_param": "minute"}}
        result = derive_cron(cls, rule)
        self.assertTrue(result.ok)
        self.assertEqual(result.cron, "30 2 * * *")

    def test_fixed_monthly(self):
        cls = FakeClassification("MONTHLY", {"day_of_month": 5, "hour": 4, "minute": 15}, "MONTHLY_RULE_001")
        rule = {"rule_id": "MONTHLY_RULE_001", "cron_derivation": {"type": "fixed_monthly", "day_param": "day_of_month", "hour_param": "hour", "minute_param": "minute"}}
        result = derive_cron(cls, rule)
        self.assertTrue(result.ok)
        self.assertEqual(result.cron, "15 4 5 * *")

    def test_out_of_range(self):
        cls = FakeClassification("DAILY", {"hour": 24, "minute": 0}, "DAILY_RULE_001")
        rule = {"rule_id": "DAILY_RULE_001", "cron_derivation": {"type": "fixed_daily", "hour_param": "hour", "minute_param": "minute"}}
        result = derive_cron(cls, rule)
        self.assertFalse(result.ok)


class TestFireTimes(unittest.TestCase):
    def test_daily_count(self):
        fields = {"minute": 30, "hour": 2, "day_of_month": "*", "month": "*", "day_of_week": "*"}
        fires = list(iter_fire_times(fields, date(2026, 1, 1), date(2026, 12, 31)))
        self.assertEqual(len(fires), 365)

    def test_monthly_day5(self):
        fields = {"minute": 15, "hour": 4, "day_of_month": 5, "month": "*", "day_of_week": "*"}
        fires = list(iter_fire_times(fields, date(2026, 1, 1), date(2026, 12, 31)))
        self.assertEqual(len(fires), 12)
        self.assertEqual(fires[0].isoformat(), "2026-01-05T04:15:00")


if __name__ == "__main__":
    unittest.main()
