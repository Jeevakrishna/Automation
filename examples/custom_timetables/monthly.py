"""Illustrative monthly custom timetables (interface reference only)."""

from __future__ import annotations


class MonthlyRunTimetable:
    """Run on a specific day of each month at a fixed clock time.

    - ``day_of_month`` / ``hour`` / ``minute``: the monthly trigger.
    - ``timezone``: IANA timezone name.

    Rule mapping: ``MONTHLY_RULE_001`` -> ``M H D * *``.
    """

    def __init__(self, day_of_month: int, hour: int, minute: int, timezone: str = "UTC") -> None:
        self.day_of_month = day_of_month
        self.hour = hour
        self.minute = minute
        self.timezone = timezone


class NextDayMonthlyTimetable:
    """Next-day monthly run with a cutoff applied to a monthly anchor day.

    Month-end and year-end rollover semantics are not documented as
    cron-equivalent, so this timetable must be reviewed.
    """

    def __init__(
        self,
        anchor_day: int,
        cutoff_hour: int,
        cutoff_minute: int,
        timezone: str = "UTC",
    ) -> None:
        self.anchor_day = anchor_day
        self.cutoff_hour = cutoff_hour
        self.cutoff_minute = cutoff_minute
        self.timezone = timezone
