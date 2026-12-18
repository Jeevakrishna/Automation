"""Illustrative daily custom timetables (interface reference only).

Semantics documented here match ``config/timetable_rules.json``.
"""

from __future__ import annotations


class DailyRunTimetable:
    """Same-day daily run at a fixed clock time.

    - ``hour`` / ``minute``: the fixed daily run time.
    - ``timezone``: IANA timezone name.

    Rule mapping: ``DAILY_RULE_001`` -> ``M H * * *``.
    """

    def __init__(self, hour: int, minute: int, timezone: str = "UTC") -> None:
        self.hour = hour
        self.minute = minute
        self.timezone = timezone


class NextDayDailyTimetable:
    """Next-day daily run with a cutoff and an explicit documented run time.

    - ``cutoff_hour`` / ``cutoff_minute``: data availability cutoff.
    - ``run_hour`` / ``run_minute``: the fixed next-day run time.
    - ``timezone``: IANA timezone name.

    Rule mapping: ``NEXT_DAY_DAILY_RULE_001`` -> ``M H * * *`` (run time).
    """

    def __init__(
        self,
        cutoff_hour: int,
        cutoff_minute: int,
        run_hour: int,
        run_minute: int,
        timezone: str = "UTC",
    ) -> None:
        self.cutoff_hour = cutoff_hour
        self.cutoff_minute = cutoff_minute
        self.run_hour = run_hour
        self.run_minute = run_minute
        self.timezone = timezone


class NextDayCutoffTimetable:
    """Next-day daily run whose time is derived internally from an offset.

    Because the run time and day-rollover behaviour are computed internally and
    are not documented as cron-equivalent, this timetable must be reviewed.
    """

    def __init__(
        self,
        cutoff_hour: int,
        cutoff_minute: int,
        offset_hours: int,
        timezone: str = "UTC",
    ) -> None:
        self.cutoff_hour = cutoff_hour
        self.cutoff_minute = cutoff_minute
        self.offset_hours = offset_hours
        self.timezone = timezone
