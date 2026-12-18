"""Reference custom timetables used by the sample DAGs.

These are illustrative implementations that document the constructor
parameters and the run-time semantics the rule registry relies on. They are
never imported or executed by the conversion tool; they exist only so that the
sample DAGs and the rule registry describe the same interface.
"""

from .daily import DailyRunTimetable, NextDayCutoffTimetable, NextDayDailyTimetable
from .monthly import MonthlyRunTimetable, NextDayMonthlyTimetable

__all__ = [
    "DailyRunTimetable",
    "NextDayDailyTimetable",
    "NextDayCutoffTimetable",
    "MonthlyRunTimetable",
    "NextDayMonthlyTimetable",
]
