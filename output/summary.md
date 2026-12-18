# Airflow Schedule Conversion - Summary

Mode: `apply-to-staging`

## Status counts

| Status | Count |
| --- | --- |
| CONVERTED_VALIDATED | 3 |
| CONVERTED_NOT_SEMANTICALLY_VERIFIED | 1 |
| REVIEW_REQUIRED | 4 |
| UNSUPPORTED | 1 |
| NO_CHANGE_REQUIRED | 1 |
| PARSE_ERROR | 1 |
| VALIDATION_FAILED | 0 |
| **Total** | **11** |

## Proposed conversions

| File | DAG ID | Rule | Cron |
| --- | --- | --- | --- |
| dag_daily_sales.py | daily_sales_extract | DAILY_RULE_001 | `30 2 * * *` |
| dag_monthly_billing.py | monthly_billing_rollup | MONTHLY_RULE_001 | `15 4 5 * *` |
| dag_next_day_daily_reports.py | next_day_daily_reports | NEXT_DAY_DAILY_RULE_001 | `0 1 * * *` |

## Items requiring attention

| File | Status | Reason |
| --- | --- | --- |
| dag_conflicting_fields.py | REVIEW_REQUIRED | multiple schedule fields present: schedule, schedule_interval |
| dag_dynamic_schedule.py | REVIEW_REQUIRED | dynamic schedule produced by call to 'build_schedule' |
| dag_next_day_cutoff_only.py | REVIEW_REQUIRED | rule NEXT_DAY_DAILY_RULE_002 is not approved for automatic conversion (semantic equivalence unproven) |
| dag_next_day_monthly.py | REVIEW_REQUIRED | rule NEXT_DAY_MONTHLY_RULE_001 is not approved for automatic conversion (semantic equivalence unproven) |
| dag_parse_error.py | PARSE_ERROR | SyntaxError: invalid syntax. Perhaps you forgot a comma? |
| dag_unknown_timetable.py | UNSUPPORTED | no approved rule for timetable 'legacy.timetables.LegacyWindowTimetable' |

## Notes

- `compile()` proves syntax only; it does not prove Airflow import or runtime behaviour.
- Semantic comparisons use approved fixtures; without a fixture the result is `NOT_VERIFIED`.
- A `CONVERTED_VALIDATED` status requires a verified fixture comparison for the matched rule.