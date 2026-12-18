# Airflow Schedule Conversion - Summary

Mode: `verify`

## Status counts

| Status | Count |
| --- | --- |
| CONVERTED_VALIDATED | 0 |
| CONVERTED_NOT_SEMANTICALLY_VERIFIED | 0 |
| REVIEW_REQUIRED | 0 |
| UNSUPPORTED | 0 |
| NO_CHANGE_REQUIRED | 3 |
| PARSE_ERROR | 0 |
| VALIDATION_FAILED | 0 |
| **Total** | **3** |

## Notes

- `compile()` proves syntax only; it does not prove Airflow import or runtime behaviour.
- Semantic comparisons use approved fixtures; without a fixture the result is `NOT_VERIFIED`.
- A `CONVERTED_VALIDATED` status requires a verified fixture comparison for the matched rule.