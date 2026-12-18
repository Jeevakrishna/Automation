# Airflow Schedule Conversion Agent (POC)

A local, deterministic, **standard-library-only** tool that scans Apache Airflow
DAG Python files, identifies approved generic/custom timetable definitions, and
proposes equivalent cron schedules — **without ever importing or executing the
DAG source**.

It is a *rule-based* agent: it converts only patterns that an explicit,
approved rule proves. Anything ambiguous or unproven is reported for review and
left untouched.

---

## 1. Requirements

- Python **3.8+** (developed and verified on 3.12).
- No third-party packages, no network access, no Airflow installation required.

---

## 2. Project layout

```text
POC/
  config/timetable_rules.json     # the approved rule registry (source of truth)
  src/                            # the tool
    discovery.py                  # file discovery + SHA-256 hashing
    parser.py                     # ast.parse (never executes DAGs)
    extractor.py                  # DAG/schedule extraction + import resolution
    classifier.py                 # timetable classification
    cron_engine.py                # cron derivation + restricted validator
    transformer.py                # minimal source-span replacement + diff
    validator.py                  # validation pipeline
    reporter.py                   # CSV / JSON / Markdown / evidence
    main.py                       # CLI + orchestration
  input_dags/                     # sample DAG set (read-only inputs)
  tests/                          # unittest suite
    fixtures/                     # approved semantic-equivalence fixtures
  examples/custom_timetables/     # reference timetable interfaces (documentation)
  output/                         # generated (never touches input_dags)
```

---

## 3. How to run

Run from the project root. The default mode is non-destructive (`dry-run`).

```bash
# 1. Inventory only — list every discovered .py file, no analysis
python -m src.main --mode scan

# 2. Parse + classify + validate, but write NO candidate/diff files
python -m src.main --mode analyse

# 3. Full dry-run (DEFAULT): candidates, diffs, validation reports
python -m src.main --mode dry-run

# 4. Copy only CONVERTED_VALIDATED candidates into a staging directory
python -m src.main --mode apply-to-staging

# 5. Re-run validation against the staged candidates (idempotency check)
python -m src.main --mode verify
```

### CLI options

| Option | Default | Meaning |
| --- | --- | --- |
| `--mode` | `dry-run` | `scan` \| `analyse` \| `dry-run` \| `apply-to-staging` \| `verify` |
| `--input` | `input_dags` | Directory of DAG `.py` files |
| `--output` | `output` | Report / candidate output directory |
| `--rules` | `config/timetable_rules.json` | Rule registry |
| `--fixtures` | `tests/fixtures` | Semantic-equivalence fixtures |
| `--staging` | `output/staging` | Staging directory |
| `--exclude` | – | Relative path to skip (repeatable) |
| `--log-level` | `INFO` | Logging level |

Examples:

```bash
# Point at a real DAG checkout, write elsewhere
python -m src.main --input C:\dags --output C:\conversion_out --mode dry-run

# Skip a generated folder explicitly
python -m src.main --mode analyse --exclude legacy/generated
```

### What each run writes (under `--output`)

```text
output/
  report.csv            # one row per DAG/file, Excel-readable
  report.json           # machine-readable results
  summary.md            # human-readable roll-up
  proposed/<rel>.py     # candidate files (dry-run / apply-to-staging)
  diffs/<rel>.py.diff   # unified diffs (dry-run / apply-to-staging)
  validation/<rel>.py.json  # per-DAG validation evidence
  staging/              # approved candidates (apply-to-staging)
  verify/               # reports from the verify run
```

`input_dags/` is **never** modified.

---

## 4. Result statuses

| Status | Meaning | Candidate produced? |
| --- | --- | --- |
| `CONVERTED_VALIDATED` | Rule matched and all checks passed **including** a verified semantic fixture | Yes |
| `CONVERTED_NOT_SEMANTICALLY_VERIFIED` | Syntax/scope/cron checks passed, semantic equivalence not proven | Yes (not auto-applied) |
| `REVIEW_REQUIRED` | Ambiguous, dynamic, or unproven mapping | No |
| `UNSUPPORTED` | No approved rule for the timetable | No |
| `PARSE_ERROR` | Source could not be parsed | No |
| `VALIDATION_FAILED` | A candidate failed a check | Rejected |
| `NO_CHANGE_REQUIRED` | Already cron-based / out of scope | No |

Only `CONVERTED_VALIDATED` candidates are copied by `apply-to-staging`
(configurable via `defaults.staging_statuses` in the registry).

---

## 5. Rule registry (`config/timetable_rules.json`)

Every supported timetable needs a documented entry. Each rule declares the
**exact import path** (class-name matching alone is not proof of identity), the
constructor parameters, the cron derivation, and the equivalence evidence.

Key fields per rule:

| Field | Purpose |
| --- | --- |
| `rule_id`, `rule_version` | Stable identity |
| `timetable_import` | Exact dotted path, e.g. `custom_timetables.daily.DailyRunTimetable` |
| `category` | `DAILY` / `NEXT_DAY_DAILY` / `MONTHLY` / `NEXT_DAY_MONTHLY` |
| `constructor_params`, `required_params` | Parameter contract |
| `cron_derivation` | Deterministic derivation, e.g. `{"type": "fixed_daily", "hour_param": "hour", "minute_param": "minute"}` |
| `equivalence_evidence` | Fixture id in `tests/fixtures/` (or `NOT_PROVIDED`) |
| `equivalence_verified` | Whether equivalence is proven |
| `auto_convert` | Whether the rule may produce a candidate automatically |
| `enabled` | Master switch |

Supported derivation types: `fixed_daily`, `fixed_monthly`,
`daily_after_cutoff`, `monthly_after_anchor`.

> Safety by default: rules with `auto_convert: false` (e.g. next-day
> cutoff/monthly patterns whose rollover semantics are undocumented) always
> yield `REVIEW_REQUIRED`. Nothing is converted just because the class name is
> recognised.

---

## 6. Fixtures (semantic equivalence evidence)

Fixtures live in `tests/fixtures/<fixture_id>.json` and are **parameter-specific**:
a fixture only proves equivalence for the exact timetable parameters it was
produced for.

```json
{
  "fixture_id": "daily_timetable_fixture_v1",
  "rule_id": "DAILY_RULE_001",
  "params": {"hour": 2, "minute": 30},
  "timezone": "Asia/Kolkata",
  "horizon": {"start": "2026-01-01", "end": "2026-12-31"},
  "expected_count": 365,
  "expected_fire_times": ["2026-01-01T02:30:00", "2026-12-31T02:30:00"],
  "forbidden_fire_times": ["2026-01-01T03:30:00"]
}
```

The validator enumerates the candidate cron's fire times over the horizon and
asserts: the count matches, every expected time fires, and no forbidden time
fires. If parameters don't match a fixture, the result is `NOT_VERIFIED`
(never a false success).

To promote a `CONVERTED_NOT_SEMANTICALLY_VERIFIED` DAG to `CONVERTED_VALIDATED`,
add a fixture for its exact parameters.

---

## 7. Validation pipeline

Run in order (each dimension is reported separately — a syntax-valid candidate
is not automatically a valid conversion):

1. Input integrity (SHA-256 unchanged since discovery)
2. Transformation scope (diff touches only the schedule expression)
3. Python syntax (`compile()`, no import/exec)
4. Cron grammar (restricted five-field subset)
5. Rule completeness
6. Semantic comparison (fixtures) — else `NOT_VERIFIED`
7. Regression (non-schedule source unchanged)
8. Target-environment check — `SKIPPED` in the POC

**`compile()` proves syntax only.** It does not prove Airflow imports or runtime
behaviour; that step must run in the target Airflow environment.

---

## 8. Tests

Run the suite (standard library `unittest`):

```bash
python tests/test_parser.py
python tests/test_cron_engine.py
python tests/test_classifier.py
python tests/test_transformer.py
python tests/test_validator.py
```

Or, with `tests/__init__.py` present, `python -m unittest discover -s tests`.

---

## 9. Sample results (bundled `input_dags/`)

`python -m src.main --mode dry-run` over the sample set yields:

| Status | Count |
| --- | --- |
| `CONVERTED_VALIDATED` | 3 |
| `CONVERTED_NOT_SEMANTICALLY_VERIFIED` | 1 |
| `REVIEW_REQUIRED` | 4 |
| `UNSUPPORTED` | 1 |
| `NO_CHANGE_REQUIRED` | 1 |
| `PARSE_ERROR` | 1 |

The three validated conversions are `30 2 * * *`, `0 1 * * *`, and
`15 4 5 * *`. The next-day-cutoff, next-day-monthly, dynamic, and
conflicting-field DAGs are correctly held back.

---

## 10. Safety

- DAG source is treated as untrusted input; it is never imported, `exec`-ed,
  `eval`-ed, or shell-executed.
- Transformations use AST source spans only — never `ast.unparse`, never broad
  regex replacement.
- Original DAGs are never overwritten; candidates go to a separate directory.
- Decisions fail closed: uncertainty means no source change.
- Every result is traceable to a rule ID and a source hash.

---

## 11. Adding a new timetable rule

1. Add a rule entry to `config/timetable_rules.json` with the exact import path,
   parameters, category, and `cron_derivation`.
2. Produce an approved equivalence fixture in `tests/fixtures/` for concrete
   parameters and point `equivalence_evidence` at it.
3. Set `equivalence_verified: true` and `auto_convert: true` only after the
   timetable owner approves the mapping.
4. Run `python -m src.main --mode dry-run` and review the diff and validation
   evidence before staging.
