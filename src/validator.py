"""Validation pipeline (component 4.7).

Runs the ordered checks from the architecture and keeps every dimension
separate (R-VAL-007): a syntax-valid candidate is not automatically a
semantically valid conversion.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Dict, List, Optional

from .cron_engine import iter_fire_times, validate_cron
from .discovery import FileRecord
from .transformer import CandidateResult, scope_is_minimal

SEMANTIC_VERIFIED = "VERIFIED"
SEMANTIC_NOT_VERIFIED = "NOT_VERIFIED"
SEMANTIC_FAILED = "FAILED"

CHECK_PASS = "PASS"
CHECK_FAIL = "FAIL"
CHECK_SKIPPED = "SKIPPED"


@dataclass
class ValidationResult:
    input_integrity: str = CHECK_PASS
    transformation_scope: str = CHECK_SKIPPED
    python_syntax: str = CHECK_SKIPPED
    cron_grammar: str = CHECK_SKIPPED
    rule_completeness: str = CHECK_SKIPPED
    semantic_comparison: str = SEMANTIC_NOT_VERIFIED
    regression: str = CHECK_SKIPPED
    target_environment: str = CHECK_SKIPPED
    details: List[str] = field(default_factory=list)
    fixture_id: Optional[str] = None

    @property
    def semantic_verified(self) -> bool:
        return self.semantic_comparison == SEMANTIC_VERIFIED

    @property
    def semantic_failed(self) -> bool:
        return self.semantic_comparison == SEMANTIC_FAILED

    def as_dict(self) -> Dict[str, object]:
        return {
            "input_integrity": self.input_integrity,
            "transformation_scope": self.transformation_scope,
            "python_syntax": self.python_syntax,
            "cron_grammar": self.cron_grammar,
            "rule_completeness": self.rule_completeness,
            "semantic_comparison": self.semantic_comparison,
            "regression": self.regression,
            "target_environment": self.target_environment,
            "fixture_id": self.fixture_id,
            "details": self.details,
        }


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _load_fixture(fixtures_dir: Optional[Path], fixture_id: Optional[str]) -> Optional[dict]:
    if not fixtures_dir or not fixture_id or fixture_id == "NOT_PROVIDED":
        return None
    path = Path(fixtures_dir) / f"{fixture_id}.json"
    if not path.is_file():
        return None
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _parse_dt(text: str) -> datetime:
    return datetime.fromisoformat(text)


def validate_candidate(
    original_record: FileRecord,
    candidate: CandidateResult,
    conversion_result,
    fixtures_dir=None,
) -> ValidationResult:
    """Run the validation pipeline for one candidate."""

    result = ValidationResult()
    if fixtures_dir is not None:
        fixtures_dir = Path(fixtures_dir)

    # 1. Input integrity
    if original_record.sha256 and _sha256(original_record.source) != original_record.sha256:
        result.input_integrity = CHECK_FAIL
        result.details.append("input hash changed since discovery")
        return result

    if not candidate.ok or candidate.source is None:
        result.transformation_scope = CHECK_FAIL
        result.details.append(f"transformation failed: {candidate.error}")
        return result

    # 2. Transformation scope
    if scope_is_minimal(original_record.source, candidate.source, candidate.replacements):
        result.transformation_scope = CHECK_PASS
    else:
        result.transformation_scope = CHECK_FAIL
        result.details.append("candidate changed source outside the schedule expression")

    # 3. Python syntax (compile does not import Airflow - R-VAL-002)
    try:
        compile(candidate.source, original_record.rel_path, "exec")
        result.python_syntax = CHECK_PASS
    except SyntaxError as exc:
        result.python_syntax = CHECK_FAIL
        result.details.append(f"compile() failed: {exc.msg}")

    # 4. Cron grammar
    cron = getattr(conversion_result, "cron", None)
    ok, err = validate_cron(cron) if cron else (False, "no cron derived")
    result.cron_grammar = CHECK_PASS if ok else CHECK_FAIL
    if not ok:
        result.details.append(f"cron grammar: {err}")

    # 5. Rule completeness
    if conversion_result.ok and cron:
        result.rule_completeness = CHECK_PASS
    else:
        result.rule_completeness = CHECK_FAIL
        result.details.append(f"rule completeness: {conversion_result.error or 'incomplete'}")

    # 6. Semantic comparison via approved fixtures
    rule = getattr(conversion_result, "rule", None)
    fixture_id = rule.get("equivalence_evidence") if isinstance(rule, dict) else None
    result.fixture_id = fixture_id

    fixture = _load_fixture(fixtures_dir, fixture_id)
    if fixture is None:
        result.semantic_comparison = SEMANTIC_NOT_VERIFIED
        result.details.append(
            f"semantic equivalence not verified (fixture '{fixture_id}' unavailable)"
        )
    else:
        result.semantic_comparison = _compare_with_fixture(conversion_result, fixture, result)

    # 7. Regression (same guarantee as scope, kept explicit)
    result.regression = result.transformation_scope

    # 8. Target environment check (not available in the POC)
    result.target_environment = CHECK_SKIPPED
    result.details.append("target Airflow environment check not run (outside POC scope)")

    return result


def _compare_with_fixture(conversion_result, fixture: dict, result: ValidationResult) -> str:
    # Fixtures are parameter-specific: a fixture only proves equivalence for the
    # exact timetable parameters it was produced for.
    expected_params = fixture.get("params") or {}
    model = conversion_result.model if isinstance(conversion_result.model, dict) else {}
    mismatched = {
        key: {"fixture": value, "actual": model.get(key)}
        for key, value in expected_params.items()
        if model.get(key) != value
    }
    if mismatched:
        result.details.append(
            f"fixture '{fixture.get('fixture_id')}' targets different parameters {mismatched}; "
            "semantic equivalence NOT_VERIFIED for this DAG"
        )
        return SEMANTIC_NOT_VERIFIED

    cron = conversion_result.cron
    ok, err = validate_cron(cron) if cron else (False, "no cron")
    if not ok:
        result.details.append(f"cannot compare semantics: invalid cron ({err})")
        return SEMANTIC_FAILED
    parts = cron.split()
    fields = {
        "minute": parts[0],
        "hour": parts[1],
        "day_of_month": parts[2],
        "month": parts[3],
        "day_of_week": parts[4],
    }
    horizon = fixture.get("horizon", {})
    start = date.fromisoformat(horizon["start"]) if horizon.get("start") else None
    end = date.fromisoformat(horizon["end"]) if horizon.get("end") else None
    if start is None or end is None:
        result.details.append("fixture horizon missing; semantic check skipped")
        return SEMANTIC_NOT_VERIFIED

    fires = {dt for dt in iter_fire_times(fields, start, end)}

    expected_count = fixture.get("expected_count")
    if expected_count is not None and len(fires) != expected_count:
        result.details.append(
            f"fire count {len(fires)} != expected {expected_count} over {start}..{end}"
        )
        return SEMANTIC_FAILED

    for item in fixture.get("expected_fire_times", []):
        if _parse_dt(item) not in fires:
            result.details.append(f"expected fire time missing from cron: {item}")
            return SEMANTIC_FAILED

    for item in fixture.get("forbidden_fire_times", []):
        if _parse_dt(item) in fires:
            result.details.append(f"unexpected fire time produced by cron: {item}")
            return SEMANTIC_FAILED

    result.details.append(
        f"semantic comparison PASSED against fixture '{fixture.get('fixture_id')}' "
        f"({len(fires)} fires over {start}..{end})"
    )
    return SEMANTIC_VERIFIED
