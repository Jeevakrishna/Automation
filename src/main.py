"""Command line entry point and orchestration for the conversion agent.

Execution modes (architecture section 6):
  scan               discover and inventory DAGs only
  analyse            parse and classify without writing modified files
  dry-run            generate candidates, diffs, and validation reports
  apply-to-staging   copy CONVERTED_VALIDATED candidates to a staging dir
  verify             re-run validation against staged candidates

The default mode is non-destructive (`dry-run`). Original files are never
overwritten.
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .classifier import (
    ELIGIBLE,
    NO_CHANGE_REQUIRED,
    REVIEW_REQUIRED,
    UNSUPPORTED,
    classify_schedule,
    index_rules,
    load_rules,
)
from .cron_engine import derive_cron, validate_cron
from .discovery import discover_files
from .extractor import extract_dag_schedules
from .parser import parse_source
from .reporter import DagOutcome, write_reports
from .transformer import transform_source
from .validator import (
    CHECK_FAIL,
    SEMANTIC_FAILED,
    SEMANTIC_VERIFIED,
    validate_candidate,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

CONVERTED_VALIDATED = "CONVERTED_VALIDATED"
CONVERTED_UNVERIFIED = "CONVERTED_NOT_SEMANTICALLY_VERIFIED"
VALIDATION_FAILED = "VALIDATION_FAILED"
PARSE_ERROR = "PARSE_ERROR"

logger = logging.getLogger("airflow_schedule_poc")


@dataclass
class Config:
    input_dir: Path
    output_dir: Path
    rules_path: Path
    fixtures_dir: Path
    staging_dir: Path
    mode: str
    exclusions: List[str] = field(default_factory=list)
    staging_statuses: List[str] = field(default_factory=lambda: [CONVERTED_VALIDATED])


def _finalize_status(validation) -> str:
    hard_checks = [
        validation.python_syntax,
        validation.transformation_scope,
        validation.cron_grammar,
        validation.rule_completeness,
        validation.regression,
    ]
    if any(check == CHECK_FAIL for check in hard_checks):
        return VALIDATION_FAILED
    if validation.semantic_comparison == SEMANTIC_FAILED:
        return VALIDATION_FAILED
    if validation.semantic_comparison == SEMANTIC_VERIFIED:
        return CONVERTED_VALIDATED
    return CONVERTED_UNVERIFIED


def _process_file(record, rules_index, config: Config) -> Tuple[List[DagOutcome], Optional[str], Optional[str]]:
    """Return ``(outcomes, candidate_source, diff)`` for one file."""

    parse_result = parse_source(record)
    if not parse_result.ok:
        return (
            [
                DagOutcome(
                    file_rel=record.rel_path,
                    sha256=record.sha256,
                    status=PARSE_ERROR,
                    reason=parse_result.error or "parse error",
                )
            ],
            None,
            None,
        )

    schedules = extract_dag_schedules(parse_result)
    if not schedules:
        return (
            [
                DagOutcome(
                    file_rel=record.rel_path,
                    sha256=record.sha256,
                    status=NO_CHANGE_REQUIRED,
                    reason="no supported DAG declaration found",
                )
            ],
            None,
            None,
        )

    outcomes: List[DagOutcome] = []
    conversions = []

    for schedule in schedules:
        classification = classify_schedule(schedule, rules_index)
        base = DagOutcome(
            file_rel=record.rel_path,
            sha256=record.sha256,
            dag_id=schedule.dag_id,
            dag_lineno=schedule.dag_lineno,
            field_name=schedule.field_name,
            expr_text=schedule.expr_text,
            timetable_identity=classification.timetable_identity,
            category=classification.category,
            rule_id=classification.rule_id,
            reason=classification.reason,
        )

        if classification.status == ELIGIBLE:
            conversion = derive_cron(classification, classification.rule)
            conversion.rule = classification.rule
            conversion.schedule_record = schedule
            if not conversion.ok:
                base.status = REVIEW_REQUIRED
                base.reason = conversion.error or "cron derivation failed"
                base.proposed_cron = None
                outcomes.append(base)
                continue
            base.proposed_cron = conversion.cron
            conversions.append((base, conversion))
        else:
            base.status = classification.status
            outcomes.append(base)

    candidate_source: Optional[str] = None
    diff: Optional[str] = None

    if conversions:
        candidate = transform_source(record, [conv for _, conv in conversions])
        if not candidate.ok:
            for base, _ in conversions:
                base.status = VALIDATION_FAILED
                base.reason = candidate.error or "transformation failed"
                outcomes.append(base)
        else:
            candidate_source = candidate.source
            diff = candidate.diff
            for base, conversion in conversions:
                validation = validate_candidate(
                    record, candidate, conversion, fixtures_dir=config.fixtures_dir
                )
                base.status = _finalize_status(validation)
                base.validation = validation.as_dict()
                findings = "; ".join(validation.details[-3:]) if validation.details else ""
                base.reason = f"rule {conversion.rule_id}: {findings}" if findings else base.reason
                outcomes.append(base)

    return outcomes, candidate_source, diff


def _discover(config: Config):
    return discover_files(config.input_dir, exclusions=config.exclusions)


def run(config: Config) -> int:
    rules_config = load_rules(config.rules_path)
    rules_index = index_rules(rules_config)
    config.staging_statuses = rules_config.get("defaults", {}).get(
        "staging_statuses", config.staging_statuses
    )

    records = _discover(config)
    logger.info("Discovered %d Python file(s) under %s", len(records), config.input_dir)

    if config.mode == "scan":
        outcomes = [
            DagOutcome(
                file_rel=record.rel_path,
                sha256=record.sha256,
                status=NO_CHANGE_REQUIRED,
                reason="scan-only inventory",
            )
            for record in records
        ]
        paths = write_reports(outcomes, config.output_dir, config.mode)
        _print_totals(outcomes, paths)
        return 0

    outcomes: List[DagOutcome] = []
    candidates: Dict[str, str] = {}
    diffs: Dict[str, str] = {}

    for record in records:
        file_outcomes, candidate_source, diff = _process_file(record, rules_index, config)
        outcomes.extend(file_outcomes)
        if candidate_source is not None and config.mode in {"dry-run", "apply-to-staging"}:
            candidates[record.rel_path] = candidate_source
        if diff is not None and config.mode in {"dry-run", "apply-to-staging"}:
            diffs[record.rel_path] = diff

    paths = write_reports(outcomes, config.output_dir, config.mode, candidates, diffs)

    if config.mode == "apply-to-staging":
        _apply_to_staging(outcomes, candidates, config)

    _print_totals(outcomes, paths)
    return 0


def _apply_to_staging(outcomes: List[DagOutcome], candidates: Dict[str, str], config: Config) -> None:
    staged = 0
    for outcome in outcomes:
        if outcome.status not in config.staging_statuses:
            continue
        source = candidates.get(outcome.file_rel)
        if source is None:
            continue
        target = config.staging_dir / outcome.file_rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
        staged += 1
    logger.info("Staged %d approved candidate(s) into %s", staged, config.staging_dir)


def _print_totals(outcomes: List[DagOutcome], paths) -> None:
    counts: Dict[str, int] = {}
    for outcome in outcomes:
        counts[outcome.status] = counts.get(outcome.status, 0) + 1
    print("\n=== Airflow Schedule Conversion - result ===")
    for status in sorted(counts):
        print(f"  {status:<40} {counts[status]}")
    print(f"  {'TOTAL':<40} {len(outcomes)}")
    print(f"\nReports written to: {paths.output_dir}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="airflow_schedule_poc",
        description="Rule-based Airflow timetable -> cron conversion agent (standard library only).",
    )
    parser.add_argument(
        "--mode",
        choices=["scan", "analyse", "dry-run", "apply-to-staging", "verify"],
        default="dry-run",
        help="execution mode (default: dry-run)",
    )
    parser.add_argument("--input", default=str(PROJECT_ROOT / "input_dags"), help="input DAG directory")
    parser.add_argument("--output", default=str(PROJECT_ROOT / "output"), help="output directory")
    parser.add_argument("--rules", default=str(PROJECT_ROOT / "config" / "timetable_rules.json"), help="rule registry JSON")
    parser.add_argument("--fixtures", default=str(PROJECT_ROOT / "tests" / "fixtures"), help="semantic fixture directory")
    parser.add_argument("--staging", default=str(PROJECT_ROOT / "output" / "staging"), help="staging directory")
    parser.add_argument("--exclude", action="append", default=[], help="relative path to exclude (repeatable)")
    parser.add_argument("--log-level", default="INFO", help="logging level")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.INFO), format="%(levelname)s %(message)s")

    config = Config(
        input_dir=Path(args.input),
        output_dir=Path(args.output),
        rules_path=Path(args.rules),
        fixtures_dir=Path(args.fixtures),
        staging_dir=Path(args.staging),
        mode=args.mode,
        exclusions=list(args.exclude),
    )

    if config.mode == "verify":
        if not config.staging_dir.is_dir():
            print(f"Staging directory not found: {config.staging_dir}", file=sys.stderr)
            return 2
        config.input_dir = config.staging_dir
        config.output_dir = config.output_dir / "verify"

    return run(config)


if __name__ == "__main__":
    raise SystemExit(main())
