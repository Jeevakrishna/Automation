"""Reporting (component 4.8).

Writes CSV, JSON, and Markdown reports plus candidate files, unified diffs,
and per-DAG validation evidence.
"""

from __future__ import annotations

import csv
import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

STATUS_ORDER = [
    "CONVERTED_VALIDATED",
    "CONVERTED_NOT_SEMANTICALLY_VERIFIED",
    "REVIEW_REQUIRED",
    "UNSUPPORTED",
    "NO_CHANGE_REQUIRED",
    "PARSE_ERROR",
    "VALIDATION_FAILED",
]


@dataclass
class DagOutcome:
    """One analysed DAG (or file) and the full decision trail."""

    file_rel: str
    sha256: str
    dag_id: Optional[str] = None
    dag_lineno: Optional[int] = None
    field_name: Optional[str] = None
    expr_text: Optional[str] = None
    timetable_identity: Optional[str] = None
    category: Optional[str] = None
    status: str = "NO_CHANGE_REQUIRED"
    proposed_cron: Optional[str] = None
    rule_id: Optional[str] = None
    reason: str = ""
    validation: Optional[Dict[str, object]] = None
    candidate_path: Optional[str] = None
    diff_path: Optional[str] = None
    validation_path: Optional[str] = None

    def csv_row(self) -> Dict[str, object]:
        validation = self.validation or {}
        return {
            "file": self.file_rel,
            "sha256": self.sha256,
            "dag_id": self.dag_id or "",
            "dag_lineno": self.dag_lineno if self.dag_lineno is not None else "",
            "field": self.field_name or "",
            "expression": (self.expr_text or "").replace("\n", " ")[:200],
            "timetable_identity": self.timetable_identity or "",
            "category": self.category or "",
            "status": self.status,
            "proposed_cron": self.proposed_cron or "",
            "rule_id": self.rule_id or "",
            "python_syntax": validation.get("python_syntax", ""),
            "cron_grammar": validation.get("cron_grammar", ""),
            "transformation_scope": validation.get("transformation_scope", ""),
            "regression": validation.get("regression", ""),
            "semantic_comparison": validation.get("semantic_comparison", ""),
            "target_environment": validation.get("target_environment", ""),
            "reason": self.reason.replace("\n", " ")[:300],
        }


@dataclass
class ReportPaths:
    csv: Optional[Path] = None
    json: Optional[Path] = None
    summary: Optional[Path] = None
    output_dir: Optional[Path] = None


def _write_csv(path: Path, outcomes: List[DagOutcome]) -> None:
    fieldnames = list(outcomes[0].csv_row().keys()) if outcomes else [
        "file", "sha256", "dag_id", "dag_lineno", "field", "expression",
        "timetable_identity", "category", "status", "proposed_cron", "rule_id",
        "python_syntax", "cron_grammar", "transformation_scope", "regression",
        "semantic_comparison", "target_environment", "reason",
    ]
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for outcome in outcomes:
            writer.writerow(outcome.csv_row())


def _counts(outcomes: List[DagOutcome]) -> Dict[str, int]:
    counts = {status: 0 for status in STATUS_ORDER}
    for outcome in outcomes:
        counts[outcome.status] = counts.get(outcome.status, 0) + 1
    return counts


def write_reports(
    outcomes: List[DagOutcome],
    output_dir,
    mode: str,
    candidates: Optional[Dict[str, str]] = None,
    diffs: Optional[Dict[str, str]] = None,
) -> ReportPaths:
    """Write all reports and candidate artefacts under ``output_dir``."""

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "proposed").mkdir(exist_ok=True)
    (output_dir / "diffs").mkdir(exist_ok=True)
    (output_dir / "validation").mkdir(exist_ok=True)

    # Candidate files
    for rel, source in (candidates or {}).items():
        target = output_dir / "proposed" / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")

    # Diffs
    for rel, diff in (diffs or {}).items():
        target = output_dir / "diffs" / (rel + ".diff")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(diff, encoding="utf-8")

    # Per-DAG validation evidence
    for outcome in outcomes:
        if outcome.validation is None:
            continue
        evidence = {
            "file": outcome.file_rel,
            "sha256": outcome.sha256,
            "dag_id": outcome.dag_id,
            "rule_id": outcome.rule_id,
            "status": outcome.status,
            "proposed_cron": outcome.proposed_cron,
            "validation": outcome.validation,
        }
        evidence_path = output_dir / "validation" / (outcome.file_rel + ".json")
        evidence_path.parent.mkdir(parents=True, exist_ok=True)
        evidence_path.write_text(json.dumps(evidence, indent=2), encoding="utf-8")
        outcome.validation_path = str(evidence_path.relative_to(output_dir.parent).as_posix())

    # CSV
    csv_path = output_dir / "report.csv"
    _write_csv(csv_path, outcomes)

    # JSON
    json_path = output_dir / "report.json"
    payload = {
        "mode": mode,
        "totals": {"files_or_dags": len(outcomes)},
        "status_counts": _counts(outcomes),
        "results": [asdict(outcome) for outcome in outcomes],
    }
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    # Summary
    summary_path = output_dir / "summary.md"
    summary_path.write_text(_build_summary(outcomes, mode), encoding="utf-8")

    return ReportPaths(csv=csv_path, json=json_path, summary=summary_path, output_dir=output_dir)


def _build_summary(outcomes: List[DagOutcome], mode: str) -> str:
    counts = _counts(outcomes)
    lines = [
        "# Airflow Schedule Conversion - Summary",
        "",
        f"Mode: `{mode}`",
        "",
        "## Status counts",
        "",
        "| Status | Count |",
        "| --- | --- |",
    ]
    for status in STATUS_ORDER:
        lines.append(f"| {status} | {counts.get(status, 0)} |")
    lines.append(f"| **Total** | **{len(outcomes)}** |")
    lines.append("")

    converted = [o for o in outcomes if o.status == "CONVERTED_VALIDATED"]
    if converted:
        lines += ["## Proposed conversions", "", "| File | DAG ID | Rule | Cron |", "| --- | --- | --- | --- |"]
        for outcome in converted:
            lines.append(
                f"| {outcome.file_rel} | {outcome.dag_id or ''} | {outcome.rule_id or ''} | `{outcome.proposed_cron}` |"
            )
        lines.append("")

    attention = [
        o for o in outcomes
        if o.status in {"REVIEW_REQUIRED", "UNSUPPORTED", "VALIDATION_FAILED", "PARSE_ERROR"}
    ]
    if attention:
        lines += ["## Items requiring attention", "", "| File | Status | Reason |", "| --- | --- | --- |"]
        for outcome in attention:
            lines.append(f"| {outcome.file_rel} | {outcome.status} | {outcome.reason[:160]} |")
        lines.append("")

    lines += [
        "## Notes",
        "",
        "- `compile()` proves syntax only; it does not prove Airflow import or runtime behaviour.",
        "- Semantic comparisons use approved fixtures; without a fixture the result is `NOT_VERIFIED`.",
        "- A `CONVERTED_VALIDATED` status requires a verified fixture comparison for the matched rule.",
    ]
    return "\n".join(lines)
