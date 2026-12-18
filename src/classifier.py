"""Timetable classification (components 4.3 - 4.4).

Matches an extracted schedule expression against the approved rule registry
using exact import identity (R-002), resolves static constructor parameters
(R-003), and returns a category plus a preliminary status.
"""

from __future__ import annotations

import ast
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .cron_engine import validate_cron
from .extractor import ScheduleRecord, resolve_dotted

# Preliminary statuses produced by the classifier.
ELIGIBLE = "ELIGIBLE"
REVIEW_REQUIRED = "REVIEW_REQUIRED"
UNSUPPORTED = "UNSUPPORTED"
NO_CHANGE_REQUIRED = "NO_CHANGE_REQUIRED"

# Timetable classes that already are cron-based.
CRON_TIMETABLE_LEAVES = {"CronDataIntervalTimetable", "CronTriggerTimetable", "CronTimetable"}

# Airflow schedule presets that are already cron-equivalent.
CRON_PRESETS = {
    "@once",
    "@hourly",
    "@daily",
    "@weekly",
    "@monthly",
    "@quarterly",
    "@yearly",
    "@annually",
    "@continuous",
}


@dataclass
class ClassificationResult:
    status: str
    category: Optional[str] = None
    rule_id: Optional[str] = None
    rule: Optional[dict] = None
    params: Dict[str, object] = field(default_factory=dict)
    model: Dict[str, object] = field(default_factory=dict)
    timetable_identity: Optional[str] = None
    expr_kind: str = "unknown"
    reason: str = ""
    missing: List[str] = field(default_factory=list)


def load_rules(path) -> dict:
    """Load and validate the timetable rule registry."""

    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    rules = data.get("rules", [])
    seen = set()
    for rule in rules:
        rid = rule.get("rule_id")
        if not rid:
            raise ValueError("every rule requires a rule_id")
        if rid in seen:
            raise ValueError(f"duplicate rule_id: {rid}")
        seen.add(rid)
        if not rule.get("timetable_import"):
            raise ValueError(f"rule {rid} requires timetable_import")
    return data


def index_rules(rules_config: dict) -> Dict[str, dict]:
    return {rule["timetable_import"]: rule for rule in rules_config.get("rules", [])}


def _const_value(node: ast.AST) -> Tuple[bool, object]:
    """Return ``(ok, value)`` for statically constant int / str nodes."""

    if isinstance(node, ast.Constant):
        if isinstance(node.value, (int, str, bool)) or node.value is None:
            return True, node.value
        return False, None
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        inner_ok, inner = _const_value(node.operand)
        if inner_ok and isinstance(inner, int):
            return True, -inner if isinstance(node.op, ast.USub) else inner
        return False, None
    return False, None


def _extract_params(call: ast.Call, rule: dict) -> Tuple[Dict[str, object], List[str]]:
    """Extract constructor parameters; return ``(params, missing_or_dynamic)``."""

    params: Dict[str, object] = {}
    order = rule.get("constructor_params", [])
    problems: List[str] = []

    for index, arg in enumerate(call.args):
        if isinstance(arg, ast.Starred):
            problems.append("**positional expansion")
            continue
        if index < len(order):
            ok, value = _const_value(arg)
            if ok:
                params[order[index]] = value
            else:
                problems.append(f"dynamic positional arg '{order[index]}'")

    for kw in call.keywords:
        if kw.arg is None:
            problems.append("**kwargs expansion")
            continue
        ok, value = _const_value(kw.value)
        if ok:
            params[kw.arg] = value
        else:
            problems.append(f"dynamic value for '{kw.arg}'")

    return params, problems


def _is_cron_string(text: str) -> bool:
    if text in CRON_PRESETS:
        return True
    ok, _ = validate_cron(text)
    return ok


def classify_schedule(schedule_record: ScheduleRecord, rules_index: Dict[str, dict]) -> ClassificationResult:
    """Classify one schedule record against the rule registry."""

    if schedule_record.issues and schedule_record.field_name is None:
        return ClassificationResult(REVIEW_REQUIRED, reason="; ".join(schedule_record.issues))

    if len(schedule_record.present_fields) > 1:
        return ClassificationResult(
            REVIEW_REQUIRED,
            reason="conflicting schedule fields: " + ", ".join(schedule_record.present_fields),
        )

    if schedule_record.field_name is None:
        return ClassificationResult(NO_CHANGE_REQUIRED, reason="no explicit schedule/timetable field")

    node = schedule_record.expr_node
    if node is None or schedule_record.span is None:
        return ClassificationResult(REVIEW_REQUIRED, reason="schedule source span could not be identified")

    # Plain string schedule: already cron or a preset.
    if isinstance(node, ast.Constant):
        if isinstance(node.value, str):
            text = node.value.strip()
            if _is_cron_string(text):
                return ClassificationResult(
                    NO_CHANGE_REQUIRED,
                    expr_kind="cron_string",
                    category="OTHER",
                    reason=f"already a cron/preset schedule: '{text}'",
                )
            return ClassificationResult(
                REVIEW_REQUIRED, expr_kind="string", reason="non-cron string schedule cannot be mapped"
            )
        if isinstance(node.value, (int, float)):
            return ClassificationResult(REVIEW_REQUIRED, expr_kind="numeric", reason="numeric schedule is not supported")
        return ClassificationResult(REVIEW_REQUIRED, expr_kind="constant", reason="unsupported constant schedule")

    # ``timedelta(...)`` schedules are out of the supported scope.
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in {"timedelta", "duration"}:
        return ClassificationResult(
            REVIEW_REQUIRED, expr_kind="timedelta", reason="timedelta schedule requires manual review"
        )

    # Timetable class call: resolve exact import identity.
    if isinstance(node, ast.Call):
        identity = resolve_dotted(node.func, schedule_record.import_map)
        leaf = identity.rsplit(".", 1)[-1] if identity else None

        if leaf in CRON_TIMETABLE_LEAVES:
            return ClassificationResult(
                NO_CHANGE_REQUIRED,
                expr_kind="cron_timetable",
                category="OTHER",
                timetable_identity=identity,
                reason=f"already cron-based timetable: {identity}",
            )

        # A bare, unresolved call (e.g. ``build_schedule()``) is a dynamic
        # schedule, not a class with a provable import identity (R-003).
        if not identity or "." not in identity:
            return ClassificationResult(
                REVIEW_REQUIRED,
                expr_kind="call",
                timetable_identity=identity or schedule_record.expr_text,
                reason=f"dynamic schedule produced by call to '{identity or schedule_record.expr_text}'",
            )

        rule = rules_index.get(identity)
        if rule is None:
            return ClassificationResult(
                UNSUPPORTED,
                expr_kind="timetable_call",
                timetable_identity=identity or schedule_record.expr_text,
                reason=f"no approved rule for timetable '{identity or schedule_record.expr_text}'",
            )

        params, problems = _extract_params(node, rule)
        required = rule.get("required_params", [])
        missing = [p for p in required if p not in params]

        model = {
            "category": rule.get("category"),
            "rule_id": rule.get("rule_id"),
            "timezone": params.get("timezone"),
            "hour": params.get("hour", params.get("run_hour")),
            "minute": params.get("minute", params.get("run_minute")),
            "cutoff_time": (
                f"{params.get('cutoff_hour')}:{params.get('cutoff_minute'):02d}"
                if isinstance(params.get("cutoff_hour"), int) and isinstance(params.get("cutoff_minute"), int)
                else None
            ),
            "day_of_month": params.get("day_of_month", params.get("anchor_day")),
        }
        model.update({k: v for k, v in params.items()})

        if problems or missing:
            reason_bits = []
            if missing:
                reason_bits.append("missing required params: " + ", ".join(missing))
            if problems:
                reason_bits.append("unresolved params: " + ", ".join(problems))
            return ClassificationResult(
                REVIEW_REQUIRED,
                category=rule.get("category"),
                rule_id=rule.get("rule_id"),
                rule=rule,
                params=params,
                model=model,
                timetable_identity=identity,
                expr_kind="timetable_call",
                reason="; ".join(reason_bits),
                missing=missing,
            )

        if not rule.get("enabled", True):
            return ClassificationResult(
                UNSUPPORTED,
                category=rule.get("category"),
                rule_id=rule.get("rule_id"),
                rule=rule,
                params=params,
                model=model,
                timetable_identity=identity,
                expr_kind="timetable_call",
                reason=f"rule {rule.get('rule_id')} is disabled",
            )

        if not rule.get("auto_convert", False):
            return ClassificationResult(
                REVIEW_REQUIRED,
                category=rule.get("category"),
                rule_id=rule.get("rule_id"),
                rule=rule,
                params=params,
                model=model,
                timetable_identity=identity,
                expr_kind="timetable_call",
                reason=(
                    f"rule {rule.get('rule_id')} is not approved for automatic conversion "
                    "(semantic equivalence unproven)"
                ),
            )

        return ClassificationResult(
            ELIGIBLE,
            category=rule.get("category"),
            rule_id=rule.get("rule_id"),
            rule=rule,
            params=params,
            model=model,
            timetable_identity=identity,
            expr_kind="timetable_call",
            reason=f"matched approved rule {rule.get('rule_id')}",
        )

    if isinstance(node, ast.Name):
        return ClassificationResult(REVIEW_REQUIRED, expr_kind="name", reason="dynamic schedule variable")

    if isinstance(node, ast.Attribute):
        return ClassificationResult(REVIEW_REQUIRED, expr_kind="attribute", reason="dynamic schedule attribute")

    return ClassificationResult(REVIEW_REQUIRED, expr_kind="expression", reason="unsupported schedule expression")
