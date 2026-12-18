"""Cron derivation and validation (component 4.5).

Implements a deliberately restricted five-field cron subset using only the
standard library. It must not claim full Airflow cron compatibility
(R-CRON-003); the caller is expected to re-validate in the target Airflow
version.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Dict, Iterator, List, Optional, Set, Tuple

# (name, low, high). Day-of-week uses 0-6; the Sunday convention must be
# confirmed against the target Airflow version (R-CRON-002).
FIELD_SPECS: List[Tuple[str, int, int]] = [
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day_of_month", 1, 31),
    ("month", 1, 12),
    ("day_of_week", 0, 6),
]

FIELD_INDEX = {name: idx for idx, (name, _, _) in enumerate(FIELD_SPECS)}

_ATOM_RE = re.compile(r"^\*$|^\d+$|^\*/\d+$|^\d+-\d+(/\d+)?$")


@dataclass
class ConversionResult:
    """Outcome of deriving a cron expression from a classification result."""

    ok: bool
    cron: Optional[str] = None
    fields: Optional[Dict[str, object]] = None
    rule_id: Optional[str] = None
    explain: str = ""
    error: Optional[str] = None
    model: Dict[str, object] = field(default_factory=dict)
    schedule_record: object = None
    rule: Optional[Dict[str, object]] = None


def expand_field_atom(atom: str, low: int, high: int) -> Tuple[bool, object]:
    """Expand a single comma-separated atom into a value set or an error."""

    if atom == "*":
        return True, set(range(low, high + 1))
    if atom.startswith("*/"):
        step_txt = atom[2:]
        if not step_txt.isdigit() or int(step_txt) == 0:
            return False, f"invalid step '{atom}'"
        step = int(step_txt)
        return True, set(range(low, high + 1, step))
    if "-" in atom:
        body, _, step_part = atom.partition("/")
        lo_txt, _, hi_txt = body.partition("-")
        if not (lo_txt.isdigit() and hi_txt.isdigit()):
            return False, f"invalid range '{atom}'"
        lo, hi = int(lo_txt), int(hi_txt)
        if not (low <= lo <= hi <= high):
            return False, f"range '{atom}' outside {low}-{high}"
        step = 1
        if step_part:
            if not step_part.isdigit() or int(step_part) == 0:
                return False, f"invalid step '{atom}'"
            step = int(step_part)
        return True, set(range(lo, hi + 1, step))
    if atom.isdigit():
        value = int(atom)
        if not (low <= value <= high):
            return False, f"value {value} outside {low}-{high}"
        return True, {value}
    return False, f"unsupported token '{atom}'"


def expand_field(spec: str, low: int, high: int) -> Tuple[bool, object]:
    """Expand a full cron field into a value set, or return an error string."""

    if spec == "":
        return False, "empty field"
    values: Set[int] = set()
    star_seen = False
    for atom in spec.split(","):
        atom = atom.strip()
        if not _ATOM_RE.match(atom):
            return False, f"unsupported token '{atom}'"
        ok, result = expand_field_atom(atom, low, high)
        if not ok:
            return False, result
        if atom == "*":
            star_seen = True
        values |= result  # type: ignore[arg-type]
    return True, ("*" if star_seen else values)


def validate_cron(expr: str) -> Tuple[bool, Optional[str]]:
    """Validate a five-field cron expression against the supported subset."""

    if expr is None:
        return False, "empty cron expression"
    parts = expr.split()
    if len(parts) != 5:
        return False, f"expected 5 fields, found {len(parts)}"
    for (name, low, high), spec in zip(FIELD_SPECS, parts):
        ok, result = expand_field(spec, low, high)
        if not ok:
            return False, f"{name}: {result}"
    return True, None


def _allowed(spec: str, low: int, high: int) -> object:
    ok, result = expand_field(spec, low, high)
    if not ok:
        return set()
    if result == "*":
        return set(range(low, high + 1))
    return result


def iter_fire_times(
    fields: Dict[str, object],
    start: date,
    end: date,
    max_iterations: int = 200000,
) -> Iterator[datetime]:
    """Yield cron fire datetimes (naive, in the DAG's timezone) for a horizon.

    Supports the restricted subset produced by :func:`derive_cron`: single
    hour/minute values and ``*`` or integer/list day fields.
    """

    minute = fields.get("minute")
    hour = fields.get("hour")
    dom_spec = str(fields.get("day_of_month", "*"))
    month_spec = str(fields.get("month", "*"))
    dow_spec = str(fields.get("day_of_week", "*"))

    minutes = {minute} if isinstance(minute, int) else _allowed(str(minute), 0, 59)
    hours = {hour} if isinstance(hour, int) else _allowed(str(hour), 0, 23)
    dom = _allowed(dom_spec, 1, 31)
    months = _allowed(month_spec, 1, 12)
    dow = _allowed(dow_spec, 0, 6)

    dom_restricted = dom_spec != "*"
    dow_restricted = dow_spec != "*"

    current = start
    iterations = 0
    while current <= end and iterations < max_iterations:
        iterations += 1
        if current.month in months:
            dom_match = current.day in dom
            # cron: Monday=1 .. Saturday=6, Sunday=0
            cron_dow = (current.weekday() + 1) % 7
            dow_match = cron_dow in dow
            if dom_restricted and dow_restricted:
                day_match = dom_match or dow_match
            elif dom_restricted:
                day_match = dom_match
            elif dow_restricted:
                day_match = dow_match
            else:
                day_match = True
            if day_match:
                for h in sorted(hours):
                    for m in sorted(minutes):
                        yield datetime(current.year, current.month, current.day, h, m)
        current = current + timedelta(days=1)


def _int_param(model: Dict[str, object], param: str) -> Optional[int]:
    value = model.get(param)
    return value if isinstance(value, int) else None


def derive_cron(classification_result, rule: Dict[str, object]) -> ConversionResult:
    """Derive a cron expression from a fully resolved classification result.

    ``classification_result`` must expose ``.model`` (resolved parameters),
    ``.category`` and ``.rule_id``. The engine never inspects raw source text.
    """

    model = dict(getattr(classification_result, "model", {}) or {})
    category = getattr(classification_result, "category", None)
    rule_id = rule.get("rule_id")
    derivation = rule.get("cron_derivation", {}) or {}
    dtype = derivation.get("type")

    explain_parts: List[str] = [f"rule={rule_id}", f"derivation={dtype}"]

    def resolve(key: str) -> Optional[int]:
        param = derivation.get(key)
        if not param:
            return None
        return _int_param(model, param)

    if dtype == "fixed_daily":
        hour = resolve("hour_param")
        minute = resolve("minute_param")
        if hour is None or minute is None:
            return ConversionResult(False, rule_id=rule_id, error="missing hour/minute for fixed_daily", model=model)
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            return ConversionResult(False, rule_id=rule_id, error=f"hour/minute out of range: {hour}:{minute}", model=model)
        fields = {"minute": minute, "hour": hour, "day_of_month": "*", "month": "*", "day_of_week": "*"}
    elif dtype == "fixed_monthly":
        day = resolve("day_param")
        hour = resolve("hour_param")
        minute = resolve("minute_param")
        if day is None or hour is None or minute is None:
            return ConversionResult(False, rule_id=rule_id, error="missing day/hour/minute for fixed_monthly", model=model)
        if not (1 <= day <= 31 and 0 <= hour <= 23 and 0 <= minute <= 59):
            return ConversionResult(False, rule_id=rule_id, error=f"day/hour/minute out of range: {day} {hour}:{minute}", model=model)
        fields = {"minute": minute, "hour": hour, "day_of_month": day, "month": "*", "day_of_week": "*"}
    elif dtype == "daily_after_cutoff":
        cutoff_h = resolve("cutoff_hour_param")
        cutoff_m = resolve("cutoff_minute_param")
        offset = _int_param(model, derivation.get("offset_hours_param") or "")
        if None in (cutoff_h, cutoff_m, offset):
            return ConversionResult(False, rule_id=rule_id, error="missing cutoff/offset for daily_after_cutoff", model=model)
        total = cutoff_h * 60 + cutoff_m + offset * 60
        hour = (total // 60) % 24
        minute = total % 60
        fields = {"minute": minute, "hour": hour, "day_of_month": "*", "month": "*", "day_of_week": "*"}
        explain_parts.append("WARNING: run time inferred from cutoff+offset; day-rollover semantics unverified")
    elif dtype == "monthly_after_anchor":
        anchor = resolve("anchor_day_param")
        cutoff_h = resolve("cutoff_hour_param")
        cutoff_m = resolve("cutoff_minute_param")
        if None in (anchor, cutoff_h, cutoff_m):
            return ConversionResult(False, rule_id=rule_id, error="missing anchor/cutoff for monthly_after_anchor", model=model)
        day = anchor + 1
        if day > 31:
            return ConversionResult(False, rule_id=rule_id, error="anchor+1 exceeds 31; month-end rollover requires review", model=model)
        fields = {"minute": cutoff_m, "hour": cutoff_h, "day_of_month": day, "month": "*", "day_of_week": "*"}
        explain_parts.append("WARNING: month-end and year-end rollover semantics unverified")
    else:
        return ConversionResult(False, rule_id=rule_id, error=f"unsupported derivation type '{dtype}'", model=model)

    cron = f"{fields['minute']} {fields['hour']} {fields['day_of_month']} {fields['month']} {fields['day_of_week']}"
    ok, err = validate_cron(cron)
    if not ok:
        return ConversionResult(False, rule_id=rule_id, error=f"derived cron failed validation: {err}", model=model)

    explain_parts.append(f"cron='{cron}'")
    return ConversionResult(
        ok=True,
        cron=cron,
        fields=fields,
        rule_id=rule_id,
        explain="; ".join(explain_parts),
        model=model,
    )
