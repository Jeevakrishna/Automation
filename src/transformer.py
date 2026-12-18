"""Minimal source transformer (component 4.6).

Replaces only the exact source span of the approved schedule/timetable
expression using AST-derived character offsets. Formatting, comments, line
endings, and every other byte of the file are preserved (R-EDIT-001/002).
``ast.unparse`` is never used.
"""

from __future__ import annotations

import ast
import difflib
import json
from dataclasses import dataclass, field
from typing import Iterable, List, Optional, Sequence, Tuple

from .cron_engine import ConversionResult
from .discovery import FileRecord


@dataclass
class CandidateResult:
    ok: bool
    source: Optional[str] = None
    diff: Optional[str] = None
    replacements: List[dict] = field(default_factory=list)
    error: Optional[str] = None


def _as_list(conversion) -> List[ConversionResult]:
    if isinstance(conversion, (list, tuple)):
        return list(conversion)
    return [conversion]


def transform_source(file_record: FileRecord, conversion) -> CandidateResult:
    """Produce a candidate source with only the schedule expressions changed.

    ``conversion`` accepts a single :class:`ConversionResult` or a list of them
    (for files declaring several DAGs).
    """

    conversions = _as_list(conversion)
    edits: List[Tuple[int, int, str, str]] = []
    for conv in conversions:
        record = getattr(conv, "schedule_record", None)
        if record is None or record.span is None:
            return CandidateResult(False, error="missing source span for conversion")
        if not conv.ok or not conv.cron:
            return CandidateResult(False, error="conversion result is not applicable")
        start, end = record.span
        literal = json.dumps(conv.cron)
        edits.append((start, end, literal, conv.cron))

    # Apply from the end so earlier offsets stay valid.
    edits.sort(key=lambda e: e[0], reverse=True)

    candidate = file_record.source
    applied: List[dict] = []
    previous_start = len(candidate) + 1
    for start, end, literal, cron in edits:
        if end > len(candidate) or start > end:
            return CandidateResult(False, error="source span out of range")
        if end > previous_start:
            return CandidateResult(False, error="overlapping schedule expression spans")
        previous_start = start
        candidate = candidate[:start] + literal + candidate[end:]
        applied.append(
            {
                "start": start,
                "end": end,
                "cron": cron,
                "literal": literal,
                "original": file_record.source[start:end],
            }
        )
    applied.reverse()

    # Re-parse the candidate to ensure it is still valid Python.
    try:
        ast.parse(candidate, filename=file_record.rel_path)
    except SyntaxError as exc:
        return CandidateResult(False, error=f"candidate failed to re-parse: {exc.msg}", replacements=applied)

    diff = "\n".join(
        difflib.unified_diff(
            file_record.source.splitlines(),
            candidate.splitlines(),
            fromfile=file_record.rel_path,
            tofile="proposed/" + file_record.rel_path,
            lineterm="",
        )
    )
    return CandidateResult(True, source=candidate, diff=diff, replacements=applied)


def scope_is_minimal(original: str, candidate: str, replacements: Sequence[dict]) -> bool:
    """Confirm that the candidate differs from the original *only* at the
    recorded schedule-expression spans (transformation scope + regression).

    The expected candidate is rebuilt independently from the original source
    using the recorded original offsets; each recorded original text must match
    before the replacement literal is substituted.
    """

    if not replacements:
        return False

    expected = original
    for rep in sorted(replacements, key=lambda r: r["start"], reverse=True):
        start, end = rep["start"], rep["end"]
        if start > end or end > len(original):
            return False
        if original[start:end] != rep["original"]:
            return False
        expected = expected[:start] + rep["literal"] + expected[end:]

    return expected == candidate
