"""Static Python parsing (component 4.2).

Uses ``ast.parse`` only. The DAG source is never imported, executed, or
``eval``-ed. Syntax errors are captured and surfaced as ``PARSE_ERROR``.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from typing import Optional

from .discovery import FileRecord


@dataclass
class ParseResult:
    file_record: FileRecord
    tree: Optional[ast.AST]
    error: Optional[str] = None
    error_lineno: Optional[int] = None

    @property
    def ok(self) -> bool:
        return self.tree is not None and self.error is None


def parse_source(file_record: FileRecord) -> ParseResult:
    """Parse a discovered file into an AST without executing it."""

    if not file_record.ok:
        return ParseResult(file_record, None, f"READ_ERROR: {file_record.read_error}", None)

    try:
        tree = ast.parse(file_record.source, filename=file_record.rel_path)
    except SyntaxError as exc:  # deterministic, expected failure mode
        return ParseResult(file_record, None, f"SyntaxError: {exc.msg}", exc.lineno)
    except (ValueError, MemoryError, RecursionError) as exc:
        return ParseResult(file_record, None, f"{type(exc).__name__}: {exc}", None)

    return ParseResult(file_record, tree)
