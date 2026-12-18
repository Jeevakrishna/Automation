"""DAG / schedule extraction (components 4.2 - 4.3).

Walks the AST to find supported DAG construction patterns, resolves imports so
that a timetable class can be matched by its exact import path (R-002), records
the exact source span of the schedule expression, and captures the original
expression text.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .parser import ParseResult

# Callee leaf names that are treated as a DAG constructor or the ``@dag``
# taskflow decorator.
DAG_CALLEE_LEAVES = {"DAG", "dag"}

# Supported schedule keyword arguments, in airflow precedence order.
SCHEDULE_FIELDS = ("schedule", "schedule_interval", "timetable")


@dataclass
class ImportMap:
    """Local -> canonical dotted path resolution gathered from import stmts."""

    symbols: Dict[str, str] = field(default_factory=dict)
    modules: Dict[str, str] = field(default_factory=dict)


@dataclass
class ScheduleRecord:
    """One DAG declaration plus its schedule/timetable expression."""

    file_rel: str
    dag_id: Optional[str]
    dag_lineno: int
    constructor: str
    field_name: Optional[str]
    expr_node: Optional[ast.AST]
    expr_text: Optional[str]
    span: Optional[Tuple[int, int]]
    present_fields: List[str]
    import_map: ImportMap
    issues: List[str] = field(default_factory=list)


def get_span(source: str, node: ast.AST) -> Tuple[int, int]:
    """Return the ``(start, end)`` character offsets of ``node`` in ``source``.

    ``ast`` reports ``col_offset`` as a UTF-8 byte offset, so the columns are
    converted back through bytes before being turned into character offsets.
    """

    lines = source.splitlines(keepends=True)
    line_starts: List[int] = []
    pos = 0
    for line in lines:
        line_starts.append(pos)
        pos += len(line)

    def abs_offset(lineno: int, col_byte: int) -> int:
        line = lines[lineno - 1]
        prefix = line.encode("utf-8")[:col_byte].decode("utf-8", errors="ignore")
        return line_starts[lineno - 1] + len(prefix)

    start = abs_offset(node.lineno, node.col_offset)
    end = abs_offset(node.end_lineno, node.end_col_offset)
    return start, end


def collect_imports(tree: ast.AST) -> ImportMap:
    """Build an :class:`ImportMap` from every import statement in the module."""

    imports = ImportMap()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                local = alias.asname or alias.name.split(".")[0]
                if alias.asname:
                    imports.modules[local] = alias.name
                else:
                    # ``import a.b.c`` binds the name ``a`` to module ``a``.
                    imports.modules[local] = local
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if node.level and not module:
                # Relative import without module reference cannot be resolved.
                continue
            for alias in node.names:
                if alias.name == "*":
                    continue
                local = alias.asname or alias.name
                imports.symbols[local] = f"{module}.{alias.name}" if module else alias.name
    return imports


def resolve_dotted(node: ast.AST, imports: ImportMap) -> Optional[str]:
    """Resolve a name/attribute expression to a canonical dotted path."""

    parts: List[str] = []
    current: Optional[ast.AST] = node
    while isinstance(current, ast.Attribute):
        parts.append(current.attr)
        current = current.value
    if not isinstance(current, ast.Name):
        return None
    parts.append(current.id)
    parts.reverse()

    head = parts[0]
    tail = parts[1:]
    if head in imports.symbols:
        base = imports.symbols[head]
    elif head in imports.modules:
        base = imports.modules[head]
    else:
        base = head
    return ".".join([base] + tail)


def _const_str(node: ast.AST) -> Optional[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _dag_id(call: ast.Call) -> Optional[str]:
    for kw in call.keywords:
        if kw.arg == "dag_id":
            return _const_str(kw.value)
    if call.args:
        return _const_str(call.args[0])
    return None


def _iter_dag_calls(tree: ast.AST) -> List[Tuple[ast.Call, str, Optional[str]]]:
    """Yield ``(call, constructor_label, decorator_func_name)`` tuples.

    A call is treated as a DAG constructor when its callee leaf is ``DAG`` or
    when it is used as a ``@dag`` taskflow decorator. Each call is captured
    exactly once.
    """

    found: List[Tuple[ast.Call, str, Optional[str]]] = []
    seen = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            leaf = None
            if isinstance(func, ast.Name):
                leaf = func.id
            elif isinstance(func, ast.Attribute):
                leaf = func.attr
            if leaf == "DAG":
                found.append((node, "DAG", None))
                seen.add(id(node))

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for dec in node.decorator_list:
                if isinstance(dec, ast.Call) and id(dec) not in seen:
                    func = dec.func
                    leaf = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
                    if leaf in DAG_CALLEE_LEAVES:
                        found.append((dec, "@dag", node.name))
                        seen.add(id(dec))

    return found


def extract_dag_schedules(parse_result: ParseResult) -> List[ScheduleRecord]:
    """Extract every supported DAG declaration and its schedule expression."""

    if not parse_result.ok:
        return []

    tree = parse_result.tree
    source = parse_result.file_record.source
    imports = collect_imports(tree)

    records: List[ScheduleRecord] = []
    for call, constructor, deco_name in _iter_dag_calls(tree):
        dag_id = _dag_id(call)
        if dag_id is None and deco_name:
            dag_id = deco_name

        present: Dict[str, ast.AST] = {}
        for kw in call.keywords:
            if kw.arg in SCHEDULE_FIELDS:
                present[kw.arg] = kw.value

        issues: List[str] = []
        field_name = None
        expr_node: Optional[ast.AST] = None
        if len(present) > 1:
            issues.append(
                "multiple schedule fields present: " + ", ".join(sorted(present))
            )
        elif len(present) == 1:
            field_name = next(iter(present))
            expr_node = present[field_name]
        else:
            issues.append("no explicit schedule/timetable field")

        if expr_node is not None and isinstance(expr_node, ast.Starred):
            issues.append("starred schedule expression")

        expr_text = None
        span = None
        if expr_node is not None:
            try:
                expr_text = ast.get_source_segment(source, expr_node)
                span = get_span(source, expr_node)
            except Exception as exc:  # pragma: no cover - defensive
                issues.append(f"source span unavailable: {type(exc).__name__}")

        records.append(
            ScheduleRecord(
                file_rel=parse_result.file_record.rel_path,
                dag_id=dag_id,
                dag_lineno=call.lineno,
                constructor=constructor,
                field_name=field_name,
                expr_node=expr_node,
                expr_text=expr_text,
                span=span,
                present_fields=sorted(present),
                import_map=imports,
                issues=issues,
            )
        )

    return records
