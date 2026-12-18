"""File discovery and source hashing.

Component 4.1 of the architecture: walk the input directory, keep relative
paths, exclude virtual environments / caches / generated output, and compute
a SHA-256 hash for every source file.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Sequence

# Directories that are never treated as DAG source.
DEFAULT_EXCLUDED_DIRS = {
    "output",
    "staging",
    "proposed",
    "diffs",
    "validation",
    ".venv",
    "venv",
    "env",
    "__pycache__",
    ".git",
    ".hg",
    ".svn",
    ".idea",
    ".vscode",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    "node_modules",
    "dist",
    "build",
}


@dataclass
class FileRecord:
    """A discovered Python source file plus its immutable hash."""

    path: Path
    rel_path: str
    source: str
    sha256: str
    size: int
    read_error: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.read_error is None


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def discover_files(
    root,
    exclusions: Optional[Sequence[str]] = None,
    excluded_dirs: Optional[Sequence[str]] = None,
) -> List[FileRecord]:
    """Recursively find ``.py`` files under ``root``.

    ``exclusions`` are relative paths (or absolute paths) that must be skipped
    even if they end in ``.py``. ``excluded_dirs`` extends the built-in set of
    directory names to prune.
    """

    root_path = Path(root).resolve()
    if not root_path.is_dir():
        raise NotADirectoryError(f"Input directory does not exist: {root_path}")

    excluded_rel = {str(e).replace("\\", "/").strip("/") for e in (exclusions or [])}
    excluded_abs = {str(Path(e).resolve()) for e in (exclusions or [])}
    pruned = set(DEFAULT_EXCLUDED_DIRS) | set(excluded_dirs or [])

    records: List[FileRecord] = []
    for dirpath, dirnames, filenames in os.walk(root_path):
        dirnames[:] = sorted(d for d in dirnames if d not in pruned)
        for filename in filenames:
            if not filename.endswith(".py"):
                continue
            full = Path(dirpath) / filename
            rel = full.relative_to(root_path).as_posix()
            if rel in excluded_rel or str(full.resolve()) in excluded_abs:
                continue

            read_error = None
            source = ""
            try:
                source = full.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as exc:
                read_error = f"{type(exc).__name__}: {exc}"

            records.append(
                FileRecord(
                    path=full,
                    rel_path=rel,
                    source=source,
                    sha256=_sha256(source) if read_error is None else "",
                    size=len(source),
                    read_error=read_error,
                )
            )

    records.sort(key=lambda r: r.rel_path)
    return records
