"""No two base migrations claim one revision or one parent.

Two branches can each add the next number on the same parent. Alembic only
warns on a duplicate ``revision`` and keeps one file's module for it, so
whichever loses is never applied. Read from the files themselves, so the
failure names both files and does not hang on how alembic's loader counts
the pair.
"""

from __future__ import annotations

import ast
from collections import defaultdict
from pathlib import Path

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"


def _declared(path: Path) -> dict[str, object]:
    values: dict[str, object] = {}
    for node in ast.parse(path.read_text()).body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target, value = node.targets[0], node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            target, value = node.target, node.value
        else:
            continue
        if isinstance(target, ast.Name) and target.id in ("revision", "down_revision"):
            values[target.id] = ast.literal_eval(value)
    return values


def _chain() -> dict[str, dict[str, object]]:
    return {
        path.name: _declared(path)
        for path in sorted(_VERSIONS.glob("*.py"))
        if not path.name.startswith("_")
    }


def test_no_two_migrations_declare_one_revision():
    files_by_revision: dict[object, list[str]] = defaultdict(list)
    for name, values in _chain().items():
        files_by_revision[values.get("revision")].append(name)

    assert None not in files_by_revision, files_by_revision.get(None)
    duplicates = {r: f for r, f in files_by_revision.items() if len(f) > 1}
    assert not duplicates, duplicates


def test_no_two_migrations_share_a_parent():
    children: dict[object, list[str]] = defaultdict(list)
    for name, values in _chain().items():
        parents = values.get("down_revision")
        for parent in parents if isinstance(parents, (tuple, list)) else (parents,):
            children[parent].append(name)

    forks = {p: f for p, f in children.items() if len(f) > 1}
    assert not forks, forks
