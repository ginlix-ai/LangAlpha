"""A revision whose downgrade refuses says so in ``downgrade_refusal``,
which ``python -m src.packs.migrate`` asks before any revision of a
downgrade runs, so a refusal never follows a later revision's committed
downgrade. It is asked in a read-only transaction, so it only counts.

Read off every revision of the base chain and of every pack's chain on disk.
A refusal is a Python ``raise`` or ``assert``, or a ``RAISE`` above notice
level in SQL, in ``downgrade`` or any function of the file it calls, or in a
constant they name. SQL that defines a function is left out: its body runs
later, not as the downgrade's check. A refusal a database trigger makes when
the downgrade writes is not read."""

from __future__ import annotations

import ast
import importlib.util
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.packs.migrate import DOWNGRADE_REFUSAL, pack_chains

_VERSIONS = Path(__file__).resolve().parents[3] / "migrations" / "versions"

#: Each base revision defining a refusal, and what its counts return when
#: they find nothing: ``scalar`` for one value, ``one`` for a row of them.
_NOTHING = {
    "018_turn_lifecycle_contract.py": ("scalar", False),
    "039_workspace_file_blobs.py": ("scalar", 0),
    "046_computers.py": ("scalar", False),
    "141_shared_workspaces.py": ("scalar", False),
    "146_shared_workspace_thread_visibility.py": ("one", (0, 0)),
    "158_kind_shape_checks.py": ("one", (0, 0, 0)),
    "176_order_wakeups.py": ("one", (False, False)),
    "177_firecrawl_external_user_id.py": ("scalar", False),
}

_SQL_RAISE = re.compile(r"\bRAISE\b(?!\s+(NOTICE|WARNING|INFO|LOG|DEBUG)\b)", re.IGNORECASE)
_DEFINES_FUNCTION = re.compile(r"\bCREATE\s+(OR\s+REPLACE\s+)?FUNCTION\b", re.IGNORECASE)


def _revision_files() -> list[Path]:
    files = sorted(_VERSIONS.glob("*.py"))
    for chain in pack_chains():
        files += sorted(chain.versions.glob("*.py"))
    return [path for path in files if path.name != "__init__.py"]


def _shown(path: Path) -> str:
    return str(path.relative_to(_VERSIONS.parents[1]))


class _Revision:
    def __init__(self, path: Path):
        tree = ast.parse(path.read_text(), filename=str(path))
        self.functions = {
            node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)
        }
        self.constants: dict[str, ast.AST] = {}
        for node in tree.body:
            targets = (
                node.targets if isinstance(node, ast.Assign)
                else [node.target] if isinstance(node, ast.AnnAssign) and node.value else []
            )
            for target in targets:
                if isinstance(target, ast.Name):
                    self.constants[target.id] = node.value

    def reached(self, start: str) -> list[ast.FunctionDef]:
        """``start`` and every function of the file it calls, the refusal
        hook aside."""
        seen: list[str] = []
        todo = [start]
        while todo:
            name = todo.pop()
            if name in seen or name not in self.functions or name == DOWNGRADE_REFUSAL:
                continue
            seen.append(name)
            todo += [
                node.id for node in ast.walk(self.functions[name])
                if isinstance(node, ast.Name) and node.id in self.functions
            ]
        return [self.functions[name] for name in seen]

    def _strings(self, node: ast.AST):
        for inner in ast.walk(node):
            if isinstance(inner, ast.Constant) and isinstance(inner.value, str):
                yield inner.lineno, inner.value
            elif isinstance(inner, ast.Name) and inner.id in self.constants:
                for constant in ast.walk(self.constants[inner.id]):
                    if isinstance(constant, ast.Constant) and isinstance(constant.value, str):
                        yield inner.lineno, constant.value

    def refusals(self) -> list[tuple[str, int]]:
        """(kind, line) of each refusal ``downgrade`` can make."""
        found = []
        for function in self.reached("downgrade"):
            for node in ast.walk(function):
                if isinstance(node, ast.Raise):
                    found.append(("raise", node.lineno))
                elif isinstance(node, ast.Assert):
                    found.append(("assert", node.lineno))
            for line, value in self._strings(function):
                if _SQL_RAISE.search(value) and not _DEFINES_FUNCTION.search(value):
                    found.append(("SQL RAISE", line))
        return sorted(set(found))

    def asks_its_refusal(self) -> bool:
        return any(
            isinstance(node, ast.Name) and node.id == DOWNGRADE_REFUSAL
            for function in self.reached("downgrade")
            for node in ast.walk(function)
        )


@pytest.mark.parametrize("path", _revision_files(), ids=_shown)
def test_every_refusal_a_downgrade_makes_can_be_asked_first(path):
    revision = _Revision(path)
    if "downgrade" not in revision.functions:
        return
    refusals = revision.refusals()
    unaskable = [(kind, line) for kind, line in refusals if kind != "raise"]
    assert not unaskable, (
        f"{_shown(path)} refuses in its downgrade where the runner cannot ask first "
        f"{unaskable}; move the check into {DOWNGRADE_REFUSAL}(bind), which only reads, "
        f"and raise what it returns"
    )
    if refusals:
        assert DOWNGRADE_REFUSAL in revision.functions and revision.asks_its_refusal(), (
            f"{_shown(path)} raises in its downgrade {refusals} with no "
            f"{DOWNGRADE_REFUSAL}(bind) that it calls and the runner can ask first"
        )


def test_the_guard_reads_a_refusal_in_sql_in_a_helper_and_an_assert(tmp_path):
    path = tmp_path / "001_x.py"
    path.write_text(
        '_CHECK = """DO $$ BEGIN RAISE EXCEPTION \'no\'; END $$"""\n'
        "def _guard():\n    op.execute(_CHECK)\n"
        "def _other():\n    assert False\n"
        'def downgrade():\n    _guard()\n    _other()\n    op.execute("DO $$ BEGIN RAISE NOTICE \'fine\'; END $$")\n'
        "def upgrade():\n    raise RuntimeError\n"
    )
    assert _Revision(path).refusals() == [("SQL RAISE", 3), ("assert", 5)]


def test_the_base_revisions_with_a_refusal_are_the_ones_listed():
    defined = sorted(
        path.name for path in _VERSIONS.glob("*.py") if DOWNGRADE_REFUSAL in _Revision(path).functions
    )
    assert defined == sorted(_NOTHING)


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"migration_{name[:3]}", _VERSIONS / name)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("name", sorted(_NOTHING))
def test_a_refusal_only_reads_and_finds_nothing_on_a_clean_database(name, monkeypatch):
    module = _load(name)
    monkeypatch.delenv(getattr(module, "ALLOW_ENV", "UNSET_ALLOW_ENV"), raising=False)
    bind = MagicMock()
    method, value = _NOTHING[name]
    getattr(bind.execute.return_value, method).return_value = value

    assert getattr(module, DOWNGRADE_REFUSAL)(bind) is None

    sent = [" ".join(str(call.args[0]).split()) for call in bind.execute.call_args_list]
    assert sent and all(statement.startswith("SELECT") for statement in sent), sent


@pytest.mark.parametrize("name", sorted(_NOTHING))
def test_the_downgrade_raises_what_its_refusal_says(name, monkeypatch):
    module = _load(name)
    op = MagicMock()
    monkeypatch.setattr(module, "op", op)
    monkeypatch.setattr(module, DOWNGRADE_REFUSAL, lambda bind: "refused for a reason")

    with pytest.raises(RuntimeError, match="^refused for a reason$"):
        module.downgrade()
    # Nothing past the check ran: 018 takes its lock and drops its trigger
    # first, in the transaction the refusal rolls back.
    sent = " ".join(str(call.args[0]) for call in op.execute.call_args_list)
    assert "DELETE" not in sent and "DROP TABLE" not in sent and "DROP COLUMN" not in sent


@pytest.mark.parametrize(
    ("name", "found", "words"),
    [
        ("018_turn_lifecycle_contract.py", True,
         "turn-lifecycle downgrade: superseded attempts have undrained outbox jobs — drain hook_outbox first"),
        ("046_computers.py", True,
         "Cannot downgrade computer folders to workspace sandboxes; restore a compatible database and sandbox backup instead"),
        ("141_shared_workspaces.py", True, "Cannot downgrade while shared workspaces exist; delete them first"),
    ],
)
def test_the_sql_checks_moved_into_hooks_keep_their_words(name, found, words):
    module = _load(name)
    bind = MagicMock()
    bind.execute.return_value.scalar.return_value = found
    assert getattr(module, DOWNGRADE_REFUSAL)(bind) == words
