"""A pack's ``migrations/lineage.py`` only reads.

``python -m src.packs.migrate upgrade`` asks its ``upgrade_refusal`` in a
read-only transaction before any chain moves, so a write fails at run time.
This holds the file to that shape before it ships, off every pack on disk:
the file defines the hook, constants, and helpers the hook calls, and nothing
else runs when it is loaded; its SQL is read as a revision's is
(``test_pack_chains``), and every statement is a SELECT without INTO; and
the connection is used only to execute, never to commit, roll back, change
its options or reach past it to the engine or a raw connection."""

from __future__ import annotations

import ast
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.packs.migrate import UPGRADE_REFUSAL, Lineage, pack_lineages
from tests.unit.migrations.test_pack_chains import _lex, _read, _selects_into

_DOC = Path(__file__).resolve().parents[3] / "src" / "packs" / "MIGRATIONS.md"

#: What a hook reaches on its connection past ``execute`` and reading a
#: result: ending the transaction the runner made read-only, opening another
#: or another connection, or changing the connection's options.
_PAST_EXECUTE = {
    "commit", "rollback", "begin", "begin_nested", "begin_twophase", "close", "invalidate",
    "detach", "execution_options", "engine", "raw_connection", "connection", "connect",
    "dispose", "driver_connection", "dbapi_connection", "exec_driver_sql", "get_transaction",
    "get_nested_transaction",
}


def _literal(node: ast.AST) -> bool:
    """A constant's value as written: a literal, or ``text(<literal>)``."""
    if isinstance(node, ast.Call):
        return (
            isinstance(node.func, ast.Name)
            and node.func.id == "text"
            and len(node.args) == 1
            and not node.keywords
            and _literal(node.args[0])
        )
    try:
        ast.literal_eval(node)
    except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
        return False
    return True


def _called_from(functions: dict[str, ast.FunctionDef], start: str) -> set[str]:
    seen: set[str] = set()
    todo = [start]
    while todo:
        name = todo.pop()
        if name in seen or name not in functions:
            continue
        seen.add(name)
        todo += [
            node.id for node in ast.walk(functions[name])
            if isinstance(node, ast.Name) and node.id in functions
        ]
    return seen


def lineage_problems(source: str) -> list[str]:
    """What in a lineage file's ``source`` is more than a hook that reads."""
    tree = ast.parse(source)
    found: list[str] = []
    functions: dict[str, ast.FunctionDef] = {}
    for index, node in enumerate(tree.body):
        if index == 0 and isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        if isinstance(node, ast.FunctionDef) and not node.decorator_list:
            functions[node.name] = node
            continue
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if all(isinstance(t, ast.Name) for t in targets) and _literal(node.value):
                continue
        found.append(
            f"line {node.lineno} runs or defines more than the hook, its helpers and "
            f"constants: {ast.unparse(node).splitlines()[0][:60]!r}"
        )
    hook = functions.get(UPGRADE_REFUSAL)
    if hook is None:
        found.append(f"defines no {UPGRADE_REFUSAL}(bind)")
    else:
        if len(hook.args.args) != 1 or hook.args.vararg or hook.args.kwonlyargs:
            found.append(f"{UPGRADE_REFUSAL} takes one argument, the connection")
        stray = sorted(set(functions) - _called_from(functions, UPGRADE_REFUSAL))
        if stray:
            found.append(f"defines {', '.join(stray)}, which {UPGRADE_REFUSAL} never calls")
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in _PAST_EXECUTE:
            found.append(
                f"line {node.lineno} reaches .{node.attr}: the hook only executes on the "
                f"connection it is handed and reads the results"
            )
    if any(isinstance(node, ast.Name) and node.id == "op" for node in ast.walk(tree)):
        found.append("uses op: the hook is handed a connection, and no migration runs as it is asked")

    read = _read(source)
    found += read.unread
    for sql in read.sql:
        top, bodies = _lex(sql)
        if bodies:
            found.append("holds a dollar-quoted body, which the check does not read")
        for statement in (s.strip() for s in top.split(";")):
            if not statement:
                continue
            shown = " ".join(statement.split())[:60]
            if not re.match(r"SELECT\b", statement, re.I):
                found.append(f"runs {shown!r}; the hook runs SELECT alone")
            elif _selects_into(statement):
                found.append(f"runs SELECT ... INTO, {shown!r}, which creates a table")
    return found


def test_every_packs_lineage_file_only_reads():
    problems = {
        lineage.name: found
        for lineage in pack_lineages()
        if (found := lineage_problems(lineage.path.read_text()))
    }
    assert not problems, problems


def _docs_example() -> str:
    section = re.search(r"## A database another line built\n(.*?)(?=\n## |\Z)", _DOC.read_text(), re.S)
    return re.search(r"```python\n(.*?)```", section.group(1), re.S).group(1)


def test_the_docs_example_passes_and_the_runner_can_ask_it(tmp_path):
    example = _docs_example()
    assert lineage_problems(example) == []
    path = tmp_path / "notebook" / "migrations" / "lineage.py"
    path.parent.mkdir(parents=True)
    path.write_text(example)
    ask = Lineage(name="notebook", path=path).hook()
    bind = MagicMock()
    bind.execute.return_value.scalar.return_value = None
    assert ask(bind) is None
    bind.execute.return_value.scalar.return_value = "notebook_line_marker"
    assert "the notebook line built this database" in ask(bind)


_HOOK = 'from sqlalchemy import text\n\n\ndef upgrade_refusal(bind):\n    {body}\n'


@pytest.mark.parametrize(
    ("source", "problem"),
    [
        (_HOOK.format(body='bind.execute(text("UPDATE users SET email = NULL"))'), "the hook runs SELECT alone"),
        (_HOOK.format(body='bind.execute(text("SELECT 1; DELETE FROM users"))'), "'DELETE FROM users'"),
        (_HOOK.format(body='bind.execute(text("SELECT * INTO copied FROM users"))'), "SELECT ... INTO"),
        (_HOOK.format(body='bind.execute(text(f"SELECT {bind}"))'), "which the check cannot read"),
        (_HOOK.format(body="bind.exec_driver_sql('SELECT 1')"), "through .exec_driver_sql"),
        (_HOOK.format(body='bind.commit()\n    bind.execute(text("SELECT 1"))'), "reaches .commit"),
        (_HOOK.format(body="bind.rollback()"), "reaches .rollback"),
        (_HOOK.format(body="bind.begin()"), "reaches .begin"),
        (_HOOK.format(body='bind.execution_options(isolation_level="AUTOCOMMIT")'), "reaches .execution_options"),
        (_HOOK.format(body="bind.engine.connect()"), "reaches .engine"),
        (_HOOK.format(body="bind.engine.raw_connection()"), "reaches .raw_connection"),
        ("from sqlalchemy import create_engine\n" + _HOOK.format(body="create_engine('x')"), "imports sqlalchemy.create_engine"),
        ("from src.packs.finance import pack\n" + _HOOK.format(body="return pack"), "imports src.packs.finance.pack"),
        ("import src.packs.finance\n" + _HOOK.format(body="return None"), "imports src.packs.finance"),
        (_HOOK.format(body='bind.execute(text("DO $$ BEGIN PERFORM 1; END $$"))'), "dollar-quoted body"),
        (_HOOK.format(body='op.execute("SELECT 1")'), "uses op"),
        ("from sqlalchemy import text\n", "defines no upgrade_refusal(bind)"),
        (_HOOK.format(body="return None") + "\ndef unused(bind):\n    return 1\n", "defines unused"),
        (_HOOK.format(body="return None") + "\nclass Line:\n    pass\n", "'class Line:'"),
        (_HOOK.format(body="return None") + "\nprint('loaded')\n", "\"print('loaded')\""),
        (_HOOK.format(body="return None") + "\nLINE = open('x').read()\n", "LINE = open"),
        ("import os\n" + _HOOK.format(body="return None"), "imports os"),
        ("import functools\n\n@functools.cache\n" + _HOOK.format(body="return None").split("\n\n\n")[1], "@functools.cache"),
        (_HOOK.format(body="return None").replace("(bind)", "(bind, more)"), "takes one argument"),
    ],
)
def test_the_check_refuses_a_hook_that_could_do_more_than_read(source, problem):
    problems = lineage_problems(source)
    assert any(problem in line for line in problems), problems


def test_the_check_passes_a_hook_with_constants_and_helpers():
    source = (
        '"""The line."""\n\nfrom __future__ import annotations\n\nfrom sqlalchemy import text\n\n'
        '_MARKER = text("SELECT line FROM line_marker")\n'
        '_TABLES = ("line_marker", "line_audit")\n\n'
        "def _present(bind, name):\n"
        '    return bind.execute(text("SELECT to_regclass(:n) IS NOT NULL"), {"n": name}).scalar()\n\n'
        "def upgrade_refusal(bind) -> str | None:\n"
        "    if not all(_present(bind, name) for name in _TABLES):\n"
        "        return None\n"
        "    return f\"built by {bind.execute(_MARKER).scalar()}\"\n"
    )
    assert lineage_problems(source) == []
