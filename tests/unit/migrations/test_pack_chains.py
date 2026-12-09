"""Each pack's migration chain keeps to its own tables, and the base to its own.

Read statically off the revision files, for every pack on disk and for a
fixture pack in a temp root:

1. no base revision after ``BASE_CUT`` names a pack's table in its SQL, and
   ``BASE_CUT`` is the marker revision that changes nothing;
2. a pack declares no table the base chain creates, beyond the tables adopted
   at the cut (``ADOPTED``), and never one ``PACK_FOREIGN_KEYS`` lists;
3. a pack revision creates, alters, drops, indexes or writes only the pack's
   tables, references a base table only through ``PACK_FOREIGN_KEYS``, never
   creates, replaces or drops a function a base revision defines, and
   executes a base function only from a trigger and only one
   ``PACK_BASE_FUNCTIONS`` lists; no two packs define one function;
4. a pack chain is linear, numbered ``0001`` up, each file named for its
   revision;
5. a pack revision's rollback note names the revision below it, or ``base``;
6. every revision sets ``requires_base``, naming a revision the base chain
   has, at or past ``BASE_CUT``.

What the check reads (``src/packs/MIGRATIONS.md`` has the same list, and a
test holds the two equal):

- The SQL a revision passes to ``op.execute`` or a connection's
  ``execute``: a string literal, ``text(<literal>)``, or a name the file binds
  only to literals or to a tuple or list of them, a ``for`` over such a name
  included. Any other argument fails.
- A revision imports only ``op`` from ``alembic``, ``text`` from
  ``sqlalchemy`` (or ``sqlalchemy`` itself, used only for ``text``), and
  ``__future__``. It calls no ``op`` method but ``execute`` and ``get_bind``,
  reaches no raw connection or cursor, and calls none of ``exec``, ``eval``,
  ``compile``, ``open``, ``getattr`` or ``__import__``.
- Each statement is one of: ``CREATE``, ``ALTER`` or ``DROP`` of a
  ``TABLE``, ``INDEX``, ``TRIGGER`` or ``FUNCTION``; ``INSERT``, ``UPDATE``,
  ``DELETE``, ``TRUNCATE``, ``MERGE``; ``COMMENT ON`` a table, column or
  index; ``SELECT`` without ``INTO``; ``WITH``; ``DO``; and ``SET`` of
  ``lock_timeout`` or ``statement_timeout``. Views, sequences, types,
  extensions, grants, policies, rules, ``COPY``, ``LOCK``, ``SET SCHEMA`` and
  every other statement fail, in a function's or ``DO`` block's body too,
  where dynamic ``EXECUTE`` fails as well.
- Table names are read after each of those verbs and after ``REFERENCES``,
  ``INHERITS``, ``PARTITION OF``, ``ATTACH PARTITION``, ``DETACH PARTITION``
  and ``RENAME TO``, in any case, with or without ``public.`` and quotes. A
  name it cannot read, such as a placeholder or a ``format`` argument, fails.
- An index is dropped, altered or commented on, and a function dropped or
  altered, only where the pack's own chain creates it.

What it does not follow:

- ``CASCADE`` on ``DROP TABLE`` or ``TRUNCATE`` reaches whatever depends on
  the pack's tables.
- A function the SQL calls runs what its body says, which is read only where
  the pack's chain defines that function.
- A name is read as written: the check does not follow ``search_path``, so a
  function that sets it with ``set_config`` is not seen.
"""

from __future__ import annotations

import ast
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

import pytest

from src.packs import pack_tables
from src.packs.migrate import BASE_CHAIN, Chain, new_revision, pack_chain, pack_chains
from src.server.contracts.pack_schema import (
    BASE_CUT,
    PACK_BASE_FUNCTIONS,
    PACK_FOREIGN_KEYS,
)
from tests.unit.migrations import pack_fixture

#: The tables each pack declares that base revisions before the cut create:
#: the tables adopted at the cut. It only shrinks; a pack's new table is
#: created by the pack's own chain, never by the base.
ADOPTED: dict[str, frozenset[str]] = {
    "finance": frozenset(
        {
            "chart_annotations",
            "market_insights",
            "market_watch_targets",
            "order_attempts",
            "trading_permission_events",
            "trading_permissions",
            "user_portfolios",
            "watchlist_items",
            "watchlists",
        }
    ),
}

# --- reading SQL ---------------------------------------------------------------

_NAME = r'(?:"?public"?\.)?(?:"?([A-Za-z_]\w*)"?|(\{[^}]*\}|%\(?\w*\)?[sI]|:\w+))'

#: What changes a table, each the words that lead to its name.
_CHANGES = {
    "creates": r"\bCREATE\s+(?:UNLOGGED\s+|TEMP(?:ORARY)?\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?",
    "alters": r"\bALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:ONLY\s+)?",
    "drops": r"\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?",
    "indexes": r"\bCREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?:(?!ON\b)\S+\s+)?ON\s+(?:ONLY\s+)?",
    "triggers": r"\b(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?|DROP\s+|ALTER\s+)TRIGGER\b"
    r"[^;]*?\bON\s+",
    "inserts": r"\bINSERT\s+INTO\s+",
    "deletes": r"\bDELETE\s+FROM\s+(?:ONLY\s+)?",
    "truncates": r"\bTRUNCATE\s+(?:TABLE\s+)?(?:ONLY\s+)?",
    "merges": r"\bMERGE\s+INTO\s+(?:ONLY\s+)?",
    "comments": r"\bCOMMENT\s+ON\s+(?:TABLE|COLUMN)\s+",
    "inherits": r"\bINHERITS\s*\(\s*",
    "partitions": r"\bPARTITION\s+OF\s+",
    "attaches": r"\b(?:ATTACH|DETACH)\s+PARTITION\s+",
    "renames into": r"\bALTER\s+TABLE\b[^;]*?\bRENAME\s+TO\s+",
}
#: The verbs whose name may be followed by more, comma-separated.
_LISTS = {"drops", "truncates", "inherits"}
_UPDATE = re.compile(r"\bUPDATE\s+(?:ONLY\s+)?" + _NAME + r"\s+(?:(?:AS\s+)?\w+\s+)?SET\b", re.I)
_REFERENCES = re.compile(r"\bREFERENCES\s+" + _NAME + r"\s*(?:\(\s*\"?(\w+)\"?)?", re.I)
_FUNCTION = re.compile(
    r"\b(CREATE\s+(?:OR\s+REPLACE\s+)?|DROP\s+|ALTER\s+)FUNCTION\s+(?:IF\s+EXISTS\s+)?" + _NAME,
    re.I,
)
_ARGS = r"\s*(?:\([^)]*\))?"
_EXECUTES = re.compile(r"\bEXECUTE\s+(?:FUNCTION|PROCEDURE)\s+" + _NAME, re.I)
#: What names an index, by the words that lead to its name.
_INDEX_USES = {
    "drops the index": r"\bDROP\s+INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+EXISTS\s+)?",
    "alters the index": r"\bALTER\s+INDEX\s+(?:IF\s+EXISTS\s+)?",
    "comments on the index": r"\bCOMMENT\s+ON\s+INDEX\s+",
}
_CREATES_INDEX = re.compile(
    r"\bCREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+NOT\s+EXISTS\s+)?"
    + _NAME
    + r"\s+ON\b",
    re.I,
)
_RENAMES_INDEX = re.compile(
    r"\bALTER\s+INDEX\s+(?:IF\s+EXISTS\s+)?\S+\s+RENAME\s+TO\s+" + _NAME, re.I
)

#: The statements a pack revision may run, each matched at its start.
_KINDS = re.compile(
    r"(?:CREATE\s+(?:UNLOGGED\s+|TEMP(?:ORARY)?\s+)?TABLE"
    r"|CREATE\s+(?:UNIQUE\s+)?INDEX"
    r"|CREATE\s+(?:OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER"
    r"|CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION"
    r"|(?:ALTER|DROP)\s+(?:TABLE|INDEX|TRIGGER|FUNCTION)"
    r"|INSERT\s+INTO|UPDATE|DELETE\s+FROM|TRUNCATE|MERGE\s+INTO"
    r"|COMMENT\s+ON\s+(?:TABLE|COLUMN|INDEX)"
    r"|SELECT|WITH|DO"
    r"|SET\s+(?:LOCAL\s+)?(?:lock_timeout|statement_timeout))\b",
    re.I,
)
_VIEW = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP(?:ORARY)?\s+)?(?:RECURSIVE\s+)?(?:MATERIALIZED\s+)?VIEW\b",
    re.I,
)
#: Where a statement starts inside a function's or DO block's body, and the
#: verbs read there; DML in a body is read by the table patterns.
_BODY_STATEMENT = re.compile(
    r"(?:^|;|\b(?:BEGIN|THEN|ELSE|LOOP)\b)\s*"
    r"(?=(?:CREATE|ALTER|DROP|GRANT|REVOKE|COPY|LOCK|VACUUM|CLUSTER|REINDEX|REFRESH"
    r"|IMPORT|COMMENT|SECURITY|SET|RESET|ANALYZE)\b)",
    re.I,
)
_DYNAMIC = re.compile(r"\bEXECUTE\b(?!\s+(?:FUNCTION|PROCEDURE)\b)", re.I)
_DOLLAR = re.compile(r"\$([A-Za-z_]\w*)?\$")

_DO_INSTEAD = (
    "a pack revision keeps to the statements src/packs/MIGRATIONS.md lists under "
    "'What the check reads'"
)


def _lex(sql: str) -> tuple[str, list[str]]:
    """``sql`` with its comments dropped, its string contents blanked and each
    dollar-quoted body cut out, and those bodies, read the same way, apart."""
    out: list[str] = []
    bodies: list[str] = []
    i = 0
    while i < len(sql):
        c = sql[i]
        if sql.startswith("--", i):
            end = sql.find("\n", i)
            i = len(sql) if end < 0 else end
            out.append(" ")
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = len(sql) if end < 0 else end + 2
            out.append(" ")
        elif c == "'":
            end = i + 1
            while (end := sql.find("'", end)) >= 0 and sql.startswith("''", end):
                end += 2
            i = len(sql) if end < 0 else end + 1
            out.append("''")
        elif c == "$" and (tag := _DOLLAR.match(sql, i)) and not (i and re.match(r"\w", sql[i - 1])):
            end = sql.find(tag.group(0), tag.end())
            end = len(sql) if end < 0 else end
            inner, nested = _lex(sql[tag.end() : end])
            bodies += [inner, *nested]
            i = end + len(tag.group(0))
            out.append(" $$ ")
        else:
            out.append(c)
            i += 1
    return "".join(out), bodies


def _selects_into(statement: str) -> bool:
    return any(
        not re.search(r"\b(?:INSERT|MERGE)\s*$", statement[: m.start()], re.I)
        for m in re.finditer(r"\bINTO\b", statement, re.I)
    )


def _statement_problems(sql: str) -> list[str]:
    found = []
    top, bodies = _lex(sql)
    for statement in (s.strip() for s in top.split(";")):
        if not statement:
            continue
        shown = " ".join(statement.split())[:70]
        if _VIEW.match(statement):
            found.append(
                f"creates a view, {shown!r}: what a view reads is not followed, so a pack "
                f"keeps tables and no views"
            )
        elif not _KINDS.match(statement):
            found.append(f"runs a statement the check does not read, {shown!r}; {_DO_INSTEAD}")
        elif re.match(r"(?:SELECT|WITH)\b", statement, re.I) and _selects_into(statement):
            found.append(
                f"runs SELECT ... INTO, {shown!r}, which creates a table; write CREATE TABLE "
                f"<the pack's table> AS SELECT"
            )
    for body in bodies:
        if _DYNAMIC.search(body):
            found.append(
                "runs dynamic SQL (EXECUTE) in a function's or DO block's body, which the "
                "check cannot read; write each statement out"
            )
        for start in _BODY_STATEMENT.finditer(body):
            statement = body[start.end() :]
            if _VIEW.match(statement) or not _KINDS.match(statement):
                shown = " ".join(statement.split(";", 1)[0].split())[:70]
                found.append(
                    f"runs a statement the check does not read in a function's or DO block's "
                    f"body, {shown!r}; {_DO_INSTEAD}"
                )
    if re.search(r"\bSET\s+SCHEMA\b", " ".join([top, *bodies]), re.I):
        found.append("moves an object with SET SCHEMA, out of the schema every chain keeps to")
    return found


def _names(sql: str, lead: str, *, listed: bool = False) -> Iterable[tuple[str | None, str]]:
    """Each name ``lead`` leads to in ``sql`` (None where it cannot be read),
    with the text that led to it."""
    for match in re.finditer(lead, sql, re.I):
        named = re.match(_NAME, sql[match.end() :])
        if named is None or named.group(2) is not None:
            yield None, match.group(0)
            continue
        yield named.group(1).lower(), match.group(0)
        rest = sql[match.end() + named.end() :]
        while listed and (more := re.match(_ARGS + r"\s*,\s*(?:ONLY\s+)?" + _NAME, rest)):
            yield (more.group(1).lower() if more.group(1) else None), match.group(0)
            rest = rest[more.end() :]


# --- reading a revision ---------------------------------------------------------

_OP_METHODS = {"execute", "get_bind"}
#: Attributes that reach the database past ``execute``.
_RAW = {
    "exec_driver_sql", "executemany", "cursor", "connection", "driver_connection",
    "dbapi_connection", "copy", "copy_expert", "copy_from", "callproc",
}
_BUILTINS = {
    "exec", "eval", "compile", "open", "__import__", "getattr", "setattr", "globals",
    "locals", "vars", "__builtins__",
}


@dataclass
class _Revision:
    """What a revision's source runs as SQL, and what in it the check cannot
    read."""

    sql: list[str] = field(default_factory=list)
    unread: list[str] = field(default_factory=list)


def _read(source: str) -> _Revision:
    tree = ast.parse(source)
    parent = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    read = _Revision()
    sa_names: set[str] = set()
    text_names: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "sqlalchemy":
                    sa_names.add(alias.asname or alias.name)
                else:
                    read.unread.append(_import_refusal(alias.name))
        elif isinstance(node, ast.ImportFrom):
            module = "." * node.level + (node.module or "")
            for alias in node.names:
                if module == "__future__":
                    continue
                if module == "alembic" and alias.name == "op" and alias.asname is None:
                    continue
                if module == "sqlalchemy" and alias.name == "text":
                    text_names.add(alias.asname or alias.name)
                    continue
                read.unread.append(_import_refusal(f"{module}.{alias.name}"))

    bindings: dict[str, list[tuple[str, ast.AST | None]]] = defaultdict(list)
    direct_targets = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    bindings[target.id].append(("value", node.value))
                    direct_targets.add(target)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.value is not None:
                bindings[node.target.id].append(("value", node.value))
            direct_targets.add(node.target)
        elif isinstance(node, (ast.For, ast.AsyncFor)) and isinstance(node.target, ast.Name):
            bindings[node.target.id].append(("each", node.iter))
            direct_targets.add(node.target)
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            if node not in direct_targets:
                bindings[node.id].append(("other", None))
        elif isinstance(node, ast.arg):
            bindings[node.arg].append(("other", None))
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            bindings[node.name].append(("other", None))
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bindings[(alias.asname or alias.name).split(".")[0]].append(("other", None))
        elif isinstance(node, ast.ExceptHandler) and node.name:
            bindings[node.name].append(("other", None))

    def is_text(func: ast.AST) -> bool:
        return (isinstance(func, ast.Name) and func.id in text_names) or (
            isinstance(func, ast.Attribute)
            and func.attr == "text"
            and isinstance(func.value, ast.Name)
            and func.value.id in sa_names
        )

    def literals(node: ast.AST, seen: frozenset[str] = frozenset()) -> list[str] | None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return [node.value]
        if isinstance(node, (ast.Tuple, ast.List)):
            parts = [literals(element, seen) for element in node.elts]
            return None if any(p is None for p in parts) else [s for p in parts for s in p]
        if isinstance(node, ast.Call) and is_text(node.func) and len(node.args) == 1:
            return literals(node.args[0], seen)
        if isinstance(node, ast.Name) and node.id not in seen and bindings.get(node.id):
            found = []
            for how, value in bindings[node.id]:
                part = None if how == "other" else literals(value, seen | {node.id})
                if part is None:
                    return None
                found += part
            return found
        return None

    def take(node: ast.AST | None, what: str) -> None:
        sql = literals(node) if node is not None else None
        if sql is None:
            shown = ast.unparse(node)[:60] if node is not None else "nothing"
            read.unread.append(
                f"{what} is given {shown!r}, which the check cannot read; pass a string "
                f"literal, text(<literal>), or a name bound only to literals"
            )
        else:
            read.sql += sql

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Attribute) and func.attr == "execute":
                first = node.args[0] if node.args else next(
                    (k.value for k in node.keywords if k.arg in {"sqltext", "statement"}), None
                )
                receiver = "op" if isinstance(func.value, ast.Name) and func.value.id == "op" else ""
                take(first, f"{receiver or 'a connection'}.execute")
            elif is_text(func):
                take(node.args[0] if len(node.args) == 1 else None, "text()")
            elif isinstance(func, ast.Name) and func.id in _BUILTINS:
                read.unread.append(f"calls {func.id}(), which can bring SQL from outside the file")
        elif isinstance(node, ast.Attribute) and node.attr in _RAW:
            read.unread.append(
                f"reaches the database through .{node.attr}, which the check does not read; "
                f"run SQL through op.execute"
            )
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            up = parent.get(node)
            called = isinstance(up, ast.Attribute) and isinstance(parent.get(up), ast.Call) and (
                parent[up].func is up
            )
            if node.id == "op":
                if not isinstance(up, ast.Attribute):
                    read.unread.append("uses op other than as op.execute(...) or op.get_bind()")
                elif up.attr not in _OP_METHODS or not called:
                    read.unread.append(
                        f"calls op.{up.attr}: this codebase writes migrations as raw SQL through "
                        f"op.execute, the one op method the check reads (with op.get_bind)"
                    )
            elif node.id in sa_names:
                if not (isinstance(up, ast.Attribute) and up.attr == "text" and called):
                    shown = f"sqlalchemy.{up.attr}" if isinstance(up, ast.Attribute) else "sqlalchemy"
                    read.unread.append(
                        f"uses {shown}, a SQLAlchemy construct the check does not read; write "
                        f"the SQL out in op.execute"
                    )
            elif node.id in text_names and not (isinstance(up, ast.Call) and up.func is node):
                read.unread.append("uses text other than as text(<literal>)")
            elif node.id in _BUILTINS and not (isinstance(up, ast.Call) and up.func is node):
                read.unread.append(f"uses {node.id}, which can bring SQL from outside the file")
    return read


def _import_refusal(name: str) -> str:
    return (
        f"imports {name}: a revision imports only op from alembic, text from sqlalchemy and "
        f"__future__, so all of its SQL is in its own file"
    )


@cache
def _base_texts() -> tuple[str, ...]:
    script = BASE_CHAIN.script()
    return tuple(Path(script.get_revision(rev).path).read_text() for rev in BASE_CHAIN.order())


@cache
def base_tables() -> frozenset[str]:
    """Every table a base revision creates, read off its whole text."""
    lead = r"\bCREATE\s+(?:UNLOGGED\s+|TEMP(?:ORARY)?\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?!IF\b)"
    return frozenset(
        name for text in _base_texts() for name, _ in _names(text, lead) if name is not None
    )


@cache
def base_functions() -> frozenset[str]:
    """Every function a base revision defines, and those a pack may call."""
    lead = r"\bCREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+"
    defined = {name for text in _base_texts() for name, _ in _names(text, lead) if name}
    return frozenset(defined | set(PACK_BASE_FUNCTIONS))


def _sql_of(sources: Iterable[str]) -> str:
    return "\n;\n".join(s for source in sources for s in _read(source).sql)


def created_functions(sources: Iterable[str]) -> set[str]:
    return {
        m.group(2).lower()
        for m in _FUNCTION.finditer(_sql_of(sources))
        if m.group(2) and m.group(1).upper().startswith("CREATE")
    }


def created_indexes(sources: Iterable[str]) -> set[str]:
    sql = _sql_of(sources)
    return {
        m.group(1).lower()
        for pattern in (_CREATES_INDEX, _RENAMES_INDEX)
        for m in pattern.finditer(sql)
        if m.group(1)
    }


def violations(
    source: str,
    own: set[str],
    own_functions: Iterable[str] = (),
    own_indexes: Iterable[str] = (),
) -> list[str]:
    """What a pack revision's ``source`` does outside the pack's tables
    ``own``, or does that the check cannot read; ``own_functions`` and
    ``own_indexes`` are what the pack's chain creates."""
    read = _read(source)
    found = list(read.unread)
    sql = "\n;\n".join(read.sql)
    keys = set(PACK_FOREIGN_KEYS)
    own_functions, own_indexes = set(own_functions), set(own_indexes)
    found += _statement_problems(sql)

    for verb, lead in _CHANGES.items():
        for table, led in _names(sql, lead, listed=verb in _LISTS):
            if table is None:
                found.append(f"{verb} a table whose name the check cannot read: {led!r}")
            elif table not in own:
                found.append(f"{verb} {table}, which is not the pack's")
    for match in _UPDATE.finditer(sql):
        if match.group(2) is not None:
            found.append(f"updates a table whose name the check cannot read: {match.group(0)!r}")
        elif match.group(1).lower() not in own:
            found.append(f"updates {match.group(1).lower()}, which is not the pack's")
    for match in _REFERENCES.finditer(sql):
        table = (match.group(1) or "").lower()
        if match.group(2) is not None:
            found.append(f"references a table whose name the check cannot read: {match.group(0)!r}")
        elif table not in own and (table, (match.group(3) or "").lower()) not in keys:
            found.append(
                f"references {table}({match.group(3) or '?'}), which is not on PACK_FOREIGN_KEYS"
            )
    for verb, lead in _INDEX_USES.items():
        for index, led in _names(sql, lead, listed=verb == "drops the index"):
            if index is None or index not in own_indexes:
                found.append(
                    f"{verb} {index or repr(led)}, which this pack's chain does not create"
                )
    for match in _FUNCTION.finditer(sql):
        creates = match.group(1).upper().startswith("CREATE")
        names = [match.group(2)]
        rest = sql[match.end() :]
        while not creates and (more := re.match(_ARGS + r"\s*,\s*" + _NAME, rest)):
            names.append(more.group(1))
            rest = rest[more.end() :]
        for name in names:
            if name is None:
                found.append(f"defines a function whose name the check cannot read: {match.group(0)!r}")
            elif name.lower() in base_functions():
                found.append(
                    f"creates, replaces or drops the base function {name.lower()}; a pack calls a "
                    f"base function only from a trigger, and only one PACK_BASE_FUNCTIONS lists"
                )
            elif not creates and name.lower() not in own_functions:
                found.append(f"drops or alters {name.lower()}, which this pack's chain does not create")
    for match in _EXECUTES.finditer(sql):
        name = (match.group(1) or "").lower()
        if name not in PACK_BASE_FUNCTIONS and name not in own_functions:
            found.append(
                f"executes {name or repr(match.group(0))}, which is neither the pack's nor on "
                f"PACK_BASE_FUNCTIONS"
            )
    return found


# --- the packs under test ----------------------------------------------------------


@dataclass(frozen=True)
class PackUnderTest:
    chain: Chain
    tables: tuple[str, ...]

    @property
    def name(self) -> str:
        return self.chain.name

    def sources(self) -> dict[str, Path]:
        return {
            script.revision: Path(script.path) for script in self.chain.script().walk_revisions()
        }

    def texts(self) -> dict[str, str]:
        return {revision: path.read_text() for revision, path in self.sources().items()}


def _on_disk() -> list[PackUnderTest]:
    tables = pack_tables()
    return [PackUnderTest(chain, tuple(tables.get(chain.name, ()))) for chain in pack_chains()]


@pytest.fixture
def fixture_pack(tmp_path) -> PackUnderTest:
    folder = pack_fixture.write_pack(tmp_path)
    return PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)


def _every_pack(fixture_pack: PackUnderTest) -> list[PackUnderTest]:
    return [*_on_disk(), fixture_pack]


def chain_violations(pack: PackUnderTest) -> dict[str, list[str]]:
    texts = pack.texts()
    functions = created_functions(texts.values())
    indexes = created_indexes(texts.values())
    return {
        f"{pack.name} {revision}": problems
        for revision, text in texts.items()
        if (problems := violations(text, set(pack.tables), functions, indexes))
    }


# --- 1. the base names no pack's table after the cut, and the cut is the marker -------


def base_revisions_naming(paths: Mapping[str, Path], tables: set[str]) -> list[str]:
    """Each base revision whose SQL, its string literals, names one of
    ``tables``, in any case; its docstrings and comments are prose."""
    found = []
    for revision, path in paths.items():
        sql = _sql_text(path.read_text())
        found += [
            f"base {revision} names {table}"
            for table in sorted(tables)
            if re.search(rf"\b{re.escape(table)}\b", sql, re.I)
        ]
    return found


def _sql_text(source: str) -> str:
    """Every string literal of a base revision but its docstrings, an
    f-string's values shown as ``{...}``."""
    tree = ast.parse(source)
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    inside_fstrings = {
        id(part) for node in ast.walk(tree) if isinstance(node, ast.JoinedStr) for part in node.values
    }
    texts = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            texts.append(
                "".join(part.value if isinstance(part, ast.Constant) else "{...}" for part in node.values)
            )
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in docstrings
            and id(node) not in inside_fstrings
        ):
            texts.append(node.value)
    return "\n;\n".join(texts)


def _base_after_cut() -> dict[str, Path]:
    order = BASE_CHAIN.order()
    script = BASE_CHAIN.script()
    return {
        revision: Path(script.get_revision(revision).path)
        for revision in order[order.index(BASE_CUT) + 1 :]
    }


def test_no_base_revision_after_the_cut_names_a_packs_table(fixture_pack):
    tables = {table for pack in _every_pack(fixture_pack) for table in pack.tables}
    assert tables >= set(pack_fixture.TABLES)
    assert not base_revisions_naming(_base_after_cut(), tables)


def test_the_cut_scan_finds_a_base_revision_naming_a_packs_table(tmp_path):
    later = tmp_path / "158_touch.py"
    later.write_text('op.execute("ALTER TABLE notebook_entries ADD COLUMN x int")\n')
    clean = tmp_path / "159_other.py"
    clean.write_text('op.execute("ALTER TABLE notebook_entries_archive ADD COLUMN x int")\n')
    assert base_revisions_naming({"158": later, "159": clean}, {"notebook_entries"}) == [
        "base 158 names notebook_entries"
    ]


def test_the_cut_scan_reads_sql_in_any_case_and_not_prose(tmp_path):
    prose = tmp_path / "159_prose.py"
    prose.write_text(
        '"""Migration 159: each user keeps notes."""\n\n'
        "# notes are the users' own\n"
        'op.execute("ALTER TABLE users ADD COLUMN x int")\n'
    )
    shouting = tmp_path / "160_upper.py"
    shouting.write_text('op.execute("ALTER TABLE NOTES ADD COLUMN x int")\n')
    assert base_revisions_naming({"159": prose, "160": shouting}, {"notes"}) == [
        "base 160 names notes"
    ]


def cut_marker_problems(path: Path) -> list[str]:
    """Why the revision at ``path`` is not the cut's marker: named for it,
    with an ``upgrade`` and a ``downgrade`` that run nothing."""
    problems = []
    if not path.name.endswith("_pack_chains.py"):
        problems.append(f"{path.name} is not the marker, *_pack_chains.py")
    functions = {
        node.name: node for node in ast.parse(path.read_text()).body if isinstance(node, ast.FunctionDef)
    }
    for name in ("upgrade", "downgrade"):
        body = functions[name].body if name in functions else None
        if body is None or not all(
            isinstance(s, ast.Pass)
            or (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant))
            for s in body
        ):
            problems.append(f"{path.name}'s {name} runs something, or is missing")
    return problems


def test_the_cut_is_the_marker_revision():
    assert BASE_CUT in BASE_CHAIN.order()
    assert cut_marker_problems(Path(BASE_CHAIN.script().get_revision(BASE_CUT).path)) == []


def test_a_cut_on_another_revision_is_found(tmp_path):
    misnamed = tmp_path / "158_drive_memos.py"
    misnamed.write_text("def upgrade():\n    pass\n\n\ndef downgrade():\n    pass\n")
    working = tmp_path / "159_pack_chains.py"
    working.write_text(
        'def upgrade():\n    """Nothing."""\n    op.execute("SELECT 1")\n\n\ndef downgrade():\n    pass\n'
    )
    assert cut_marker_problems(misnamed) == ["158_drive_memos.py is not the marker, *_pack_chains.py"]
    assert cut_marker_problems(working) == ["159_pack_chains.py's upgrade runs something, or is missing"]


# --- 2. a pack declares no base table ------------------------------------------------


def claim_problems(pack: str, tables: Iterable[str]) -> list[str]:
    keys = {table for table, _ in PACK_FOREIGN_KEYS}
    adopted = ADOPTED.get(pack, frozenset())
    reason = (
        "a pack's revisions change its own tables, and a base table is referenced through "
        "PACK_FOREIGN_KEYS (src/server/contracts/pack_schema.py), never declared in "
        "ServerPart.tables"
    )
    return [
        f"{pack} declares {table}, which the base chain creates: {reason}"
        for table in tables
        if table in keys or (table in base_tables() and table not in adopted)
    ]


def test_no_pack_declares_a_base_table(fixture_pack):
    found = {p.name: x for p in _every_pack(fixture_pack) if (x := claim_problems(p.name, p.tables))}
    assert not found, found


@pytest.mark.parametrize("table", ["users", "automations", "workspaces"])
def test_a_pack_declaring_a_base_table_is_refused(table):
    assert table in base_tables()
    assert claim_problems(pack_fixture.NAME, (*pack_fixture.TABLES, table)) == [
        f"{pack_fixture.NAME} declares {table}, which the base chain creates: a pack's "
        f"revisions change its own tables, and a base table is referenced through "
        f"PACK_FOREIGN_KEYS (src/server/contracts/pack_schema.py), never declared in "
        f"ServerPart.tables"
    ]


def test_a_foreign_key_table_is_never_a_packs_even_adopted(monkeypatch):
    monkeypatch.setitem(ADOPTED, pack_fixture.NAME, frozenset({"users"}))
    assert claim_problems(pack_fixture.NAME, ("users",))


def stale_adoptions(
    adopted: Mapping[str, frozenset[str]], declared: Mapping[str, Iterable[str]]
) -> dict[str, list[str]]:
    """The tables of ``adopted`` their pack does not declare, whose rows go."""
    return {
        pack: sorted(gone)
        for pack, tables in adopted.items()
        if (gone := tables - set(declared.get(pack, ())))
    }


def test_every_adopted_table_is_still_declared_and_the_bases():
    stale = stale_adoptions(ADOPTED, pack_tables())
    assert not stale, f"ADOPTED lists tables their pack does not declare: {stale}"
    assert all(tables <= base_tables() for tables in ADOPTED.values())


def test_a_stale_adoption_is_found():
    adopted = {"finance": frozenset({"watchlists", "user_portfolios"}), "gone": frozenset({"x"})}
    declared = {"finance": ("watchlists",)}
    assert stale_adoptions(adopted, declared) == {"finance": ["user_portfolios"], "gone": ["x"]}


# --- 3. a pack revision keeps to its own tables -----------------------------------


def test_every_pack_revision_keeps_to_its_own_tables(fixture_pack):
    found = {}
    for pack in _every_pack(fixture_pack):
        found |= chain_violations(pack)
    assert not found, found


_OWN = {"notebook_entries"}


def _executing(sql: str) -> str:
    return f"from alembic import op\n\n\ndef upgrade():\n    op.execute({sql!r})\n"


def _running(body: str) -> str:
    return (
        "from alembic import op\nimport sqlalchemy as sa\nfrom sqlalchemy import text\n\n\n"
        f"def upgrade():\n{body}\n"
    )


@pytest.mark.parametrize(
    "sql, problem",
    [
        ("ALTER TABLE users ADD COLUMN notes text", "alters users"),
        ("ALTER TABLE IF EXISTS ONLY public.users DROP COLUMN x", "alters users"),
        ("alter table Users add x int", "alters users"),
        ("CREATE TABLE IF NOT EXISTS workspaces_extra (id int)", "creates workspaces_extra"),
        ("DROP TABLE notebook_entries, automations", "drops automations"),
        ("CREATE UNIQUE INDEX CONCURRENTLY ix ON users (email)", "indexes users"),
        ("INSERT INTO users (user_id) VALUES ('x')", "inserts users"),
        ("UPDATE users u SET name = 'x'", "updates users"),
        ("DELETE FROM workspaces WHERE true", "deletes workspaces"),
        ("TRUNCATE conversation_threads", "truncates conversation_threads"),
        ("TRUNCATE notebook_entries, ONLY users", "truncates users"),
        ("MERGE INTO users u USING notebook_entries n ON true WHEN MATCHED THEN DELETE", "merges users"),
        ("CREATE TABLE notebook_entries () INHERITS (notebook_entries, users)", "inherits users"),
        ("CREATE TABLE notebook_entries PARTITION OF users FOR VALUES IN (1)", "partitions users"),
        ("ALTER TABLE notebook_entries ATTACH PARTITION users FOR VALUES IN (1)", "attaches users"),
        ("ALTER TABLE notebook_entries RENAME TO users_v2", "renames into users_v2"),
        ("CREATE TRIGGER t BEFORE UPDATE ON users FOR EACH ROW EXECUTE FUNCTION f()", "triggers users"),
        ("ALTER TRIGGER trg ON users RENAME TO x", "triggers users"),
        (
            "CREATE TABLE notebook_entries (a uuid REFERENCES automations (automation_id))",
            "references automations(automation_id)",
        ),
        (
            "CREATE TABLE notebook_entries (a text REFERENCES users (email))",
            "references users(email)",
        ),
        (
            "CREATE OR REPLACE FUNCTION update_updated_at_column() RETURNS trigger AS $$ $$",
            "the base function update_updated_at_column",
        ),
        ("DROP FUNCTION IF EXISTS update_updated_at_column()", "the base function"),
        (
            "CREATE OR REPLACE FUNCTION jsonb_deep_merge(a jsonb, b jsonb) RETURNS jsonb "
            "AS $$ SELECT a || b $$ LANGUAGE sql",
            "the base function jsonb_deep_merge",
        ),
        ("DROP FUNCTION notebook_touch(), update_updated_at_column()", "the base function"),
        ("DROP FUNCTION some_other_packs_fn()", "drops or alters some_other_packs_fn"),
        (
            "CREATE TRIGGER t BEFORE UPDATE ON notebook_entries FOR EACH ROW "
            "EXECUTE FUNCTION some_base_helper()",
            "executes some_base_helper",
        ),
        ("DROP INDEX IF EXISTS public.idx_users_email", "drops the index idx_users_email"),
        ("DROP INDEX idx_notebook_entries_user, idx_users_email", "drops the index idx_users_email"),
        ("ALTER INDEX idx_users RENAME TO y", "alters the index idx_users"),
        ("COMMENT ON INDEX idx_users IS 'x'", "comments on the index idx_users"),
        ("CREATE VIEW v AS SELECT * FROM users", "creates a view"),
        ("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT 1", "creates a view"),
        ("SELECT * INTO users_copy FROM users", "SELECT ... INTO"),
        ("ALTER TABLE notebook_entries SET SCHEMA other", "SET SCHEMA"),
        ("CREATE RULE r AS ON INSERT TO users DO INSTEAD NOTHING", "does not read"),
        ("GRANT SELECT ON users TO public", "does not read"),
        ("CREATE POLICY p ON users USING (true)", "does not read"),
        ("ALTER SEQUENCE users_id_seq RESTART", "does not read"),
        ("COPY users FROM '/tmp/x'", "does not read"),
        ("DO $$ BEGIN GRANT SELECT ON users TO public; END $$", "body"),
        ("DO $$ BEGIN EXECUTE 'ALTER TABLE ' || 'users'; END $$", "dynamic SQL"),
    ],
)
def test_the_check_refuses_a_revision_outside_its_tables(sql, problem):
    found = violations(_executing(sql), _OWN, own_indexes={"idx_notebook_entries_user"})
    assert any(problem in line for line in found), found


@pytest.mark.parametrize(
    "body, problem",
    [
        ('    t = "users"\n    op.execute(f"ALTER TABLE {t} ADD x int")', "cannot read"),
        ('    op.execute("ALTER TABLE " + name + " ADD x int")', "cannot read"),
        ('    op.execute("ALTER TABLE {} ADD x".format("users"))', "cannot read"),
        ('    op.execute(open("x.sql").read())', "cannot read"),
        ("    op.execute(b'ALTER TABLE users ADD x int'.decode())", "cannot read"),
        ('    op.execute(__doc__ or "")', "cannot read"),
        ('    op.get_bind().execute(text(SQL))\n    SQL = "x" + y', "cannot read"),
        ('    for t in ("a", t2):\n        op.execute(t)', "cannot read"),
        ('    from mod import SQL\n    op.execute(SQL)', "imports mod.SQL"),
        ('    from .sql import SQL', "imports .sql.SQL"),
        ('    import src.packs.finance', "imports src.packs.finance"),
        ('    op.add_column("notebook_entries", sa.Column("x", sa.Integer))', "op.add_column"),
        ('    op.create_table("notebook_entries")', "op.create_table"),
        ('    op.drop_index("idx_users_email")', "op.drop_index"),
        ('    op.rename_table("notebook_entries", "users_old")', "op.rename_table"),
        ('    with op.batch_alter_table("users") as b:\n        pass', "op.batch_alter_table"),
        ('    run = op.execute\n    run("ALTER TABLE users ADD x int")', "op.execute"),
        ('    t = sa.table("users", sa.column("name"))', "sqlalchemy.table"),
        ('    sa.Table("users", None)', "sqlalchemy.Table"),
        ('    sa.ForeignKey("automations.automation_id")', "sqlalchemy.ForeignKey"),
        ('    op.get_bind().exec_driver_sql("ALTER TABLE users ADD x int")', ".exec_driver_sql"),
        ('    getattr(op, "create_table")("users")', "getattr"),
        ("    op.execute(\"DO $$ BEGIN EXECUTE format('ALTER TABLE %I ADD x int', 'users'); END $$\")",
         "dynamic SQL"),
    ],
)
def test_what_the_check_cannot_read_fails(body, problem):
    found = violations(_running(body), _OWN)
    assert any(problem in line for line in found), found


@pytest.mark.parametrize(
    "body",
    [
        '    op.execute("UPDATE notebook_entries n SET body = \'\' FROM users u WHERE u.user_id = n.user_id")',
        '    op.execute("DELETE FROM notebook_entries USING users")',
        '    op.execute("TRUNCATE notebook_entries CASCADE")',
        '    op.execute("INSERT INTO notebook_entries SELECT 1 ON CONFLICT DO UPDATE SET body = \'\'")',
        '    op.execute("CREATE TABLE notebook_entries (LIKE users INCLUDING ALL)")',
        '    op.execute(sa.text("CREATE TABLE notebook_entries AS SELECT * FROM users"))',
        '    op.execute(text("SET LOCAL lock_timeout = \'5s\'"))',
        '    op.execute("DROP INDEX idx_notebook_entries_user")',
        '    op.execute("CREATE INDEX idx_notebook_x ON notebook_entries (x)")\n'
        '    op.execute("ALTER INDEX idx_notebook_x RENAME TO idx_notebook_y")\n'
        '    op.execute("DROP INDEX idx_notebook_y")',
        '    for s in STEPS:\n        op.execute(s)\n\n\nSTEPS = ("ALTER TABLE notebook_entries ADD x int",)',
        '    op.execute(\n        "CREATE FUNCTION notebook_touch() RETURNS trigger AS $$ BEGIN '
        "NEW.updated_at = now(); RETURN NEW; END $$ LANGUAGE plpgsql\"\n    )\n"
        '    op.execute("CREATE TRIGGER t BEFORE UPDATE ON notebook_entries FOR EACH ROW '
        'EXECUTE FUNCTION notebook_touch()")\n'
        '    op.execute("DROP FUNCTION notebook_touch()")',
        '    op.execute("DO $$ BEGIN IF true THEN ALTER TABLE notebook_entries DROP COLUMN x; '
        'END IF; END $$")',
        '    op.execute("COMMENT ON TABLE notebook_entries IS \'grant; lock; copy\'")',
    ],
)
def test_the_check_passes_a_revision_keeping_to_its_tables(body):
    source = _running(body)
    assert violations(
        source,
        _OWN,
        created_functions([source]),
        created_indexes([source]) | {"idx_notebook_entries_user"},
    ) == []


def test_the_fixture_and_a_foreign_key_pass():
    source = (
        "from alembic import op\n\n\ndef upgrade():\n"
        '    op.execute("ALTER TABLE notebook_entries ADD COLUMN u varchar '
        'REFERENCES users (user_id)")\n'
        '    op.execute("UPDATE notebook_entries SET body = \'\' WHERE user_id IN '
        '(SELECT user_id FROM users)")\n'
    )
    assert violations(source, _OWN) == []
    assert violations(pack_fixture.FIRST, _OWN) == []


def function_clashes(defined: Mapping[str, Iterable[str]]) -> list[str]:
    """Each function more than one pack's chain creates."""
    by_name = defaultdict(list)
    for pack, names in defined.items():
        for name in set(names):
            by_name[name].append(pack)
    return [
        f"{name} is created by {', '.join(sorted(packs))}"
        for name, packs in sorted(by_name.items())
        if len(packs) > 1
    ]


def test_no_two_packs_create_one_function(fixture_pack):
    defined = {pack.name: created_functions(pack.texts().values()) for pack in _every_pack(fixture_pack)}
    assert not function_clashes(defined)


def test_two_packs_creating_one_function_are_found():
    one = _executing("CREATE FUNCTION touch() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql")
    other = _executing("CREATE OR REPLACE FUNCTION public.touch() RETURNS int AS $$ SELECT 1 $$ LANGUAGE sql")
    defined = {"notebook": created_functions([one]), "ledger": created_functions([other])}
    assert function_clashes(defined) == ["touch is created by ledger, notebook"]


def test_finance_adopting_revision_passes_unchanged():
    finance = next((p for p in _on_disk() if p.name == "finance"), None)
    if finance is None:
        pytest.skip("finance is not on disk")
    path = finance.sources()["0001"]
    read = _read(path.read_text())
    assert read.unread == []
    assert any("CREATE TABLE order_attempts" in s for s in read.sql)
    assert chain_violations(finance) == {}


# --- 4. a pack chain is linear and numbered -----------------------------------------


def chain_shape_problems(pack: PackUnderTest) -> list[str]:
    script = pack.chain.script()
    problems = []
    if len(script.get_heads()) != 1:
        problems.append(f"heads {script.get_heads()}")
    order = pack.chain.order()
    for n, revision in enumerate(order, start=1):
        rev = script.get_revision(revision)
        expected_down = f"{n - 1:04d}" if n > 1 else None
        if not re.fullmatch(r"\d{4}", revision) or revision != f"{n:04d}":
            problems.append(f"{revision} is not {n:04d}")
        if rev.down_revision != expected_down:
            problems.append(f"{revision} follows {rev.down_revision!r}, not {expected_down!r}")
        if len(rev.nextrev) > 1:
            problems.append(f"{revision} branches")
        if not re.fullmatch(rf"{revision}_[a-z0-9_]+\.py", Path(rev.path).name):
            problems.append(f"{Path(rev.path).name} is not named {revision}_<slug>.py")
    return problems


def test_every_pack_chain_is_linear_and_numbered(fixture_pack):
    found = {pack.name: p for pack in _every_pack(fixture_pack) if (p := chain_shape_problems(pack))}
    assert not found, found


def test_a_chain_with_a_gap_is_refused(tmp_path):
    folder = pack_fixture.write_pack(tmp_path)
    (folder / "migrations/versions/0002_step.py").rename(
        folder / "migrations/versions/0003_step.py"
    )
    text = (folder / "migrations/versions/0003_step.py").read_text()
    (folder / "migrations/versions/0003_step.py").write_text(
        text.replace('revision = "0002"', 'revision = "0003"')
    )
    pack = PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)
    assert chain_shape_problems(pack) == ["0003 is not 0002"]


# --- 5. a rollback note names the revision below ------------------------------------

_ROLLBACK = re.compile(r"Rollback: ``python -m src\.packs\.migrate downgrade (\w+) (\w+)``")


def rollback_problems(pack: PackUnderTest) -> list[str]:
    problems = []
    for rev in pack.chain.script().walk_revisions():
        note = _ROLLBACK.search(rev.module.__doc__ or "")
        wanted = (pack.name, rev.down_revision or "base")
        if note is None:
            problems.append(f"{rev.revision} has no rollback note")
        elif note.groups() != wanted:
            problems.append(f"{rev.revision} rolls back to {note.groups()}, not {wanted}")
    return problems


def test_every_pack_rollback_note_names_the_revision_below(fixture_pack):
    found = {pack.name: p for pack in _every_pack(fixture_pack) if (p := rollback_problems(pack))}
    assert not found, found


def test_a_note_naming_the_wrong_revision_is_found(tmp_path):
    second = pack_fixture.SECOND.replace("downgrade notebook 0001", "downgrade notebook base")
    folder = pack_fixture.write_pack(tmp_path, revisions=(pack_fixture.FIRST, second))
    pack = PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)
    assert rollback_problems(pack) == [
        "0002 rolls back to ('notebook', 'base'), not ('notebook', '0001')"
    ]


# --- 6. requires_base names a base revision at or past the cut ---------------------


def requirement_problems(pack: PackUnderTest) -> list[str]:
    base = BASE_CHAIN.order()
    problems = []
    for rev in pack.chain.script().walk_revisions():
        required = getattr(rev.module, "requires_base", None)
        if required is None:
            problems.append(f"{rev.revision} sets no requires_base")
        elif required not in base:
            problems.append(f"{rev.revision} requires base {required}, which the base chain does not have")
        elif base.index(required) < base.index(BASE_CUT):
            problems.append(f"{rev.revision} requires base {required}, below the cut {BASE_CUT}")
    return problems


def test_every_requires_base_names_a_base_revision_at_or_past_the_cut(fixture_pack):
    found = {pack.name: p for pack in _every_pack(fixture_pack) if (p := requirement_problems(pack))}
    assert not found, found


def test_a_requirement_past_the_base_head_is_found(tmp_path):
    folder = pack_fixture.write_pack(tmp_path, requires_base="999")
    pack = PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)
    assert len(requirement_problems(pack)) == 2


def test_a_missing_requirement_is_found(tmp_path):
    folder = pack_fixture.write_pack(tmp_path, requires_base=None)
    pack = PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)
    assert requirement_problems(pack) == ["0002 sets no requires_base", "0001 sets no requires_base"]


def test_a_requirement_below_the_cut_is_found(tmp_path):
    below = BASE_CHAIN.order()[BASE_CHAIN.order().index(BASE_CUT) - 1]
    folder = pack_fixture.write_pack(tmp_path, requires_base=below)
    pack = PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)
    assert len(requirement_problems(pack)) == 2
    assert all("below the cut" in line for line in requirement_problems(pack))


# --- what a pack author writes passes every rule -----------------------------------

_DOC = Path(__file__).resolve().parents[3] / "src" / "packs" / "MIGRATIONS.md"
_BASE_HEAD = "<base head>"


def _every_rule(pack: PackUnderTest) -> list[str]:
    return [
        *(line for lines in chain_violations(pack).values() for line in lines),
        *claim_problems(pack.name, pack.tables),
        *chain_shape_problems(pack),
        *rollback_problems(pack),
        *requirement_problems(pack),
    ]


def test_the_docs_example_passes_every_rule(tmp_path):
    example = re.search(r"```python\n(.*?)```", _DOC.read_text(), re.S).group(1)
    assert f'requires_base = "{_BASE_HEAD}"' in example
    folder = pack_fixture.write_pack(
        tmp_path, revisions=(example.replace(_BASE_HEAD, BASE_CHAIN.head()),)
    )
    assert _every_rule(PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)) == []


def test_a_revision_the_runner_writes_passes_every_rule(tmp_path):
    folder = pack_fixture.write_pack(tmp_path)
    written = new_revision(pack_fixture.NAME, folder, "pin entries")
    assert written.name == "0003_pin_entries.py"
    assert _read(written.read_text()).unread == []
    assert _every_rule(PackUnderTest(pack_chain(pack_fixture.NAME, folder), pack_fixture.TABLES)) == []


def _bullets(text: str) -> list[str]:
    """The list items of ``text``, each joined into one line: an item runs on
    over indented lines and ends at any other."""
    items: list[list[str]] = []
    open_item = False
    for line in text.splitlines():
        if line.startswith("- "):
            items.append([line])
            open_item = True
        elif open_item and line[:1].isspace() and line.strip():
            items[-1].append(line)
        else:
            open_item = False
    return [" ".join(" ".join(item).split()).replace("``", "`") for item in items]


def test_the_docs_list_of_what_the_check_reads_is_this_modules():
    doc = re.search(r"## What the check reads\n(.*?)(?=\n## |\Z)", _DOC.read_text(), re.S).group(1)
    here = re.search(r"What the check reads \(.*?\):\n(.*?)\n\"?\Z", __doc__, re.S).group(1)
    assert _bullets(doc) == _bullets(here)
