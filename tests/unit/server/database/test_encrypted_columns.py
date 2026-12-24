"""Every ``pgp_sym_encrypt`` passes the one set of options, and writes a registered column.

``scripts/ops/reencrypt_secrets.py`` rewrites exactly the columns in
``ENCRYPTED_COLUMNS``: a column written here but missing there keeps whatever
options its rows were written with, and a key rotation would leave it under the
old key. So the registry is checked against the SQL that writes, not kept by hand.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from src.server.database.encrypted_columns import ENCRYPTED_COLUMNS, PGP_SYM_OPTIONS

REPO = Path(__file__).resolve().parents[4]
DATABASE = REPO / "src" / "server" / "database"
CALL = "pgp_sym_encrypt("
# Calls that store nothing in a table: the MCP connect's secrets sealed for Redis.
NOT_STORED = {("mcp_oauth.py", "seal_texts")}

_DEF = re.compile(r"^[ \t]*(?:async[ \t]+)?def[ \t]+(\w+)", re.M)
_WRITE = re.compile(r"\bINSERT\s+INTO\s+(\w+)|(?<!DO\s)(?<!FOR\s)\bUPDATE\s+(\w+)")
_INSERT = re.compile(r"\bINSERT\s+INTO\s+(\w+)\s*\(([^)]*)\)\s*VALUES\s*\(")
_ASSIGNED = re.compile(r"(\w+)\s*=\s*(?:CASE\b(?:(?!\bEND\b)[\s\S])*?\bELSE\s+)?$")


def _close(text: str, start: int) -> int:
    """Index of the parenthesis closing the one just before ``start``."""
    depth = 1
    for i in range(start, len(text)):
        depth += {"(": 1, ")": -1}.get(text[i], 0)
        if depth == 0:
            return i
    raise AssertionError(f"unbalanced parentheses after offset {start}")


def _split(text: str) -> list[tuple[int, int]]:
    """Spans of ``text``'s comma-separated parts at parenthesis depth 0."""
    spans, depth, begin = [], 0, 0
    for i, ch in enumerate(text):
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if ch == "," and depth == 0:
            spans.append((begin, i))
            begin = i + 1
    spans.append((begin, len(text)))
    return spans


def _calls(text: str):
    """Offsets of ``pgp_sym_encrypt(`` outside comment lines."""
    for match in re.finditer(re.escape(CALL), text):
        line = text[text.rfind("\n", 0, match.start()) + 1 : match.start()]
        if not line.lstrip().startswith("#"):
            yield match.start()


def _arguments(text: str, offset: int) -> list[str]:
    start = offset + len(CALL)
    inner = text[start : _close(text, start)]
    return [inner[a:b].strip() for a, b in _split(inner)]


def _function(text: str, offset: int) -> tuple[str, str]:
    """(name, body) of the function the offset sits in."""
    defs = list(_DEF.finditer(text))
    enclosing = [d for d in defs if d.start() < offset]
    assert enclosing, f"encrypt at offset {offset} is outside any function"
    head = enclosing[-1]
    later = [d.start() for d in defs if d.start() > offset]
    return head.group(1), text[head.start() : later[0] if later else len(text)]


def _target(text: str, offset: int) -> tuple[str, str]:
    """(table, column) the encrypt at ``offset`` writes."""
    name, body = _function(text, offset)
    local = offset - text.index(body)
    for insert in _INSERT.finditer(body):
        values_start = insert.end()
        values_end = _close(body, values_start)
        if values_start <= local < values_end:
            columns = [c.strip() for c in insert.group(2).split(",")]
            values = _split(body[values_start:values_end])
            index = next(i for i, (a, b) in enumerate(values) if a <= local - values_start < b)
            return insert.group(1), columns[index]
    assigned = _ASSIGNED.search(body[max(0, local - 300) : local])
    tables = {m.group(1) or m.group(2) for m in _WRITE.finditer(body)}
    assert assigned and len(tables) == 1, (
        f"{name}: cannot tell which column this pgp_sym_encrypt writes; write it as "
        "INSERT INTO t (cols) VALUES (...) or SET col = pgp_sym_encrypt(...)"
    )
    return tables.pop(), assigned.group(1)


def _sources(*roots: str):
    for root in roots:
        for path in sorted((REPO / root).rglob("*.py")):
            if "__pycache__" not in path.parts:
                yield path


def test_the_options_are_a_plain_literal_asking_for_aes256():
    # Spliced into SQL text, so it may hold nothing a literal would need escaped.
    assert re.fullmatch(r"[a-z0-9=, -]+", PGP_SYM_OPTIONS)
    assert "cipher-algo=aes256" in PGP_SYM_OPTIONS


def test_every_encrypt_passes_the_options():
    seen = 0
    for path in _sources("src", "scripts", "examples", "mcp_servers", "plugins"):
        text = path.read_text()
        for offset in _calls(text):
            seen += 1
            args = _arguments(text, offset)
            where = f"{path.relative_to(REPO)}:{text.count(chr(10), 0, offset) + 1}"
            assert len(args) == 3, f"{where}: pgp_sym_encrypt without options"
            # The ops script composes with psycopg.sql; everything else splices the literal.
            assert args[2] == "'{PGP_SYM_OPTIONS}'" or (
                args[2] == "{options}" and "options=sql.Literal(PGP_SYM_OPTIONS)" in text
            ), f"{where}: pgp_sym_encrypt's options must be PGP_SYM_OPTIONS, got {args[2]}"
    assert seen >= 20  # the database layer's, the sealing, and the ops script's


def test_the_registry_is_exactly_the_columns_the_database_layer_encrypts():
    written: set[tuple[str, str]] = set()
    for path in sorted(DATABASE.glob("*.py")):
        text = path.read_text()
        for offset in _calls(text):
            name, _ = _function(text, offset)
            if (path.name, name) in NOT_STORED:
                continue
            written.add(_target(text, offset))
    registered = {(c.table, c.column) for c in ENCRYPTED_COLUMNS}
    assert written - registered == set(), "encrypted columns missing from ENCRYPTED_COLUMNS"
    assert registered - written == set(), "ENCRYPTED_COLUMNS names a column nothing encrypts"
    assert len(registered) == len(ENCRYPTED_COLUMNS)


@pytest.mark.parametrize("root", ["src/packs", "examples/packs"])
def test_no_pack_encrypts(root):
    # A pack's tables are its own chain's, which the base registry cannot name:
    # a pack that stores secrets needs a way to hand its columns to the re-encrypt command.
    for path in _sources(root):
        assert not list(_calls(path.read_text())), f"{path.relative_to(REPO)} encrypts"
