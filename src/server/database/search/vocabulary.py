"""The words a user's searches can find, for correcting one that finds
nothing (``services.search.spelling``).

Read from the rows the search itself reads, for the same reader and inside
the same workspace or thread, so a correction never tells anyone of a word
they could not have found. Both reads give up early: a search that found
nothing is still a keystroke's answer.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any

from src.server.database.search.read import fetch
from src.server.database.search.scope import (
    LISTED_FILE,
    Scope,
    listed_sql,
    reached_sql,
    said_in_sql,
    said_sql,
)

_TIMEOUT = "500ms"
# What the words are collected from, newest first: enough for the names and
# words a person comes back to, and a bound on what a long history costs.
_SAID_ROWS = 1000
_SAID_CHARS = 4000
_FILES = 5000
_MAX_WORDS = 30_000


@dataclass(frozen=True)
class Word:
    word: str
    #: How many times it is there.
    uses: int


@dataclass(frozen=True)
class _Seen:
    seen: list[bool]


def _texts(scope: Scope, params: dict[str, Any], *, newest: bool) -> str:
    """The query for every text the scope's search matches, one ``text`` a
    row; with ``newest`` only the newest, cut short. Of any date: a word said
    only outside the search's dates is no misspelling."""
    scope = replace(scope, since=None, until=None)
    said_in, said = said_in_sql(params, scope), said_sql(params, scope)
    if newest:
        said = f"SELECT * FROM ({said}) s ORDER BY s.at DESC LIMIT {_SAID_ROWS}"
    side = f"left(%s, {_SAID_CHARS})" if newest else "%s"
    texts = [
        f"SELECT {side % 's.user_text'} AS text FROM said s",
        f"SELECT {side % 's.answer_text'} FROM said s",
    ]
    if scope.thread_id is None:
        params["excluded"] = list(scope.excluded)
        params["root_excluded"] = scope.root_excluded
        owned = reached_sql(params, scope)
        files = f"LIMIT {_FILES}" if newest else ""
        texts += [
            f"""SELECT t.title FROM conversation_threads t
                JOIN workspaces w ON w.workspace_id = t.workspace_id
                WHERE {owned} AND {listed_sql(scope)}""",
            f"SELECT w.name FROM workspaces w WHERE {owned}",
            f"""SELECT f.file_path FROM (
                    SELECT f.file_path FROM workspaces w
                    JOIN workspace_files f ON f.workspace_id = w.workspace_id
                    WHERE {owned} AND f.kind = 'file' AND {LISTED_FILE} {files}
                ) f""",
        ]
    return f"""WITH owned AS MATERIALIZED ({said_in}
        ), said AS ({said}
        ), texts AS ({" UNION ALL ".join(texts)})"""


async def absent(scope: Scope, words: Sequence[str]) -> list[str]:
    """Those of ``words`` (letters alone, lower case) found nowhere the
    scope's search looks."""
    params: dict[str, Any] = {f"word{i}": f"%{word}%" for i, word in enumerate(words)}
    texts = _texts(scope, params, newest=False)
    seen = ", ".join(
        f"COALESCE(bool_or(t.text ILIKE %(word{i})s), FALSE)" for i in range(len(words))
    )
    [row] = await fetch(
        _Seen, f"{texts} SELECT ARRAY[{seen}] AS seen FROM texts t", params, timeout=_TIMEOUT
    )
    return [word for word, seen in zip(words, row.seen) if not seen]


async def words(scope: Scope, *, shortest: int, longest: int) -> list[Word]:
    """The words of ``shortest`` to ``longest`` Latin letters in the newest
    of what the scope's search looks at, in lower case, the commonest first."""
    # The shortest is asked of the pattern itself, so the many short words are
    # never made rows: twice as fast.
    params: dict[str, Any] = {"run": rf"[a-zà-ɏ]{{{shortest},}}", "longest": longest}
    texts = _texts(scope, params, newest=True)
    return await fetch(
        Word,
        f"""
        {texts}
        SELECT found[1] AS word, count(*) AS uses
        FROM texts t
        CROSS JOIN LATERAL regexp_matches(lower(t.text), %(run)s, 'g') found
        WHERE length(found[1]) <= %(longest)s
        GROUP BY 1
        ORDER BY 2 DESC, 1
        LIMIT {_MAX_WORDS}
        """,
        params,
        timeout=_TIMEOUT,
    )
