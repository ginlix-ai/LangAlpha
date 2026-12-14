"""Migration 173: thread handles (``nvda-margins-4821``).

``thread_handles`` holds every handle a thread was given, keyed by the
person it is unique for (``user_id``, the thread's starter) and the handle,
in lower case. A thread has at most one current handle
(``uq_thread_handles_current``). A placeholder (``thread-4821``) is replaced
once by a handle with words, and stays as a superseded row, so a handle
given out keeps resolving.

``thread_id`` goes null when its thread is deleted (``ON DELETE SET NULL``):
the row stays, so the person is never given that handle again, and it names
no thread, so it never resolves to a later thread made under the same id.
``idx_thread_handles_thread`` serves that delete and a read of every handle
a thread holds; ``idx_thread_handles_handle`` a lookup of a handle across
people, for a thread another member of a shared workspace started.

The backfill gives every thread of a live workspace that has no current
handle one, once: from here on every thread gets its handle where it is
made or from its title call. It runs in Python with a frozen copy of the
handle rules as of this revision (``services/thread_handles.py`` and the
first-message stamp, ``utils/thread_stamp.py``): words slugged from a title
of the thread's own, else a placeholder for a thread untitled, still titled
by its first message, or a fork still showing the title it was made with;
a number of four digits, five or six once crowded, unique per starter. The
copy is not meant to follow later changes to those rules.

The starter is ``created_by`` while that person's account exists, else the
workspace's owner: ``created_by`` has no foreign key (141), and a shared
workspace's thread keeps naming a starter whose account was deleted (146),
so the owner, a shared workspace's holder, takes the handle in their place.
A handle resolves for whoever may see its thread, whoever it is filed
under, so a member still reaches such a thread by it.

It walks threads in id order, ``_BATCH`` at a time, each batch one
statement committed on its own, so no lock outlives a batch. A statement
takes each thread's ``THREAD_HANDLE`` advisory lock in id order, as the
app's writers do, then a key-share lock on the thread, so a delete waits and
a thread deleted since the read is skipped. It inserts only where the thread
still has no current handle, ``ON CONFLICT DO NOTHING``: a handle the app
wrote first, or a draw another of the person's threads holds, leaves the row
out, and a thread still without one is drawn again, up to ``_MAX_DRAWS``.
The starter is read in the same statement, its ``users`` row key-share
locked, so an account deleted since the read is filed under the owner.
Run again, it finds every thread handled and writes nothing.

The batches run under a session ``lock_timeout`` and ``statement_timeout``
of their own, since the migration's ``SET LOCAL`` ends when the autocommit
block commits. A batch that times out on a lock, or is chosen as a
deadlock's victim (an account delete holds its ``users`` row and cascades
into the threads the batch holds), is tried again, up to ``_LOCK_TRIES``:
the lock it waited for is a live writer's, held for one short transaction,
and the statement undoes itself whole, so a retry is safe and failing the
deploy over one would be the worse outcome.
Past that, or on the statement timeout, the migration fails rather than
hangs, and a rerun continues from the threads still unhandled.

Online-safe: one new table and its indexes; the foreign key takes a brief
lock on ``conversation_threads``, bounded by ``lock_timeout``; the backfill
holds a batch's locks for one statement. Rollback: ``alembic downgrade 172``
drops the table, handles included; the previous build never reads it. A
later upgrade draws new numbers, so a handle already written into a
transcript or a link may then name a different thread: the downgrade is for
a failed rollout, not for routine use.
"""

from __future__ import annotations

import hashlib
import logging
import re
import secrets
import time
import unicodedata
from typing import Any, Optional

from alembic import op
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

revision = "173"
down_revision = "172"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("""
        CREATE TABLE IF NOT EXISTS thread_handles (
            user_id VARCHAR(255) NOT NULL,
            handle VARCHAR(64) NOT NULL,
            thread_id UUID,
            is_current BOOLEAN NOT NULL DEFAULT TRUE,
            placeholder BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT thread_handles_pkey PRIMARY KEY (user_id, handle),
            CONSTRAINT thread_handles_user_id_fkey FOREIGN KEY (user_id)
                REFERENCES users(user_id) ON DELETE CASCADE,
            CONSTRAINT thread_handles_thread_id_fkey FOREIGN KEY (thread_id)
                REFERENCES conversation_threads(conversation_thread_id)
                ON DELETE SET NULL,
            CONSTRAINT thread_handles_handle_check
                CHECK (handle ~ '^[a-z0-9]+(-[a-z0-9]+)*-[0-9]{4,}$')
        )
    """)
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_thread_handles_current "
        "ON thread_handles (thread_id) WHERE is_current"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_thread_handles_thread "
        "ON thread_handles (thread_id)"
    )
    # Pattern ops, so the one index serves a lookup by handle whatever the
    # collation.
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_thread_handles_handle "
        "ON thread_handles (handle text_pattern_ops)"
    )
    # Committed first by the autocommit block, which ends the SET LOCAL above;
    # each batch then commits on its own, so a large table is never locked for
    # the whole backfill, under timeouts the backfill sets itself.
    with op.get_context().autocommit_block():
        backfill(op.get_bind())


# Frozen copy of the rules in src/server/services/thread_handles.py and
# src/server/utils/thread_stamp.py as of this revision.
_WORDS_MAX_CHARS = 24
_WORDS_MAX_PARTS = 3
_PLACEHOLDER_WORDS = "thread"
_SLUG_SKIP = frozenset(
    "a an and are as at be by can could do does for from how i in is it its me "
    "my of on or our please the this to vs was what when where which who why "
    "will with you your".split()
)
_TITLE_CHARS = 255
_SCANNED_CHARS = 8000
_QUOTE_OR_CHIP = re.compile(
    r'<quote source="[^"]*">(.*?)</quote>(?:\s*<reply>(.*?)</reply>)?'
    r"|<details>\n<summary>(?:\[[^\n]*\]|@[^\n]*)</summary>\n\n",
    re.DOTALL,
)
_UNCLOSED_QUOTE = re.compile(r'<quote source="[^"]*(?:">|$)')
_CUT_TAG = re.compile(r"</?[a-z]*$")


def _said(scanned: str) -> tuple[str, list[str]]:
    said: list[str] = []
    quoted: list[str] = []
    at = 0
    for match in _QUOTE_OR_CHIP.finditer(scanned):
        typed = scanned[at : match.start()]
        if ("".join(said) + typed).count("```") % 2:
            continue
        if match[1] is None:
            said.append(typed)
            at = len(scanned)
            break
        said.append(f"{typed} {match[2] or ''} ")
        if passage := match[1].strip():
            quoted.append(passage)
        at = match.end()
    rest = "".join([*said, scanned[at:]])
    cut = rest.rfind("</quote>") + 1
    rest = rest[:cut] + _UNCLOSED_QUOTE.sub(" ", rest[cut:])
    rest = _CUT_TAG.sub("", rest).replace("<reply>", " ")
    return rest.strip(), quoted


def _stamped_title(first_query: str) -> str:
    scanned = first_query[:_SCANNED_CHARS]
    if "<quote " not in scanned:
        return first_query[:_TITLE_CHARS]
    said, quoted = _said(scanned)
    title = said or (quoted[0] if quoted else first_query)
    return " ".join(title.split())[:_TITLE_CHARS]


def _clean_words(raw: object) -> str:
    text_ = unicodedata.normalize("NFKD", str(raw or ""))
    text_ = text_.encode("ascii", "ignore").decode().lower()
    parts = [p for p in re.split(r"[^a-z0-9]+", text_) if p and not p.isdigit()]
    words = ""
    for part in parts[:_WORDS_MAX_PARTS]:
        joined = f"{words}-{part}" if words else part
        if len(joined) > _WORDS_MAX_CHARS:
            if not words:
                words = part[:_WORDS_MAX_CHARS]
            break
        words = joined
    return "" if words == _PLACEHOLDER_WORDS else words


def _slug_title(title: object) -> str:
    text_ = unicodedata.normalize("NFKD", str(title or ""))
    text_ = text_.encode("ascii", "ignore").decode().lower()
    parts = [p for p in re.split(r"[^a-z0-9]+", text_) if p and p not in _SLUG_SKIP]
    return _clean_words(" ".join(parts))


def words_for(title: Optional[str], first_query: Optional[str], fork_title: Optional[str]) -> Optional[str]:
    """The words a thread gets, or None for a placeholder."""
    if not isinstance(title, str) or not title.strip():
        return None
    if isinstance(first_query, str) and _stamped_title(first_query) == title:
        return None
    if fork_title == title:
        return None
    return _slug_title(title) or None


def _number(attempt: int) -> str:
    digits = 4 if attempt < 6 else 5 if attempt < 10 else 6
    low = 10 ** (digits - 1)
    return str(low + secrets.randbelow(9 * low))


def draw(words: Optional[str], attempt: int) -> str:
    return f"{words or _PLACEHOLDER_WORDS}-{_number(attempt)}"


def _lock_key(thread_id: str) -> int:
    """``advisory_key("THREAD_HANDLE", thread_id)``, the app's lock on a
    thread's handles."""
    digest = hashlib.sha256(f"THREAD_HANDLE|{thread_id}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


_BATCH = 500
_MAX_DRAWS = 12
#: A batch's wait for one lock, and for the whole statement.
_LOCK_TIMEOUT = "5s"
_STATEMENT_TIMEOUT = "5min"
#: Tries of a batch that timed out on a lock or deadlocked, before the
#: migration fails.
_LOCK_TRIES = 3
_LOCK_NOT_AVAILABLE = "55P03"
_DEADLOCK_DETECTED = "40P01"
_RETRIED_STATES = frozenset({_LOCK_NOT_AVAILABLE, _DEADLOCK_DETECTED})

_READ_SQL = """
    SELECT t.conversation_thread_id::text AS thread_id, t.title,
           t.metadata->'fork'->>'title' AS fork_title,
           fq.content AS first_query
    FROM conversation_threads t
    JOIN workspaces w ON w.workspace_id = t.workspace_id
    LEFT JOIN LATERAL (
        SELECT left(q.content, :scanned) AS content
        FROM conversation_queries q
        WHERE q.conversation_thread_id = t.conversation_thread_id
        ORDER BY q.turn_index ASC LIMIT 1
    ) fq ON TRUE
    WHERE t.conversation_thread_id > CAST(:after AS uuid)
      AND w.status <> 'deleted'
      AND NOT EXISTS (
          SELECT 1 FROM thread_handles th
          WHERE th.thread_id = t.conversation_thread_id AND th.is_current)
    ORDER BY t.conversation_thread_id
    LIMIT :batch
"""

# One statement, so its locks end with it. The advisory locks first, in id
# order as the app takes them; then the threads, key-share locked so a delete
# waits, and one deleted since the read drops out, each with its starter: the
# person who made it while their account exists (key-share locked, so it
# outlives the insert), else the workspace's owner, whom the thread's lock
# keeps; then the insert, only where no current handle has appeared, and
# ``ON CONFLICT DO NOTHING`` for one written meanwhile
# (``uq_thread_handles_current``) or a draw the person already holds (the
# primary key).
_WRITE_SQL = """
    WITH locked AS (
        SELECT count(pg_advisory_xact_lock(k)) AS n
        FROM unnest(CAST(:keys AS bigint[])) AS k
    ),
    live AS (
        SELECT t.conversation_thread_id,
               COALESCE(
                   (SELECT p.user_id FROM users p
                    WHERE p.user_id = t.created_by FOR KEY SHARE),
                   w.user_id) AS starter
        FROM conversation_threads t
        JOIN workspaces w ON w.workspace_id = t.workspace_id
        CROSS JOIN locked
        WHERE t.conversation_thread_id = ANY(CAST(:ids AS uuid[]))
        FOR KEY SHARE OF t
    )
    INSERT INTO thread_handles (user_id, handle, thread_id, placeholder)
    SELECT live.starter, u.handle, u.thread_id, u.placeholder
    FROM unnest(
        CAST(:ids AS uuid[]), CAST(:handles AS text[]), CAST(:placeholders AS bool[])
    ) AS u(thread_id, handle, placeholder)
    JOIN live ON live.conversation_thread_id = u.thread_id
    WHERE NOT EXISTS (
        SELECT 1 FROM thread_handles th WHERE th.thread_id = u.thread_id AND th.is_current)
    ON CONFLICT DO NOTHING
    RETURNING thread_id::text
"""

_HANDLED_SQL = """
    SELECT thread_id::text FROM thread_handles
    WHERE thread_id = ANY(CAST(:ids AS uuid[])) AND is_current
"""


def _retried(run: Any) -> Any:
    """``run()``, again after a lock timeout or a deadlock, up to
    ``_LOCK_TRIES`` in all."""
    for attempt in range(1, _LOCK_TRIES + 1):
        try:
            return run()
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) not in _RETRIED_STATES or attempt == _LOCK_TRIES:
                raise
            time.sleep(0.5 * attempt)


def _write(bind: Any, rows: list[dict[str, Any]]) -> tuple[int, int]:
    """Handles for ``rows``, drawn again where taken: how many it gave, and
    how many were left with none (every draw taken)."""
    pending = {r["thread_id"]: r for r in rows}
    given = 0
    for attempt in range(_MAX_DRAWS):
        if not pending:
            break
        ids = sorted(pending)
        words = [pending[i]["words"] for i in ids]
        params = {
            "keys": [_lock_key(i) for i in ids],
            "ids": ids,
            "handles": [draw(w, attempt) for w in words],
            "placeholders": [w is None for w in words],
        }
        written = _retried(lambda: bind.execute(text(_WRITE_SQL), params).fetchall())
        given += len(written)
        for (thread_id,) in written:
            pending.pop(thread_id, None)
        if pending:
            # Gone, or handled by the app meanwhile: nothing left to draw.
            handled = bind.execute(text(_HANDLED_SQL), {"ids": sorted(pending)}).fetchall()
            for (thread_id,) in handled:
                pending.pop(thread_id, None)
            alive = bind.execute(
                text(
                    "SELECT conversation_thread_id::text FROM conversation_threads "
                    "WHERE conversation_thread_id = ANY(CAST(:ids AS uuid[]))"
                ),
                {"ids": sorted(pending)},
            ).fetchall()
            pending = {i: pending[i] for (i,) in alive if i in pending}
    return given, len(pending)


def backfill(bind: Any) -> dict[str, float]:
    """Give every thread of a live workspace with no current handle one, on
    an autocommit connection: what it did."""
    started = time.monotonic()
    bind.execute(text(f"SET lock_timeout = '{_LOCK_TIMEOUT}'"))
    bind.execute(text(f"SET statement_timeout = '{_STATEMENT_TIMEOUT}'"))
    try:
        read, given, crowded = _batches(bind)
    finally:
        bind.execute(text("RESET statement_timeout"))
        bind.execute(text("RESET lock_timeout"))
    seconds = time.monotonic() - started
    logging.getLogger("alembic.runtime.migration").info(
        f"173: gave {given} of {read} thread(s) a handle in {seconds:.1f}s"
        + (f"; {crowded} drew only taken handles" if crowded else "")
    )
    return {"read": read, "given": given, "crowded": crowded, "seconds": seconds}


def _batches(bind: Any) -> tuple[int, int, int]:
    after = "00000000-0000-0000-0000-000000000000"
    read = given = crowded = 0
    while True:
        rows = [
            dict(r._mapping)
            for r in bind.execute(
                text(_READ_SQL), {"after": after, "batch": _BATCH, "scanned": _SCANNED_CHARS}
            ).fetchall()
        ]
        if not rows:
            break
        after = rows[-1]["thread_id"]
        for r in rows:
            r["words"] = words_for(r["title"], r["first_query"], r["fork_title"])
        read += len(rows)
        g, c = _write(bind, rows)
        given += g
        crowded += c
    return read, given, crowded


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE IF EXISTS thread_handles")
