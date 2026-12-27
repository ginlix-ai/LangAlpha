"""The command palette's reads: threads by title, what was said in them, and
files by path.

A query is split into terms, each matched anywhere and case-insensitively,
all of them required: in the thread's shown title, within one side of what
was said, or in a file's path, so a folder's name finds its files. What was
said is a turn's message or answer, a message sent while it ran, what a
subagent reported back, or a group chat's post, all in one order; a fork's is also what it shows of the threads
it was made from, when the search is inside it. Threads rank by recency; what was said holding
the query's words as typed comes before the rest, then by recency; and an
archived thread's comes after every live one's. A thread contributes at most
``TURNS_PER_THREAD`` of its matches, so one long conversation cannot fill the
group; a search inside one thread lists every match. Files whose name holds
every term come before those only their folders matched, newest first within
each.

A query that finds nothing is asked once more with its misspelt words put
right (``spelling``), and the answer says so.

Files are read from the workspaces' backups (``workspace_files``), which is
what covers a stopped workspace; a file a running computer has written since
its last backup is not found until the next one. The panel's rules for which
backed-up files it lists leave files out in the SQL itself, so a page is cut
from what is shown.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable, Collection, Sequence
from datetime import datetime
from typing import Any, Protocol

import psycopg

from src.server.contracts.group_chat import is_outside_conversation
from src.server.database.conversation.threads_read import get_thread_auth_meta
from src.server.database.search import read as db
from src.server.database.search.scope import Scope
from src.server.database.search.sql import BadKey
from src.server.models.bot import bot_fields
from src.server.models.search import (
    Author,
    FileHit,
    SearchCursors,
    SearchResponse,
    ThreadHit,
    TurnHit,
    TurnPreview,
)
from src.server.services.bots import seats
from src.server.services.forks.segments import reaches, segment_states
from src.server.services.history.branch import read_borrowing
from src.server.services.served_paths import (
    STORED_FILE_EXCLUDED_LIKES,
    STORED_FILE_ROOT_EXCLUDED_LIKE,
)
from src.server.services.search import spelling
from src.server.services.search.text import (
    MAX_QUERY_CHARS,
    Cursor,
    Kind,
    decode_cursor,
    encode_cursor,
    excerpt,
    match_ranges,
    phrase_of,
    snippet,
    split_terms,
)

TURNS_PER_THREAD = 3
PREVIEW_CHARS = 4000


class BadSearch(ValueError):
    """A request the search cannot answer as asked."""


class SearchTimedOut(Exception):
    """Every kind the search asked for ran past its statement timeout."""


class _Keyed(Protocol):
    @property
    def key(self) -> tuple[Any, ...]: ...


def _page[R: _Keyed, H](
    kind: Kind, rows: Sequence[R], limit: int, to_hit: Callable[[R], H]
) -> tuple[list[H], str | None]:
    """The first ``limit`` of ``rows`` (read one past it) as hits, and the
    cursor to the next page when there is one."""
    page = rows[:limit]
    more = len(rows) > limit
    return [to_hit(row) for row in page], (
        encode_cursor(Cursor(kind, page[-1].key)) if more else None
    )


async def _scope(
    user_id: str,
    *,
    thread_id: str | None,
    shared: Sequence[str],
    **asked: Any,
) -> Scope:
    """Whose rows a search or a preview reads: as asked, with what the
    deployment and the thread itself decide."""
    return Scope(
        user_id,
        thread_id=thread_id,
        shared=shared,
        # As the group chat's own routes: none while the deployment has them
        # off.
        posts=seats.may_read(),
        borrowed=await _borrowed(thread_id, user_id) if thread_id else (),
        outside=bool(thread_id and shared) and await _opens_outside(thread_id, user_id),
        excluded=STORED_FILE_EXCLUDED_LIKES,
        root_excluded=STORED_FILE_ROOT_EXCLUDED_LIKE,
        **asked,
    )


async def _opens_outside(thread_id: str, reader: str) -> bool:
    """Whether the thread is a workspace bot's conversation for another
    workspace's group chat that ``reader`` may open."""
    meta = await get_thread_auth_meta(thread_id)
    return is_outside_conversation(meta) and await reaches(thread_id, reader, meta=meta)


async def _borrowed(thread_id: str, reader: str) -> tuple[tuple[str, int, int], ...]:
    """The turns a fork shows from the threads it was made from, as its
    replay shows them to ``reader``: a source they lost, or the turns it has
    changed since, are neither shown nor searched."""
    borrowing = await read_borrowing(thread_id)
    if borrowing is None or not borrowing.ancestors:
        return ()
    states = await segment_states(borrowing.ancestors, reader=reader)
    return tuple(
        (segment.thread_id, through, segment.run_horizon)
        for segment in borrowing.ancestors
        if (through := states[segment.thread_id].shown_through) is not None
    )


async def search(
    user_id: str,
    q: str,
    *,
    kinds: Collection[Kind],
    limit: int,
    cursor: str | None = None,
    workspace_id: str | None = None,
    thread_id: str | None = None,
    tasks: bool = True,
    shared: Sequence[str] = (),
    since: datetime | None = None,
    until: datetime | None = None,
) -> SearchResponse:
    """Each group of ``kinds`` for ``q``, from ``[since, until)`` when given,
    and without what subagents reported unless ``tasks``. Inside one thread
    there are no threads or files to list. A kind whose read runs past its
    timeout comes back empty and named in ``failed``, so one slow group never
    costs the others; ``SearchTimedOut`` when every kind asked for did.

    A first page with nothing in any kind is searched again with ``q`` put
    right, and ``corrected`` is then the query the hits and cursors are for."""
    scope = await _scope(
        user_id, workspace_id=workspace_id, thread_id=thread_id, shared=shared,
        tasks=tasks, since=since, until=until,
    )
    answer = await _groups(scope, q, kinds=kinds, limit=limit, cursor=cursor)
    if cursor is not None or answer.failed or _any(answer):
        return answer
    fixed = await spelling.corrected(q, scope)
    # Longer than a query may be, its next page could not be asked for.
    if fixed is None or len(fixed) > MAX_QUERY_CHARS:
        return answer
    try:
        again = await _groups(scope, fixed, kinds=kinds, limit=limit)
    except SearchTimedOut:
        return answer
    return again.model_copy(update={"corrected": fixed}) if _any(again) else answer


def _any(answer: SearchResponse) -> bool:
    return bool(answer.threads or answer.turns or answer.files)


async def _groups(
    scope: Scope,
    q: str,
    *,
    kinds: Collection[Kind],
    limit: int,
    cursor: str | None = None,
) -> SearchResponse:
    """:func:`search` for ``q`` exactly as it is."""
    terms, phrase = split_terms(q), phrase_of(q)
    if scope.thread_id is not None:
        kinds = [k for k in kinds if k == "turns"]
    after: Sequence[Any] | None = None
    if cursor is not None:
        try:
            decoded = decode_cursor(cursor)
        except ValueError as e:
            raise BadSearch("cursor is not one this search handed out") from e
        if set(kinds) != {decoded.kind}:
            raise BadSearch(f"a {decoded.kind} cursor pages kinds={decoded.kind} alone")
        after = decoded.key

    async def threads() -> tuple[list[ThreadHit], str | None]:
        if "threads" not in kinds:
            return [], None
        rows = await db.search_threads(
            scope, terms, limit=limit + 1, after=after, handle_start=_handle_start(q),
        )
        return _page("threads", rows, limit, lambda row: _thread(row, terms))

    async def turns() -> tuple[list[TurnHit], str | None]:
        if "turns" not in kinds:
            return [], None
        rows = await db.search_turns(
            scope,
            terms,
            limit=limit + 1,
            per_thread=None if scope.thread_id is not None else TURNS_PER_THREAD,
            phrase=phrase,
            after=after,
        )
        return _page("turns", rows, limit, lambda row: _turn(row, terms, phrase))

    async def files() -> tuple[list[FileHit], str | None]:
        if "files" not in kinds:
            return [], None
        rows = await db.search_files(scope, terms, limit=limit + 1, after=after)
        return _page("files", rows, limit, lambda row: _file(row, terms))

    failed: list[Kind] = []

    async def kind[H](
        name: Kind, read: Callable[[], Awaitable[tuple[list[H], str | None]]]
    ) -> tuple[list[H], str | None]:
        try:
            return await read()
        except psycopg.errors.QueryCanceled:
            failed.append(name)
            return [], None

    try:
        (
            (thread_hits, threads_next),
            (turn_hits, turns_next),
            (file_hits, files_next),
        ) = await asyncio.gather(
            kind("threads", threads), kind("turns", turns), kind("files", files)
        )
    except BadKey as e:  # a cursor's key that is not its kind's
        raise BadSearch("cursor is not one this search handed out") from e
    if failed and set(failed) >= set(kinds):
        raise SearchTimedOut(", ".join(failed))
    return SearchResponse(
        threads=thread_hits,
        turns=turn_hits,
        files=file_hits,
        next_cursor=SearchCursors(
            threads=threads_next, turns=turns_next, files=files_next
        ),
        failed=[k for k in ("threads", "turns", "files") if k in failed],
    )


#: A query that can be the start of a thread's handle: one word of a
#: handle's characters, at least three of them.
_HANDLE_START = re.compile(r"^[a-z0-9][a-z0-9-]{2,}$")


def _handle_start(q: str) -> str | None:
    """``q`` as the start of a handle to match threads on, else None."""
    text = q.strip().lower()
    return text if _HANDLE_START.match(text) else None


def _thread(row: db.ThreadMatch, terms: list[str]) -> ThreadHit:
    return ThreadHit(
        thread_id=row.thread_id,
        title=row.title,
        workspace_id=row.workspace_id,
        workspace_name=row.workspace_name,
        automation_name=row.automation_name,
        updated_at=row.updated_at,
        is_pinned=row.is_pinned,
        has_title=row.has_title,
        match=match_ranges(row.title, terms),
        handle=row.handle,
        archived=not row.live,
        **bot_fields(row.bot_id, row.bot_role),
    )


def _turn(row: db.TurnMatch, terms: list[str], phrase: str | None) -> TurnHit:
    text, matches = snippet(row.text, terms, phrase)
    return TurnHit(
        thread_id=row.thread_id,
        thread_title=row.thread_title,
        workspace_id=row.workspace_id,
        workspace_name=row.workspace_name,
        turn_index=row.turn_index,
        side="user" if row.in_user else "agent",
        snippet=text,
        matches=matches,
        turn_at=row.turn_at,
        is_pinned=row.is_pinned,
        has_title=row.has_title,
        archived=not row.live,
        task_name=row.task_name,
        side_chat_of=row.side_chat_of,
        **_told_by(row.source, row.item, row),
        **bot_fields(row.bot_id, row.bot_role),
    )


def _told_by(source: db.Source, item: str | None, row: db.TurnMatch | db.TurnTexts) -> dict[str, Any]:
    """The fields that say what was found and where it opens. A comment is
    opened from the message it sits under: a chat's page lists its messages
    alone."""
    said: dict[str, Any] = {
        "source": source, "author": Author(name=row.author) if row.by_another else None,
    }
    if source == "task":
        said["task_id"] = item
    elif source == "turn":
        said["message_id"] = item or None
    else:
        said["post_id"] = row.parent_post_id or item
        said["comment_id"] = item if row.parent_post_id else None
    return said


def _file(row: db.FileMatch, terms: list[str]) -> FileHit:
    return FileHit(
        workspace_id=row.workspace_id,
        workspace_name=row.workspace_name,
        path=row.path,
        name=row.name,
        size=row.size,
        modified_at=row.modified_at,
        match=match_ranges(row.path, terms),
    )


async def preview(
    user_id: str,
    thread_id: str,
    turn_index: int | None = None,
    *,
    message_id: str | None = None,
    task_id: str | None = None,
    post_id: str | None = None,
    q: str = "",
    shared: Sequence[str] = (),
) -> TurnPreview | None:
    """What a hit was found in, each side ``PREVIEW_CHARS`` of it around the
    first match of ``q`` (``excerpt``), or its head for no match or no ``q``:
    a turn's message and answer as indexed, the thread's newest indexed turn
    without ``turn_index``, and with ``message_id`` one sent while the turn ran
    in place of its message; with ``task_id`` what the task was asked and what
    it reported; with ``post_id`` a group chat's post or comment. None when
    the thread is not the user's to search or holds no such row."""
    source: db.Source = "task" if task_id else "post" if post_id else "turn"
    item = task_id or post_id or message_id
    terms, phrase = split_terms(q), phrase_of(q)
    row = await db.get_turn_texts(
        await _scope(user_id, thread_id=thread_id, shared=shared),
        turn_index,
        clip=None if terms else PREVIEW_CHARS,
        source=source,
        item=item,
    )
    if row is None:
        return None
    return TurnPreview(
        thread_id=row.thread_id,
        title=row.title,
        workspace_id=row.workspace_id,
        workspace_name=row.workspace_name,
        turn_index=row.turn_index,
        turn_at=row.turn_at,
        user_text=excerpt(row.user_text, terms, phrase, width=PREVIEW_CHARS),
        answer_text=excerpt(row.answer_text, terms, phrase, width=PREVIEW_CHARS),
        **_told_by(source, item, row),
    )
