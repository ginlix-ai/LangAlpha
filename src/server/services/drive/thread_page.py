"""A thread as the knowledge base publishes it: one Markdown page rendered
from its stored transcript (``thread_markdown.render_thread``), and the file
it is published as.

What the page shows is read here: the thread's own turn files, brought up to
date with its last finished turn first, and a fork's turns from before it,
from the sources the caller still reads. Both are weighed before any byte is
read, so a data-heavy thread is refused ``too_large`` without loading it.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Mapping
from contextlib import AsyncExitStack
from itertools import islice
from typing import Any, NamedTuple

from src.server.database import thread_transcripts as stored_db
from src.server.database.drive.publications import TITLE_MAX
from src.server.database.drive.records import DriveError
from src.server.services.drive import content_bytes
from src.server.services.drive import thread_markdown as page
from src.server.services.drive.thread_words import match_queries
from src.server.services.forks.model import ForkLineage
from src.server.services.forks.segments import last_file_shown
from src.server.services.forks.start import ThreadStart

logger = logging.getLogger(__name__)

#: One turn's events.
Segment = list[dict[str, Any]]

#: How long a publish waits for a thread's transcript to catch up with its
#: last finished turn (the turn end renders it in the background).
_EXPORT_WAIT_S = 30.0
_RUNNING = ("in_progress", "active")
_TURN_FILE = re.compile(r"turn-(\d+)\.jsonl")
_NEUTRAL_PERSON = page.ThreadFacts.__dataclass_fields__["person"].default
#: The most UTF-8 bytes a file name takes (one path segment on every file
#: system), ``.md`` included.
_NAME_MAX_BYTES = 255
#: How many times the page's own bound a thread's transcript files may weigh
#: before any is read: they carry tool results the page leaves out, so a
#: data-heavy thread renders far smaller than it is stored.
_TRANSCRIPT_PER_PAGE = 8

NO_FINISHED_TURN = (
    "This thread has no finished turn to publish yet. It can be published once a turn of it "
    "has finished."
)


class ThreadPage(NamedTuple):
    """A thread rendered for the knowledge base."""

    title: str
    markdown: str
    #: Every thread whose turns the page shows: a fork's sources, then itself.
    threads: list[str]


def page_title(title: str) -> str:
    """A thread's own title as its page's (``thread_markdown.thread_title``)."""
    return page.one_line(title, page.TITLE_CHARS)


def thread_file_name(title: str) -> str:
    """The file a thread is published as: its title, made one path segment
    of at most ``_NAME_MAX_BYTES`` with ``.md``."""
    name = " ".join(title.replace("/", "-").replace("\\", "-").split()).strip(". ")
    cut = (name or "Thread")[:TITLE_MAX].encode()[: _NAME_MAX_BYTES - len(".md")]
    # ``ignore`` drops only a character the byte cut split, at the end.
    return f"{cut.decode('utf-8', 'ignore').rstrip('. ') or 'Thread'}.md"


def borrowed_threads(thread: dict[str, Any]) -> list[str]:
    """The threads a fork's page may show earlier turns from, by its row
    (``ThreadPage.threads`` holds those it does)."""
    return [f.thread_id for f in ThreadStart.of(ForkLineage.of(thread.get("metadata"))).borrowed]


async def finished_turn(thread_id: str, thread: dict[str, Any]) -> bool:
    """Whether the thread has a settled turn, or borrows a fork's earlier
    turns, which only the render can weigh."""
    from src.server.database.conversation.responses import get_recent_responses_for_thread

    if ThreadStart.of(ForkLineage.of(thread.get("metadata"))).borrowed:
        return True
    return bool(await get_recent_responses_for_thread(thread_id, limit=1))


def _too_long(max_bytes: int) -> DriveError:
    return DriveError(
        "too_large",
        "This conversation is too long to publish to the knowledge base.",
        {"max_bytes": max_bytes},
    )


async def thread_markdown(thread_id: str, user_id: str, *, max_bytes: int) -> ThreadPage:
    """A thread rendered for the knowledge base from its stored transcript,
    for a caller the route has checked reaches it. A transcript behind the
    thread's last finished turn is brought up to date first, as a computer's
    bring-up does; a turn still running is left out, and the page says so,
    and one that ends or begins while the files are read refuses it. A
    fork's turns from before it come from its sources the caller still reads,
    by the fork's own rule (``forks.segments``). ``too_large`` when the page
    passes ``max_bytes``, or the transcript files to render pass
    ``_TRANSCRIPT_PER_PAGE`` times that, weighed before any is read. The
    weighed bytes are held in this worker's budget (``content_bytes.holding``)
    from before they are read until the page is rendered; ``DriveBusy`` when
    the budget stays full."""
    async with AsyncExitStack() as held:
        return await _page(thread_id, user_id, max_bytes, held)


async def _page(
    thread_id: str, user_id: str, max_bytes: int, held: AsyncExitStack
) -> ThreadPage:
    from src.server.database.conversation.threads_read import get_thread_by_id
    from src.server.database.user import get_user
    from src.server.database.workspace import get_workspace

    thread = await get_thread_by_id(thread_id)
    if thread is None:
        raise DriveError("not_found", "No such thread")
    workspace_id = str(thread["workspace_id"]) if thread.get("workspace_id") else None
    behind = await _transcript_state(thread_id, workspace_id)
    start = ThreadStart.of(ForkLineage.of(thread.get("metadata")))
    # Read on both sides of its files and their queries: a turn that ended or
    # began between would drop a finished turn or show half of one.
    moment = await _moment(thread_id)
    turns, earlier_missing = await _turns(
        thread_id, start, user_id, max_bytes=max_bytes * _TRANSCRIPT_PER_PAGE, cap=max_bytes, held=held
    )
    await _match_queries(turns, start)
    if await _moment(thread_id) != moment:
        raise DriveError("changed", "The conversation changed while it was read; publish it again.")
    running, live = moment
    if running and live and turns[thread_id]:
        # Saved live mid-turn (a compaction): its last turn is the running one.
        turns[thread_id].pop()
    segments = [events for theirs in turns.values() for events in theirs]
    if not any(segments):
        raise DriveError("not_ready", NO_FINISHED_TURN)
    workspace = await get_workspace(workspace_id) if workspace_id else None
    owner = await get_user(workspace["user_id"]) if workspace else None
    facts = page.ThreadFacts(
        title=thread.get("title"),
        workspace=(workspace or {}).get("name"),
        person=_person(owner),
        created_at=thread.get("created_at"),
        updated_at=thread.get("updated_at"),
        partial="running" if running else "behind" if behind else None,
        earlier_missing=earlier_missing,
    )
    title, markdown = await _off_loop(page.render_thread, segments, facts)
    if len(markdown.encode()) > max_bytes:
        raise _too_long(max_bytes)
    return ThreadPage(title, markdown, list(turns))


async def _match_queries(turns: Mapping[str, list[Segment]], start: ThreadStart) -> None:
    """Match each thread's stored queries to the messages that opened its
    turns: they hold what a person wrote, and which turns the server posted.
    Of a thread a fork shows turns from, only those turns' queries."""
    from src.server.database.conversation.queries import get_queries_for_thread

    found = await asyncio.gather(*map(get_queries_for_thread, turns))
    shown = {s.thread_id: range(s.first_turn, s.through_turn + 1) for s in start.ancestors}
    for (source, theirs), (queries, _) in zip(turns.items(), found, strict=True):
        if (span := shown.get(source)) is not None:
            queries = [q for q in queries if q["turn_index"] in span]
        await _off_loop(match_queries, theirs, queries)


def _person(owner: dict[str, Any] | None) -> str:
    """Who wrote a message no member is named on: the workspace's owner by
    the name they set, else the page's neutral label. Never their email, or
    part of it: the page is published."""
    if owner and (owner.get("name") or "").strip():
        return owner["name"].strip()
    return _NEUTRAL_PERSON


async def _moment(thread_id: str) -> tuple[bool, bool]:
    """Whether a turn of the thread is running, and whether its own copy was
    saved live mid-turn (a compaction), its last turn then the running one."""
    from src.server.database.conversation.threads_read import get_thread_by_id

    thread = await get_thread_by_id(thread_id)
    own = (await stored_db.load_stored([thread_id], "")).get(thread_id, {}).get("")
    return (
        (thread or {}).get("current_status") in _RUNNING,
        own is not None and own.fingerprint == stored_db.LIVE_FINGERPRINT,
    )


async def _transcript_state(thread_id: str, workspace_id: str | None) -> bool:
    """Bring the thread's own transcript up to its last finished turn when
    it is behind, waiting a while for the render. Whether it is still behind
    after the wait."""
    from src.server.services import transcripts

    async def state() -> bool:
        row = await stored_db.thread_checkpoint(thread_id)
        if row is None or row.checkpoint_id is None:
            return False
        behind = await transcripts.behind_in_store([(thread_id, row.checkpoint_id)])
        return bool(behind) and "" in behind[0].agents

    behind = await state()
    if not behind or workspace_id is None:
        return behind
    try:
        await asyncio.wait_for(
            transcripts.export_thread(workspace_id, thread_id), _EXPORT_WAIT_S
        )
    except Exception as e:
        logger.warning(f"Transcript of {thread_id} not brought up to date to publish: {e!r}")
    return await state()


async def _turns(
    thread_id: str,
    start: ThreadStart,
    reader: str,
    *,
    max_bytes: int,
    cap: int,
    held: AsyncExitStack,
) -> tuple[dict[str, list[Segment]], bool]:
    """The turns to show, oldest first, by the thread each is read from, the
    thread itself last; and whether some were left out. A fork's turns
    before its own come from the transcripts holding them, each source only
    while ``reader`` still reads it, and only through the turns it still
    shows as the fork saw them (``segments.segment_states``, read again after
    the listing: a change between refuses the page ``changed``).
    ``too_large`` (naming the page's ``cap``) when the files pass
    ``max_bytes``. Their weight is taken into ``held`` before any is read."""
    from src.server.services.forks.segments import segment_states

    borrowed = start.borrowed
    states = await segment_states(start.ancestors, reader=reader) if borrowed else {}
    segments_of = {s.thread_id: s for s in start.ancestors}
    picked: list[tuple[str, list[stored_db.ListedFile]]] = []
    missing = False
    for files in borrowed:
        last = last_file_shown(
            files.first, files.last, segments_of.get(files.thread_id), states.get(files.thread_id)
        )
        if last is None:
            missing = True
            continue
        missing |= last < files.last
        theirs = [
            f
            for f in _by_turn(await stored_db.own_agent_files(files.thread_id))
            if files.first <= _turn_number(f) <= last
        ]
        missing |= not theirs
        picked.append((files.thread_id, theirs))
    if borrowed and await segment_states(start.ancestors, reader=reader) != states:
        raise DriveError(
            "changed",
            "A conversation this page shows earlier turns from changed while it was read; publish it again.",
        )
    own = await stored_db.own_agent_files(thread_id)
    picked.append((thread_id, _by_turn(own)))
    weight = sum(f.byte_len for _, found in picked for f in found)
    if weight > max_bytes:
        raise _too_long(cap)
    await held.enter_async_context(content_bytes.holding(weight))
    from src.server.database.workspace_file_blobs import BlobFetchError
    from src.server.services.transcript_files import read_turn_files

    try:
        read = await read_turn_files([f for _, found in picked for f in found])
    except BlobFetchError:
        raise DriveError(
            "unavailable", "The conversation changed while it was read; publish it again."
        ) from None
    segments = iter(await _off_loop(lambda: [page.parse_segment(data) for data in read]))
    return {source: list(islice(segments, len(found))) for source, found in picked}, missing


def _turn_number(f: stored_db.ListedFile) -> int:
    return int(_TURN_FILE.fullmatch(f.path).group(1))  # type: ignore[union-attr]


def _by_turn(files: list[stored_db.ListedFile]) -> list[stored_db.ListedFile]:
    """The turn files among ``files``, in turn order: by number, as the names
    are zero-padded to four digits and a longer number sorts wrong as text."""
    return sorted((f for f in files if _TURN_FILE.fullmatch(f.path)), key=_turn_number)


async def _off_loop(fn, /, *args):
    """``fn`` run in a worker thread, awaited to its end even when the
    caller is cancelled meanwhile: a thread runs on regardless, and what it
    reads is held (``content_bytes.holding``) until it is done."""
    work = asyncio.ensure_future(asyncio.to_thread(fn, *args))
    cancelled = False
    while not work.done():
        try:
            await asyncio.wait([work])
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError
    return work.result()
