"""Numbered reads and side chat references use the files the agent sees."""

import asyncio
import json
from functools import lru_cache
from typing import Any

from fastapi import HTTPException

from src.server.database import thread_transcripts as db
from src.server.database.conversation.threads_read import get_thread_by_id
from src.server.database.drive.records import DriveBusy
from src.server.models.transcript import NoNewTurns, NotShared, Quote, Reference, TranscriptOutput
from src.server.services import transcripts
from src.server.services.drive import content_bytes
from src.server.services.forks.model import ForkLineage
from src.server.services.forks.segments import last_file_shown, segment_states
from src.server.services.forks.start import ThreadStart
from src.server.utils.pg_sanitize import normalize_uuid
from src.server.services.shared_workspaces.access import thread_access
from src.server.services.transcript_files import read_turn_files, run_held

_MAX_BYTES = 16 * 1024 * 1024
_MAX_TEXT = 64_000
_BATCH_BYTES = 512 * 1024
_READ_SECONDS = 20


def _retry() -> HTTPException:
    return HTTPException(409, "The transcript is updating. Try again in a moment.")


async def _entries(thread_id: str, row: db.ThreadCheckpoint, deadline: float) -> list[dict[str, Any]]:
    # A first read may have to export the checkpoint before any files exist.
    try:
        async with asyncio.timeout_at(deadline):
            entries = await transcripts.saved_turns(thread_id, row)
    except TimeoutError:
        raise HTTPException(503, "Transcript reader busy. Try again shortly.") from None
    if entries is None:
        raise _retry()
    return entries


def _heading(number: int) -> str:
    return f"Turn {number}\n"


def _dialogue(first: int, bodies: list[bytes]) -> list[str]:
    blocks = []
    for number, body in enumerate(bodies, first):
        lines = []
        for raw in body.splitlines():
            event = json.loads(raw)
            role = event["type"]
            if role not in ("user", "assistant"):
                continue
            if event.get("report"):
                role = "report"
            elif event.get("steering"):
                role = "steering"
            sender = event.get("sender") or event.get("from")
            label = f"{role} ({sender})" if sender else role
            lines.append(f"{label}: {event['text']}")
        blocks.append(_heading(number) + "\n".join(lines))
    return blocks


def _file(thread_id: str, entry: dict[str, Any], owner: str) -> db.ListedFile:
    return db.ListedFile(
        thread_id, thread_id[:8], entry["file"], entry["sha256"], entry["bytes"], owner
    )


def _too_large(through: int | None = None) -> HTTPException:
    hint = (
        f"Try --to-turn {through}."
        if through
        else "Select fewer turns or read the JSONL files."
    )
    return HTTPException(413, f"Transcript too large. {hint}")


@lru_cache(maxsize=1)
def _reader_slots(loop: asyncio.AbstractEventLoop) -> asyncio.Semaphore:
    # Per event loop, like held_bytes_budget. Take this slot first so even
    # slow reads can occupy at most half the worker's eight whole-file slots.
    return asyncio.Semaphore(4)


async def _read_prefix(
    first: int, files: list[db.ListedFile], *, deadline: float | None = None
) -> list[str]:
    """Stop fetching once the complete turns fill the text or byte budget."""
    blocks: list[str] = []
    remaining = _MAX_BYTES
    length = 0
    loop = asyncio.get_running_loop()
    if deadline is None:
        deadline = loop.time() + _READ_SECONDS
    # A download timeout can still leave a complete prefix to render.
    download_until = deadline - min(1.0, _READ_SECONDS / 4)
    while len(blocks) < len(files):
        start = end = len(blocks)
        if length + (2 if blocks else 0) + len(_heading(first + start)) > _MAX_TEXT:
            if not blocks:
                raise _too_large()
            break
        size = 0
        while end < len(files):
            next_size = size + files[end].byte_len
            if next_size > remaining or (end > start and next_size > _BATCH_BYTES):
                break
            size = next_size
            end += 1
        if start == end:
            if not blocks:
                raise _too_large()
            break
        try:
            async with (
                asyncio.timeout_at(deadline),
                _reader_slots(loop),
                content_bytes.holding(size),
            ):
                bodies = await read_turn_files(files[start:end], prefix_until=download_until)
                batch = await run_held(lambda: _dialogue(first + start, bodies))
                del bodies
        except (DriveBusy, TimeoutError):
            raise HTTPException(
                503, "Transcript reader busy. Try again shortly."
            ) from None
        remaining -= size
        for block in batch:
            length += len(block) + (2 if blocks else 0)
            if length > _MAX_TEXT:
                if not blocks:
                    raise _too_large()
                return blocks
            blocks.append(block)
        if len(blocks) < end:
            # An unavailable turn matters only if its heading would still fit.
            if blocks and length + 2 + len(_heading(first + len(blocks))) > _MAX_TEXT:
                return blocks
            raise _retry()
    return blocks


async def side_chat_attachment(
    parent_id: str,
    thread_id: str,
    reader: str,
    after: str | None = None,
    share_keys: list[str] | None = None,
) -> NoNewTurns | NotShared | Reference | Quote:
    parent_id = normalize_uuid(parent_id) or parent_id
    thread_id = normalize_uuid(thread_id) or thread_id
    access = await thread_access(thread_id, reader)
    row = await db.thread_checkpoint(thread_id)
    lineage = ForkLineage.parse(row.fork) if row else None
    if (
        not row
        or not lineage
        or (ThreadStart.of(lineage).side_chat_of or "").lower() != parent_id
        or lineage.detached
        or lineage.closed
        or lineage.by != reader
    ):
        raise HTTPException(404, "Side chat not found")
    await thread_access(parent_id, reader)
    thread = await get_thread_by_id(thread_id)
    if not thread or thread["current_status"] in (
        "in_progress",
        "active",
        "interrupted",
    ):
        raise _retry()

    deadline = asyncio.get_running_loop().time() + _READ_SECONDS
    entries = await _entries(thread_id, row, deadline)
    # A rewritten turn invalidates the digest. Start over on the new branch.
    offset = next(
        (i + 1 for i, e in enumerate(entries) if after and e["through"] == after), 0
    )

    async def missing_receipts() -> list[str]:
        if not after or not share_keys:
            return []
        from src.server.database.runs.steers import missing_shares

        return await missing_shares(parent_id, share_keys, reader)

    # Discard stale bookmarks before a large next turn can trigger a 413.
    if missing := await missing_receipts():
        return NotShared(missing=missing)
    pending = entries[offset:]
    if not pending:
        # A turn can finish while the parent receipts are being checked.
        if await db.thread_checkpoint(thread_id) != row:
            raise _retry()
        return NoNewTurns()
    first = pending[0]["turn"]
    blocks = await _read_prefix(
        first, [_file(thread_id, e, access.owner_id) for e in pending], deadline=deadline
    )
    last = pending[len(blocks) - 1]
    await thread_access(parent_id, reader)
    await thread_access(thread_id, reader)
    # A parent edit during download can remove a share without changing
    # the side checkpoint.
    if missing := await missing_receipts():
        return NotShared(missing=missing)
    if await db.thread_checkpoint(thread_id) != row:
        raise _retry()
    selected = dict(
        from_turn=first,
        to_turn=last["turn"],
        bookmark=last["through"],
        more=len(blocks) < len(pending),
        # Two tabs can reset the same obsolete bookmark at different times.
        # Prove which shorter replacements this one extends.
        reset_prefixes=[e["through"] for e in pending[:len(blocks) - 1]] if after and not offset else None,
    )
    # Computer tokens cannot read a member's private thread.
    if access.is_shared:
        return Quote(**selected, text="\n\n".join(blocks))
    return Reference(**selected)


async def read_transcript(
    thread_id: str,
    reader: str,
    *,
    first: int | None = None,
    last: int | None = None,
    list_turns: bool = False,
    through: str | None = None,
) -> TranscriptOutput:
    thread_id = normalize_uuid(thread_id) or thread_id
    access = await thread_access(thread_id, reader)
    row = await db.thread_checkpoint(thread_id)
    if not row:
        raise HTTPException(404, "Thread not found")
    lineage = ForkLineage.parse(row.fork)
    start = ThreadStart.of(lineage)
    deadline = asyncio.get_running_loop().time() + _READ_SECONDS
    own = await _entries(thread_id, row, deadline)
    latest = own[-1]["turn"] if own else start.origin.visible(start.head.runs)
    begin, end = first or 1, last if last is not None else latest
    if end > latest or (begin > end and (first or last)):
        raise HTTPException(
            422,
            f"Choose a saved turn between 1 and {latest}."
            if latest
            else "No saved turns yet.",
        )
    entries = {e["turn"]: (thread_id, e) for e in own}
    if through is not None and (
        end not in entries or entries[end][1]["through"] != through
    ):
        raise HTTPException(
            410, "The attached conversation changed. Ask for a fresh attachment."
        )
    states = await segment_states(start.ancestors, reader=reader)
    segments = {s.thread_id: s for s in start.ancestors}
    for source in start.borrowed:
        upper = last_file_shown(
            source.first,
            source.last,
            segments.get(source.thread_id),
            states.get(source.thread_id),
        )
        if upper is None or upper < begin or source.first > end:
            continue
        source_row = await db.thread_checkpoint(source.thread_id)
        if source_row is None or source_row.workspace_id != row.workspace_id:
            raise _retry()
        for e in await _entries(source.thread_id, source_row, deadline):
            if source.first <= e["turn"] <= upper:
                entries[e["turn"]] = source.thread_id, e

    index, files = [], []
    for number in range(begin, end + 1):
        if number not in entries:
            if not list_turns:
                raise HTTPException(
                    410, f"Turn {number} is no longer available from the original chat."
                )
            index.append(f"Turn {number}  unavailable")
            continue
        source_id, entry = entries[number]
        if list_turns:
            source = f"  (from {source_id})" if source_id != thread_id else ""
            index.append(
                f"Turn {number}  {entry['file']}{source}  {entry.get('at') or ''}".rstrip()
            )
        else:
            files.append(_file(source_id, entry, access.owner_id))

    text = ""
    if list_turns:
        text = "\n".join(index) or "No saved turns yet."
    elif files:
        if sum(file.byte_len for file in files) > _MAX_BYTES:
            raise _too_large()
        blocks = await _read_prefix(begin, files, deadline=deadline)
        if len(blocks) != len(files):
            raise _too_large(begin + len(blocks) - 1)
        text = "\n\n".join(blocks)

    # A delete, access change or branch rewrite during the read must not
    # substitute text from a different conversation.
    await thread_access(thread_id, reader)
    if (
        await db.thread_checkpoint(thread_id) != row
        or await segment_states(start.ancestors, reader=reader) != states
    ):
        raise _retry()
    return TranscriptOutput(
        thread_id=thread_id,
        from_turn=begin,
        to_turn=end,
        text=text,
    )
